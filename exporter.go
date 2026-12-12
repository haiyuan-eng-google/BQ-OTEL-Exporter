// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package bigqueryexporter // import "github.com/GoogleCloudPlatform/BQ-OTEL-Exporter"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"
	"golang.org/x/oauth2/google"
	bigqueryapi "google.golang.org/api/bigquery/v2"
	"google.golang.org/api/impersonate"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/proto"

	bqi "github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/bigquery"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/clientinfo"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/diag"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/googlehttp"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/metadata"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/offload"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/protoenc"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/redact"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/schema"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/transform"
)

// writeAPITraceID identifies this client to the Storage Write API backend.
const writeAPITraceID = clientinfo.ExporterToken

// scopeRead is sufficient for existence and schema validation when startup is
// not authorized to create control-plane resources.
const scopeRead = "https://www.googleapis.com/auth/bigquery.readonly"

// scopeStorageReadWrite authorizes uploading offloaded payloads to GCS.
const scopeStorageReadWrite = "https://www.googleapis.com/auth/devstorage.read_write"

// newManagedWriterClient is the external constructor seam. Keeping it narrow
// lets lifecycle tests prove which context is retained without opening a real
// Storage Write API connection.
var newManagedWriterClient = managedwriter.NewClient

// newBlobStore constructs the GCS blob store used when offload.enabled is set.
var newBlobStore = func(ctx context.Context, opts ...option.ClientOption) (offload.BlobStore, error) {
	return offload.NewGCSBlobStore(ctx, opts...)
}

// rowAppender is the append surface the push paths depend on. Narrowing it to
// an interface is what lets the FR6 subset logic be tested without a live
// BigQuery client, which is the part most worth testing.
type rowAppender interface {
	Append(ctx context.Context, rows [][]byte) bqi.AppendOutcome
	Close() error
	CloseContext(ctx context.Context) error
}

// rowEncoder serializes one row.
type rowEncoder interface {
	Encode(row transform.Row) ([]byte, error)
}

// signalExporter holds everything the signal pipelines share. The traces,
// logs, and metrics exporters differ only in which table they target and how
// they build rows.
type signalExporter struct {
	cfg          *Config
	table        string
	buildVersion string
	logger       *zap.Logger
	tel          *metadata.Telemetry
	host         component.Host

	lifetimeCtx    context.Context
	lifetimeCancel context.CancelFunc
	authCleanup    []func()

	client *managedwriter.Client
	writer rowAppender
	enc    rowEncoder

	// quarantine, quarantineClient, and quarantineEnc write the opt-in
	// quarantine table on a client and stream of its own so an idle quarantine
	// stream never holds open the primary writer's multiplexed connection. All
	// stay nil unless quarantine is enabled.
	quarantineClient *managedwriter.Client
	quarantine       rowAppender
	quarantineEnc    rowEncoder

	// offloader offloads oversized span/log values and quarantine payloads
	// when offload.enabled is set.
	offloader *offload.Offloader

	schema *storagepb.TableSchema
	opts   transform.Options

	// startErr is a construction-time failure that start returns, so a
	// misbuilt security control fails the component instead of being
	// silently skipped.
	startErr error

	// createdDataset records whether ensureDataset created the destination
	// dataset during start (true only when admin.CreateDataset returned nil;
	// false when DatasetMetadata succeeded or CreateDataset returned 409
	// AlreadyExists or any other error).
	createdDataset atomic.Bool
}

func newSignalExporter(
	set component.TelemetrySettings,
	cfg *Config,
	table string,
	tableSchema *storagepb.TableSchema,
) *signalExporter {
	logConfigDeprecations(set.Logger, cfg)
	se := &signalExporter{
		cfg:    cfg,
		table:  table,
		logger: set.Logger,
		schema: tableSchema,
		opts: transform.Options{
			Limits:                    cfg.Limits.toTransform(),
			LogNameAttribute:          cfg.Logs.LogNameAttribute,
			InsertIDAttribute:         cfg.Logs.InsertIDAttribute,
			SynthesizeInsertID:        cfg.Logs.SynthesizeInsertID,
			Contract:                  schema.ContractForSchema(tableSchema),
			ExporterInstance:          exporterInstance(set.Resource),
			MaxRowBytes:               cfg.Write.MaxRowBytes,
			QuarantineMetadataOnly:    cfg.Quarantine.MetadataOnly,
			MaxQuarantinePayloadBytes: cfg.Quarantine.MaxRawPayloadBytes,
		},
	}
	signal := signalForSchema(tableSchema)
	if cfg.Offload.Enabled {
		off, err := offload.New(nil, offload.Options{
			Bucket:         cfg.Offload.Bucket,
			Prefix:         cfg.Offload.Prefix,
			Authorizer:     cfg.Offload.Authorizer,
			MinBytes:       cfg.Offload.MinBytes,
			MaxObjectBytes: cfg.Offload.MaxObjectBytes,
			MaxConcurrency: cfg.Offload.MaxConcurrency,
			CacheSize:      cfg.Offload.CacheSize,
			Timeout:        cfg.Offload.Timeout,
			OnOffload: func(payloads int, bytes int64, errClass string) {
				if se.tel == nil {
					return
				}
				ctx := context.Background()
				if payloads > 0 {
					se.tel.RecordOffloadedPayloads(ctx, payloads)
					se.tel.RecordOffloadedBytes(ctx, bytes)
				}
				if errClass != "" {
					se.tel.RecordOffloadError(ctx, errClass, 1)
				}
			},
			OnDedupHit: func() {
				if se.tel == nil {
					return
				}
				se.tel.RecordOffloadDedupHit(context.Background(), signal, 1)
			},
		})
		if err != nil {
			se.startErr = fmt.Errorf("building offloader: %w", err)
		} else {
			se.offloader = off
			se.opts.PayloadOffloader = off
			se.opts.QuarantinePayloadOffloader = off.OffloadQuarantine
		}
	}
	if cfg.Redaction.Enabled {
		rc := cfg.Redaction.toRedact(func(matchType string, n int) {
			if se.tel == nil {
				return
			}
			se.tel.RecordRedactedValues(context.Background(), signal, matchType, int64(n))
		})
		rc.MaxNestingDepth = cfg.Limits.MaxNestingDepth
		rd, err := redact.New(rc)
		if err != nil {
			// Validate rejects every input that can get here, so this is a
			// programming error; fail start rather than export cleartext.
			se.startErr = errors.Join(se.startErr, fmt.Errorf("building redactor: %w", err))
		} else {
			se.opts.Redactor = rd
			if signal == schema.SignalLogs {
				warnRedactionFallbackCollisions(set.Logger, cfg, rd)
			}
		}
	}
	return se
}

// warnRedactionFallbackCollisions logs a startup warning when redaction.blocked_keys
// masks a built-in fallback log identity attribute while the corresponding
// explicit logs.*_attribute setting is unset. Config.Validate permits this so
// existing configs redacting attributes such as log.iostream keep working.
func warnRedactionFallbackCollisions(logger *zap.Logger, cfg *Config, rd *redact.Redactor) {
	if logger == nil || cfg == nil || rd == nil || !cfg.Redaction.Enabled {
		return
	}
	for _, check := range []struct {
		column       string
		configField  string
		explicitAttr string
		fallbacks    []string
	}{
		{
			column:       "insert_id",
			configField:  "logs.insert_id_attribute",
			explicitAttr: cfg.Logs.InsertIDAttribute,
			fallbacks:    transform.DefaultInsertIDAttributes(),
		},
		{
			column:       "log_name",
			configField:  "logs.log_name_attribute",
			explicitAttr: cfg.Logs.LogNameAttribute,
			fallbacks:    transform.DefaultLogNameAttributes(),
		},
	} {
		if check.explicitAttr != "" {
			continue
		}
		var matched []string
		for _, attr := range check.fallbacks {
			if rd.KeyBlocked(attr) {
				matched = append(matched, attr)
			}
		}
		if len(matched) == 0 {
			continue
		}
		logger.Warn(
			fmt.Sprintf(
				"redaction.blocked_keys matches built-in fallback %s attribute(s) while %s is unset; matching records will have those attributes masked before %s resolution (configure an explicit %s or narrow redaction.blocked_keys)",
				check.column, check.configField, check.column, check.configField,
			),
			zap.String("column", check.column),
			zap.String("config_field", check.configField),
			zap.Strings("matched_attributes", matched),
		)
	}
}

// signalForSchema names the signal an exporter instance serves for the
// closed signal label on self-telemetry.
func signalForSchema(s *storagepb.TableSchema) string {
	switch {
	case proto.Equal(s, schema.LogsTableSchema()):
		return schema.SignalLogs
	case proto.Equal(s, schema.MetricsTableSchema()):
		return schema.SignalMetrics
	default:
		return schema.SignalSpans
	}
}

// exporterInstance labels quarantine rows with the service.instance.id of the
// collector's own telemetry resource, or nothing when the host sets none.
func exporterInstance(res pcommon.Resource) string {
	if res == (pcommon.Resource{}) {
		return ""
	}
	if v, ok := res.Attributes().Get("service.instance.id"); ok {
		return v.AsString()
	}
	return ""
}

func loadCredentialsJSON(
	ctx context.Context, rawJSON []byte, scopes []string, universeDomain string,
) (google.CredentialsType, error) {
	var header struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(rawJSON, &header); err != nil {
		return "", fmt.Errorf("parsing credentials JSON: %w", err)
	}
	credType := google.CredentialsType(header.Type)
	switch credType {
	case google.ServiceAccount,
		google.AuthorizedUser,
		google.ExternalAccount,
		google.ExternalAccountAuthorizedUser,
		google.ImpersonatedServiceAccount,
		google.GDCHServiceAccount:
	case "":
		return "", errors.New("google: missing 'type' field in credentials")
	default:
		return "", fmt.Errorf("unsupported credentials type %q", header.Type)
	}
	if _, err := google.CredentialsFromJSONWithTypeAndParams(ctx, rawJSON, credType, google.CredentialsParams{
		Scopes:         scopes,
		UniverseDomain: universeDomain,
	}); err != nil {
		return "", err
	}
	return credType, nil
}

// authenticationOptions renders the configured identity for either BigQuery
// client.
func (e *signalExporter) authenticationOptions(
	ctx context.Context, scopes []string,
) ([]option.ClientOption, error) {
	var opts []option.ClientOption
	var rawJSON []byte

	switch {
	case e.cfg.Credentials.JSON != "":
		rawJSON = []byte(e.cfg.Credentials.JSON)
		credType, err := loadCredentialsJSON(
			ctx, rawJSON, scopes, e.cfg.Credentials.UniverseDomain)
		if err != nil {
			return nil, fmt.Errorf("loading credentials.json: %w", err)
		}
		opts = append(opts,
			option.WithAuthCredentialsJSON(option.CredentialsType(credType), rawJSON),
			option.WithScopes(scopes...),
		)

	case e.cfg.Credentials.File != "":
		credOpt, data, err := credentialsFileOptionAndData(ctx, e.cfg.Credentials.File, scopes)
		if err != nil {
			return nil, err
		}
		rawJSON = data
		// The scopes are repeated as a client option so the client library
		// sees the same explicit scope list on every authentication path.
		opts = append(opts,
			credOpt,
			option.WithScopes(scopes...),
		)

	case e.cfg.Credentials.ImpersonateServiceAccount != "":
		if e.lifetimeCancel != nil {
			creds, closeAuth, err := googlehttp.Credentials(credentials.DetectOptions{
				Scopes: []string{bigqueryapi.CloudPlatformScope}, UseSelfSignedJWT: true,
				UniverseDomain: e.cfg.Credentials.UniverseDomain,
			}, nil)
			if err != nil {
				return nil, err
			}
			e.authCleanup = append(e.authCleanup, closeAuth)
			sourceOpts := []option.ClientOption{option.WithAuthCredentials(creds)}
			if e.cfg.Credentials.UniverseDomain != "" {
				sourceOpts = append(sourceOpts, option.WithUniverseDomain(e.cfg.Credentials.UniverseDomain))
			}
			client, base, err := newBigQueryHTTPClient(ctx, sourceOpts...)
			if err != nil {
				return nil, err
			}
			e.authCleanup = append(e.authCleanup, base.CloseIdleConnections)
			lifetime := e.lifetimeCtx
			if lifetime == nil {
				lifetime = ctx
			}
			lifetime, cancel := context.WithCancel(lifetime)
			e.authCleanup = append(e.authCleanup, cancel)
			opts = append(opts, option.WithAuthCredentials(googlehttp.ImpersonatedCredentials(
				lifetime, creds, client, e.cfg.Credentials.ImpersonateServiceAccount,
				e.cfg.Credentials.ImpersonateDelegates, scopes)))
			break
		}
		ts, err := impersonate.CredentialsTokenSource(ctx, impersonate.CredentialsConfig{
			TargetPrincipal: e.cfg.Credentials.ImpersonateServiceAccount,
			Delegates:       e.cfg.Credentials.ImpersonateDelegates,
			Scopes:          scopes,
		})
		if err != nil {
			return nil, fmt.Errorf("configuring impersonation of %s: %w",
				e.cfg.Credentials.ImpersonateServiceAccount, err)
		}
		opts = append(opts, option.WithTokenSource(ts))

	default:
		opts = append(opts, option.WithScopes(scopes...))
	}
	// A running exporter owns the token pools too. Keep option inspection
	// outside Start free of credential discovery and transport allocation.
	if e.lifetimeCancel != nil && e.cfg.Credentials.ImpersonateServiceAccount == "" {
		creds, closeAuth, err := googlehttp.Credentials(credentials.DetectOptions{
			Scopes: scopes, UseSelfSignedJWT: true,
			UniverseDomain: e.cfg.Credentials.UniverseDomain,
		}, rawJSON)
		if err != nil {
			return nil, err
		}
		e.authCleanup = append(e.authCleanup, closeAuth)
		opts = []option.ClientOption{option.WithAuthCredentials(creds), option.WithScopes(scopes...)}
	}

	if e.cfg.Credentials.QuotaProject != "" {
		opts = append(opts, option.WithQuotaProject(e.cfg.Credentials.QuotaProject))
	}
	if e.cfg.Credentials.UniverseDomain != "" {
		opts = append(opts, option.WithUniverseDomain(e.cfg.Credentials.UniverseDomain))
	}

	return opts, nil
}

// credentialFileTypes lists the credential file formats that credentials.file
// accepts. The file path comes from the collector's own configuration; the
// declared type is still checked so that a file of an unexpected kind is
// rejected with a clear error instead of being interpreted implicitly.
var credentialFileTypes = []google.CredentialsType{
	google.ServiceAccount,
	google.AuthorizedUser,
	google.ExternalAccount,
	google.ExternalAccountAuthorizedUser,
	google.ImpersonatedServiceAccount,
}

// credentialsFileOption loads the credentials file named by credentials.file,
// validates it at startup so malformed files fail fast, and returns a client
// option that uses the auth library's credentials path with the already-read
// bytes.
//
// option.WithAuthCredentialsJSON is used instead of option.WithCredentials
// for three reasons:
//
//  1. Per-call context cancellation: WithCredentials wraps an oauth2.TokenSource
//     whose Token() method takes no context, binding token refresh to the
//     exporter's lifetimeCtx. WithAuthCredentialsJSON uses cloud.google.com/go/auth,
//     whose Credentials.Token(ctx) honors the per-RPC stream context that
//     Writer.Close() cancels, so shutdown completes promptly even when a
//     token endpoint stalls.
//
//  2. mTLS transport preservation: WithCredentials sets DialSettings.Credentials,
//     which bypasses GetOAuth2Configuration on the REST metadata client path,
//     dropping the oauth2.mtls.googleapis.com/token endpoint and the TLS client
//     certificate callback. WithAuthCredentialsJSON sets
//     DialSettings.AuthCredentialsJSON, which goes through
//     GetOAuth2Configuration and preserves mTLS.
//
//  3. Local JWT signing for service_account keys: WithAuthCredentialsJSON
//     passes the validated bytes through cloud.google.com/go/auth, which
//     signs JWTs locally for service_account keys (0 token_uri calls) instead
//     of exchanging a refresh token over the network. It also avoids a
//     second disk read (no TOCTOU).
func credentialsFileOption(
	ctx context.Context, path string, scopes []string,
) (option.ClientOption, error) {
	opt, _, err := credentialsFileOptionAndData(ctx, path, scopes)
	return opt, err
}

func credentialsFileOptionAndData(
	ctx context.Context, path string, scopes []string,
) (option.ClientOption, []byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("reading credentials file: %w", err)
	}

	var declared struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(data, &declared); err != nil {
		return nil, nil, fmt.Errorf("parsing credentials file %q: %w", path, err)
	}

	credType := google.CredentialsType(declared.Type)
	if !slices.Contains(credentialFileTypes, credType) {
		return nil, nil, fmt.Errorf("credentials file %q has unsupported type %q; supported types: %v",
			path, declared.Type, credentialFileTypes)
	}

	// Validate the file at startup so malformed credentials fail fast
	// rather than on the first export. The token is not fetched here;
	// CredentialsFromJSONWithType only parses and constructs the token source.
	if _, err := google.CredentialsFromJSONWithType(ctx, data, credType, scopes...); err != nil {
		return nil, nil, fmt.Errorf("loading credentials file %q: %w", path, err)
	}

	return option.WithAuthCredentialsJSON(option.CredentialsType(declared.Type), data), data, nil
}

func (e *signalExporter) clientAgent() string {
	if v := clientinfo.ModuleVersion(); v != "" {
		return clientinfo.Agent(writeAPITraceID, v)
	}
	return clientinfo.Agent(writeAPITraceID, e.buildVersion)
}

func (e *signalExporter) metadataClientOptions(ctx context.Context) ([]option.ClientOption, error) {
	opts, err := e.authenticationOptions(ctx, e.metadataScopes())
	if err != nil {
		return nil, err
	}
	if e.cfg.Endpoint.AdminURL != "" {
		opts = append(opts, option.WithEndpoint(e.cfg.Endpoint.AdminURL))
	}
	opts = append(opts, option.WithUserAgent(e.clientAgent()))
	return opts, nil
}

func (e *signalExporter) metadataScopes() []string {
	if e.cfg.AutoCreate.Dataset || e.cfg.AutoCreate.Tables || e.cfg.AutoCreate.SearchIndexes || e.cfg.AutoCreate.CompanionTVFs {
		return []string{bigqueryapi.BigqueryScope}
	}
	return []string{scopeRead}
}

// normalizeEndpointURL strips a leading http:// or https:// scheme and any
// trailing slash (when no resolver scheme such as dns:/// or passthrough:///
// remains) so endpoint.url values accepted by Config.Validate dial cleanly
// over gRPC.
func normalizeEndpointURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasPrefix(lower, "https://"):
		trimmed = trimmed[len("https://"):]
	case strings.HasPrefix(lower, "http://"):
		trimmed = trimmed[len("http://"):]
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = strings.TrimRight(trimmed, "/")
	}
	return strings.TrimSpace(trimmed)
}

func (e *signalExporter) writerClientOptions(ctx context.Context) ([]option.ClientOption, error) {
	var target string
	if rawURL := e.cfg.Endpoint.URL; rawURL != "" {
		target = normalizeEndpointURL(rawURL)
		if target == "" {
			return nil, errors.New("endpoint.url must specify a non-empty target")
		}
	}
	var opts []option.ClientOption
	if !e.cfg.Endpoint.WithoutAuthentication {
		var err error
		opts, err = e.authenticationOptions(ctx, []string{bigqueryapi.BigqueryInsertdataScope})
		if err != nil {
			return nil, err
		}
	}
	if target != "" {
		opts = append(opts, option.WithEndpoint(target))
		if e.cfg.Endpoint.Insecure {
			// Validation has already confirmed this is a loopback endpoint.
			opts = append(opts, option.WithGRPCDialOption(
				grpc.WithTransportCredentials(insecure.NewCredentials())))
		}
		if e.cfg.Endpoint.WithoutAuthentication {
			opts = append(opts, option.WithoutAuthentication())
		}
	}
	// Each signalExporter creates its own managedwriter.Client for one table.
	// Passing WithMultiplexing() when StreamPoolSize > 1 attaches all N
	// default-stream slots onto a single shared multiConn (1 AppendRows stream),
	// defeating stream-pool concurrency. Only enable multiplexing for a
	// single-slot stream; when StreamPoolSize > 1, use dedicated per-stream
	// connections and size the gRPC connection pool to at least StreamPoolSize.
	if e.cfg.Write.EnableMultiplexing && e.cfg.Write.StreamPoolSize <= 1 {
		opts = append(opts, managedwriter.WithMultiplexing())
	}
	opts = append(opts,
		managedwriter.WithDefaultInflightRequests(e.cfg.Write.MaxInflightRequests),
		managedwriter.WithDefaultInflightBytes(e.cfg.Write.MaxInflightBytes),
	)
	connPool := e.cfg.Write.ConnectionPoolSize
	if e.cfg.Write.StreamPoolSize > 1 && e.cfg.Write.StreamPoolSize > connPool {
		connPool = e.cfg.Write.StreamPoolSize
	}
	if connPool > 0 {
		opts = append(opts, option.WithGRPCConnectionPool(connPool))
	}
	if ka := e.cfg.Write.Keepalive; ka.Time > 0 || ka.Timeout > 0 || ka.PermitWithoutStream {
		opts = append(opts, option.WithGRPCDialOption(grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                ka.Time,
			Timeout:             ka.Timeout,
			PermitWithoutStream: ka.PermitWithoutStream,
		})))
	}
	if e.cfg.Write.Compression == "gzip" {
		opts = append(opts, option.WithGRPCDialOption(
			grpc.WithDefaultCallOptions(grpc.UseCompressor(gzip.Name))))
	}
	opts = append(opts, option.WithUserAgent(e.clientAgent()))

	return opts, nil
}

func (e *signalExporter) offloadClientOptions(ctx context.Context) ([]option.ClientOption, error) {
	if e.cfg.Endpoint.WithoutAuthentication {
		return []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithUserAgent(e.clientAgent()),
		}, nil
	}
	opts, err := e.authenticationOptions(ctx, []string{scopeStorageReadWrite})
	if err != nil {
		return nil, err
	}
	return append(opts, option.WithUserAgent(e.clientAgent())), nil
}

func (e *signalExporter) start(ctx context.Context, host component.Host) (err error) {
	e.host = host
	componentstatus.ReportStatus(e.host, componentstatus.NewEvent(componentstatus.StatusStarting))
	if e.startErr != nil {
		componentstatus.ReportStatus(e.host, componentstatus.NewPermanentErrorEvent(e.startErr))
		return e.startErr
	}

	// Start's context is scoped to component startup. managedwriter retains
	// both its client and stream constructor contexts for background work, so
	// give them an exporter-owned lifetime that ends only during cleanup.
	lifetimeCtx, lifetimeCancel := context.WithCancel(context.Background())
	e.lifetimeCtx = lifetimeCtx
	e.lifetimeCancel = lifetimeCancel
	defer func() {
		if err != nil {
			componentstatus.ReportStatus(e.host, componentstatus.NewPermanentErrorEvent(err))
			err = errors.Join(err, e.shutdownStatus(context.Background(), false))
		}
	}()

	if !e.cfg.Endpoint.WithoutAuthentication {
		clientCtx, clientCancel := context.WithTimeout(ctx, e.cfg.TimeoutSettings.Timeout)
		defer clientCancel()

		cleanupMark := len(e.authCleanup)
		metadataOpts, metadataErr := e.metadataClientOptions(clientCtx)
		if metadataErr != nil {
			return metadataErr
		}
		admin, adminErr := newDestinationAdmin(
			clientCtx, e.cfg.Project, e.cfg.Dataset, metadataOpts...)
		if adminErr != nil {
			for i := len(e.authCleanup) - 1; i >= cleanupMark; i-- {
				e.authCleanup[i]()
			}
			e.authCleanup = e.authCleanup[:cleanupMark]
			return fmt.Errorf("creating BigQuery metadata client: %w", adminErr)
		}
		prepareErr := e.prepareDestination(ctx, withPerCallTimeout(admin, e.cfg.TimeoutSettings.Timeout))
		closeErr := admin.Close()
		for i := len(e.authCleanup) - 1; i >= cleanupMark; i-- {
			e.authCleanup[i]()
		}
		e.authCleanup = e.authCleanup[:cleanupMark]
		if closeErr != nil {
			closeErr = fmt.Errorf("closing BigQuery metadata client: %w", closeErr)
			defer func() {
				if err != nil {
					err = errors.Join(err, closeErr)
					return
				}
				e.logger.Warn("closing BigQuery metadata client failed", zap.Error(closeErr))
			}()
		}
		if prepareErr != nil {
			return prepareErr
		}
	}

	writerOpts, err := e.writerClientOptions(lifetimeCtx)
	if err != nil {
		return err
	}
	client, err := newManagedWriterClient(lifetimeCtx, e.cfg.Project, writerOpts...)
	if err != nil {
		return fmt.Errorf("creating BigQuery Storage Write client: %w", err)
	}
	e.client = client

	enc, err := protoenc.New(e.schema)
	if err != nil {
		return err
	}
	e.enc = enc

	signal := signalForSchema(e.schema)
	var bp *bqi.BackpressureController
	if e.cfg.Write.Backpressure.Enabled {
		bp = bqi.NewBackpressureController(bqi.BackpressureOptions{
			MinRequestBytes:     e.cfg.Write.Backpressure.MinRequestBytes,
			MaxRequestBytes:     e.cfg.Write.MaxRequestBytes,
			MinInflightRequests: e.cfg.Write.Backpressure.MinInflightRequests,
			MaxInflightRequests: e.cfg.Write.MaxInflightRequests,
			DecreaseFactor:      e.cfg.Write.Backpressure.DecreaseFactor,
			RecoveryInterval:    e.cfg.Write.Backpressure.RecoveryInterval,
			LatencyThreshold:    e.cfg.Write.Backpressure.LatencyThreshold,
		})
		e.tel.RecordBackpressureLevel(lifetimeCtx, signal, e.table, bp.Level())
		e.tel.RecordEffectiveRequestBytes(lifetimeCtx, signal, e.table, int64(bp.EffectiveRequestBytes()))
	}

	multiplexed := e.cfg.Write.EnableMultiplexing && e.cfg.Write.StreamPoolSize <= 1
	e.writer = bqi.NewWriter(lifetimeCtx, client, bqi.WriterOptions{
		Project:             e.cfg.Project,
		Dataset:             e.cfg.Dataset,
		Table:               e.table,
		Signal:              signal,
		Descriptor:          enc.Descriptor(),
		MaxRequestBytes:     e.cfg.Write.MaxRequestBytes,
		MaxInflightRequests: e.cfg.Write.MaxInflightRequests,
		MaxInflightBytes:    e.cfg.Write.MaxInflightBytes,
		StreamPoolSize:      e.cfg.Write.StreamPoolSize,
		TraceID:             e.clientAgent(),
		Observer:            newWriterObserver(e.tel),
		Backpressure:        bp,
		Multiplexed:         &multiplexed,
	})

	startedFields := []zap.Field{
		zap.String("destination", e.tableID()),
		zap.String("delivery", "at-least-once (default stream) — appends may duplicate data"),
		zap.String("schema_version", schema.ContractForSchema(e.schema).String()),
	}
	if e.cfg.Quarantine.Enabled {
		qenc, qerr := protoenc.New(schema.QuarantineTableSchemaForContract(schema.ContractForSchema(e.schema)))
		if qerr != nil {
			return qerr
		}
		e.quarantineEnc = qenc
		// The quarantine table gets a client and stream of its own, so a
		// quarantine append that fails or stalls can never fail a signal
		// append, and an idle quarantine stream never holds open a shared
		// multiplexed connection when the signal writer retires its stream.
		qClient, qClientErr := newManagedWriterClient(lifetimeCtx, e.cfg.Project, writerOpts...)
		if qClientErr != nil {
			return fmt.Errorf("creating BigQuery quarantine Storage Write client: %w", qClientErr)
		}
		e.quarantineClient = qClient
		e.quarantine = bqi.NewWriter(lifetimeCtx, qClient, bqi.WriterOptions{
			Project:             e.cfg.Project,
			Dataset:             e.cfg.Dataset,
			Table:               e.cfg.Quarantine.Table,
			Descriptor:          qenc.Descriptor(),
			MaxRequestBytes:     e.cfg.Write.MaxRequestBytes,
			MaxInflightRequests: e.cfg.Write.MaxInflightRequests,
			MaxInflightBytes:    e.cfg.Write.MaxInflightBytes,
			TraceID:             e.clientAgent(),
			Observer:            newWriterObserver(e.tel),
			Multiplexed:         &multiplexed,
		})
		startedFields = append(startedFields, zap.String("quarantine", e.quarantineTableID()))
	}
	if e.cfg.Offload.Enabled && e.offloader != nil {
		if e.offloader.Store() == nil {
			offloadOpts, oerr := e.offloadClientOptions(lifetimeCtx)
			if oerr != nil {
				return oerr
			}
			store, serr := newBlobStore(lifetimeCtx, offloadOpts...)
			if serr != nil {
				return fmt.Errorf("creating GCS payload offloader: %w", serr)
			}
			e.offloader.SetStore(store)
		}
		startedFields = append(startedFields, zap.String("offload_bucket", e.cfg.Offload.Bucket))
	}

	if !e.cfg.BackOffConfig.Enabled {
		e.logger.Warn("retry_on_failure is disabled; stream recreation, single-slot generation retirement, and partial valid-sibling subset resends will drop telemetry instead of retrying",
			zap.String("destination", e.tableID()))
	}
	e.logger.Info("BigQuery exporter started", startedFields...)
	componentstatus.ReportStatus(e.host, componentstatus.NewEvent(componentstatus.StatusOK))
	return nil
}

func (e *signalExporter) tableID() string {
	return fmt.Sprintf("%s.%s.%s", e.cfg.Project, e.cfg.Dataset, e.table)
}

func (e *signalExporter) quarantineTableID() string {
	return fmt.Sprintf("%s.%s.%s", e.cfg.Project, e.cfg.Dataset, e.cfg.Quarantine.Table)
}

func (e *signalExporter) shutdown(ctx context.Context) error {
	return e.shutdownStatus(ctx, true)
}

func (e *signalExporter) shutdownStatus(ctx context.Context, report bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if report {
		componentstatus.ReportStatus(e.host, componentstatus.NewEvent(componentstatus.StatusStopping))
	}
	// In-flight appends drain against the caller's context deadline; whatever
	// has not been acknowledged fails back to the persistent queue and is
	// replayed after restart.
	var errs []error
	if e.writer != nil {
		if err := e.writer.CloseContext(ctx); err != nil {
			errs = append(errs, err)
		}
		e.writer = nil
	}
	if e.quarantine != nil {
		if err := e.quarantine.CloseContext(ctx); err != nil {
			errs = append(errs, err)
		}
		e.quarantine = nil
	}
	if e.quarantineClient != nil {
		if err := e.quarantineClient.Close(); err != nil {
			errs = append(errs, err)
		}
		e.quarantineClient = nil
	}
	if e.offloader != nil {
		if err := e.offloader.Close(); err != nil {
			errs = append(errs, err)
		}
		e.offloader.SetStore(nil)
	}
	if e.client != nil {
		if err := e.client.Close(); err != nil {
			errs = append(errs, err)
		}
		e.client = nil
	}
	if e.lifetimeCancel != nil {
		e.lifetimeCancel()
		e.lifetimeCancel = nil
	}
	for i := len(e.authCleanup) - 1; i >= 0; i-- {
		e.authCleanup[i]()
	}
	e.authCleanup = nil
	if report {
		componentstatus.ReportStatus(e.host, componentstatus.NewEvent(componentstatus.StatusStopped))
	}
	return errors.Join(errs...)
}

// encodeRows serializes rows, dropping any that cannot be encoded or that
// exceed the per-row byte limit.
//
// Both are permanent, row-scoped failures: retrying them produces the same
// result. They are counted and dropped rather than failing the batch, because
// one pathological row must not block the telemetry around it. drops
// describes each dropped row for the quarantine table, indexed by row
// position.
func (e *signalExporter) encodeRows(
	ctx context.Context, rows []transform.Row, opID string,
) (encoded [][]byte, keptIndex []int, drops []transform.QuarantineEntry) {
	encoded = make([][]byte, 0, len(rows))
	keptIndex = make([]int, 0, len(rows))

	for i, row := range rows {
		b, err := e.enc.Encode(row)
		if err != nil {
			e.tel.RecordRejected(ctx, string(transform.ReasonSerialization), 1)
			e.logger.Debug("dropping row that failed serialization",
				diag.Rejection(e.tableID(), opID, i, string(transform.ReasonSerialization), "unknown", 0, 0)...)
			drops = append(drops, transform.QuarantineEntry{
				Rejection: transform.Rejection{Index: i, Reason: transform.ReasonSerialization},
				Detail:    err.Error(),
			})
			continue
		}
		if len(b) > e.cfg.Write.MaxRowBytes {
			e.tel.RecordRejected(ctx, string(transform.ReasonRowBytes), 1)
			e.logger.Debug("dropping oversized row",
				diag.Rejection(e.tableID(), opID, i, string(transform.ReasonRowBytes), "unknown",
					e.cfg.Write.MaxRowBytes, len(b))...)
			drops = append(drops, transform.QuarantineEntry{
				Rejection: transform.Rejection{
					Index: i, Reason: transform.ReasonRowBytes,
					Limit: e.cfg.Write.MaxRowBytes, Actual: len(b),
				},
			})
			continue
		}
		encoded = append(encoded, b)
		keptIndex = append(keptIndex, i)
	}
	return encoded, keptIndex, drops
}

// recordRejections counts and logs records the transform stage dropped for
// violating the table contract or breaching a structural limit.
func (e *signalExporter) recordRejections(ctx context.Context, rejects []transform.Rejection, opID string) {
	for _, r := range rejects {
		e.tel.RecordRejected(ctx, string(r.Reason), 1)
		e.logger.Debug("dropping record that violated the table contract or breached a structural limit",
			diag.Rejection(e.tableID(), opID, r.Index, string(r.Reason), r.FieldPath, r.Limit, r.Actual)...)
	}
}

// recordEncodeDrops counts and logs rows the streaming encoder dropped for
// failing serialization or exceeding Write.MaxRowBytes.
func (e *signalExporter) recordEncodeDrops(ctx context.Context, drops []transform.QuarantineEntry, opID string) {
	for _, d := range drops {
		e.tel.RecordRejected(ctx, string(d.Reason), 1)
		if d.Reason == transform.ReasonRowBytes {
			e.logger.Debug("dropping oversized row",
				diag.Rejection(e.tableID(), opID, d.Index, string(transform.ReasonRowBytes), "unknown",
					d.Limit, d.Actual)...)
			continue
		}
		e.logger.Debug("dropping row that failed serialization",
			diag.Rejection(e.tableID(), opID, d.Index, string(d.Reason), "unknown", 0, 0)...)
	}
}

// appendResult describes what the caller should do after an append.
type appendDecision struct {
	// retryableIndices lists positions in the original row slice whose
	// telemetry was neither acknowledged nor permanently rejected.
	retryableIndices []int
	// err is a transport-level failure to surface, if any.
	err error
	// permanent reports whether err is permanent.
	permanent bool
	// rowErrors describes each record the service rejected, once per record
	// and indexed like retryableIndices, for the quarantine table.
	rowErrors []transform.QuarantineEntry
}

// appendEncoded sends encoded rows and interprets the outcome.
//
// The rule that shapes this: when AppendRows reports row errors, no rows in
// that request were appended. So a row error is not just "that row failed" —
// every row that shared the request needs re-sending, minus the invalid ones.
func (e *signalExporter) appendEncoded(
	ctx context.Context, encoded [][]byte, keptIndex []int, opID string,
) appendDecision {
	if len(encoded) == 0 {
		return appendDecision{}
	}

	var totalBytes int64
	for _, b := range encoded {
		totalBytes += int64(len(b))
	}
	e.tel.RecordAppendBytes(ctx, totalBytes)

	out := e.writer.Append(ctx, encoded)
	e.tel.RecordAcknowledged(ctx, out.AcknowledgedRows)

	invalid := make(map[int]bool, len(out.RowErrors))
	var rowErrors []transform.QuarantineEntry
	for _, re := range out.RowErrors {
		pos := int(re.Index)
		if pos < 0 || pos >= len(keptIndex) {
			continue
		}
		if invalid[pos] {
			continue
		}
		invalid[pos] = true
		rowErrors = append(rowErrors, transform.QuarantineEntry{
			Rejection: transform.Rejection{Index: keptIndex[pos], Reason: transform.ReasonRowError},
			Detail:    rowErrorDetail(re),
		})
		e.tel.RecordRejected(ctx, string(transform.ReasonRowError), 1)
		e.logger.Debug("service rejected a row",
			diag.RowError(e.tableID(), opID, re.Index, re.Code, re.Message)...)
	}

	retryable := make([]int, 0, len(keptIndex)-len(invalid))
	for pos, origIdx := range keptIndex {
		if !invalid[pos] && !out.IsAcked(pos) {
			retryable = append(retryable, origIdx)
		}
	}

	if out.Err != nil {
		v := out.Verdict
		switch {
		case v.Class == bqi.Uncertain:
			// The append may have been applied. Replaying can duplicate,
			// which the at-least-once contract permits and the dedup SQL
			// resolves.
			e.tel.RecordUncertainAckReplay(ctx)
			e.tel.RecordRetry(ctx, v.Label)
			componentstatus.ReportStatus(e.host, componentstatus.NewRecoverableErrorEvent(out.Err))
		case v.Class == bqi.Retryable || v.StreamRecreate:
			e.tel.RecordRetry(ctx, v.Label)
			componentstatus.ReportStatus(e.host, componentstatus.NewRecoverableErrorEvent(out.Err))
		case v.Class == bqi.Permanent:
			componentstatus.ReportStatus(e.host, componentstatus.NewPermanentErrorEvent(out.Err))
		}

		if v.Label == bqi.LabelPermission {
			e.logger.Error(bqi.PermissionHint(e.tableID()),
				append(diag.Fields(e.tableID(), opID), zap.String("error_code", v.Label))...)
		} else {
			e.logger.Warn("append failed",
				append(diag.Fields(e.tableID(), opID),
					zap.String("error_code", v.Label),
					zap.String("class", v.Class.String()),
					zap.String("owner", v.Owner.String()),
					zap.Int("rows", len(encoded)),
				)...)
		}

		// A permanent verdict that does not trigger stream recreation means
		// every request that failed outright was rejected permanently. A
		// request refused for row errors appended none of its rows, though,
		// and still owes its valid ones, so only a batch without row errors
		// is dropped. When StreamRecreate is true, Writer.Append has already
		// retired the dead stream, so exporterhelper retries the
		// unacknowledged rows on a freshly opened stream.
		if v.Class == bqi.Permanent && !v.StreamRecreate && len(out.RowErrors) == 0 {
			if len(retryable) > 0 {
				e.tel.RecordRejected(ctx, string(transform.ReasonRequestPermanent), len(retryable))
				detail := v.Label + ": " + out.Err.Error()
				for _, origIdx := range retryable {
					rowErrors = append(rowErrors, transform.QuarantineEntry{
						Rejection: transform.Rejection{Index: origIdx, Reason: transform.ReasonRequestPermanent},
						Detail:    detail,
					})
				}
			}
			return appendDecision{err: out.Err, permanent: true, rowErrors: rowErrors}
		}
		if len(retryable) == 0 {
			return appendDecision{rowErrors: rowErrors}
		}
		// Rows in already-acknowledged sub-requests are excluded via
		// out.IsAcked; retry every remaining row not permanently rejected.
		return appendDecision{retryableIndices: retryable, err: out.Err, rowErrors: rowErrors}
	}

	if len(out.RowErrors) > 0 {
		if len(retryable) == 0 {
			return appendDecision{rowErrors: rowErrors}
		}
		// The whole request was refused, so the valid rows that travelled with
		// the invalid ones still need delivering. Permanently invalid rows are
		// dropped here and never routed back through consumererror.
		return appendDecision{
			retryableIndices: retryable,
			err:              fmt.Errorf("%d row(s) rejected by the service; re-sending the valid subset", len(invalid)),
			rowErrors:        rowErrors,
		}
	}

	if out.AcknowledgedRows > 0 {
		componentstatus.ReportStatus(e.host, componentstatus.NewEvent(componentstatus.StatusOK))
	}
	return appendDecision{}
}

// rowErrorDetail renders a service row error for the quarantine table.
func rowErrorDetail(re bqi.RowError) string {
	if re.Message == "" {
		return re.Code
	}
	return re.Code + ": " + re.Message
}

type offloadFailure struct {
	index int
	err   error
}

// mergeOutcomeWithOffloadFailures partitions records whose payload offload
// failed into permanent failures (routed to quarantine/rejected_rows) and
// retryable failures (returned to exporterhelper for retry).
func (e *signalExporter) mergeOutcomeWithOffloadFailures(
	ctx context.Context, decision appendDecision, failures []offloadFailure, opID string,
) (appendDecision, []int) {
	if len(failures) == 0 {
		return decision, nil
	}

	var retryableIndices []int
	var retryableErr error
	for _, f := range failures {
		if offload.IsPermanentOffloadError(f.err) {
			errCode, _ := offload.ClassifyOffloadError(f.err)
			e.tel.RecordRejected(ctx, string(transform.ReasonOffloadPermanent), 1)
			e.logger.Warn("dropping record due to permanent payload offload error",
				append(diag.Fields(e.tableID(), opID),
					zap.Int("index", f.index),
					zap.String("error_code", errCode),
				)...)
			decision.rowErrors = append(decision.rowErrors, transform.QuarantineEntry{
				Rejection: transform.Rejection{Index: f.index, Reason: transform.ReasonOffloadPermanent},
				Detail:    errCode + ": " + f.err.Error(),
			})
			continue
		}
		retryableIndices = append(retryableIndices, f.index)
		if retryableErr == nil {
			retryableErr = f.err
		}
	}

	if len(retryableIndices) == 0 {
		return decision, nil
	}
	slices.Sort(retryableIndices)
	retryableIndices = slices.Compact(retryableIndices)

	e.logger.Warn("payload offload failed; returning affected records for retry",
		append(diag.Fields(e.tableID(), opID), zap.Int("records", len(retryableIndices)))...)
	if decision.permanent {
		return appendDecision{
			retryableIndices: slices.Clone(retryableIndices),
			err:              errors.Join(retryableErr, decision.err),
			rowErrors:        decision.rowErrors,
		}, retryableIndices
	}
	combinedErr := retryableErr
	if decision.err != nil {
		combinedErr = errors.Join(decision.err, retryableErr)
	}
	return appendDecision{
		retryableIndices: mergeSortedIndices(decision.retryableIndices, retryableIndices),
		err:              combinedErr,
		rowErrors:        decision.rowErrors,
	}, retryableIndices
}

// quarantineEntries lists every record a push drops permanently, indexed by
// record position: the transform stage's rejections, the rows encodeRows
// dropped, mapped from row positions through rowToRecord, and the rows the
// service rejected.
func quarantineEntries(
	rejects []transform.Rejection,
	drops []transform.QuarantineEntry,
	rowToRecord []int,
	rowErrors []transform.QuarantineEntry,
) []transform.QuarantineEntry {
	entries := make([]transform.QuarantineEntry, 0, len(rejects)+len(drops)+len(rowErrors))
	for _, r := range rejects {
		entries = append(entries, transform.QuarantineEntry{Rejection: r})
	}
	for _, d := range drops {
		if rowToRecord != nil {
			d.Index = rowToRecord[d.Index]
		}
		entries = append(entries, d)
	}
	return append(entries, rowErrors...)
}

// quarantineContext derives a single bounded, detached context shared across
// quarantine payload offloading and the BigQuery quarantine stream append.
func (e *signalExporter) quarantineContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := e.cfg.Quarantine.Timeout
	if timeout <= 0 {
		timeout = defaultQuarantineTimeout
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

// quarantineBudgetSpent reports whether the quarantine budget ctx is spent:
// canceled, or past its deadline even though its timer has not fired yet, which
// on a loaded machine can lag the deadline by milliseconds. The row builders
// stop on the same test, so the rows they built as the budget ran out are
// dropped here rather than appended.
func quarantineBudgetSpent(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	dl, ok := ctx.Deadline()
	return ok && time.Until(dl) <= 0
}

func quarantineRowReason(row transform.Row) string {
	code, _ := row["error_code"].(string)
	switch code {
	case "INVALID_TRACE_ID", "INVALID_SPAN_ID", "INVALID_ID":
		return string(transform.ReasonInvalidID)
	case "MISSING_START_TIME", "MISSING_END_TIME", "MISSING_TIMESTAMP":
		return string(transform.ReasonMissingTimestamp)
	case "OVERSIZE_ROW", "ROW_BYTES":
		return string(transform.ReasonRowBytes)
	case "ATTRIBUTE_COUNT":
		return string(transform.ReasonAttributeCount)
	case "ATTRIBUTE_KEY_SIZE":
		return string(transform.ReasonAttributeKeySize)
	case "EVENT_COUNT":
		return string(transform.ReasonEventCount)
	case "LINK_COUNT":
		return string(transform.ReasonLinkCount)
	case "NESTING_DEPTH":
		return string(transform.ReasonNestingDepth)
	case "COLLECTION_SIZE":
		return string(transform.ReasonCollectionSize)
	case "VALUE_SIZE":
		return string(transform.ReasonValueSize)
	case "SERIALIZATION":
		return string(transform.ReasonSerialization)
	case "ROW_ERROR":
		return string(transform.ReasonRowError)
	case "REQUEST_PERMANENT":
		return string(transform.ReasonRequestPermanent)
	case "OFFLOAD_PERMANENT":
		return string(transform.ReasonOffloadPermanent)
	case "TIMESTAMP_OVERFLOW":
		return string(transform.ReasonTimestampOverflow)
	default:
		return "other"
	}
}

// writeQuarantine writes the rows built for entries to the quarantine table
// under ctx, the quarantine budget.
//
// The row builders produce one row per entry, but stop early once ctx
// expires. The entries left without a row are counted as quarantine failures
// here, reason by reason, and quarantineRows counts the built rows it cannot
// write, so quarantine_failed_rows covers everything targeted for quarantine
// that never reached the table.
func (e *signalExporter) writeQuarantine(
	ctx context.Context, entries []transform.QuarantineEntry, rows []transform.Row, opID string,
) {
	if unbuilt := len(entries) - len(rows); unbuilt > 0 {
		missing := make(map[string]int, len(entries))
		for _, entry := range entries {
			missing[quarantineReasonLabel(entry.Reason)]++
		}
		for _, row := range rows {
			missing[quarantineRowReason(row)]--
		}
		for _, reason := range slices.Sorted(maps.Keys(missing)) {
			e.tel.RecordQuarantineFailed(ctx, reason, missing[reason])
		}
		e.logger.Warn("quarantine budget exhausted; unwritten quarantine rows are dropped",
			append(diag.Fields(e.quarantineTableID(), opID), zap.Int("rows", unbuilt))...)
	}
	e.quarantineRows(ctx, rows, opID)
}

// quarantineReasonLabel is the reason label quarantineRowReason gives the
// quarantine row built for a rejection with reason r.
func quarantineReasonLabel(r transform.Reason) string {
	return quarantineRowReason(transform.Row{"error_code": strings.ToUpper(string(r))})
}

// quarantineRowsDropped counts rows given up on because the quarantine budget
// ran out before they were written.
func (e *signalExporter) quarantineRowsDropped(ctx context.Context, rows []transform.Row, opID string) {
	if len(rows) == 0 {
		return
	}
	for _, row := range rows {
		e.tel.RecordQuarantineFailed(ctx, quarantineRowReason(row), 1)
	}
	e.logger.Warn("quarantine budget exhausted; unwritten quarantine rows are dropped",
		append(diag.Fields(e.quarantineTableID(), opID), zap.Int("rows", len(rows)))...)
}

// quarantineRows appends rows to the quarantine table on its dedicated stream.
//
// Quarantine is best effort and never changes the outcome of the push that
// produced the rows. They are appended once and never retried; when the
// append fails, the failure is logged without any row content and the rows
// are dropped, exactly as they would be with quarantine disabled.
func (e *signalExporter) quarantineRows(ctx context.Context, rows []transform.Row, opID string) {
	if len(rows) == 0 {
		return
	}
	if quarantineBudgetSpent(ctx) {
		e.quarantineRowsDropped(ctx, rows, opID)
		return
	}
	qid := e.quarantineTableID()
	encoded := make([][]byte, 0, len(rows))
	encodedReasons := make([]string, 0, len(rows))
	var encodedRows []transform.Row
	for i, row := range rows {
		if quarantineBudgetSpent(ctx) {
			e.quarantineRowsDropped(ctx, append(encodedRows, rows[i:]...), opID)
			return
		}
		b, err := e.quarantineEnc.Encode(row)
		if err != nil {
			e.tel.RecordQuarantineFailed(ctx, string(transform.ReasonSerialization), 1)
			e.logger.Debug("dropping quarantine row that failed serialization",
				diag.Rejection(qid, opID, i, string(transform.ReasonSerialization), "unknown", 0, 0)...)
			continue
		}
		if len(b) > e.cfg.Write.MaxRowBytes {
			e.tel.RecordQuarantineFailed(ctx, string(transform.ReasonRowBytes), 1)
			e.logger.Debug("dropping oversized quarantine row",
				diag.Rejection(qid, opID, i, string(transform.ReasonRowBytes), "unknown",
					e.cfg.Write.MaxRowBytes, len(b))...)
			continue
		}
		encoded = append(encoded, b)
		encodedReasons = append(encodedReasons, quarantineRowReason(row))
		encodedRows = append(encodedRows, row)
	}
	if len(encoded) == 0 {
		return
	}
	if quarantineBudgetSpent(ctx) {
		e.quarantineRowsDropped(ctx, encodedRows, opID)
		return
	}

	qCtx := ctx
	if _, hasDeadline := qCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		qCtx, cancel = e.quarantineContext(ctx)
		defer cancel()
	}

	out := e.quarantine.Append(qCtx, encoded)
	invalid := make(map[int]bool, len(out.RowErrors))
	for _, re := range out.RowErrors {
		if pos := int(re.Index); pos >= 0 && pos < len(encodedReasons) {
			invalid[pos] = true
		}
	}
	for pos, reason := range encodedReasons {
		acked := !invalid[pos] && (out.IsAcked(pos) || (len(out.AckedRanges) == 0 && out.Err == nil && len(out.RowErrors) == 0 && out.AcknowledgedRows == len(encodedReasons)))
		if acked {
			e.tel.RecordQuarantined(ctx, reason, 1)
		} else {
			e.tel.RecordQuarantineFailed(ctx, reason, 1)
		}
	}
	if out.Err == nil && len(out.RowErrors) == 0 {
		return
	}
	for _, re := range out.RowErrors {
		e.logger.Debug("service rejected a quarantine row",
			diag.RowError(qid, opID, re.Index, re.Code, re.Message)...)
	}
	fields := append(diag.Fields(qid, opID),
		zap.Int("rows", len(encoded)),
		zap.Int("acknowledged", out.AcknowledgedRows),
		zap.Int("row_errors", len(out.RowErrors)),
	)
	if out.Err != nil {
		fields = append(fields,
			zap.String("error_code", out.Verdict.Label),
			zap.String("class", out.Verdict.Class.String()),
		)
	}
	e.logger.Warn("quarantine append failed; unacknowledged quarantine rows are dropped", fields...)
}
