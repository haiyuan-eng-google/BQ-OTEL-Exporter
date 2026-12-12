// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package bigqueryexporter

import (
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/confmaptest"

	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/metadata"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/schema"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/testsupport"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/transform"
)

func TestLoadConfig(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	tests := []struct {
		id       component.ID
		expected component.Config
	}{
		{
			id: component.NewID(metadata.Type),
			expected: func() component.Config {
				cfg := createDefaultConfig().(*Config)
				cfg.Project = "my-project"
				cfg.Dataset = "otel"
				return cfg
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "full"),
			expected: func() component.Config {
				cfg := createDefaultConfig().(*Config)
				cfg.Project = "my-project"
				cfg.Dataset = "otel"
				cfg.Location = "US"
				cfg.KMSKeyName = "projects/my-project/locations/us-central1/keyRings/otel/cryptoKeys/bq"
				cfg.Labels = map[string]string{
					"environment": "test",
					"team":        "observability",
				}
				cfg.Traces = SignalConfig{
					Table:                   "spans",
					PartitionGranularity:    "HOUR",
					Clustering:              []string{"service_name", "trace_id", "span_id", "name"},
					PartitionExpirationDays: 365,
					RequirePartitionFilter:  true,
					KMSKeyName:              "projects/my-project/locations/us-central1/keyRings/otel/cryptoKeys/spans",
					Labels:                  map[string]string{"signal": "traces"},
					MaxStaleness:            "15m",
					SearchIndex: SearchIndexConfig{
						Columns:  []string{"trace_id", "span_id"},
						Analyzer: "NO_OP_ANALYZER",
					},
				}
				cfg.Logs = LogsConfig{
					Table:                   "logs",
					PartitionGranularity:    "HOUR",
					Clustering:              []string{"service_name", "log_name", "severity_number", "trace_id"},
					PartitionExpirationDays: 90,
					RequirePartitionFilter:  true,
					KMSKeyName:              "projects/my-project/locations/us-central1/keyRings/otel/cryptoKeys/logs",
					Labels:                  map[string]string{"signal": "logs"},
					MaxStaleness:            "10m",
					SearchIndex: SearchIndexConfig{
						Columns:  []string{"trace_id", "span_id", "body"},
						Analyzer: "LOG_ANALYZER",
					},
					LogNameAttribute:   "log.file.name",
					InsertIDAttribute:  "log.record.uid",
					SynthesizeInsertID: true,
				}
				cfg.Metrics = SignalConfig{
					Table:                   "metrics",
					PartitionGranularity:    "DAY",
					Clustering:              []string{"service_name", "metric_name", "metric_type", "point_fingerprint"},
					PartitionExpirationDays: 180,
					RequirePartitionFilter:  true,
					KMSKeyName:              "projects/my-project/locations/us-central1/keyRings/otel/cryptoKeys/metrics",
					Labels:                  map[string]string{"signal": "metrics"},
					MaxStaleness:            "20m",
					SearchIndex: SearchIndexConfig{
						Columns:  []string{"ALL COLUMNS"},
						Analyzer: "NO_OP_ANALYZER",
					},
				}
				cfg.Quarantine = QuarantineConfig{
					Enabled:                 true,
					Table:                   "otel_quarantine",
					PartitionExpirationDays: 30,
					RequirePartitionFilter:  false,
					KMSKeyName:              "projects/my-project/locations/us-central1/keyRings/otel/cryptoKeys/quarantine",
					Labels:                  map[string]string{"signal": "quarantine"},
					MaxStaleness:            "30m",
					MetadataOnly:            true,
					MaxRawPayloadBytes:      1048576,
					Timeout:                 5 * time.Second,
				}
				cfg.Offload = OffloadConfig{
					Enabled:        true,
					Bucket:         "my-otel-offload-bucket",
					Prefix:         "otel",
					Authorizer:     "my-project.us.otel-gcs",
					MinBytes:       1048576,
					MaxObjectBytes: 67108864,
					MaxConcurrency: 4,
					CacheSize:      4096,
					Timeout:        30 * time.Second,
				}
				cfg.Redaction = RedactionConfig{
					Enabled:              true,
					BlockedKeys:          []string{"x-custom-secret"},
					DisableDefaultKeys:   false,
					BlockedValuePatterns: []string{"Bearer [A-Za-z0-9._-]+"},
					MaskReplacement:      "[REDACTED]",
					RedactLogBody:        false,
				}
				cfg.Credentials = CredentialsConfig{
					ImpersonateServiceAccount: "writer@my-project.iam.gserviceaccount.com",
					ImpersonateDelegates:      []string{"hop@my-project.iam.gserviceaccount.com"},
					QuotaProject:              "my-billing-project",
					UniverseDomain:            "googleapis.com",
				}
				cfg.Endpoint = EndpointConfig{
					AdminURL: "https://bigquery.googleapis.com",
				}
				cfg.AutoCreate = AutoCreateConfig{
					Dataset:              true,
					Tables:               true,
					CompanionViews:       true,
					AllowUnprunableViews: false,
					SearchIndexes:        true,
					CompanionTVFs:        true,
				}
				cfg.Write = WriteConfig{
					MaxRequestBytes:     8388608,
					MaxRowBytes:         1048576,
					MaxInflightRequests: 8,
					MaxInflightBytes:    67108864,
					StreamPoolSize:      4,
					EnableMultiplexing:  true,
					ConnectionPoolSize:  4,
					Compression:         "gzip",
					Keepalive: KeepaliveConfig{
						Time:                30 * time.Second,
						Timeout:             10 * time.Second,
						PermitWithoutStream: true,
					},
					Backpressure: BackpressureConfig{
						Enabled:             true,
						MinRequestBytes:     1048576,
						MinInflightRequests: 1,
						DecreaseFactor:      0.5,
						RecoveryInterval:    10 * time.Second,
						LatencyThreshold:    2 * time.Second,
					},
				}
				cfg.Limits = LimitsConfig{
					MaxAttributeCount:    1024,
					MaxEventCount:        1024,
					MaxLinkCount:         1024,
					MaxNestingDepth:      16,
					MaxCollectionSize:    4096,
					MaxValueBytes:        262144,
					MaxAttributeKeyBytes: 4096,
				}
				q := cfg.QueueSettings.Get()
				require.NotNil(t, q)
				q.NumConsumers = 10
				q.QueueSize = 1000
				cfg.BackOffConfig.Enabled = true
				cfg.BackOffConfig.InitialInterval = 5 * time.Second
				cfg.BackOffConfig.MaxElapsedTime = 900 * time.Second
				cfg.TimeoutSettings.Timeout = 30 * time.Second
				return cfg
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "creds_file"),
			expected: func() component.Config {
				cfg := createDefaultConfig().(*Config)
				cfg.Project = "my-project"
				cfg.Dataset = "otel"
				cfg.Credentials.File = "/path/to/service-account.json"
				return cfg
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "creds_json"),
			expected: func() component.Config {
				cfg := createDefaultConfig().(*Config)
				cfg.Project = "my-project"
				cfg.Dataset = "otel"
				cfg.Credentials.JSON = configopaque.String(`{"type":"service_account","project_id":"my-project"}`)
				return cfg
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "emulator"),
			expected: func() component.Config {
				cfg := createDefaultConfig().(*Config)
				cfg.Project = "my-project"
				cfg.Dataset = "otel"
				cfg.Metrics.Table = "metrics"
				cfg.Endpoint.URL = "localhost:9050"
				cfg.Endpoint.Insecure = true
				cfg.Endpoint.WithoutAuthentication = true
				return cfg
			}(),
		},
	}

	wantSections := make([]string, 0, len(tests))
	for _, tt := range tests {
		wantSections = append(wantSections, tt.id.String())
	}
	slices.Sort(wantSections)
	gotSections := slices.Sorted(maps.Keys(cm.ToStringMap()))
	assert.Equal(t, wantSections, gotSections, "testdata/config.yaml sections must match TestLoadConfig cases")

	for _, tt := range tests {
		t.Run(tt.id.String(), func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			sub, err := cm.Sub(tt.id.String())
			require.NoError(t, err)
			require.NoError(t, sub.Unmarshal(cfg))
			require.NoError(t, cfg.Validate())
			require.NoError(t, confmap.Validate(cfg))
			assert.Equal(t, tt.expected, cfg)
		})
	}
}

func validConfig() *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.Project = "my-project"
	cfg.Dataset = "otel"
	return cfg
}

func TestValidateAcceptsDefaults(t *testing.T) {
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("default config should validate, got: %v", err)
	}
}

func TestValidateRejects(t *testing.T) {
	tests := map[string]struct {
		mutate func(*Config)
		want   string
	}{
		"missing project":     {func(c *Config) { c.Project = "" }, "project must be specified"},
		"bad project":         {func(c *Config) { c.Project = "Not A Project" }, "not a valid Google Cloud project ID"},
		"missing dataset":     {func(c *Config) { c.Dataset = "" }, "dataset must be specified"},
		"bad dataset":         {func(c *Config) { c.Dataset = "otel-dash" }, "letters, numbers and underscores"},
		"empty traces table":  {func(c *Config) { c.Traces.Table = "" }, "traces.table must not be empty"},
		"empty logs table":    {func(c *Config) { c.Logs.Table = "" }, "logs.table must not be empty"},
		"empty metrics table": {func(c *Config) { c.Metrics.Table = "" }, "metrics.table must not be empty"},
		"negative traces partition expiry": {
			func(c *Config) { c.Traces.PartitionExpirationDays = -1 },
			"traces.partition_expiration_days (-1) must not be negative",
		},
		"negative logs partition expiry": {
			func(c *Config) { c.Logs.PartitionExpirationDays = -1 },
			"logs.partition_expiration_days (-1) must not be negative",
		},
		"negative metrics partition expiry": {
			func(c *Config) { c.Metrics.PartitionExpirationDays = -1 },
			"metrics.partition_expiration_days (-1) must not be negative",
		},
		"negative quarantine partition expiry": {
			func(c *Config) { c.Quarantine.PartitionExpirationDays = -1 },
			"quarantine.partition_expiration_days (-1) must not be negative",
		},
		"request over api cap": {func(c *Config) { c.Write.MaxRequestBytes = apiRequestLimitBytes }, "must stay below the Storage Write API"},
		"row over request":     {func(c *Config) { c.Write.MaxRowBytes = c.Write.MaxRequestBytes + 1 }, "must not exceed"},
		"no inflight requests": {func(c *Config) { c.Write.MaxInflightRequests = 0 }, "max_inflight_requests must be positive"},
		"inflight below request": {
			func(c *Config) { c.Write.MaxInflightBytes = c.Write.MaxRequestBytes - 1 },
			"a single full request could never be sent",
		},
		"negative connection pool size": {
			func(c *Config) { c.Write.ConnectionPoolSize = -1 },
			"write.connection_pool_size must not be negative",
		},
		"zero connection pool size with multiplexing": {
			func(c *Config) {
				c.Write.EnableMultiplexing = true
				c.Write.ConnectionPoolSize = 0
			},
			"write.connection_pool_size must be positive when write.enable_multiplexing is enabled",
		},
		"unsupported compression": {
			func(c *Config) { c.Write.Compression = "snappy" },
			`write.compression "snappy" must be empty or "gzip"`,
		},
		"negative keepalive time": {
			func(c *Config) { c.Write.Keepalive.Time = -time.Second },
			"write.keepalive.time must not be negative",
		},
		"negative keepalive timeout": {
			func(c *Config) { c.Write.Keepalive.Timeout = -time.Second },
			"write.keepalive.timeout must not be negative",
		},
		"autocreate needs location": {func(c *Config) { c.AutoCreate.Dataset = true }, "location is required"},
		"companion views need table creation": {
			func(c *Config) { c.AutoCreate.CompanionViews = true },
			"auto_create.companion_views requires auto_create.tables",
		},
		"search indexes need table creation": {
			func(c *Config) { c.AutoCreate.SearchIndexes = true },
			"auto_create.search_indexes requires auto_create.tables",
		},
		"companion tvfs need table creation": {
			func(c *Config) { c.AutoCreate.CompanionTVFs = true },
			"auto_create.companion_tvfs requires auto_create.tables",
		},
		"bad limits": {func(c *Config) { c.Limits.MaxNestingDepth = 0 }, "max_nesting_depth must be positive"},
		"two credential methods": {func(c *Config) {
			c.Credentials.File = "/k.json"
			c.Credentials.ImpersonateServiceAccount = "sa@p.iam.gserviceaccount.com"
		}, "mutually exclusive"},
		"file and json credentials": {func(c *Config) {
			c.Credentials.File = "/k.json"
			c.Credentials.JSON = configopaque.String(`{"type":"service_account"}`)
		}, "credentials.file and credentials.json are mutually exclusive"},
		"json and impersonate credentials": {func(c *Config) {
			c.Credentials.JSON = configopaque.String(`{"type":"service_account"}`)
			c.Credentials.ImpersonateServiceAccount = "sa@p.iam.gserviceaccount.com"
		}, "credentials.json and credentials.impersonate_service_account are mutually exclusive"},
		"impersonate delegates without target": {func(c *Config) {
			c.Credentials.ImpersonateDelegates = []string{"delegate@p.iam.gserviceaccount.com"}
		}, "credentials.impersonate_delegates requires credentials.impersonate_service_account"},
		"insecure without endpoint": {func(c *Config) { c.Endpoint.Insecure = true }, "endpoint.insecure requires endpoint.url"},
		"no-auth without endpoint":  {func(c *Config) { c.Endpoint.WithoutAuthentication = true }, "requires endpoint.url"},
		"no-auth with dataset creation": {func(c *Config) {
			c.Endpoint.URL = "localhost:9050"
			c.Endpoint.WithoutAuthentication = true
			c.AutoCreate.Dataset = true
			c.Location = "US"
		}, "auto_create.dataset cannot be enabled"},
		"no-auth with table creation": {func(c *Config) {
			c.Endpoint.URL = "localhost:9050"
			c.Endpoint.WithoutAuthentication = true
			c.AutoCreate.Tables = true
		}, "auto_create.tables cannot be enabled"},
		"no-auth with search index creation": {func(c *Config) {
			c.Endpoint.URL = "localhost:9050"
			c.Endpoint.WithoutAuthentication = true
			c.AutoCreate.Tables = true
			c.AutoCreate.SearchIndexes = true
		}, "auto_create.search_indexes cannot be enabled"},
		"no-auth with companion tvfs creation": {func(c *Config) {
			c.Endpoint.URL = "localhost:9050"
			c.Endpoint.WithoutAuthentication = true
			c.AutoCreate.Tables = true
			c.AutoCreate.CompanionTVFs = true
		}, "auto_create.companion_tvfs cannot be enabled"},
		"zero exporter timeout": {func(c *Config) {
			c.TimeoutSettings.Timeout = 0
		}, "timeout must be positive"},
		"unbounded retry horizon": {func(c *Config) { c.BackOffConfig.MaxElapsedTime = 0 }, "must be finite"},
		"bad quarantine table": {
			func(c *Config) { c.Quarantine.Table = "dead-letter" },
			`quarantine.table "dead-letter" must contain only letters, numbers and underscores`,
		},
		"quarantine without a table": {func(c *Config) {
			c.Quarantine.Enabled = true
			c.Quarantine.Table = ""
		}, "quarantine.table must not be empty when quarantine.enabled is set"},
		"quarantine in the traces table": {func(c *Config) {
			c.Quarantine.Enabled = true
			c.Quarantine.Table = c.Traces.Table
		}, `quarantine.table "otel_spans" must differ from traces.table and logs.table`},
		"quarantine in the logs table": {func(c *Config) {
			c.Quarantine.Enabled = true
			c.Quarantine.Table = c.Logs.Table
		}, `quarantine.table "otel_logs" must differ from traces.table and logs.table`},
		"quarantine in the metrics table": {func(c *Config) {
			c.Quarantine.Enabled = true
			c.Quarantine.Table = c.Metrics.Table
		}, `quarantine.table "otel_metrics" must differ from traces.table and logs.table`},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected an error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got: %v", tc.want, err)
			}
		})
	}
}

// Companion views are opt-in, and ride on table creation, which provides the
// dedup views they read.
func TestValidateAcceptsCompanionViewsWithTableCreation(t *testing.T) {
	cfg := validConfig()
	if cfg.AutoCreate.CompanionViews {
		t.Fatal("auto_create.companion_views must be off by default")
	}
	cfg.AutoCreate.Tables = true
	cfg.AutoCreate.CompanionViews = true
	cfg.AutoCreate.SearchIndexes = true
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}

// Whether the cross-signal companion views (v_gen_ai_logs,
// v_gen_ai_metric_exemplars) can be queried depends on whether the spans table
// in effect requires a partition filter, which only startup can read, because
// traces.require_partition_filter applies only when that table is created.
// No combination of companion_views, require_partition_filter, and
// allow_unprunable_views is therefore a configuration error: startup skips the
// cross-signal views with a warning when they could not be queried.
func TestValidateAcceptsCompanionViewsWithPartitionFilters(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
	}{
		{
			name: "traces require_partition_filter with companion_views",
			mutate: func(c *Config) {
				c.AutoCreate.Tables = true
				c.AutoCreate.CompanionViews = true
				c.Traces.RequirePartitionFilter = true
			},
		},
		{
			name: "traces require_partition_filter with companion_views and allow_unprunable_views",
			mutate: func(c *Config) {
				c.AutoCreate.Tables = true
				c.AutoCreate.CompanionViews = true
				c.Traces.RequirePartitionFilter = true
				c.AutoCreate.AllowUnprunableViews = true
			},
		},
		{
			name: "traces require_partition_filter without companion_views",
			mutate: func(c *Config) {
				c.AutoCreate.Tables = true
				c.Traces.RequirePartitionFilter = true
			},
		},
		{
			name: "allow_unprunable_views without companion_views",
			mutate: func(c *Config) {
				c.AutoCreate.AllowUnprunableViews = true
			},
		},
		{
			name: "logs and metrics require_partition_filter with companion_views",
			mutate: func(c *Config) {
				c.AutoCreate.Tables = true
				c.AutoCreate.CompanionViews = true
				c.Logs.RequirePartitionFilter = true
				c.Metrics.RequirePartitionFilter = true
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			tc.mutate(cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// auto_create.allow_unprunable_views is the key operators write. The full
// section of the testdata fixture enables companion views with a spans
// partition filter, and validates without that key, as it did before the key
// existed, so a configuration written before it keeps starting.
func TestAllowUnprunableViewsConfigKey(t *testing.T) {
	for _, want := range []bool{false, true} {
		t.Run(fmt.Sprintf("decodes %v", want), func(t *testing.T) {
			cfg := decodeExporterConfig(t, "allow_unprunable_views", map[string]any{
				"project": "my-project",
				"dataset": "otel",
				"traces":  map[string]any{"require_partition_filter": true},
				"auto_create": map[string]any{
					"tables":                 true,
					"companion_views":        true,
					"allow_unprunable_views": want,
				},
			})
			if cfg.AutoCreate.AllowUnprunableViews != want {
				t.Fatalf("auto_create.allow_unprunable_views decoded as %v, want %v",
					cfg.AutoCreate.AllowUnprunableViews, want)
			}
		})
	}

	t.Run("testdata full section without the key", func(t *testing.T) {
		doc := testsupport.ParseYAMLMap(t, "testdata/config.yaml", testsupport.ReadRepoText(t, "testdata/config.yaml"))
		autoCreate, ok := testsupport.YAMLPath(doc, "bigquery/full", "auto_create").(map[string]any)
		if !ok {
			t.Fatal("testdata/config.yaml has no bigquery/full::auto_create section")
		}
		if _, ok := autoCreate["allow_unprunable_views"]; !ok {
			t.Fatal("bigquery/full::auto_create does not set allow_unprunable_views; this check removes it")
		}
		delete(autoCreate, "allow_unprunable_views")
		section := testsupport.YAMLPath(doc, "bigquery/full").(map[string]any)
		cfg := decodeExporterConfig(t, "bigquery/full without allow_unprunable_views", section)
		if !cfg.AutoCreate.Tables || !cfg.AutoCreate.CompanionViews || !cfg.Traces.RequirePartitionFilter ||
			cfg.AutoCreate.AllowUnprunableViews {
			t.Fatalf("auto_create = %+v, traces.require_partition_filter = %v; want tables and companion_views "+
				"on, allow_unprunable_views off, and a traces partition filter",
				cfg.AutoCreate, cfg.Traces.RequirePartitionFilter)
		}
	})
}

func TestValidateAcceptsEnterpriseAndLifecycleSettings(t *testing.T) {
	cfg := validConfig()
	cfg.Traces.PartitionExpirationDays = 365
	cfg.Traces.RequirePartitionFilter = true
	cfg.Logs.PartitionExpirationDays = 90
	cfg.Logs.RequirePartitionFilter = true
	cfg.Metrics.PartitionExpirationDays = 180
	cfg.Metrics.RequirePartitionFilter = true
	cfg.Quarantine.PartitionExpirationDays = 14
	cfg.Quarantine.RequirePartitionFilter = true
	cfg.Credentials.ImpersonateServiceAccount = "writer@my-project.iam.gserviceaccount.com"
	cfg.Credentials.ImpersonateDelegates = []string{"hop1@my-project.iam.gserviceaccount.com"}
	cfg.Credentials.QuotaProject = "billing-project"
	cfg.Credentials.UniverseDomain = "apis-tpclp.goog"
	cfg.Endpoint.AdminURL = "https://bigquery.apis-tpclp.goog"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}

	jsonCfg := validConfig()
	jsonCfg.Credentials.JSON = configopaque.String(`{"type":"service_account","private_key":"secret"}`)
	if err := jsonCfg.Validate(); err != nil {
		t.Fatalf("Validate() with credentials.json = %v, want nil", err)
	}
	if got := fmt.Sprint(jsonCfg.Credentials.JSON); got != "[REDACTED]" {
		t.Fatalf("credentials.json formatted as %q, want [REDACTED]", got)
	}
}

// Quarantine is opt-in, names its own table by default, and needs no table
// creation, so it also works against an emulator without authentication.
func TestValidateAcceptsQuarantine(t *testing.T) {
	cfg := validConfig()
	if cfg.Quarantine.Enabled {
		t.Fatal("quarantine must be off by default")
	}
	if cfg.Quarantine.Table != "otel_quarantine" {
		t.Fatalf("default quarantine.table = %q, want otel_quarantine", cfg.Quarantine.Table)
	}

	tests := map[string]func(*Config){
		"enabled with the default table": func(c *Config) { c.Quarantine.Enabled = true },
		"enabled with a custom table": func(c *Config) {
			c.Quarantine.Enabled = true
			c.Quarantine.Table = "dead_letters"
		},
		"disabled without a table": func(c *Config) { c.Quarantine.Table = "" },
		"enabled against an emulator": func(c *Config) {
			c.Endpoint.URL = "localhost:9050"
			c.Endpoint.WithoutAuthentication = true
			c.Quarantine.Enabled = true
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			mutate(cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// The log identity attributes are independent: either may be set alone.
func TestValidateAcceptsLogIdentityAttributes(t *testing.T) {
	tests := map[string]func(*Config){
		"log name only":  func(c *Config) { c.Logs.LogNameAttribute = "log.file.name" },
		"insert id only": func(c *Config) { c.Logs.InsertIDAttribute = "log.record.uid" },
		"both": func(c *Config) {
			c.Logs.LogNameAttribute = "log.file.name"
			c.Logs.InsertIDAttribute = "log.record.uid"
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			mutate(cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// Turning off TLS or authentication against a remote endpoint would put real
// credentials, or real telemetry, on the wire in the clear. The override is
// for emulators, so it is refused anywhere else.
func TestEndpointOverrideIsLoopbackOnly(t *testing.T) {
	t.Run("loopback is allowed", func(t *testing.T) {
		for _, url := range []string{
			"localhost:9050",
			"localhost:9050/",
			"127.0.0.1:9050",
			"http://localhost:9050",
			"HTTP://localhost:9090/",
			"HTTPS://[::1]:9050/",
		} {
			cfg := validConfig()
			cfg.Endpoint.URL = url
			cfg.Endpoint.Insecure = true
			cfg.Endpoint.WithoutAuthentication = true
			if err := cfg.Validate(); err != nil {
				t.Errorf("%s should be allowed: %v", url, err)
			}
		}
	})

	t.Run("remote is refused", func(t *testing.T) {
		for _, url := range []string{
			"bigquerystorage.example.com:443",
			"10.0.0.5:9050",
			"HTTP://10.0.0.5:9050/",
			"https://evil.test/",
			"evil.test",
		} {
			cfg := validConfig()
			cfg.Endpoint.URL = url
			cfg.Endpoint.Insecure = true
			if err := cfg.Validate(); err == nil {
				t.Errorf("%s must not be allowed with insecure transport", url)
			}
		}
	})

	t.Run("remote endpoint with TLS is fine", func(t *testing.T) {
		cfg := validConfig()
		cfg.Endpoint.URL = "bigquerystorage.example.com:443"
		if err := cfg.Validate(); err != nil {
			t.Errorf("a remote endpoint with TLS and auth intact should be allowed: %v", err)
		}
	})
}

func TestValidateRejectsEmptyNormalizedEndpointURL(t *testing.T) {
	for _, rawURL := range []string{
		"http://",
		"https://",
		"HTTP://",
		"http:///",
		"https:///",
		"/",
		"///",
		"   ",
		"\t\n",
		"http://   /",
	} {
		for _, insecure := range []bool{false, true} {
			cfg := validConfig()
			cfg.Endpoint.URL = rawURL
			cfg.Endpoint.Insecure = insecure
			cfg.Endpoint.WithoutAuthentication = insecure
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), "endpoint.url must specify a non-empty target") {
				t.Errorf("Validate() for endpoint.url=%q (insecure=%v) = %v, want non-empty target error", rawURL, insecure, err)
			}
		}
	}
}

// The metadata client authenticates every request, so endpoint.admin_url may
// use plain HTTP only for a loopback emulator. A remote http:// URL would send
// the bearer token in the clear, and a URL without a scheme or host cannot be
// resolved against at all.
func TestEndpointAdminURLRequiresTLSUnlessLoopback(t *testing.T) {
	for _, adminURL := range []string{
		"https://bigquery.googleapis.com",
		"https://private.example.test/bigquery/v2/",
		"http://localhost:9050",
		"http://127.0.0.1:9050/bigquery/v2/",
		"http://[::1]:9050",
	} {
		cfg := validConfig()
		cfg.Endpoint.AdminURL = adminURL
		if err := cfg.Validate(); err != nil {
			t.Errorf("admin_url %q should be allowed: %v", adminURL, err)
		}
	}

	for adminURL, want := range map[string]string{
		"http://private.example.test/bigquery/v2/": "must use https:// unless it is a loopback address",
		"http://10.0.0.5:9050":                     "must use https:// unless it is a loopback address",
		"http://localhost:80@attacker.com":         "must use https:// unless it is a loopback address",
		"http://attacker.com#localhost":            "must use https:// unless it is a loopback address",
		"private.example.test/bigquery/v2/":        "must be an absolute http(s):// URL",
		"ftp://private.example.test":               "must be an absolute http(s):// URL",
		"https://":                                 "must be an absolute http(s):// URL",
	} {
		cfg := validConfig()
		cfg.Endpoint.AdminURL = adminURL
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("admin_url %q: Validate() = %v, want an error containing %q", adminURL, err, want)
		}
		if err != nil && strings.Contains(err.Error(), adminURL) {
			t.Errorf("admin_url %q: Validate() leaked raw URL in error %q", adminURL, err.Error())
		}
	}
}

func TestValidateEndpointRedactsURLCredentials(t *testing.T) {
	t.Run("non-http admin_url strips URL and secrets", func(t *testing.T) {
		cfg := validConfig()
		raw := "ftp://alice:s3cr3t_admin_ftp@private.example.test/bigquery/v2/?token=tok_ftp"
		cfg.Endpoint.AdminURL = raw
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "endpoint.admin_url must be an absolute http(s):// URL") {
			t.Fatalf("Validate() = %v, want absolute http(s):// URL error", err)
		}
		for _, secret := range []string{raw, "alice", "s3cr3t_admin_ftp", "tok_ftp"} {
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("Validate() error leaked %q: %v", secret, err)
			}
		}
	})

	t.Run("non-loopback http admin_url strips URL and secrets", func(t *testing.T) {
		cfg := validConfig()
		raw := "http://bob:s3cr3t_admin_http@10.0.0.5:9050/bigquery/v2/?key=tok_http"
		cfg.Endpoint.AdminURL = raw
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "endpoint.admin_url must use https:// unless it is a loopback address") {
			t.Fatalf("Validate() = %v, want https:// loopback error", err)
		}
		for _, secret := range []string{raw, "bob", "s3cr3t_admin_http", "tok_http"} {
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("Validate() error leaked %q: %v", secret, err)
			}
		}
	})

	t.Run("empty normalized endpoint.url strips raw value", func(t *testing.T) {
		cfg := validConfig()
		raw := "https://   /"
		cfg.Endpoint.URL = raw
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "endpoint.url must specify a non-empty target") {
			t.Fatalf("Validate() = %v, want non-empty target error", err)
		}
		if strings.Contains(err.Error(), raw) || strings.Contains(err.Error(), "https://") {
			t.Fatalf("Validate() error echoed raw value: %v", err)
		}
	})

	t.Run("non-loopback insecure endpoint.url strips URL and secrets", func(t *testing.T) {
		cfg := validConfig()
		raw := "https://alice:s3cr3t_insec@private.example.test:443?sig=tok_insec"
		cfg.Endpoint.URL = raw
		cfg.Endpoint.Insecure = true
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "endpoint.insecure is only allowed for a loopback endpoint") {
			t.Fatalf("Validate() = %v, want loopback insecure error", err)
		}
		for _, secret := range []string{raw, "alice", "s3cr3t_insec", "tok_insec"} {
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("Validate() error leaked %q: %v", secret, err)
			}
		}
	})

	t.Run("non-loopback without_authentication endpoint.url strips URL and secrets", func(t *testing.T) {
		cfg := validConfig()
		raw := "https://alice:s3cr3t_noauth@private.example.test:443?sig=tok_noauth"
		cfg.Endpoint.URL = raw
		cfg.Endpoint.WithoutAuthentication = true
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "endpoint.without_authentication is only allowed for a loopback endpoint") {
			t.Fatalf("Validate() = %v, want loopback without_authentication error", err)
		}
		for _, secret := range []string{raw, "alice", "s3cr3t_noauth", "tok_noauth"} {
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("Validate() error leaked %q: %v", secret, err)
			}
		}
	})
}

// The headroom threshold must stay meaningfully below the API limit; if the
// two converge, the distinction between our threshold and the API's has
// quietly stopped being true.
func TestDefaultHeadroomBelowAPILimit(t *testing.T) {
	if defaultMaxRequestBytes >= apiRequestLimitBytes {
		t.Fatalf("default headroom %d is not below the API limit %d", defaultMaxRequestBytes, apiRequestLimitBytes)
	}
}

// A finite retry horizon is what makes the duplicate bound meaningful, and it
// has to outlast the ten-minute outage the reliability journey exercises.
func TestDefaultRetryHorizon(t *testing.T) {
	cfg := validConfig()
	if cfg.BackOffConfig.MaxElapsedTime == 0 {
		t.Fatal("default retry horizon must be finite")
	}
	if cfg.BackOffConfig.MaxElapsedTime <= 10*time.Minute {
		t.Fatalf("default horizon %v does not exceed the ten-minute outage case",
			cfg.BackOffConfig.MaxElapsedTime)
	}
}

func TestValidateOffloadAndQuarantineHardening(t *testing.T) {
	cfg := validConfig()
	if cfg.Offload.Enabled {
		t.Fatal("offload must be off by default")
	}
	if cfg.Limits.MaxAttributeKeyBytes != 1024 {
		t.Fatalf("default limits.max_attribute_key_bytes = %d, want 1024", cfg.Limits.MaxAttributeKeyBytes)
	}
	if cfg.Quarantine.MaxRawPayloadBytes != 8*1024*1024 || cfg.Quarantine.Timeout != 5*time.Second {
		t.Fatalf("default quarantine max_raw_payload_bytes=%d timeout=%v, want 8MiB and 5s",
			cfg.Quarantine.MaxRawPayloadBytes, cfg.Quarantine.Timeout)
	}

	validOffload := validConfig()
	validOffload.Offload.Enabled = true
	validOffload.Offload.Bucket = "my-otel-offload-bucket"
	validOffload.Quarantine.Enabled = true
	validOffload.Quarantine.MetadataOnly = true
	if err := validOffload.Validate(); err != nil {
		t.Fatalf("valid offload + quarantine metadata_only config failed Validate(): %v", err)
	}

	rejects := map[string]struct {
		mutate func(*Config)
		want   string
	}{
		"zero attribute key limit": {
			func(c *Config) { c.Limits.MaxAttributeKeyBytes = 0 },
			"max_attribute_key_bytes must be positive",
		},
		"zero quarantine max_raw_payload_bytes when enabled": {
			func(c *Config) {
				c.Quarantine.Enabled = true
				c.Quarantine.MaxRawPayloadBytes = 0
			},
			"quarantine.max_raw_payload_bytes must be positive",
		},
		"zero quarantine timeout when enabled": {
			func(c *Config) {
				c.Quarantine.Enabled = true
				c.Quarantine.Timeout = 0
			},
			"quarantine.timeout must be positive",
		},
		"offload enabled without bucket": {
			func(c *Config) { c.Offload.Enabled = true },
			"offload.bucket must not be empty",
		},
		"offload bucket with gs prefix": {
			func(c *Config) {
				c.Offload.Enabled = true
				c.Offload.Bucket = "gs://my-bucket"
			},
			"bare bucket name without gs://",
		},
		"offload max_object_bytes below min_bytes": {
			func(c *Config) {
				c.Offload.Enabled = true
				c.Offload.Bucket = "my-bucket"
				c.Offload.MinBytes = 4096
				c.Offload.MaxObjectBytes = 2048
			},
			"offload.max_object_bytes (2048) must be at least offload.min_bytes (4096)",
		},
		"offload zero timeout": {
			func(c *Config) {
				c.Offload.Enabled = true
				c.Offload.Bucket = "my-bucket"
				c.Offload.Timeout = 0
			},
			"offload.timeout must be positive",
		},
		"offload zero max_concurrency": {
			func(c *Config) {
				c.Offload.Enabled = true
				c.Offload.Bucket = "my-bucket"
				c.Offload.MaxConcurrency = 0
			},
			"offload.max_concurrency must be positive",
		},
		"blank location": {
			func(c *Config) { c.Location = "   " },
			"location \"   \" must not be blank or contain whitespace",
		},
		"location with whitespace": {
			func(c *Config) { c.Location = "US EAST1" },
			"location \"US EAST1\" must not be blank or contain whitespace",
		},
		"invalid top-level kms_key_name": {
			func(c *Config) { c.KMSKeyName = "projects/my-project/cryptoKeys/bad" },
			"kms_key_name \"projects/my-project/cryptoKeys/bad\" must match projects/{project}/locations/{location}/keyRings/{keyRing}/cryptoKeys/{cryptoKey}",
		},
		"invalid signal kms_key_name": {
			func(c *Config) { c.Traces.KMSKeyName = "bad-kms-key" },
			"traces.kms_key_name \"bad-kms-key\" must match projects/{project}/locations/{location}/keyRings/{keyRing}/cryptoKeys/{cryptoKey}",
		},
		"kms_key_name with cryptoKeyVersions rejected": {
			func(c *Config) {
				c.Traces.KMSKeyName = "projects/my-project/locations/us-central1/keyRings/otel-ring/cryptoKeys/traces-key/cryptoKeyVersions/1"
			},
			"traces.kms_key_name \"projects/my-project/locations/us-central1/keyRings/otel-ring/cryptoKeys/traces-key/cryptoKeyVersions/1\" must match projects/{project}/locations/{location}/keyRings/{keyRing}/cryptoKeys/{cryptoKey}",
		},
		"invalid label key": {
			func(c *Config) { c.Labels = map[string]string{"InvalidUpper": "ok"} },
			"labels key \"InvalidUpper\" must start with a lowercase letter and contain at most 63",
		},
		"reserved otel_schema_ label in top-level labels": {
			func(c *Config) { c.Labels = map[string]string{"otel_schema_major": "1"} },
			`labels key "otel_schema_major" uses reserved prefix "otel_schema_"`,
		},
		"reserved otel_schema_ label in traces.labels": {
			func(c *Config) { c.Traces.Labels = map[string]string{"otel_schema_minor": "0"} },
			`traces.labels key "otel_schema_minor" uses reserved prefix "otel_schema_"`,
		},
		"reserved otel_schema_ label in logs.labels": {
			func(c *Config) { c.Logs.Labels = map[string]string{"otel_schema_patch": "0"} },
			`logs.labels key "otel_schema_patch" uses reserved prefix "otel_schema_"`,
		},
		"reserved otel_schema_ label in metrics.labels": {
			func(c *Config) { c.Metrics.Labels = map[string]string{"otel_schema_variant": "default"} },
			`metrics.labels key "otel_schema_variant" uses reserved prefix "otel_schema_"`,
		},
		"reserved otel_schema_ label in quarantine.labels": {
			func(c *Config) { c.Quarantine.Labels = map[string]string{"otel_schema_custom": "x"} },
			`quarantine.labels key "otel_schema_custom" uses reserved prefix "otel_schema_"`,
		},
		"invalid label value": {
			func(c *Config) { c.Logs.Labels = map[string]string{"env": "Prod!"} },
			"logs.labels[\"env\"] value \"Prod!\" must contain at most 63",
		},
		"too many labels": {
			func(c *Config) {
				c.Metrics.Labels = make(map[string]string, 61)
				for i := range 61 {
					c.Metrics.Labels[fmt.Sprintf("k%d", i)] = "v"
				}
			},
			"metrics.labels has 61 entries; at most 60 customer labels are allowed so BigQuery's 64-label limit accommodates 4 reserved otel_schema_* schema labels",
		},
		"merged labels exceed 60 custom label headroom": {
			func(c *Config) {
				c.Labels = make(map[string]string, 35)
				for i := range 35 {
					c.Labels[fmt.Sprintf("g%d", i)] = "v"
				}
				c.Traces.Labels = make(map[string]string, 26)
				for i := range 26 {
					c.Traces.Labels[fmt.Sprintf("t%d", i)] = "v"
				}
			},
			"merged labels and traces.labels have 61 entries; at most 60 customer labels are allowed",
		},
		"max_staleness below 1s": {
			func(c *Config) { c.Traces.MaxStaleness = "500ms" },
			"traces.max_staleness (500ms) must be between 1s and 168h0m0s",
		},
		"max_staleness above 168h": {
			func(c *Config) { c.Quarantine.MaxStaleness = "169h" },
			"quarantine.max_staleness (169h0m0s) must be between 1s and 168h0m0s",
		},
		"max_staleness invalid duration": {
			func(c *Config) { c.Logs.MaxStaleness = "not-a-duration" },
			"logs.max_staleness \"not-a-duration\" is not a valid duration",
		},
	}

	for name, tc := range rejects {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			tc.mutate(c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestConfigValidateAcceptsDomainPrefixedProjectAndGovernanceOptions(t *testing.T) {
	c := validConfig()
	c.Project = "google.com:my-project-123"
	c.Location = "us-central1"
	c.KMSKeyName = "projects/my-project/locations/us-central1/keyRings/otel-ring/cryptoKeys/otel-key"
	c.Labels = map[string]string{
		"env":  "prod",
		"team": "observability_1",
	}
	c.Traces.KMSKeyName = "projects/my-project/locations/us-central1/keyRings/otel-ring/cryptoKeys/traces-key"
	c.Traces.Labels = map[string]string{"signal": "traces"}
	c.Traces.MaxStaleness = "15m"
	c.Logs.MaxStaleness = "1h"
	c.Metrics.MaxStaleness = "168h"
	c.Quarantine.MaxStaleness = "5m"
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() unexpected error: %v", err)
	}
}

func TestValidateRedaction(t *testing.T) {
	t.Run("default config carries the mask and is disabled", func(t *testing.T) {
		cfg := validConfig()
		if cfg.Redaction.Enabled {
			t.Fatal("redaction must be opt-in")
		}
		if cfg.Redaction.MaskReplacement != "[REDACTED]" {
			t.Fatalf("default mask_replacement = %q", cfg.Redaction.MaskReplacement)
		}
	})

	t.Run("enabled with defaults validates", func(t *testing.T) {
		cfg := validConfig()
		cfg.Redaction.Enabled = true
		if err := cfg.Validate(); err != nil {
			t.Fatalf("enabled redaction with default keys should validate, got: %v", err)
		}
		keys := cfg.Redaction.effectiveBlockedKeys()
		if len(keys) == 0 {
			t.Fatal("effective keys must include the defaults")
		}
	})

	t.Run("enabled with custom keys and patterns validates", func(t *testing.T) {
		cfg := validConfig()
		cfg.Redaction.Enabled = true
		cfg.Redaction.DisableDefaultKeys = true
		cfg.Redaction.BlockedKeys = []string{"x-internal-*", "Customer.SSN"}
		cfg.Redaction.BlockedValuePatterns = []string{`\d{3}-\d{2}-\d{4}`}
		cfg.Redaction.MaskReplacement = "***"
		cfg.Redaction.RedactLogBody = true
		if err := cfg.Validate(); err != nil {
			t.Fatalf("custom redaction should validate, got: %v", err)
		}
		if got := cfg.Redaction.effectiveBlockedKeys(); len(got) != 2 {
			t.Fatalf("effective keys = %v, want only the two custom keys", got)
		}
	})

	rejects := map[string]struct {
		mutate func(*Config)
		want   string
	}{
		"invalid regex even when disabled": {
			func(c *Config) { c.Redaction.BlockedValuePatterns = []string{"ok", "(unclosed"} },
			"redaction.blocked_value_patterns[1]",
		},
		"empty pattern": {
			func(c *Config) { c.Redaction.BlockedValuePatterns = []string{" "} },
			"redaction.blocked_value_patterns[0] is empty",
		},
		"empty key": {
			func(c *Config) { c.Redaction.BlockedKeys = []string{"authorization", ""} },
			"redaction.blocked_keys[1] is empty",
		},
		"enabled with nothing to match": {
			func(c *Config) {
				c.Redaction.Enabled = true
				c.Redaction.DisableDefaultKeys = true
			},
			"no blocked_keys and no blocked_value_patterns",
		},
		"insert_id attribute would be masked": {
			func(c *Config) {
				c.Redaction.Enabled = true
				c.Logs.InsertIDAttribute = "session_token"
			},
			`logs.insert_id_attribute "session_token" matches a blocked redaction key`,
		},
		"log_name attribute would be masked by a custom glob": {
			func(c *Config) {
				c.Redaction.Enabled = true
				c.Redaction.BlockedKeys = []string{"gcp.*"}
				c.Logs.LogNameAttribute = "gcp.log_name"
			},
			`logs.log_name_attribute "gcp.log_name" matches a blocked redaction key`,
		},
	}
	for name, tc := range rejects {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.want)
			}
		})
	}

	t.Run("identity attribute that is not blocked validates", func(t *testing.T) {
		cfg := validConfig()
		cfg.Redaction.Enabled = true
		cfg.Logs.InsertIDAttribute = "log.record.uid"
		cfg.Logs.LogNameAttribute = "gcp.log_name"
		if err := cfg.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("built-in fallback identity attributes blocked while explicit attribute unset still validate", func(t *testing.T) {
		for _, blockedKey := range append(transform.DefaultInsertIDAttributes(), transform.DefaultLogNameAttributes()...) {
			cfg := validConfig()
			cfg.Redaction.Enabled = true
			cfg.Redaction.BlockedKeys = []string{blockedKey}
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() with blocked_keys=[%q] failed: %v; fallback collisions must warn at startup, not fail validation", blockedKey, err)
			}
		}
	})

	t.Run("toRedact falls back to the default mask", func(t *testing.T) {
		cfg := validConfig()
		cfg.Redaction.Enabled = true
		cfg.Redaction.MaskReplacement = ""
		rc := cfg.Redaction.toRedact(nil)
		if rc.MaskReplacement != "[REDACTED]" {
			t.Fatalf("mask = %q", rc.MaskReplacement)
		}
	})
}

// TestRedactionConfigKeys pins the YAML keys operators write. A mistyped
// mapstructure tag would otherwise surface only when a collector refuses to
// start with the documented configuration.
func TestRedactionConfigKeys(t *testing.T) {
	top, ok := reflect.TypeOf(Config{}).FieldByName("Redaction")
	if !ok || top.Tag.Get("mapstructure") != "redaction" {
		t.Fatalf("Config.Redaction mapstructure tag = %q, want %q", top.Tag.Get("mapstructure"), "redaction")
	}
	want := map[string]string{
		"Enabled":              "enabled",
		"BlockedKeys":          "blocked_keys",
		"DisableDefaultKeys":   "disable_default_keys",
		"BlockedValuePatterns": "blocked_value_patterns",
		"MaskReplacement":      "mask_replacement",
		"RedactLogBody":        "redact_log_body",
	}
	rt := reflect.TypeOf(RedactionConfig{})
	if rt.NumField() != len(want) {
		t.Fatalf("RedactionConfig has %d fields, want %d; document and pin any new option here", rt.NumField(), len(want))
	}
	for field, key := range want {
		f, ok := rt.FieldByName(field)
		if !ok || f.Tag.Get("mapstructure") != key {
			t.Errorf("RedactionConfig.%s mapstructure tag = %q, want %q", field, f.Tag.Get("mapstructure"), key)
		}
	}
}

func TestValidateOffloadCacheSize(t *testing.T) {
	cfg := validConfig()
	if cfg.Offload.CacheSize != 4096 {
		t.Fatalf("default Offload.CacheSize = %d, want 4096", cfg.Offload.CacheSize)
	}
	cfg.Offload.CacheSize = 0
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Offload.CacheSize = 0 should validate (disables cross-batch cache), got %v", err)
	}
	cfg.Offload.CacheSize = -1
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "offload.cache_size must not be negative") {
		t.Fatalf("Offload.CacheSize = -1 error = %v, want offload.cache_size must not be negative", err)
	}
}

func TestValidateBackpressure(t *testing.T) {
	t.Run("defaults are disabled with expected tuning", func(t *testing.T) {
		cfg := validConfig()
		b := cfg.Write.Backpressure
		if b.Enabled {
			t.Fatal("write.backpressure.enabled must be false by default")
		}
		if b.MinRequestBytes != 1024*1024 {
			t.Fatalf("default min_request_bytes = %d, want 1048576", b.MinRequestBytes)
		}
		if b.MinInflightRequests != 1 {
			t.Fatalf("default min_inflight_requests = %d, want 1", b.MinInflightRequests)
		}
		if b.DecreaseFactor != 0.5 {
			t.Fatalf("default decrease_factor = %v, want 0.5", b.DecreaseFactor)
		}
		if b.RecoveryInterval != 10*time.Second {
			t.Fatalf("default recovery_interval = %v, want 10s", b.RecoveryInterval)
		}
		if b.LatencyThreshold != 2*time.Second {
			t.Fatalf("default latency_threshold = %v, want 2s", b.LatencyThreshold)
		}
	})

	t.Run("enabled with defaults validates", func(t *testing.T) {
		cfg := validConfig()
		cfg.Write.Backpressure.Enabled = true
		if err := cfg.Validate(); err != nil {
			t.Fatalf("enabled backpressure with defaults failed Validate(): %v", err)
		}
	})

	t.Run("enabled with zero latency threshold validates", func(t *testing.T) {
		cfg := validConfig()
		cfg.Write.Backpressure.Enabled = true
		cfg.Write.Backpressure.LatencyThreshold = 0
		if err := cfg.Validate(); err != nil {
			t.Fatalf("enabled backpressure with latency_threshold=0 failed Validate(): %v", err)
		}
	})

	rejects := map[string]struct {
		mutate func(*Config)
		want   string
	}{
		"negative min_request_bytes when disabled": {
			func(c *Config) { c.Write.Backpressure.MinRequestBytes = -1 },
			"write.backpressure.min_request_bytes must not be negative",
		},
		"negative min_inflight_requests when disabled": {
			func(c *Config) { c.Write.Backpressure.MinInflightRequests = -1 },
			"write.backpressure.min_inflight_requests must not be negative",
		},
		"negative recovery_interval when disabled": {
			func(c *Config) { c.Write.Backpressure.RecoveryInterval = -time.Second },
			"write.backpressure.recovery_interval must not be negative",
		},
		"negative latency_threshold when disabled": {
			func(c *Config) { c.Write.Backpressure.LatencyThreshold = -time.Second },
			"write.backpressure.latency_threshold must not be negative",
		},
		"zero min_request_bytes when enabled": {
			func(c *Config) {
				c.Write.Backpressure.Enabled = true
				c.Write.Backpressure.MinRequestBytes = 0
			},
			"write.backpressure.min_request_bytes must be positive",
		},
		"min_request_bytes exceeds max_request_bytes": {
			func(c *Config) {
				c.Write.Backpressure.Enabled = true
				c.Write.Backpressure.MinRequestBytes = c.Write.MaxRequestBytes + 1
			},
			"write.backpressure.min_request_bytes",
		},
		"zero min_inflight_requests when enabled": {
			func(c *Config) {
				c.Write.Backpressure.Enabled = true
				c.Write.Backpressure.MinInflightRequests = 0
			},
			"write.backpressure.min_inflight_requests must be at least 1",
		},
		"min_inflight_requests exceeds max_inflight_requests": {
			func(c *Config) {
				c.Write.Backpressure.Enabled = true
				c.Write.Backpressure.MinInflightRequests = c.Write.MaxInflightRequests + 1
			},
			"write.backpressure.min_inflight_requests",
		},
		"decrease_factor zero": {
			func(c *Config) {
				c.Write.Backpressure.Enabled = true
				c.Write.Backpressure.DecreaseFactor = 0
			},
			"write.backpressure.decrease_factor (0) must be strictly between 0 and 1",
		},
		"decrease_factor one": {
			func(c *Config) {
				c.Write.Backpressure.Enabled = true
				c.Write.Backpressure.DecreaseFactor = 1.0
			},
			"write.backpressure.decrease_factor (1) must be strictly between 0 and 1",
		},
		"decrease_factor NaN": {
			func(c *Config) {
				c.Write.Backpressure.Enabled = true
				c.Write.Backpressure.DecreaseFactor = math.NaN()
			},
			"write.backpressure.decrease_factor (NaN) must be strictly between 0 and 1",
		},
		"zero recovery_interval when enabled": {
			func(c *Config) {
				c.Write.Backpressure.Enabled = true
				c.Write.Backpressure.RecoveryInterval = 0
			},
			"write.backpressure.recovery_interval must be positive",
		},
	}
	for name, tc := range rejects {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestBackpressureConfigKeys(t *testing.T) {
	writeType := reflect.TypeOf(WriteConfig{})
	top, ok := writeType.FieldByName("Backpressure")
	if !ok || top.Tag.Get("mapstructure") != "backpressure" {
		t.Fatalf("WriteConfig.Backpressure mapstructure tag = %q, want %q", top.Tag.Get("mapstructure"), "backpressure")
	}
	want := map[string]string{
		"Enabled":             "enabled",
		"MinRequestBytes":     "min_request_bytes",
		"MinInflightRequests": "min_inflight_requests",
		"DecreaseFactor":      "decrease_factor",
		"RecoveryInterval":    "recovery_interval",
		"LatencyThreshold":    "latency_threshold",
	}
	bt := reflect.TypeOf(BackpressureConfig{})
	if bt.NumField() != len(want) {
		t.Fatalf("BackpressureConfig has %d fields, want %d; document and pin any new option here", bt.NumField(), len(want))
	}
	for field, key := range want {
		f, ok := bt.FieldByName(field)
		if !ok || f.Tag.Get("mapstructure") != key {
			t.Errorf("BackpressureConfig.%s mapstructure tag = %q, want %q", field, f.Tag.Get("mapstructure"), key)
		}
	}
}

func TestStreamPoolConfigValidation(t *testing.T) {
	if got := validConfig().Write.StreamPoolSize; got != 1 {
		t.Fatalf("default Write.StreamPoolSize = %d, want 1", got)
	}
	f, ok := reflect.TypeOf(WriteConfig{}).FieldByName("StreamPoolSize")
	if !ok || f.Tag.Get("mapstructure") != "stream_pool_size" {
		t.Fatalf("WriteConfig.StreamPoolSize mapstructure tag = %q, want %q", f.Tag.Get("mapstructure"), "stream_pool_size")
	}

	accepts := map[string]func(*Config){
		"min pool size 1":  func(c *Config) { c.Write.StreamPoolSize = 1 },
		"max pool size 16": func(c *Config) { c.Write.StreamPoolSize = 16 },
		"non-multiplexed with matching connection pool": func(c *Config) {
			c.Write.EnableMultiplexing = false
			c.Write.StreamPoolSize = 4
			c.Write.ConnectionPoolSize = 4
		},
		"non-multiplexed pool size 1 with zero connection pool": func(c *Config) {
			c.Write.EnableMultiplexing = false
			c.Write.StreamPoolSize = 1
			c.Write.ConnectionPoolSize = 0
		},
	}
	for name, mutate := range accepts {
		t.Run("accept/"+name, func(t *testing.T) {
			cfg := validConfig()
			mutate(cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}

	rejects := map[string]struct {
		mutate func(*Config)
		want   string
	}{
		"zero stream_pool_size": {
			func(c *Config) { c.Write.StreamPoolSize = 0 },
			"write.stream_pool_size (0) must be between 1 and 16",
		},
		"negative stream_pool_size": {
			func(c *Config) { c.Write.StreamPoolSize = -1 },
			"write.stream_pool_size (-1) must be between 1 and 16",
		},
		"above max stream_pool_size": {
			func(c *Config) { c.Write.StreamPoolSize = 17 },
			"write.stream_pool_size (17) must be between 1 and 16",
		},
		"non-multiplexed connection pool smaller than stream pool": {
			func(c *Config) {
				c.Write.EnableMultiplexing = false
				c.Write.StreamPoolSize = 4
				c.Write.ConnectionPoolSize = 2
			},
			"write.connection_pool_size (2) must be at least write.stream_pool_size (4) when write.enable_multiplexing is false",
		},
		"non-multiplexed stream pool with zero connection pool": {
			func(c *Config) {
				c.Write.EnableMultiplexing = false
				c.Write.StreamPoolSize = 4
				c.Write.ConnectionPoolSize = 0
			},
			"write.connection_pool_size (0) must be at least write.stream_pool_size (4) when write.enable_multiplexing is false",
		},
	}
	for name, tc := range rejects {
		t.Run("reject/"+name, func(t *testing.T) {
			cfg := validConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestValidatePartitionExpirationBounds(t *testing.T) {
	maxDays := int(math.MaxInt64 / int64(24*time.Hour))

	setters := map[string]func(*Config, int){
		"traces.partition_expiration_days":     func(c *Config, d int) { c.Traces.PartitionExpirationDays = d },
		"logs.partition_expiration_days":       func(c *Config, d int) { c.Logs.PartitionExpirationDays = d },
		"metrics.partition_expiration_days":    func(c *Config, d int) { c.Metrics.PartitionExpirationDays = d },
		"quarantine.partition_expiration_days": func(c *Config, d int) { c.Quarantine.PartitionExpirationDays = d },
	}

	for field, set := range setters {
		t.Run("accept/zero/"+field, func(t *testing.T) {
			cfg := validConfig()
			set(cfg, 0)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() with %s=0 failed: %v", field, err)
			}
		})
		t.Run("accept/max/"+field, func(t *testing.T) {
			cfg := validConfig()
			set(cfg, maxDays)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() with %s=%d failed: %v", field, maxDays, err)
			}
		})
		for _, bad := range []int{maxDays + 1, 213504} {
			t.Run(fmt.Sprintf("reject/%s/%d", field, bad), func(t *testing.T) {
				cfg := validConfig()
				set(cfg, bad)
				err := cfg.Validate()
				want := fmt.Sprintf("%s (%d) must not exceed %d", field, bad, maxDays)
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("Validate() = %v, want error containing %q", err, want)
				}
			})
		}
	}
}

func TestConfigValidateForContractLabelCap(t *testing.T) {
	makeLabels := func(prefix string, n int) map[string]string {
		out := make(map[string]string, n)
		for i := range n {
			out[fmt.Sprintf("%s%d", prefix, i)] = "v"
		}
		return out
	}

	t.Run("v1 candidate allows 60 customer labels and rejects 61", func(t *testing.T) {
		c60 := validConfig()
		c60.Traces.Labels = makeLabels("k", 60)
		if err := c60.Validate(); err != nil {
			t.Fatalf("60 labels under default Validate() failed: %v", err)
		}
		if err := c60.ValidateForContract(schema.ContractV1Candidate); err != nil {
			t.Fatalf("60 labels under ContractV1Candidate failed: %v", err)
		}

		c61 := validConfig()
		c61.Traces.Labels = makeLabels("k", 61)
		if err := c61.Validate(); err == nil ||
			!strings.Contains(err.Error(), "at most 60 customer labels") ||
			!strings.Contains(err.Error(), "64-label limit") {
			t.Fatalf("61 labels Validate() err = %v, want 60-customer-label error", err)
		}

		cMerged61 := validConfig()
		cMerged61.Labels = makeLabels("g", 30)
		cMerged61.Logs.Labels = makeLabels("l", 31)
		if err := cMerged61.ValidateForContract(schema.ContractV1Candidate); err == nil ||
			!strings.Contains(err.Error(), "merged labels and logs.labels") ||
			!strings.Contains(err.Error(), "at most 60 customer labels") {
			t.Fatalf("merged 61 labels err = %v, want merged 60-customer-label error", err)
		}
	})
}

func TestDefaultSynthesizeInsertIDIsTrue(t *testing.T) {
	cfg := CreateDefaultConfig().(*Config)
	if !cfg.Logs.SynthesizeInsertID {
		t.Fatal("CreateDefaultConfig().Logs.SynthesizeInsertID = false, want true")
	}
	if cfg.Traces.PartitionGranularity != schema.PartitionGranularityHour {
		t.Errorf("default traces.partition_granularity = %q, want HOUR", cfg.Traces.PartitionGranularity)
	}
	if cfg.Logs.PartitionGranularity != schema.PartitionGranularityDay {
		t.Errorf("default logs.partition_granularity = %q, want DAY", cfg.Logs.PartitionGranularity)
	}
	if cfg.Metrics.PartitionGranularity != schema.PartitionGranularityDay {
		t.Errorf("default metrics.partition_granularity = %q, want DAY", cfg.Metrics.PartitionGranularity)
	}
	if cfg.Traces.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp ||
		cfg.Logs.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp ||
		cfg.Metrics.SearchIndex.Analyzer != schema.SearchAnalyzerNoOp {
		t.Errorf("default search_index.analyzer = (%q, %q, %q), want NO_OP_ANALYZER",
			cfg.Traces.SearchIndex.Analyzer, cfg.Logs.SearchIndex.Analyzer, cfg.Metrics.SearchIndex.Analyzer)
	}
}

func TestValidatePartitionGranularityClusteringAndSearchIndex(t *testing.T) {
	validCases := []struct {
		name   string
		mutate func(*Config)
	}{
		{
			name: "logs HOUR partitioning and 4 dedup-window clustering columns",
			mutate: func(c *Config) {
				c.Logs.PartitionGranularity = "HOUR"
				c.Logs.Clustering = []string{"service_name", "log_name", "severity_number", "insert_id"}
				c.Logs.SearchIndex = SearchIndexConfig{
					Columns:  []string{"trace_id", "span_id", "body", "attributes"},
					Analyzer: "LOG_ANALYZER",
				}
			},
		},
		{
			name: "traces DAY partitioning and full 4-column dedup-window clustering",
			mutate: func(c *Config) {
				c.Traces.PartitionGranularity = "DAY"
				c.Traces.Clustering = []string{"service_name", "trace_id", "span_id", "name"}
				c.Traces.SearchIndex = SearchIndexConfig{
					Columns:  []string{"trace_id", "span_id", "attributes"},
					Analyzer: "PATTERN_ANALYZER",
				}
			},
		},
		{
			name: "metrics HOUR partitioning and point_fingerprint clustering",
			mutate: func(c *Config) {
				c.Metrics.PartitionGranularity = "HOUR"
				c.Metrics.Clustering = []string{"service_name", "metric_name", "metric_type", "point_fingerprint"}
				c.Metrics.SearchIndex = SearchIndexConfig{
					Columns:  []string{"ALL COLUMNS"},
					Analyzer: "NO_OP_ANALYZER",
				}
			},
		},
	}
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			tc.mutate(cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() failed: %v", err)
			}
		})
	}

	rejectCases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{
			name:   "invalid logs partition_granularity",
			mutate: func(c *Config) { c.Logs.PartitionGranularity = "MINUTE" },
			want:   "logs.partition_granularity",
		},
		{
			name:   "lowercase traces partition_granularity",
			mutate: func(c *Config) { c.Traces.PartitionGranularity = "hour" },
			want:   "traces.partition_granularity",
		},
		{
			name:   "logs clustering rejects event_name outside dedup window",
			mutate: func(c *Config) { c.Logs.Clustering = []string{"event_name"} },
			want:   `logs.clustering column "event_name" is outside the signal's dedup window`,
		},
		{
			name:   "logs clustering rejects JSON attributes column (NV-18)",
			mutate: func(c *Config) { c.Logs.Clustering = []string{"attributes"} },
			want:   `logs.clustering column "attributes" has type JSON`,
		},
		{
			name:   "logs clustering rejects JSON body column (NV-18)",
			mutate: func(c *Config) { c.Logs.Clustering = []string{"body"} },
			want:   `logs.clustering column "body" has type JSON`,
		},
		{
			name:   "traces clustering rejects kind outside dedup window",
			mutate: func(c *Config) { c.Traces.Clustering = []string{"kind"} },
			want:   `traces.clustering column "kind" is outside the signal's dedup window`,
		},
		{
			name:   "traces clustering rejects JSON attributes column",
			mutate: func(c *Config) { c.Traces.Clustering = []string{"attributes"} },
			want:   `traces.clustering column "attributes" has type JSON`,
		},
		{
			name: "logs clustering rejects more than 4 columns",
			mutate: func(c *Config) {
				c.Logs.Clustering = []string{"service_name", "log_name", "severity_number", "trace_id", "span_id"}
			},
			want: "logs.clustering supports at most 4 columns",
		},
		{
			name:   "logs clustering rejects duplicates",
			mutate: func(c *Config) { c.Logs.Clustering = []string{"service_name", "service_name"} },
			want:   `logs.duplicate clustering column "service_name"`,
		},
		{
			name:   "search_index rejects invalid analyzer",
			mutate: func(c *Config) { c.Logs.SearchIndex.Analyzer = "TEXT_ANALYZER" },
			want:   "logs.search_index.analyzer",
		},
		{
			name:   "search_index rejects DDL SQL injection",
			mutate: func(c *Config) { c.Logs.SearchIndex.Columns = []string{"trace_id); DROP TABLE otel_logs;--"} },
			want:   "not an indexable column",
		},
		{
			name:   "search_index rejects numeric column without data_types",
			mutate: func(c *Config) { c.Logs.SearchIndex.Columns = []string{"severity_number"} },
			want:   "not an indexable column",
		},
		{
			name:   "metrics search_index rejects numeric-only STRUCT exp_positive",
			mutate: func(c *Config) { c.Metrics.SearchIndex.Columns = []string{"exp_positive"} },
			want:   "not an indexable column",
		},
		{
			name:   "metrics search_index rejects numeric-only STRUCT exp_negative",
			mutate: func(c *Config) { c.Metrics.SearchIndex.Columns = []string{"exp_negative"} },
			want:   "not an indexable column",
		},
		{
			name:   "metrics search_index rejects numeric-only STRUCT summary_quantiles",
			mutate: func(c *Config) { c.Metrics.SearchIndex.Columns = []string{"summary_quantiles"} },
			want:   "not an indexable column",
		},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestValidateCaseInsensitiveTableNameDistinctness(t *testing.T) {
	// Every quarantine collision error carries the same fixed text, which
	// already names traces.table, logs.table, and metrics.table. Only the
	// suffix says which signal table actually collided, so the quarantine
	// cases assert the full message and that no other signal is blamed.
	const quarantineFixedText = "must differ from traces.table and logs.table (and metrics.table): "
	t.Run("collisions_rejected", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*Config)
			// want lists every collision error the config must produce,
			// verbatim. The error must report no other collision.
			want []string
			// notWant lists text the error must not contain.
			notWant []string
		}{
			{
				name: "traces_and_logs_exact",
				mutate: func(c *Config) {
					c.Logs.Table = c.Traces.Table
				},
				want: []string{`traces.table ("otel_spans") and logs.table ("otel_spans") must differ case-insensitively`},
			},
			{
				name: "traces_and_logs_mixed_case",
				mutate: func(c *Config) {
					c.Logs.Table = "OTEL_SPANS"
				},
				want: []string{`traces.table ("otel_spans") and logs.table ("OTEL_SPANS") must differ case-insensitively`},
			},
			{
				name: "traces_and_metrics_exact",
				mutate: func(c *Config) {
					c.Metrics.Table = c.Traces.Table
				},
				want: []string{`traces.table ("otel_spans") and metrics.table ("otel_spans") must differ case-insensitively`},
			},
			{
				name: "traces_and_metrics_mixed_case",
				mutate: func(c *Config) {
					c.Metrics.Table = "Otel_Spans"
				},
				want: []string{`traces.table ("otel_spans") and metrics.table ("Otel_Spans") must differ case-insensitively`},
			},
			{
				name: "logs_and_metrics_exact",
				mutate: func(c *Config) {
					c.Metrics.Table = c.Logs.Table
				},
				want: []string{`logs.table ("otel_logs") and metrics.table ("otel_logs") must differ case-insensitively`},
			},
			{
				name: "logs_and_metrics_mixed_case",
				mutate: func(c *Config) {
					c.Metrics.Table = "OTEL_LOGS"
				},
				want: []string{`logs.table ("otel_logs") and metrics.table ("OTEL_LOGS") must differ case-insensitively`},
			},
			{
				name: "quarantine_and_traces_exact",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = true
					c.Quarantine.Table = c.Traces.Table
				},
				want: []string{`quarantine.table "otel_spans" ` + quarantineFixedText +
					`collides case-insensitively with traces.table ("otel_spans")`},
				notWant: []string{"collides case-insensitively with logs.table", "collides case-insensitively with metrics.table"},
			},
			{
				name: "quarantine_and_traces_mixed_case",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = true
					c.Quarantine.Table = "OTEL_SPANS"
				},
				want: []string{`quarantine.table "OTEL_SPANS" ` + quarantineFixedText +
					`collides case-insensitively with traces.table ("otel_spans")`},
				notWant: []string{"collides case-insensitively with logs.table", "collides case-insensitively with metrics.table"},
			},
			{
				name: "quarantine_and_logs_exact",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = true
					c.Quarantine.Table = c.Logs.Table
				},
				want: []string{`quarantine.table "otel_logs" ` + quarantineFixedText +
					`collides case-insensitively with logs.table ("otel_logs")`},
				notWant: []string{"collides case-insensitively with traces.table", "collides case-insensitively with metrics.table"},
			},
			{
				name: "quarantine_and_logs_mixed_case",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = true
					c.Quarantine.Table = "Otel_Logs"
				},
				want: []string{`quarantine.table "Otel_Logs" ` + quarantineFixedText +
					`collides case-insensitively with logs.table ("otel_logs")`},
				notWant: []string{"collides case-insensitively with traces.table", "collides case-insensitively with metrics.table"},
			},
			{
				name: "quarantine_and_metrics_exact",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = true
					c.Quarantine.Table = c.Metrics.Table
				},
				want: []string{`quarantine.table "otel_metrics" ` + quarantineFixedText +
					`collides case-insensitively with metrics.table ("otel_metrics")`},
				notWant: []string{"collides case-insensitively with traces.table", "collides case-insensitively with logs.table"},
			},
			{
				name: "quarantine_and_metrics_mixed_case",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = true
					c.Quarantine.Table = "OTEL_METRICS"
				},
				want: []string{`quarantine.table "OTEL_METRICS" ` + quarantineFixedText +
					`collides case-insensitively with metrics.table ("otel_metrics")`},
				notWant: []string{"collides case-insensitively with traces.table", "collides case-insensitively with logs.table"},
			},
			{
				name: "quarantine_and_two_colliding_signals",
				mutate: func(c *Config) {
					c.Traces.Table = "shared_tbl"
					c.Logs.Table = "SHARED_TBL"
					c.Quarantine.Enabled = true
					c.Quarantine.Table = "Shared_Tbl"
				},
				want: []string{
					`traces.table ("shared_tbl") and logs.table ("SHARED_TBL") must differ case-insensitively`,
					`quarantine.table "Shared_Tbl" ` + quarantineFixedText +
						`collides case-insensitively with traces.table ("shared_tbl")`,
					`quarantine.table "Shared_Tbl" ` + quarantineFixedText +
						`collides case-insensitively with logs.table ("SHARED_TBL")`,
				},
				notWant: []string{"collides case-insensitively with metrics.table"},
			},
			{
				name: "all_three_signals_same_case_insensitive",
				mutate: func(c *Config) {
					c.Traces.Table = "shared_tbl"
					c.Logs.Table = "SHARED_TBL"
					c.Metrics.Table = "Shared_Tbl"
				},
				want: []string{
					`traces.table ("shared_tbl") and logs.table ("SHARED_TBL") must differ case-insensitively`,
					`traces.table ("shared_tbl") and metrics.table ("Shared_Tbl") must differ case-insensitively`,
					`logs.table ("SHARED_TBL") and metrics.table ("Shared_Tbl") must differ case-insensitively`,
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cfg := validConfig()
				tc.mutate(cfg)
				err := cfg.Validate()
				if err == nil {
					t.Fatalf("Validate() = nil, want errors %q", tc.want)
				}
				msg := err.Error()
				for _, w := range tc.want {
					if !strings.Contains(msg, w) {
						t.Errorf("Validate() error = %q, missing %q", msg, w)
					}
				}
				for _, nw := range tc.notWant {
					if strings.Contains(msg, nw) {
						t.Errorf("Validate() error = %q, must not contain %q", msg, nw)
					}
				}
				if got := strings.Count(msg, "must differ"); got != len(tc.want) {
					t.Errorf("Validate() error = %q reports %d collisions, want %d", msg, got, len(tc.want))
				}
			})
		}
	})

	t.Run("distinct_and_disabled_quarantine_allowed", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*Config)
		}{
			{
				name: "distinct_custom_mixed_case_with_quarantine_enabled",
				mutate: func(c *Config) {
					c.Traces.Table = "Spans_V1"
					c.Logs.Table = "Logs_V1"
					c.Metrics.Table = "Metrics_V1"
					c.Quarantine.Enabled = true
					c.Quarantine.Table = "Quarantine_V1"
				},
			},
			{
				name: "disabled_quarantine_matching_traces_exact",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = false
					c.Quarantine.Table = c.Traces.Table
				},
			},
			{
				name: "disabled_quarantine_matching_logs_mixed_case",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = false
					c.Quarantine.Table = "OTEL_LOGS"
				},
			},
			{
				name: "disabled_quarantine_matching_metrics_exact",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = false
					c.Quarantine.Table = c.Metrics.Table
				},
			},
			{
				name: "disabled_quarantine_matching_metrics_mixed_case",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = false
					c.Quarantine.Table = "Otel_Metrics"
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cfg := validConfig()
				tc.mutate(cfg)
				if err := cfg.Validate(); err != nil {
					t.Fatalf("Validate() unexpected error = %v", err)
				}
			})
		}
	})

	// Table names are validated as configured, without trimming: a name
	// with whitespace fails the character check, and only names that pass
	// it are compared for collisions. A whitespace-only name is therefore
	// reported the same way for the signal tables and for quarantine.table,
	// whether or not quarantine is enabled.
	t.Run("whitespace_and_malformed_names_report_only_the_character_error", func(t *testing.T) {
		cases := []struct {
			name    string
			mutate  func(*Config)
			want    []string
			notWant []string
		}{
			{
				name: "whitespace_only_traces_table",
				mutate: func(c *Config) {
					c.Traces.Table = "   "
				},
				want:    []string{`traces.table "   " must contain only letters, numbers and underscores`},
				notWant: []string{"traces.table must not be empty", "must differ"},
			},
			{
				name: "whitespace_only_traces_and_logs_tables",
				mutate: func(c *Config) {
					c.Traces.Table = "  "
					c.Logs.Table = "  "
				},
				want: []string{
					`traces.table "  " must contain only letters, numbers and underscores`,
					`logs.table "  " must contain only letters, numbers and underscores`,
				},
				notWant: []string{"must not be empty", "must differ"},
			},
			{
				name: "padded_logs_table_matching_traces",
				mutate: func(c *Config) {
					c.Logs.Table = " otel_spans"
				},
				want:    []string{`logs.table " otel_spans" must contain only letters, numbers and underscores`},
				notWant: []string{"must differ"},
			},
			{
				name: "malformed_tables_differing_only_in_case",
				mutate: func(c *Config) {
					c.Traces.Table = "otel-spans"
					c.Metrics.Table = "OTEL-SPANS"
				},
				want: []string{
					`traces.table "otel-spans" must contain only letters, numbers and underscores`,
					`metrics.table "OTEL-SPANS" must contain only letters, numbers and underscores`,
				},
				notWant: []string{"must differ"},
			},
			{
				name: "whitespace_only_quarantine_table_enabled",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = true
					c.Quarantine.Table = "   "
				},
				want:    []string{`quarantine.table "   " must contain only letters, numbers and underscores`},
				notWant: []string{"quarantine.table must not be empty when quarantine.enabled is set", "must differ"},
			},
			{
				name: "whitespace_only_quarantine_table_disabled",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = false
					c.Quarantine.Table = "   "
				},
				want:    []string{`quarantine.table "   " must contain only letters, numbers and underscores`},
				notWant: []string{"must not be empty", "must differ"},
			},
			{
				name: "padded_quarantine_table_matching_logs_enabled",
				mutate: func(c *Config) {
					c.Quarantine.Enabled = true
					c.Quarantine.Table = " otel_logs"
				},
				want:    []string{`quarantine.table " otel_logs" must contain only letters, numbers and underscores`},
				notWant: []string{"must differ"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cfg := validConfig()
				tc.mutate(cfg)
				err := cfg.Validate()
				if err == nil {
					t.Fatalf("Validate() = nil, want errors %q", tc.want)
				}
				msg := err.Error()
				for _, w := range tc.want {
					if !strings.Contains(msg, w) {
						t.Errorf("Validate() error = %q, missing %q", msg, w)
					}
				}
				for _, nw := range tc.notWant {
					if strings.Contains(msg, nw) {
						t.Errorf("Validate() error = %q, must not contain %q", msg, nw)
					}
				}
			})
		}
	})
}
