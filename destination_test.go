// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package bigqueryexporter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	stdhttp "net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	bq "cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	bigqueryapi "google.golang.org/api/bigquery/v2"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/schema"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/testfakes/bqfake"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/testsupport"
)

type fakeDestinationAdmin struct {
	datasetMetadata    *bq.DatasetMetadata
	datasetMetadataErr error
	tableMetadata      *bq.TableMetadata
	tableMetadataErr   error
	createDatasetErr   error
	createTableErr     error
	createViewErr      error
	updateTableErr     error
	runDDLErr          error
	closeErr           error
	blockDatasetRead   bool
	// tableMetadataByID answers reads of the listed IDs ahead of, and
	// without consuming, the shared tableResponses sequence.
	tableMetadataByID map[string]fakeTableMetadataResponse
	// tableSequenceByID answers successive reads of the listed IDs with the
	// next response in order, repeating the last one once it is the only one
	// left. It is consulted ahead of tableMetadataByID.
	tableSequenceByID map[string][]fakeTableMetadataResponse
	// createErrByID overrides the creation result for the listed IDs.
	createErrByID map[string]error
	// updateErrByID overrides the update result for the listed IDs.
	updateErrByID map[string]error
	// updateSequenceByID answers successive updates of the listed IDs with the
	// next result in order, repeating the last one once it is the only one
	// left. It is consulted ahead of updateErrByID.
	updateSequenceByID map[string][]error
	perCallDelay       time.Duration
	blockCreateByID    map[string]bool

	createdDataset    *bq.DatasetMetadata
	createdTables     map[string]*bq.TableMetadata
	createdTableOrder []string
	updatedTables     map[string]bq.TableMetadataToUpdate
	updatedETags      map[string]string
	updates           []fakeUpdateCall
	ranDDLs           []string
	tableResponses    []fakeTableMetadataResponse
	tableReads        int
	tableReadIDs      []string
}

type fakeTableMetadataResponse struct {
	metadata *bq.TableMetadata
	err      error
}

// fakeUpdateCall records one UpdateTable call.
type fakeUpdateCall struct {
	id   string
	etag string
	md   bq.TableMetadataToUpdate
}

func (f *fakeDestinationAdmin) waitCall(ctx context.Context, createID string) error {
	if createID != "" && f.blockCreateByID[createID] {
		<-ctx.Done()
		return ctx.Err()
	}
	if f.perCallDelay > 0 {
		timer := time.NewTimer(f.perCallDelay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	return nil
}

func (f *fakeDestinationAdmin) DatasetMetadata(ctx context.Context) (*bq.DatasetMetadata, error) {
	if f.blockDatasetRead {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err := f.waitCall(ctx, ""); err != nil {
		return nil, err
	}
	return f.datasetMetadata, f.datasetMetadataErr
}

func (f *fakeDestinationAdmin) CreateDataset(ctx context.Context, md *bq.DatasetMetadata) error {
	if err := f.waitCall(ctx, ""); err != nil {
		return err
	}
	f.createdDataset = md
	return f.createDatasetErr
}

func (f *fakeDestinationAdmin) TableMetadata(ctx context.Context, id string) (*bq.TableMetadata, error) {
	if err := f.waitCall(ctx, ""); err != nil {
		return nil, err
	}
	f.tableReadIDs = append(f.tableReadIDs, id)
	if sequence := f.tableSequenceByID[id]; len(sequence) > 0 {
		response := sequence[0]
		if len(sequence) > 1 {
			f.tableSequenceByID[id] = sequence[1:]
		}
		return response.metadata, response.err
	}
	if response, ok := f.tableMetadataByID[id]; ok {
		return response.metadata, response.err
	}
	if f.tableReads < len(f.tableResponses) {
		response := f.tableResponses[f.tableReads]
		f.tableReads++
		return response.metadata, response.err
	}
	f.tableReads++
	return f.tableMetadata, f.tableMetadataErr
}

func (f *fakeDestinationAdmin) CreateTable(ctx context.Context, id string, md *bq.TableMetadata) error {
	if err := f.waitCall(ctx, id); err != nil {
		return err
	}
	if f.createdTables == nil {
		f.createdTables = make(map[string]*bq.TableMetadata)
	}
	f.createdTables[id] = md
	f.createdTableOrder = append(f.createdTableOrder, id)
	if err, ok := f.createErrByID[id]; ok {
		return err
	}
	if strings.HasSuffix(id, "_dedup") {
		return f.createViewErr
	}
	return f.createTableErr
}

func (f *fakeDestinationAdmin) UpdateTable(ctx context.Context, id string, md bq.TableMetadataToUpdate, etag string) error {
	if err := f.waitCall(ctx, ""); err != nil {
		return err
	}
	if f.updatedTables == nil {
		f.updatedTables = make(map[string]bq.TableMetadataToUpdate)
	}
	if f.updatedETags == nil {
		f.updatedETags = make(map[string]string)
	}
	f.updatedTables[id] = md
	f.updatedETags[id] = etag
	f.updates = append(f.updates, fakeUpdateCall{id: id, etag: etag, md: md})
	if sequence := f.updateSequenceByID[id]; len(sequence) > 0 {
		err := sequence[0]
		if len(sequence) > 1 {
			f.updateSequenceByID[id] = sequence[1:]
		}
		return err
	}
	if err, ok := f.updateErrByID[id]; ok {
		return err
	}
	return f.updateTableErr
}

func (f *fakeDestinationAdmin) RunDDL(ctx context.Context, sql string) error {
	if err := f.waitCall(ctx, ""); err != nil {
		return err
	}
	f.ranDDLs = append(f.ranDDLs, sql)
	return f.runDDLErr
}

func (f *fakeDestinationAdmin) Close() error { return f.closeErr }

func newTestSignalExporter(cfg *Config, table string, tableSchema *storagepb.TableSchema) *signalExporter {
	return newSignalExporter(componentTelemetryForTest(), cfg, table, tableSchema)
}

func componentTelemetryForTest() component.TelemetrySettings {
	return component.TelemetrySettings{Logger: zap.NewNop()}
}

func notFound() error      { return &googleapi.Error{Code: 404, Message: "not found"} }
func alreadyExists() error { return &googleapi.Error{Code: 409, Message: "already exists"} }
func forbidden() error     { return &googleapi.Error{Code: 403, Message: "forbidden"} }

func TestPrepareDestinationMissingDatasetRequiresAutoCreate(t *testing.T) {
	cfg := validConfig()
	admin := &fakeDestinationAdmin{datasetMetadataErr: notFound()}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	if err == nil || !strings.Contains(err.Error(), "auto_create.dataset") {
		t.Fatalf("error = %v, want clear auto_create.dataset instruction", err)
	}
	if admin.createdDataset != nil {
		t.Fatal("dataset creation must stay disabled")
	}
}

func TestPrepareDestinationCreatesDatasetInConfiguredLocation(t *testing.T) {
	cfg := validConfig()
	cfg.Location = "EU"
	cfg.AutoCreate.Dataset = true
	admin := &fakeDestinationAdmin{
		datasetMetadataErr: notFound(),
		tableMetadata:      &bq.TableMetadata{Schema: testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())},
	}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	if admin.createdDataset == nil || admin.createdDataset.Location != "EU" {
		t.Fatalf("created dataset = %#v, want Location EU", admin.createdDataset)
	}
}

func TestPrepareDestinationTreatsAlreadyExistsAsIdempotent(t *testing.T) {
	cfg := validConfig()
	cfg.Location = "US"
	cfg.AutoCreate.Dataset = true
	cfg.AutoCreate.Tables = true
	admin := &fakeDestinationAdmin{
		datasetMetadataErr: notFound(),
		tableResponses: []fakeTableMetadataResponse{
			{err: notFound()},
			{metadata: &bq.TableMetadata{Schema: testsupport.MustBigQuerySchema(t, schema.LogsTableSchema())}},
		},
		createDatasetErr: alreadyExists(),
		createTableErr:   alreadyExists(),
		createViewErr:    alreadyExists(),
	}
	e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatalf("idempotent create returned %v", err)
	}
}

func TestPrepareDestinationValidatesConcurrentCreateWinner(t *testing.T) {
	cfg := validConfig()
	cfg.AutoCreate.Tables = true
	wrong := testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())
	wrong[0].Type = bq.StringFieldType
	admin := &fakeDestinationAdmin{
		datasetMetadata: &bq.DatasetMetadata{},
		tableResponses: []fakeTableMetadataResponse{
			{err: notFound()},
			{metadata: &bq.TableMetadata{Schema: wrong}},
		},
		createTableErr: alreadyExists(),
	}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	if err == nil || !strings.Contains(err.Error(), "schema") {
		t.Fatalf("error = %v, want concurrent winner schema mismatch", err)
	}
	if admin.tableReads != 2 {
		t.Fatalf("table metadata reads = %d, want initial probe and winner validation", admin.tableReads)
	}
}

func TestPrepareDestinationMissingTableRequiresAutoCreate(t *testing.T) {
	cfg := validConfig()
	admin := &fakeDestinationAdmin{
		datasetMetadata:  &bq.DatasetMetadata{},
		tableMetadataErr: notFound(),
	}
	e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	if err == nil || !strings.Contains(err.Error(), "auto_create.tables") {
		t.Fatalf("error = %v, want clear auto_create.tables instruction", err)
	}
}

func TestPrepareDestinationCreatesOnlyActiveSignalTableAndView(t *testing.T) {
	tests := []struct {
		name          string
		table         string
		tableSchema   *storagepb.TableSchema
		otherTable    string
		partitionType bq.TimePartitioningType
		partition     string
		cluster       []string
	}{
		{"traces", defaultSpansTable, schema.SpansTableSchema(), defaultLogsTable, bq.HourPartitioningType, "start_time", []string{"service_name", "trace_id", "name"}},
		{"logs", defaultLogsTable, schema.LogsTableSchema(), defaultSpansTable, bq.DayPartitioningType, "timestamp", []string{"service_name", "trace_id", "severity_number"}},
		{"metrics", defaultMetricsTable, schema.MetricsTableSchema(), defaultSpansTable, bq.DayPartitioningType, "timestamp", []string{"service_name", "metric_name", "metric_type"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.AutoCreate.Tables = true
			admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
			e := newTestSignalExporter(cfg, tc.table, tc.tableSchema)

			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatal(err)
			}
			tableMD := admin.createdTables[tc.table]
			if tableMD == nil {
				t.Fatalf("active table %q was not created", tc.table)
			}
			if _, exists := admin.createdTables[tc.otherTable]; exists {
				t.Fatalf("inactive table %q was created", tc.otherTable)
			}
			if tp := tableMD.TimePartitioning; tp == nil || tp.Field != tc.partition || tp.Type != tc.partitionType {
				t.Fatalf("partitioning = %#v, want type %q on field %q", tp, tc.partitionType, tc.partition)
			}
			if got := clusteringFields(tableMD); !equalStrings(got, tc.cluster) {
				t.Fatalf("clustering = %v, want %v", got, tc.cluster)
			}
			viewMD := admin.createdTables[tc.table+"_dedup"]
			if viewMD == nil || !strings.Contains(viewMD.ViewQuery, "`my-project.otel."+tc.table+"`") {
				t.Fatalf("dedup view = %#v, want canonical query for active table", viewMD)
			}
		})
	}
}

// An existing table is never replaced, and an existing object under a view's
// name that is not a view (the fake answers every read with the table's
// schema-only metadata) is never updated. Stale views are reconciled instead;
// see TestPrepareDestinationReconcilesExistingViews.
func TestPrepareDestinationDoesNotReplaceExistingTableOrNonViewObject(t *testing.T) {
	cfg := validConfig()
	cfg.AutoCreate.Tables = true
	admin := &fakeDestinationAdmin{
		datasetMetadata: &bq.DatasetMetadata{},
		tableMetadata:   &bq.TableMetadata{Schema: testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())},
		createViewErr:   alreadyExists(),
	}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	if _, ok := admin.createdTables[cfg.Traces.Table]; ok {
		t.Fatal("existing table must not be replaced")
	}
	if len(admin.updatedTables) > 0 {
		t.Fatalf("an existing object that is not a view must not be updated, updated = %#v", admin.updatedTables)
	}
}

func TestPrepareDestinationRejectsTypeModeAndNestedSchemaDrift(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(bq.Schema)
	}{
		{"type", func(s bq.Schema) { s[0].Type = bq.StringFieldType }},
		{"mode", mutateField("parent_span_id", func(f *bq.FieldSchema) { f.Required = true })},
		{"nested", mutateField("events", func(f *bq.FieldSchema) { f.Schema[0].Type = bq.IntegerFieldType })},
		{"nested struct", mutateField("status", func(f *bq.FieldSchema) { f.Schema[1].Type = bq.IntegerFieldType })},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			actual := testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())
			tc.mutate(actual)
			admin := &fakeDestinationAdmin{
				datasetMetadata: &bq.DatasetMetadata{},
				tableMetadata:   &bq.TableMetadata{Schema: actual},
			}
			e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

			err := e.prepareDestination(context.Background(), admin)
			if err == nil || !strings.Contains(err.Error(), "schema") {
				t.Fatalf("error = %v, want schema mismatch", err)
			}
		})
	}
}

func TestPrepareDestinationPermissionAmbiguityDefersWhenCreationIsDisabled(t *testing.T) {
	cfg := validConfig()
	admin := &fakeDestinationAdmin{datasetMetadataErr: forbidden(), tableMetadataErr: forbidden()}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatalf("ambiguous metadata permission must defer to real append: %v", err)
	}
	if admin.createdDataset != nil || len(admin.createdTables) != 0 {
		t.Fatal("permission ambiguity must not trigger creation when creation is disabled")
	}
}

func TestPrepareDestinationUnreadableTableAttemptsEnabledCreation(t *testing.T) {
	cfg := validConfig()
	cfg.AutoCreate.Tables = true
	createErr := status.Error(codes.PermissionDenied, "cannot create")
	admin := &fakeDestinationAdmin{
		datasetMetadata:  &bq.DatasetMetadata{},
		tableMetadataErr: forbidden(),
		createTableErr:   createErr,
	}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	if !errors.Is(err, createErr) {
		t.Fatalf("error = %v, want table creation failure %v", err, createErr)
	}
	if admin.createdTables[cfg.Traces.Table] == nil {
		t.Fatal("enabled idempotent table creation was not attempted after an unreadable metadata probe")
	}
}

func TestPrepareDestinationReturnsNonConflictCreationFailure(t *testing.T) {
	cfg := validConfig()
	cfg.AutoCreate.Tables = true
	createErr := status.Error(codes.Unavailable, "control plane unavailable")
	admin := &fakeDestinationAdmin{
		datasetMetadata:  &bq.DatasetMetadata{},
		tableMetadataErr: notFound(),
		createTableErr:   createErr,
	}
	e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	if !errors.Is(err, createErr) {
		t.Fatalf("error = %v, want non-conflict creation error %v", err, createErr)
	}
}

func TestPrepareDestinationRecognizesGRPCProvisioningCodes(t *testing.T) {
	cfg := validConfig()
	cfg.AutoCreate.Tables = true
	admin := &fakeDestinationAdmin{
		datasetMetadata: &bq.DatasetMetadata{},
		tableResponses: []fakeTableMetadataResponse{
			{err: status.Error(codes.NotFound, "missing")},
			{metadata: &bq.TableMetadata{Schema: testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())}},
		},
		createTableErr: status.Error(codes.AlreadyExists, "concurrent winner"),
		createViewErr:  status.Error(codes.AlreadyExists, "existing view"),
	}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatalf("gRPC NotFound/AlreadyExists provisioning should be idempotent: %v", err)
	}
	// Three reads: the initial gRPC NotFound, the concurrent-winner
	// validation, and the read of the existing dedup view that startup
	// performs so a stale definition can be reconciled.
	if admin.tableReads != 3 {
		t.Fatalf("table reads = %d, want initial gRPC NotFound, concurrent-winner validation, and the existing dedup view read", admin.tableReads)
	}
}

func companionViewConfig() *Config {
	cfg := validConfig()
	cfg.AutoCreate.Tables = true
	cfg.AutoCreate.CompanionViews = true
	return cfg
}

// Without auto_create.companion_views, startup creates only the table and its
// dedup view, and never probes the other signal's dedup view.
func TestPrepareDestinationCompanionViewsAreOptIn(t *testing.T) {
	for _, tc := range []struct {
		name        string
		table       string
		tableSchema *storagepb.TableSchema
	}{
		{"traces", defaultSpansTable, schema.SpansTableSchema()},
		{"logs", defaultLogsTable, schema.LogsTableSchema()},
		{"metrics", defaultMetricsTable, schema.MetricsTableSchema()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.AutoCreate.Tables = true
			admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
			e := newTestSignalExporter(cfg, tc.table, tc.tableSchema)

			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatal(err)
			}
			if got := slices.Sorted(maps.Keys(admin.createdTables)); !equalStrings(got, []string{tc.table, tc.table + "_dedup"}) {
				t.Errorf("created %v, want only the table and its dedup view", got)
			}
			if !equalStrings(admin.tableReadIDs, []string{tc.table}) {
				t.Errorf("table reads = %v, want only the destination table probe", admin.tableReadIDs)
			}
		})
	}
}

func TestPrepareDestinationCreatesSpanCompanionViews(t *testing.T) {
	cfg := companionViewConfig()
	admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{
		"otel_spans_as_allspans":    fmt.Sprintf(schema.SpansAsAllSpansViewQuery, "my-project", "otel", cfg.Traces.Table),
		"v_gen_ai_spans":            fmt.Sprintf(schema.GenAISpansViewQuery, "my-project", "otel", cfg.Traces.Table),
		"v_gen_ai_model_costs":      fmt.Sprintf(schema.GenAIModelCostsViewQuery, "my-project", "otel"),
		"v_gen_ai_sessions":         fmt.Sprintf(schema.GenAISessionsViewQuery, "my-project", "otel"),
		"v_gen_ai_tool_usage":       fmt.Sprintf(schema.GenAIToolUsageViewQuery, "my-project", "otel"),
		"v_gen_ai_agent_trajectory": fmt.Sprintf(schema.GenAIAgentTrajectoryViewQuery, "my-project", "otel"),
		"v_mcp_spans":               fmt.Sprintf(schema.MCPSpansViewQuery, "my-project", "otel", cfg.Traces.Table),
		"v_mcp_tool_usage":          fmt.Sprintf(schema.MCPToolUsageViewQuery, "my-project", "otel"),
	} {
		if md := admin.createdTables[id]; md == nil || md.ViewQuery != want {
			t.Errorf("companion view %s = %#v, want expected view query", id, md)
		}
	}
	if got := len(admin.createdTables); got != 10 {
		t.Errorf("created %d tables and views, want the table, its dedup view and eight span companion views", got)
	}
	spansIdx := slices.Index(admin.createdTableOrder, "v_gen_ai_spans")
	for _, rollup := range []string{"v_gen_ai_model_costs", "v_gen_ai_sessions", "v_gen_ai_tool_usage", "v_gen_ai_agent_trajectory"} {
		if idx := slices.Index(admin.createdTableOrder, rollup); spansIdx < 0 || idx < spansIdx {
			t.Errorf("createdTableOrder = %v, want v_gen_ai_spans before %s", admin.createdTableOrder, rollup)
		}
	}
	mcpSpansIdx := slices.Index(admin.createdTableOrder, "v_mcp_spans")
	if idx := slices.Index(admin.createdTableOrder, "v_mcp_tool_usage"); mcpSpansIdx < 0 || idx < mcpSpansIdx {
		t.Errorf("createdTableOrder = %v, want v_mcp_spans before v_mcp_tool_usage", admin.createdTableOrder)
	}
	if !equalStrings(admin.tableReadIDs, []string{cfg.Traces.Table, cfg.Logs.Table + "_dedup", cfg.Metrics.Table + "_dedup"}) {
		t.Errorf("table reads = %v, want the destination table probe, the log dedup view probe, and the metric dedup view probe", admin.tableReadIDs)
	}
}

func TestPrepareDestinationCreatesLogsCompanionViewOverSpanDedupView(t *testing.T) {
	cfg := companionViewConfig()
	admin := &fakeDestinationAdmin{
		datasetMetadata:  &bq.DatasetMetadata{},
		tableMetadataErr: notFound(),
		tableMetadataByID: map[string]fakeTableMetadataResponse{
			cfg.Traces.Table + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
		},
	}
	e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	wantAllLogs := fmt.Sprintf(schema.LogsAsAllLogsViewQuery, "my-project", "otel", cfg.Logs.Table)
	if md := admin.createdTables[schema.LogsAsAllLogsViewName]; md == nil || md.ViewQuery != wantAllLogs {
		t.Fatalf("otel_logs_as_alllogs = %#v, want raw log table view", md)
	}
	want := fmt.Sprintf(schema.GenAILogsViewQuery, "my-project", "otel", cfg.Logs.Table, cfg.Traces.Table)
	if md := admin.createdTables["v_gen_ai_logs"]; md == nil || md.ViewQuery != want {
		t.Fatalf("v_gen_ai_logs = %#v, want the join of the log and span dedup views", md)
	}
	if got := len(admin.createdTables); got != 4 {
		t.Errorf("created %d tables and views, want the table, its dedup view, otel_logs_as_alllogs, and v_gen_ai_logs", got)
	}
	if !slices.Contains(admin.tableReadIDs, cfg.Traces.Table+"_dedup") {
		t.Errorf("table reads = %v, want a probe of the span dedup view", admin.tableReadIDs)
	}
}

func TestPrepareDestinationCreatesLogsCompanionViewWhenTracesStartsSecond(t *testing.T) {
	cfg := companionViewConfig()
	admin := &fakeDestinationAdmin{
		datasetMetadata:  &bq.DatasetMetadata{},
		tableMetadataErr: notFound(),
		tableMetadataByID: map[string]fakeTableMetadataResponse{
			cfg.Logs.Table + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
		},
	}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf(schema.GenAILogsViewQuery, "my-project", "otel", cfg.Logs.Table, cfg.Traces.Table)
	if md := admin.createdTables["v_gen_ai_logs"]; md == nil || md.ViewQuery != want {
		t.Fatalf("v_gen_ai_logs = %#v, want traces startup to create v_gen_ai_logs when log dedup view already exists", md)
	}
	if got := len(admin.createdTables); got != 11 {
		t.Errorf("created %d tables and views, want the table, its dedup view, eight span companion views, and v_gen_ai_logs", got)
	}
	if !slices.Contains(admin.tableReadIDs, cfg.Logs.Table+"_dedup") {
		t.Errorf("table reads = %v, want a probe of the log dedup view", admin.tableReadIDs)
	}
}

// v_gen_ai_logs joins the span and log dedup views. Whichever exporter starts
// first and cannot see the peer dedup view skips v_gen_ai_logs and still
// starts, unless the probe ran out of time, which fails startup like every
// other metadata read.
func TestPrepareDestinationLogsCompanionViewNeedsSpanDedupView(t *testing.T) {
	for _, tc := range []struct {
		name     string
		probeErr error
		wantErr  error
	}{
		{name: "absent", probeErr: notFound()},
		{name: "unreadable", probeErr: forbidden()},
		{name: "deadline", probeErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
	} {
		t.Run("logs_"+tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			admin := &fakeDestinationAdmin{
				datasetMetadata:  &bq.DatasetMetadata{},
				tableMetadataErr: notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{
					cfg.Traces.Table + "_dedup": {err: tc.probeErr},
				},
			}
			e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if _, ok := admin.createdTables["v_gen_ai_logs"]; ok {
				t.Error("v_gen_ai_logs must not be created without a readable span dedup view")
			}
			if admin.createdTables[cfg.Logs.Table+"_dedup"] == nil {
				t.Error("the log dedup view must still be created")
			}
			if tc.wantErr == nil && admin.createdTables[schema.LogsAsAllLogsViewName] == nil {
				t.Error("otel_logs_as_alllogs must still be created without a span dedup view")
			}
		})
		t.Run("traces_"+tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			admin := &fakeDestinationAdmin{
				datasetMetadata:  &bq.DatasetMetadata{},
				tableMetadataErr: notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{
					cfg.Logs.Table + "_dedup": {err: tc.probeErr},
				},
			}
			e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if _, ok := admin.createdTables["v_gen_ai_logs"]; ok {
				t.Error("v_gen_ai_logs must not be created without a readable log dedup view")
			}
			if admin.createdTables["v_gen_ai_spans"] == nil {
				t.Error("span companion views must still be created")
			}
		})
	}
}

// An existing companion object that is not a view (the fake answers every read
// with schema-only metadata) is preserved as-is and never updated; existing
// views are reconciled in TestPrepareDestinationReconcilesExistingViews. Any
// other creation failure fails startup with the view named.
func TestPrepareDestinationCompanionViewCreationResults(t *testing.T) {
	createErr := status.Error(codes.PermissionDenied, "cannot create view")
	for _, tc := range []struct {
		name       string
		createErrs map[string]error
		wantErr    error
		wantView   string
	}{
		{
			name: "already exists preserved",
			createErrs: map[string]error{
				"otel_spans_as_allspans":    alreadyExists(),
				"v_gen_ai_spans":            status.Error(codes.AlreadyExists, "existing view"),
				"v_gen_ai_model_costs":      alreadyExists(),
				"v_gen_ai_sessions":         alreadyExists(),
				"v_gen_ai_tool_usage":       alreadyExists(),
				"v_gen_ai_agent_trajectory": alreadyExists(),
				"v_mcp_spans":               alreadyExists(),
				"v_mcp_tool_usage":          alreadyExists(),
				"v_gen_ai_logs":             alreadyExists(),
			},
		},
		{
			name: "preserved companion view allows rollup view failure",
			createErrs: map[string]error{
				"v_gen_ai_spans":       alreadyExists(),
				"v_gen_ai_model_costs": status.Error(codes.InvalidArgument, "column not found in underlying view"),
			},
		},
		{
			name:       "span view fails",
			createErrs: map[string]error{"v_gen_ai_spans": createErr},
			wantErr:    createErr,
			wantView:   "my-project.otel.v_gen_ai_spans",
		},
		{
			name:       "logs view fails on traces startup",
			createErrs: map[string]error{"v_gen_ai_logs": createErr},
			wantErr:    createErr,
			wantView:   "my-project.otel.v_gen_ai_logs",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			admin := &fakeDestinationAdmin{
				datasetMetadata: &bq.DatasetMetadata{},
				tableMetadata:   &bq.TableMetadata{Schema: testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())},
				createViewErr:   alreadyExists(),
				createErrByID:   tc.createErrs,
			}
			e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil && !strings.Contains(err.Error(), tc.wantView) {
				t.Errorf("error %q must name the companion view %q", err, tc.wantView)
			}
			if tc.wantErr == nil {
				if len(admin.updatedTables) > 0 {
					t.Errorf("an existing object that is not a view must not be updated, updated = %#v", admin.updatedTables)
				}
			}
		})
	}
}

// A metrics exporter with auto_create.companion_views creates v_gen_ai_metrics
// over the metric dedup view, after the table and that view. It reads no other
// signal's view, so it needs no peer probe.
func TestPrepareDestinationCreatesMetricsCompanionView(t *testing.T) {
	cfg := companionViewConfig()
	cfg.Labels = map[string]string{"env": "prod"}
	cfg.Metrics.Labels = map[string]string{"signal": "metrics"}
	admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
	e := newTestSignalExporter(cfg, cfg.Metrics.Table, schema.MetricsTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	wantOrder := []string{cfg.Metrics.Table, cfg.Metrics.Table + "_dedup", schema.GenAIMetricsViewName}
	if !equalStrings(admin.createdTableOrder, wantOrder) {
		t.Errorf("created %v, want %v", admin.createdTableOrder, wantOrder)
	}
	want := fmt.Sprintf(schema.GenAIMetricsViewQuery, "my-project", "otel", cfg.Metrics.Table)
	md := admin.createdTables[schema.GenAIMetricsViewName]
	if md == nil || md.ViewQuery != want || md.UseLegacySQL {
		t.Fatalf("v_gen_ai_metrics = %#v, want the standard-SQL view over the metric dedup view", md)
	}
	if !strings.Contains(md.ViewQuery, "`my-project.otel."+cfg.Metrics.Table+"_dedup`") {
		t.Errorf("v_gen_ai_metrics must read the metric dedup view, got %q", md.ViewQuery)
	}
	if wantLabels := map[string]string{"env": "prod", "signal": "metrics"}; !maps.Equal(md.Labels, wantLabels) {
		t.Errorf("v_gen_ai_metrics labels = %v, want %v", md.Labels, wantLabels)
	}
	if !equalStrings(admin.tableReadIDs, []string{cfg.Metrics.Table, cfg.Traces.Table + "_dedup"}) {
		t.Errorf("table reads = %v, want the destination table probe and the span dedup view probe", admin.tableReadIDs)
	}
}

func TestPrepareDestinationCreatesMetricExemplarsCompanionViewOverSpanDedupView(t *testing.T) {
	cfg := companionViewConfig()
	cfg.Labels = map[string]string{"env": "prod"}
	cfg.Metrics.Labels = map[string]string{"signal": "metrics"}
	admin := &fakeDestinationAdmin{
		datasetMetadata:  &bq.DatasetMetadata{},
		tableMetadataErr: notFound(),
		tableMetadataByID: map[string]fakeTableMetadataResponse{
			cfg.Traces.Table + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
		},
	}
	e := newTestSignalExporter(cfg, cfg.Metrics.Table, schema.MetricsTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	wantOrder := []string{
		cfg.Metrics.Table,
		cfg.Metrics.Table + "_dedup",
		schema.GenAIMetricsViewName,
		schema.GenAIMetricExemplarsViewName,
	}
	if !equalStrings(admin.createdTableOrder, wantOrder) {
		t.Errorf("created %v, want %v", admin.createdTableOrder, wantOrder)
	}
	want := fmt.Sprintf(schema.GenAIMetricExemplarsViewQuery, "my-project", "otel", cfg.Traces.Table)
	md := admin.createdTables[schema.GenAIMetricExemplarsViewName]
	if md == nil || md.ViewQuery != want || md.UseLegacySQL {
		t.Fatalf("v_gen_ai_metric_exemplars = %#v, want the join of v_gen_ai_metrics and the span dedup view", md)
	}
	if wantLabels := map[string]string{"env": "prod", "signal": "metrics"}; !maps.Equal(md.Labels, wantLabels) {
		t.Errorf("v_gen_ai_metric_exemplars labels = %v, want %v", md.Labels, wantLabels)
	}
}

func TestPrepareDestinationCreatesMetricExemplarsCompanionViewWhenTracesStartsSecond(t *testing.T) {
	cfg := companionViewConfig()
	cfg.Labels = map[string]string{"env": "prod"}
	cfg.Metrics.Labels = map[string]string{"signal": "metrics"}
	admin := &fakeDestinationAdmin{
		datasetMetadata:  &bq.DatasetMetadata{},
		tableMetadataErr: notFound(),
		tableMetadataByID: map[string]fakeTableMetadataResponse{
			cfg.Metrics.Table + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
		},
	}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	wantMetrics := fmt.Sprintf(schema.GenAIMetricsViewQuery, "my-project", "otel", cfg.Metrics.Table)
	if md := admin.createdTables[schema.GenAIMetricsViewName]; md == nil || md.ViewQuery != wantMetrics {
		t.Fatalf("v_gen_ai_metrics = %#v, want traces startup to ensure v_gen_ai_metrics before v_gen_ai_metric_exemplars", md)
	}
	wantExemplars := fmt.Sprintf(schema.GenAIMetricExemplarsViewQuery, "my-project", "otel", cfg.Traces.Table)
	md := admin.createdTables[schema.GenAIMetricExemplarsViewName]
	if md == nil || md.ViewQuery != wantExemplars {
		t.Fatalf("v_gen_ai_metric_exemplars = %#v, want traces startup to create v_gen_ai_metric_exemplars when metric dedup view already exists", md)
	}
	metricsIdx := slices.Index(admin.createdTableOrder, schema.GenAIMetricsViewName)
	exemplarsIdx := slices.Index(admin.createdTableOrder, schema.GenAIMetricExemplarsViewName)
	if metricsIdx < 0 || exemplarsIdx < 0 || exemplarsIdx < metricsIdx {
		t.Errorf("createdTableOrder = %v, want %s before %s",
			admin.createdTableOrder, schema.GenAIMetricsViewName, schema.GenAIMetricExemplarsViewName)
	}
	if wantLabels := map[string]string{"env": "prod", "signal": "metrics"}; !maps.Equal(md.Labels, wantLabels) {
		t.Errorf("v_gen_ai_metric_exemplars labels = %v, want %v", md.Labels, wantLabels)
	}
	if _, ok := admin.createdTables[schema.GenAILogsViewName]; ok {
		t.Error("v_gen_ai_logs must not be created when the log dedup view does not exist")
	}
}

func TestPrepareDestinationMetricExemplarsCompanionViewNeedsPeerDedupView(t *testing.T) {
	for _, tc := range []struct {
		name     string
		probeErr error
		wantErr  error
	}{
		{name: "absent", probeErr: notFound()},
		{name: "unreadable", probeErr: forbidden()},
		{name: "deadline", probeErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
	} {
		t.Run("metrics_"+tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			admin := &fakeDestinationAdmin{
				datasetMetadata:  &bq.DatasetMetadata{},
				tableMetadataErr: notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{
					cfg.Traces.Table + "_dedup": {err: tc.probeErr},
				},
			}
			e := newTestSignalExporter(cfg, cfg.Metrics.Table, schema.MetricsTableSchema())

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if _, ok := admin.createdTables[schema.GenAIMetricExemplarsViewName]; ok {
				t.Error("v_gen_ai_metric_exemplars must not be created without a readable span dedup view")
			}
			if admin.createdTables[schema.GenAIMetricsViewName] == nil {
				t.Error("v_gen_ai_metrics must still be created")
			}
		})
		t.Run("traces_"+tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			admin := &fakeDestinationAdmin{
				datasetMetadata:  &bq.DatasetMetadata{},
				tableMetadataErr: notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{
					cfg.Metrics.Table + "_dedup": {err: tc.probeErr},
				},
			}
			e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if _, ok := admin.createdTables[schema.GenAIMetricExemplarsViewName]; ok {
				t.Error("v_gen_ai_metric_exemplars must not be created without a readable metric dedup view")
			}
			if admin.createdTables[schema.GenAISpansViewName] == nil {
				t.Error("span companion views must still be created")
			}
		})
	}
}

// reconcileTarget is a view that startup may find already present: a signal's
// deduplication view or one of its companion views.
type reconcileTarget struct {
	name        string
	table       string
	tableSchema *storagepb.TableSchema
	viewID      string
	// query is the definition this release wants for viewID.
	query string
	// peers answers the reads an exporter must pass before it reaches viewID,
	// such as the span dedup view that v_gen_ai_logs joins.
	peers map[string]fakeTableMetadataResponse
}

func reconcileTargets() []reconcileTarget {
	const project, dataset = "my-project", "otel"
	return []reconcileTarget{
		{
			name: "span dedup view", table: defaultSpansTable, tableSchema: schema.SpansTableSchema(),
			viewID: defaultSpansTable + "_dedup",
			query:  fmt.Sprintf(schema.SpansDedupViewQuery, project, dataset, defaultSpansTable),
		},
		{
			name: "log dedup view", table: defaultLogsTable, tableSchema: schema.LogsTableSchema(),
			viewID: defaultLogsTable + "_dedup",
			query:  fmt.Sprintf(schema.LogsDedupViewQuery, project, dataset, defaultLogsTable),
		},
		{
			name: "metric dedup view", table: defaultMetricsTable, tableSchema: schema.MetricsTableSchema(),
			viewID: defaultMetricsTable + "_dedup",
			query:  fmt.Sprintf(schema.MetricsDedupViewQuery, project, dataset, defaultMetricsTable),
		},
		{
			name: "span companion view", table: defaultSpansTable, tableSchema: schema.SpansTableSchema(),
			viewID: schema.GenAISpansViewName,
			query:  fmt.Sprintf(schema.GenAISpansViewQuery, project, dataset, defaultSpansTable),
		},
		{
			name: "log companion view", table: defaultLogsTable, tableSchema: schema.LogsTableSchema(),
			viewID: schema.GenAILogsViewName,
			query:  fmt.Sprintf(schema.GenAILogsViewQuery, project, dataset, defaultLogsTable, defaultSpansTable),
			peers: map[string]fakeTableMetadataResponse{
				defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
			},
		},
		{
			name: "metric companion view", table: defaultMetricsTable, tableSchema: schema.MetricsTableSchema(),
			viewID: schema.GenAIMetricsViewName,
			query:  fmt.Sprintf(schema.GenAIMetricsViewQuery, project, dataset, defaultMetricsTable),
		},
		{
			name: "metric exemplars companion view", table: defaultMetricsTable, tableSchema: schema.MetricsTableSchema(),
			viewID: schema.GenAIMetricExemplarsViewName,
			query:  fmt.Sprintf(schema.GenAIMetricExemplarsViewQuery, project, dataset, defaultSpansTable),
			peers: map[string]fakeTableMetadataResponse{
				defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
			},
		},
		{
			name: "agent trajectory companion view", table: defaultSpansTable, tableSchema: schema.SpansTableSchema(),
			viewID: schema.GenAIAgentTrajectoryViewName,
			query:  fmt.Sprintf(schema.GenAIAgentTrajectoryViewQuery, project, dataset),
		},
		{
			name: "mcp spans companion view", table: defaultSpansTable, tableSchema: schema.SpansTableSchema(),
			viewID: schema.MCPSpansViewName,
			query:  fmt.Sprintf(schema.MCPSpansViewQuery, project, dataset, defaultSpansTable),
		},
		{
			name: "mcp tool usage companion view", table: defaultSpansTable, tableSchema: schema.SpansTableSchema(),
			viewID: schema.MCPToolUsageViewName,
			query:  fmt.Sprintf(schema.MCPToolUsageViewQuery, project, dataset),
		},
	}
}

// A view that already exists is reconciled to the current definition, so a
// collector upgraded to a release with newer view SQL replaces the stale
// definition on its next start. Only the query changes, and nothing is written
// when the view is already current. A view that cannot be read, is not a view,
// or cannot be updated is kept as it is with a warning, since a view must not
// block export; a context error fails startup like every other metadata call.
func TestPrepareDestinationReconcilesExistingViews(t *testing.T) {
	const (
		msgReplaced   = "replaced the stale view definition with this release's"
		msgNotAView   = "existing object is not a view; leaving it as it is"
		msgUnreadable = "existing view is unreadable; leaving it as it is"
		msgNotUpdated = "view definition differs from this release's but could not be updated; leaving it as it is"
		stale         = "SELECT 1 AS stale"
		concurrent    = "SELECT 2 AS changed_concurrently"
	)
	view := func(query, etag string) fakeTableMetadataResponse {
		return fakeTableMetadataResponse{metadata: &bq.TableMetadata{
			Type: bq.ViewTable, ViewQuery: query, ETag: etag,
		}}
	}
	readFails := func(err error) fakeTableMetadataResponse { return fakeTableMetadataResponse{err: err} }
	reads := func(responses ...fakeTableMetadataResponse) func(string) []fakeTableMetadataResponse {
		return func(string) []fakeTableMetadataResponse { return responses }
	}
	preconditionFailed := &googleapi.Error{Code: stdhttp.StatusPreconditionFailed, Message: "Precondition Failed"}
	rejectedQuery := &googleapi.Error{Code: stdhttp.StatusBadRequest, Message: "Unrecognized name: removed_column"}

	scenarios := []struct {
		name string
		// reads are the successive answers to reading the existing view; the
		// wanted definition is passed in for the ones that depend on it.
		reads func(want string) []fakeTableMetadataResponse
		// updates are the results of successive updates of the view.
		updates []error
		// wantETags are the ETags the updates must carry, in order.
		wantETags    []string
		wantErr      error
		wantReplaced bool
		wantWarn     string
	}{
		{
			name: "current definition is left alone",
			reads: func(want string) []fakeTableMetadataResponse {
				return []fakeTableMetadataResponse{view(want, "etag-1")}
			},
		},
		{
			name: "whitespace-only difference is left alone",
			reads: func(want string) []fakeTableMetadataResponse {
				return []fakeTableMetadataResponse{view(strings.Join(strings.Fields(want), "\n"), "etag-1")}
			},
		},
		{
			name:         "stale definition is replaced",
			reads:        reads(view(stale, "etag-1")),
			wantETags:    []string{"etag-1"},
			wantReplaced: true,
		},
		{
			name: "legacy SQL view with the current text is replaced",
			reads: func(want string) []fakeTableMetadataResponse {
				legacy := view(want, "etag-1")
				legacy.metadata.UseLegacySQL = true
				return []fakeTableMetadataResponse{legacy}
			},
			wantETags:    []string{"etag-1"},
			wantReplaced: true,
		},
		{
			name: "object that is not a view is left alone",
			reads: reads(fakeTableMetadataResponse{
				metadata: &bq.TableMetadata{Type: bq.RegularTable, ETag: "etag-1"},
			}),
			wantWarn: msgNotAView,
		},
		{
			name:     "unreadable view is left alone",
			reads:    reads(readFails(forbidden())),
			wantWarn: msgUnreadable,
		},
		{
			name:    "read that runs out of time fails startup",
			reads:   reads(readFails(context.DeadlineExceeded)),
			wantErr: context.DeadlineExceeded,
		},
		{
			name:      "update that is refused is tolerated",
			reads:     reads(view(stale, "etag-1")),
			updates:   []error{forbidden()},
			wantETags: []string{"etag-1"},
			wantWarn:  msgNotUpdated,
		},
		{
			name:      "update that rejects the query is tolerated",
			reads:     reads(view(stale, "etag-1")),
			updates:   []error{rejectedQuery},
			wantETags: []string{"etag-1"},
			wantWarn:  msgNotUpdated,
		},
		{
			name:      "update that is canceled fails startup",
			reads:     reads(view(stale, "etag-1")),
			updates:   []error{context.Canceled},
			wantETags: []string{"etag-1"},
			wantErr:   context.Canceled,
		},
		{
			name: "concurrent collector that already replaced it wins",
			reads: func(want string) []fakeTableMetadataResponse {
				return []fakeTableMetadataResponse{view(stale, "etag-1"), view(want, "etag-2")}
			},
			updates:   []error{preconditionFailed},
			wantETags: []string{"etag-1"},
		},
		{
			name:         "concurrent change is retried once with the fresh ETag",
			reads:        reads(view(stale, "etag-1"), view(concurrent, "etag-2")),
			updates:      []error{preconditionFailed, nil},
			wantETags:    []string{"etag-1", "etag-2"},
			wantReplaced: true,
		},
		{
			name:      "second precondition failure is tolerated",
			reads:     reads(view(stale, "etag-1"), view(concurrent, "etag-2")),
			updates:   []error{preconditionFailed, preconditionFailed},
			wantETags: []string{"etag-1", "etag-2"},
			wantWarn:  msgNotUpdated,
		},
		{
			name:      "read that fails after a precondition failure is tolerated",
			reads:     reads(view(stale, "etag-1"), readFails(forbidden())),
			updates:   []error{preconditionFailed},
			wantETags: []string{"etag-1"},
			wantWarn:  msgUnreadable,
		},
	}

	for _, target := range reconcileTargets() {
		for _, sc := range scenarios {
			t.Run(target.name+"/"+sc.name, func(t *testing.T) {
				cfg := companionViewConfig()
				core, logs := observer.New(zap.InfoLevel)
				e := newSignalExporter(
					component.TelemetrySettings{Logger: zap.New(core)}, cfg, target.table, target.tableSchema)
				admin := &fakeDestinationAdmin{
					datasetMetadata:    &bq.DatasetMetadata{},
					tableMetadataErr:   notFound(),
					tableMetadataByID:  maps.Clone(target.peers),
					tableSequenceByID:  map[string][]fakeTableMetadataResponse{target.viewID: sc.reads(target.query)},
					createErrByID:      map[string]error{target.viewID: alreadyExists()},
					updateSequenceByID: map[string][]error{target.viewID: sc.updates},
				}
				viewName := "my-project.otel." + target.viewID

				err := e.prepareDestination(context.Background(), admin)
				switch {
				case sc.wantErr == nil && err != nil:
					t.Fatalf("prepareDestination = %v, want startup to succeed", err)
				case sc.wantErr != nil && !errors.Is(err, sc.wantErr):
					t.Fatalf("prepareDestination = %v, want %v", err, sc.wantErr)
				case sc.wantErr != nil && !strings.Contains(err.Error(), viewName):
					t.Errorf("error %q must name the view %q", err, viewName)
				}

				wantUpdate := bq.TableMetadataToUpdate{ViewQuery: target.query, UseLegacySQL: false}
				var etags []string
				for _, u := range admin.updates {
					etags = append(etags, u.etag)
					if u.id != target.viewID || !reflect.DeepEqual(u.md, wantUpdate) {
						t.Errorf("update of %s = %#v, want only the query and standard SQL of %s", u.id, u.md, target.viewID)
					}
				}
				if !equalStrings(etags, sc.wantETags) {
					t.Errorf("update ETags = %v, want %v", etags, sc.wantETags)
				}

				if got := logs.FilterMessage(msgReplaced).Len(); (got == 1) != sc.wantReplaced || got > 1 {
					t.Errorf("%d %q notices, want one: %v", got, msgReplaced, sc.wantReplaced)
				}
				warnings := logs.FilterLevelExact(zap.WarnLevel).All()
				switch {
				case sc.wantWarn == "" && len(warnings) != 0:
					t.Errorf("warnings = %v, want none", warnings)
				case sc.wantWarn != "" && (len(warnings) != 1 ||
					warnings[0].Message != sc.wantWarn || warnings[0].ContextMap()["view"] != viewName):
					t.Errorf("warnings = %v, want one %q about %s", warnings, sc.wantWarn, viewName)
				}
			})
		}
	}
}

// A rollup view whose creation fails is tolerated only after a companion view
// it may depend on was preserved as it is: one that could not be read or
// updated, or that is not a view. A view reconciled to the current definition
// is not preserved, so a rollup failure after it fails startup, and a context
// error fails startup either way.
func TestPrepareDestinationRollupFailureToleranceFollowsPreservedViews(t *testing.T) {
	rollupErr := status.Error(codes.InvalidArgument, "column not found in underlying view")
	spansQuery := fmt.Sprintf(schema.GenAISpansViewQuery, "my-project", "otel", defaultSpansTable)
	view := func(query string) fakeTableMetadataResponse {
		return fakeTableMetadataResponse{metadata: &bq.TableMetadata{Type: bq.ViewTable, ViewQuery: query, ETag: "etag-1"}}
	}
	for _, tc := range []struct {
		name        string
		spansView   fakeTableMetadataResponse
		updateErr   error
		rollupErr   error
		wantErr     error
		wantSkipped bool
	}{
		{
			name:        "stale span view that cannot be updated",
			spansView:   view("SELECT 1 AS stale"),
			updateErr:   forbidden(),
			rollupErr:   rollupErr,
			wantSkipped: true,
		},
		{
			name: "span object that is not a view",
			spansView: fakeTableMetadataResponse{
				metadata: &bq.TableMetadata{Type: bq.RegularTable},
			},
			rollupErr:   rollupErr,
			wantSkipped: true,
		},
		{
			name:      "stale span view that is replaced",
			spansView: view("SELECT 1 AS stale"),
			rollupErr: rollupErr,
			wantErr:   rollupErr,
		},
		{
			name:      "current span view",
			spansView: view(spansQuery),
			rollupErr: rollupErr,
			wantErr:   rollupErr,
		},
		{
			name: "context error is never tolerated",
			spansView: fakeTableMetadataResponse{
				metadata: &bq.TableMetadata{Type: bq.RegularTable},
			},
			rollupErr: context.DeadlineExceeded,
			wantErr:   context.DeadlineExceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			core, logs := observer.New(zap.WarnLevel)
			e := newSignalExporter(
				component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Traces.Table, schema.SpansTableSchema())
			admin := &fakeDestinationAdmin{
				datasetMetadata:   &bq.DatasetMetadata{},
				tableMetadataErr:  notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{schema.GenAISpansViewName: tc.spansView},
				createErrByID: map[string]error{
					schema.GenAISpansViewName:      alreadyExists(),
					schema.GenAIModelCostsViewName: tc.rollupErr,
				},
				updateErrByID: map[string]error{schema.GenAISpansViewName: tc.updateErr},
			}

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			rollupName := "my-project.otel." + schema.GenAIModelCostsViewName
			if tc.wantErr != nil && !strings.Contains(err.Error(), rollupName) {
				t.Errorf("error %q must name the rollup view %q", err, rollupName)
			}
			skipped := logs.FilterMessage("skipping rollup view creation over preserved companion view").Len()
			if (skipped == 1) != tc.wantSkipped || skipped > 1 {
				t.Errorf("%d skipped-rollup warnings, want one: %v", skipped, tc.wantSkipped)
			}
			if tc.wantSkipped && admin.createdTables[schema.GenAISessionsViewName] == nil {
				t.Error("the rollup views after the skipped one must still be created")
			}
		})
	}
}

func TestPrepareDestinationTrajectoryRollupToleranceFollowsPreservedViews(t *testing.T) {
	if !isRollupView(schema.GenAIAgentTrajectoryViewName) {
		t.Fatalf("isRollupView(%q) = false, want true", schema.GenAIAgentTrajectoryViewName)
	}
	rollupErr := status.Error(codes.InvalidArgument, "column not found in underlying view")
	spansQuery := fmt.Sprintf(schema.GenAISpansViewQuery, "my-project", "otel", defaultSpansTable)
	view := func(query string) fakeTableMetadataResponse {
		return fakeTableMetadataResponse{metadata: &bq.TableMetadata{Type: bq.ViewTable, ViewQuery: query, ETag: "etag-1"}}
	}
	for _, tc := range []struct {
		name        string
		spansView   fakeTableMetadataResponse
		updateErr   error
		wantErr     error
		wantSkipped bool
	}{
		{
			name:        "preserved stale v_gen_ai_spans skips failing trajectory view with warning",
			spansView:   view("SELECT 1 AS stale"),
			updateErr:   forbidden(),
			wantSkipped: true,
		},
		{
			name:      "replaced v_gen_ai_spans fails startup on trajectory view error",
			spansView: view("SELECT 1 AS stale"),
			wantErr:   rollupErr,
		},
		{
			name:      "current v_gen_ai_spans fails startup on trajectory view error",
			spansView: view(spansQuery),
			wantErr:   rollupErr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			core, logs := observer.New(zap.WarnLevel)
			e := newSignalExporter(
				component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Traces.Table, schema.SpansTableSchema())
			admin := &fakeDestinationAdmin{
				datasetMetadata:   &bq.DatasetMetadata{},
				tableMetadataErr:  notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{schema.GenAISpansViewName: tc.spansView},
				createErrByID: map[string]error{
					schema.GenAISpansViewName:           alreadyExists(),
					schema.GenAIAgentTrajectoryViewName: rollupErr,
				},
				updateErrByID: map[string]error{schema.GenAISpansViewName: tc.updateErr},
			}

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			viewName := "my-project.otel." + schema.GenAIAgentTrajectoryViewName
			if tc.wantErr != nil && !strings.Contains(err.Error(), viewName) {
				t.Errorf("error %q must name the trajectory view %q", err, viewName)
			}
			skipped := logs.FilterMessage("skipping rollup view creation over preserved companion view").All()
			if (len(skipped) == 1) != tc.wantSkipped || len(skipped) > 1 {
				t.Fatalf("skipped-rollup warnings = %v, want one: %v", skipped, tc.wantSkipped)
			}
			if tc.wantSkipped && skipped[0].ContextMap()["view"] != viewName {
				t.Errorf("warning view = %v, want %q", skipped[0].ContextMap()["view"], viewName)
			}
		})
	}
}

func TestPrepareDestinationSkipsMetricExemplarsViewWhenGenAIMetricsViewPreserved(t *testing.T) {
	rollupErr := status.Error(codes.InvalidArgument, "column not found in underlying view")
	view := func(query string) fakeTableMetadataResponse {
		return fakeTableMetadataResponse{metadata: &bq.TableMetadata{Type: bq.ViewTable, ViewQuery: query, ETag: "etag-1"}}
	}
	metricsQuery := fmt.Sprintf(schema.GenAIMetricsViewQuery, "my-project", "otel", defaultMetricsTable)
	for _, tc := range []struct {
		name        string
		metricsView fakeTableMetadataResponse
		updateErr   error
		wantErr     error
		wantSkipped bool
	}{
		{
			name:        "stale metrics view that cannot be updated preserves rollup tolerance",
			metricsView: view("SELECT 1 AS stale"),
			updateErr:   forbidden(),
			wantSkipped: true,
		},
		{
			name:        "replaced metrics view fails startup on exemplars error",
			metricsView: view("SELECT 1 AS stale"),
			wantErr:     rollupErr,
		},
		{
			name:        "current metrics view fails startup on exemplars error",
			metricsView: view(metricsQuery),
			wantErr:     rollupErr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			core, logs := observer.New(zap.WarnLevel)
			e := newSignalExporter(
				component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Metrics.Table, schema.MetricsTableSchema())
			admin := &fakeDestinationAdmin{
				datasetMetadata:  &bq.DatasetMetadata{},
				tableMetadataErr: notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{
					schema.GenAIMetricsViewName: tc.metricsView,
					cfg.Traces.Table + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
				},
				createErrByID: map[string]error{
					schema.GenAIMetricsViewName:         alreadyExists(),
					schema.GenAIMetricExemplarsViewName: rollupErr,
				},
				updateErrByID: map[string]error{schema.GenAIMetricsViewName: tc.updateErr},
			}

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			skipped := logs.FilterMessage("skipping rollup view creation over preserved companion view").Len()
			if (skipped == 1) != tc.wantSkipped || skipped > 1 {
				t.Errorf("%d skipped-rollup warnings, want one: %v", skipped, tc.wantSkipped)
			}
		})
	}
}

func TestIsRollupViewAndMCPToolUsageToleranceWhenMCPSpansPreserved(t *testing.T) {
	if !isRollupView(schema.MCPToolUsageViewName) {
		t.Fatal("isRollupView(v_mcp_tool_usage) = false, want true")
	}
	if isRollupView(schema.MCPSpansViewName) {
		t.Fatal("isRollupView(v_mcp_spans) = true, want false")
	}

	rollupErr := status.Error(codes.InvalidArgument, "column not found in underlying v_mcp_spans view")
	mcpSpansQuery := fmt.Sprintf(schema.MCPSpansViewQuery, "my-project", "otel", defaultSpansTable)
	view := func(query string) fakeTableMetadataResponse {
		return fakeTableMetadataResponse{metadata: &bq.TableMetadata{Type: bq.ViewTable, ViewQuery: query, ETag: "etag-mcp-1"}}
	}
	for _, tc := range []struct {
		name        string
		mcpView     fakeTableMetadataResponse
		updateErr   error
		wantErr     error
		wantSkipped bool
	}{
		{
			name:        "stale v_mcp_spans that cannot be updated preserves v_mcp_tool_usage rollup tolerance",
			mcpView:     view("SELECT 1 AS stale_mcp_spans"),
			updateErr:   forbidden(),
			wantSkipped: true,
		},
		{
			name:    "replaced v_mcp_spans fails startup on v_mcp_tool_usage error",
			mcpView: view("SELECT 1 AS stale_mcp_spans"),
			wantErr: rollupErr,
		},
		{
			name:    "current v_mcp_spans fails startup on v_mcp_tool_usage error",
			mcpView: view(mcpSpansQuery),
			wantErr: rollupErr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := companionViewConfig()
			core, logs := observer.New(zap.WarnLevel)
			e := newSignalExporter(
				component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Traces.Table, schema.SpansTableSchema())
			admin := &fakeDestinationAdmin{
				datasetMetadata:  &bq.DatasetMetadata{},
				tableMetadataErr: notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{
					schema.MCPSpansViewName: tc.mcpView,
				},
				createErrByID: map[string]error{
					schema.MCPSpansViewName:     alreadyExists(),
					schema.MCPToolUsageViewName: rollupErr,
				},
				updateErrByID: map[string]error{schema.MCPSpansViewName: tc.updateErr},
			}

			err := e.prepareDestination(context.Background(), admin)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			skipped := logs.FilterMessage("skipping rollup view creation over preserved companion view").Len()
			if (skipped == 1) != tc.wantSkipped || skipped > 1 {
				t.Errorf("%d skipped-rollup warnings, want one: %v", skipped, tc.wantSkipped)
			}
		})
	}
}

// restrictiveSpansTableVariants are the two places BigQuery reports that a
// spans table requires a partition filter.
var restrictiveSpansTableVariants = []struct {
	name string
	md   func(t *testing.T) *bq.TableMetadata
}{
	{
		name: "top-level RequirePartitionFilter",
		md: func(t *testing.T) *bq.TableMetadata {
			return &bq.TableMetadata{
				Schema:                 testsupport.MustBigQuerySchema(t, schema.SpansTableSchema()),
				RequirePartitionFilter: true,
			}
		},
	},
	{
		name: "TimePartitioning.RequirePartitionFilter",
		md: func(t *testing.T) *bq.TableMetadata {
			return &bq.TableMetadata{
				Schema:           testsupport.MustBigQuerySchema(t, schema.SpansTableSchema()),
				TimePartitioning: &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: "start_time", RequirePartitionFilter: true},
			}
		},
	},
}

// requireCrossSignalViewSkips checks that startup skipped exactly the given
// views with the partition-filter warning, in order, each warning naming the
// view and the spans table, and that it created none of them.
func requireCrossSignalViewSkips(
	t *testing.T, logs *observer.ObservedLogs, admin *fakeDestinationAdmin, views ...string,
) {
	t.Helper()
	if !strings.Contains(crossSignalViewSkippedMessage, "auto_create.allow_unprunable_views: true") {
		t.Errorf("skip warning %q does not name the option that creates the views anyway", crossSignalViewSkippedMessage)
	}
	var skipped []string
	for _, entry := range logs.FilterMessage(crossSignalViewSkippedMessage).All() {
		fields := entry.ContextMap()
		view, _ := fields["view"].(string)
		skipped = append(skipped, view)
		if got, want := fields["spans_table"], "my-project.otel."+defaultSpansTable; got != want {
			t.Errorf("skip warning for %s names spans table %v, want %s", view, got, want)
		}
	}
	var want []string
	for _, view := range views {
		want = append(want, "my-project.otel."+view)
	}
	if !slices.Equal(skipped, want) {
		t.Errorf("partition-filter skip warnings name %v, want %v", skipped, want)
	}
	for _, view := range views {
		if admin.createdTables[view] != nil {
			t.Errorf("%s must not be created over a spans table that requires a partition filter", view)
		}
	}
}

// prunableSpanCompanionViews returns the span companion views in creation
// order without v_gen_ai_agent_trajectory, the one span view that joins spans
// on a row-dependent window and so depends on the spans table's partition
// filter.
func prunableSpanCompanionViews() []string {
	return slices.DeleteFunc(slices.Clone(schema.SpanCompanionViewOrder), func(id string) bool {
		return id == schema.GenAIAgentTrajectoryViewName
	})
}

// tracesUnprunableViews are the companion views of the traces exporter that
// join spans on a row-dependent window, in the order startup reaches them:
// v_gen_ai_agent_trajectory with the other span views, then the cross-signal
// views.
var tracesUnprunableViews = []string{
	schema.GenAIAgentTrajectoryViewName, schema.GenAILogsViewName, schema.GenAIMetricExemplarsViewName,
}

// crossSignalViewSignals describes, for each signal exporter, the peer dedup
// views its cross-signal views need, the companion views it creates once those
// exist that never depend on the spans table's partition filter (the traces
// exporter also ensures v_gen_ai_metrics once the metric dedup view exists),
// and the views it creates that join spans on a row-dependent window: its
// cross-signal views and, for traces, v_gen_ai_agent_trajectory.
var crossSignalViewSignals = []struct {
	name            string
	table           string
	tableSchema     *storagepb.TableSchema
	peerDedup       []string
	prunableViews   []string
	unprunableViews []string
}{
	{
		name: "traces", table: defaultSpansTable, tableSchema: schema.SpansTableSchema(),
		peerDedup:       []string{defaultLogsTable + "_dedup", defaultMetricsTable + "_dedup"},
		prunableViews:   slices.Concat(prunableSpanCompanionViews(), []string{schema.GenAIMetricsViewName}),
		unprunableViews: tracesUnprunableViews,
	},
	{
		name: "metrics", table: defaultMetricsTable, tableSchema: schema.MetricsTableSchema(),
		peerDedup:       []string{defaultSpansTable + "_dedup"},
		prunableViews:   []string{schema.GenAIMetricsViewName},
		unprunableViews: []string{schema.GenAIMetricExemplarsViewName},
	},
	{
		name: "logs", table: defaultLogsTable, tableSchema: schema.LogsTableSchema(),
		peerDedup:       []string{defaultSpansTable + "_dedup"},
		prunableViews:   []string{schema.LogsAsAllLogsViewName},
		unprunableViews: []string{schema.GenAILogsViewName},
	},
}

// The cross-signal views and v_gen_ai_agent_trajectory join spans on a
// row-dependent window, which BigQuery cannot use to skip span partitions, so
// it rejects every query over them when the spans table requires a partition
// filter. Startup then skips only those views, with a warning, and still
// creates every other companion view and starts;
// auto_create.allow_unprunable_views creates them anyway. The existing table's
// metadata decides, and traces.require_partition_filter is left at false here,
// since it applies only when the table is created.
func TestPrepareDestinationSkipsCrossSignalViewsWhenExistingSpansTableRequiresPartitionFilter(t *testing.T) {
	for _, variant := range restrictiveSpansTableVariants {
		for _, allow := range []bool{false, true} {
			suffix := "skipped_with_warning"
			if allow {
				suffix = "created_with_opt_in"
			}
			for _, signal := range crossSignalViewSignals {
				t.Run(signal.name+"/"+variant.name+"/"+suffix, func(t *testing.T) {
					cfg := companionViewConfig()
					cfg.AutoCreate.AllowUnprunableViews = allow
					if err := cfg.Validate(); err != nil {
						t.Fatalf("Validate() = %v, want the configuration accepted", err)
					}
					byID := map[string]fakeTableMetadataResponse{defaultSpansTable: {metadata: variant.md(t)}}
					for _, id := range signal.peerDedup {
						byID[id] = fakeTableMetadataResponse{metadata: &bq.TableMetadata{Type: bq.ViewTable}}
					}
					admin := &fakeDestinationAdmin{
						datasetMetadata:   &bq.DatasetMetadata{},
						tableMetadataErr:  notFound(),
						tableMetadataByID: byID,
					}
					core, logs := observer.New(zap.WarnLevel)
					e := newSignalExporter(
						component.TelemetrySettings{Logger: zap.New(core)}, cfg, signal.table, signal.tableSchema)

					if err := e.prepareDestination(context.Background(), admin); err != nil {
						t.Fatalf("prepareDestination = %v, want startup to succeed", err)
					}
					for _, id := range append([]string{signal.table + "_dedup"}, signal.prunableViews...) {
						if admin.createdTables[id] == nil {
							t.Errorf("%s was not created; it does not depend on the spans table's partition filter", id)
						}
					}
					if !allow {
						requireCrossSignalViewSkips(t, logs, admin, signal.unprunableViews...)
						return
					}
					requireCrossSignalViewSkips(t, logs, admin)
					for _, id := range signal.unprunableViews {
						if admin.createdTables[id] == nil {
							t.Errorf("%s must be created when allow_unprunable_views is true", id)
						}
					}
				})
			}
		}
	}
}

// The spans table in effect may also be one the traces exporter has just
// created, which requires a partition filter when
// traces.require_partition_filter is set, or one another collector created
// first, which may require one whatever this collector's configuration says.
// Either way the table in effect decides, as for an existing table.
func TestPrepareDestinationSkipsCrossSignalViewsOverCreatedRestrictiveSpansTable(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, cfg *Config, admin *fakeDestinationAdmin)
		// Whether the table this exporter asked to create requires a
		// partition filter.
		wantRequestedRestrictive bool
	}{
		{
			name: "created by this exporter",
			setup: func(_ *testing.T, cfg *Config, _ *fakeDestinationAdmin) {
				cfg.Traces.RequirePartitionFilter = true
			},
			wantRequestedRestrictive: true,
		},
		{
			name: "created concurrently by another collector",
			setup: func(t *testing.T, _ *Config, admin *fakeDestinationAdmin) {
				admin.tableSequenceByID = map[string][]fakeTableMetadataResponse{
					defaultSpansTable: {{err: notFound()}, {metadata: restrictiveSpansTableVariants[0].md(t)}},
				}
				admin.createErrByID = map[string]error{defaultSpansTable: alreadyExists()}
			},
		},
	} {
		for _, allow := range []bool{false, true} {
			suffix := "skipped_with_warning"
			if allow {
				suffix = "created_with_opt_in"
			}
			t.Run(tc.name+"/"+suffix, func(t *testing.T) {
				cfg := companionViewConfig()
				cfg.AutoCreate.AllowUnprunableViews = allow
				admin := &fakeDestinationAdmin{
					datasetMetadata:  &bq.DatasetMetadata{},
					tableMetadataErr: notFound(),
					tableMetadataByID: map[string]fakeTableMetadataResponse{
						defaultLogsTable + "_dedup":    {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
						defaultMetricsTable + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
					},
				}
				tc.setup(t, cfg, admin)
				if err := cfg.Validate(); err != nil {
					t.Fatalf("Validate() = %v, want the configuration accepted", err)
				}
				core, logs := observer.New(zap.WarnLevel)
				e := newSignalExporter(
					component.TelemetrySettings{Logger: zap.New(core)}, cfg, defaultSpansTable, schema.SpansTableSchema())

				if err := e.prepareDestination(context.Background(), admin); err != nil {
					t.Fatalf("prepareDestination = %v, want startup to succeed", err)
				}
				requested, attempted := admin.createdTables[defaultSpansTable]
				if !attempted {
					t.Fatal("the traces exporter did not try to create the spans table")
				}
				if got := tableRequiresPartitionFilter(requested); got != tc.wantRequestedRestrictive {
					t.Fatalf("requested spans table requires a partition filter = %v, want %v", got, tc.wantRequestedRestrictive)
				}
				for _, id := range slices.Concat([]string{defaultSpansTable + "_dedup"}, prunableSpanCompanionViews(), []string{schema.GenAIMetricsViewName}) {
					if admin.createdTables[id] == nil {
						t.Errorf("%s was not created; it does not depend on the spans table's partition filter", id)
					}
				}
				if !allow {
					requireCrossSignalViewSkips(t, logs, admin, tracesUnprunableViews...)
					return
				}
				requireCrossSignalViewSkips(t, logs, admin)
				for _, id := range tracesUnprunableViews {
					if admin.createdTables[id] == nil {
						t.Errorf("%s must be created when allow_unprunable_views is true", id)
					}
				}
			})
		}
	}
}

// A traces-only deployment has no log or metric dedup view, so no
// cross-signal view could be created. A spans table that requires a partition
// filter then leaves out only v_gen_ai_agent_trajectory, with a warning, unless
// auto_create.allow_unprunable_views is set: the other span companion views are
// created, and startup succeeds. The existing table decides, whatever
// traces.require_partition_filter says.
func TestPrepareDestinationTracesOnlyRestrictiveSpansTableKeepsSpanViews(t *testing.T) {
	for _, requirePartitionFilter := range []bool{false, true} {
		for _, allow := range []bool{false, true} {
			name := fmt.Sprintf("traces.require_partition_filter=%v/allow_unprunable_views=%v", requirePartitionFilter, allow)
			t.Run(name, func(t *testing.T) {
				cfg := companionViewConfig()
				cfg.Traces.RequirePartitionFilter = requirePartitionFilter
				cfg.AutoCreate.AllowUnprunableViews = allow
				if err := cfg.Validate(); err != nil {
					t.Fatalf("Validate() = %v, want the configuration accepted", err)
				}
				admin := &fakeDestinationAdmin{
					datasetMetadata:  &bq.DatasetMetadata{},
					tableMetadataErr: notFound(),
					tableMetadataByID: map[string]fakeTableMetadataResponse{
						defaultSpansTable: {metadata: restrictiveSpansTableVariants[0].md(t)},
					},
				}
				core, logs := observer.New(zap.WarnLevel)
				e := newSignalExporter(
					component.TelemetrySettings{Logger: zap.New(core)}, cfg, defaultSpansTable, schema.SpansTableSchema())

				if err := e.prepareDestination(context.Background(), admin); err != nil {
					t.Fatalf("prepareDestination = %v, want startup to succeed", err)
				}
				wantViews, wantSkipped := prunableSpanCompanionViews(), []string{schema.GenAIAgentTrajectoryViewName}
				if allow {
					wantViews, wantSkipped = schema.SpanCompanionViewOrder, nil
				}
				if want := append([]string{defaultSpansTable + "_dedup"}, wantViews...); !equalStrings(admin.createdTableOrder, want) {
					t.Errorf("created %v, want %v", admin.createdTableOrder, want)
				}
				if want := []string{defaultSpansTable, defaultLogsTable + "_dedup", defaultMetricsTable + "_dedup"}; !equalStrings(admin.tableReadIDs, want) {
					t.Errorf("table reads = %v, want %v: the existing table, then both peer dedup view probes", admin.tableReadIDs, want)
				}
				requireCrossSignalViewSkips(t, logs, admin, wantSkipped...)
			})
		}
	}
}

// v_gen_ai_metrics reads only the metric dedup view, so the traces exporter
// ensures it whenever that view exists, whatever the spans table requires. A
// traces-only collector pointed at a dataset whose metric dedup view another
// collector created, and whose v_gen_ai_metrics is missing, gets it even when
// the spans table requires a partition filter; only the views that join spans
// on a row-dependent window are skipped.
func TestPrepareDestinationTracesOnlyRestrictiveSpansTableCreatesSingleSignalMetricsView(t *testing.T) {
	for _, variant := range restrictiveSpansTableVariants {
		t.Run(variant.name, func(t *testing.T) {
			cfg := companionViewConfig()
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want the configuration accepted", err)
			}
			admin := &fakeDestinationAdmin{
				datasetMetadata:  &bq.DatasetMetadata{},
				tableMetadataErr: notFound(),
				tableMetadataByID: map[string]fakeTableMetadataResponse{
					defaultSpansTable:              {metadata: variant.md(t)},
					defaultLogsTable + "_dedup":    {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
					defaultMetricsTable + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
				},
			}
			core, logs := observer.New(zap.WarnLevel)
			e := newSignalExporter(
				component.TelemetrySettings{Logger: zap.New(core)}, cfg, defaultSpansTable, schema.SpansTableSchema())

			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatalf("prepareDestination = %v, want startup to succeed", err)
			}
			want := slices.Concat([]string{defaultSpansTable + "_dedup"}, prunableSpanCompanionViews(), []string{schema.GenAIMetricsViewName})
			if !equalStrings(admin.createdTableOrder, want) {
				t.Errorf("created %v, want %v", admin.createdTableOrder, want)
			}
			wantQuery := fmt.Sprintf(schema.GenAIMetricsViewQuery, "my-project", "otel", defaultMetricsTable)
			if md := admin.createdTables[schema.GenAIMetricsViewName]; md == nil || md.ViewQuery != wantQuery {
				t.Errorf("v_gen_ai_metrics = %#v, want the view over the metric dedup view", md)
			}
			requireCrossSignalViewSkips(t, logs, admin, tracesUnprunableViews...)
		})
	}
}

// traces.require_partition_filter applies only when the spans table is
// created. Against an existing table that requires no partition filter, the
// cross-signal views and v_gen_ai_agent_trajectory can be queried, so every
// exporter creates the ones it owns, without a warning.
func TestPrepareDestinationCreationPreferenceDoesNotOverrideExistingSpansTable(t *testing.T) {
	for _, signal := range crossSignalViewSignals {
		t.Run(signal.name, func(t *testing.T) {
			cfg := companionViewConfig()
			cfg.Traces.RequirePartitionFilter = true
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want the configuration accepted", err)
			}
			byID := map[string]fakeTableMetadataResponse{
				defaultSpansTable: {metadata: &bq.TableMetadata{Schema: testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())}},
			}
			for _, id := range signal.peerDedup {
				byID[id] = fakeTableMetadataResponse{metadata: &bq.TableMetadata{Type: bq.ViewTable}}
			}
			admin := &fakeDestinationAdmin{
				datasetMetadata:   &bq.DatasetMetadata{},
				tableMetadataErr:  notFound(),
				tableMetadataByID: byID,
			}
			core, logs := observer.New(zap.WarnLevel)
			e := newSignalExporter(
				component.TelemetrySettings{Logger: zap.New(core)}, cfg, signal.table, signal.tableSchema)

			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatalf("prepareDestination = %v, want startup to succeed", err)
			}
			for _, id := range append(slices.Clone(signal.prunableViews), signal.unprunableViews...) {
				if admin.createdTables[id] == nil {
					t.Errorf("%s was not created over a spans table that requires no partition filter", id)
				}
			}
			requireCrossSignalViewSkips(t, logs, admin)
		})
	}
}

// The logs and metrics exporters read the spans table their cross-signal view
// joins. Its metadata decides, and traces.require_partition_filter stands in
// for it only while the table does not exist, because the option applies only
// when the table is created. A view over a table that requires a partition
// filter, or whose metadata cannot be read, is skipped with a warning; only a
// context error fails startup.
func TestPrepareDestinationPeerSpanTablePartitionFilterProbeResults(t *testing.T) {
	for _, tc := range []struct {
		name               string
		spanResp           fakeTableMetadataResponse
		tracesReqPart      bool
		allow              bool
		wantErr            error
		wantSkipWarn       bool
		wantUnreadableWarn bool
		wantCreated        bool
	}{
		{
			name:        "span_table_absent_and_config_false_creates_view",
			spanResp:    fakeTableMetadataResponse{err: notFound()},
			wantCreated: true,
		},
		{
			name:          "span_table_absent_and_config_true_skips_view_with_warning",
			spanResp:      fakeTableMetadataResponse{err: notFound()},
			tracesReqPart: true,
			wantSkipWarn:  true,
		},
		{
			name:          "span_table_absent_and_config_true_with_opt_in_creates_view",
			spanResp:      fakeTableMetadataResponse{err: notFound()},
			tracesReqPart: true,
			allow:         true,
			wantCreated:   true,
		},
		{
			name:          "span_table_without_filter_creates_view_despite_config_true",
			spanResp:      fakeTableMetadataResponse{metadata: &bq.TableMetadata{}},
			tracesReqPart: true,
			wantCreated:   true,
		},
		{
			name:         "span_table_with_filter_skips_view_with_warning_despite_config_false",
			spanResp:     fakeTableMetadataResponse{metadata: &bq.TableMetadata{RequirePartitionFilter: true}},
			wantSkipWarn: true,
		},
		{
			name:               "span_table_unreadable_warns_and_skips_view",
			spanResp:           fakeTableMetadataResponse{err: forbidden()},
			wantUnreadableWarn: true,
		},
		{
			name:     "span_table_deadline_fails_startup",
			spanResp: fakeTableMetadataResponse{err: context.DeadlineExceeded},
			wantErr:  context.DeadlineExceeded,
		},
	} {
		for _, signal := range []struct {
			name        string
			table       string
			tableSchema *storagepb.TableSchema
			viewName    string
		}{
			{"metrics", defaultMetricsTable, schema.MetricsTableSchema(), schema.GenAIMetricExemplarsViewName},
			{"logs", defaultLogsTable, schema.LogsTableSchema(), schema.GenAILogsViewName},
		} {
			t.Run(signal.name+"_"+tc.name, func(t *testing.T) {
				cfg := companionViewConfig()
				cfg.Traces.RequirePartitionFilter = tc.tracesReqPart
				cfg.AutoCreate.AllowUnprunableViews = tc.allow
				if err := cfg.Validate(); err != nil {
					t.Fatalf("Validate() = %v, want the configuration accepted", err)
				}
				core, logs := observer.New(zap.WarnLevel)
				e := newSignalExporter(
					component.TelemetrySettings{Logger: zap.New(core)}, cfg, signal.table, signal.tableSchema)
				admin := &fakeDestinationAdmin{
					datasetMetadata:  &bq.DatasetMetadata{},
					tableMetadataErr: notFound(),
					tableMetadataByID: map[string]fakeTableMetadataResponse{
						cfg.Traces.Table + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
						cfg.Traces.Table:            tc.spanResp,
					},
				}

				err := e.prepareDestination(context.Background(), admin)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("error = %v, want %v", err, tc.wantErr)
				}
				if (admin.createdTables[signal.viewName] != nil) != tc.wantCreated {
					t.Errorf("%s created = %v, want %v", signal.viewName, admin.createdTables[signal.viewName] != nil, tc.wantCreated)
				}
				if tc.wantSkipWarn {
					requireCrossSignalViewSkips(t, logs, admin, signal.viewName)
				} else {
					requireCrossSignalViewSkips(t, logs, admin)
				}
				warns := logs.FilterMessage("span table metadata is unreadable; skipping companion view").Len()
				if (warns == 1) != tc.wantUnreadableWarn || warns > 1 {
					t.Errorf("unreadable span table warnings = %d, want one: %v", warns, tc.wantUnreadableWarn)
				}
			})
		}
	}
}

func quarantineDestinationConfig() *Config {
	cfg := validConfig()
	cfg.Quarantine.Enabled = true
	return cfg
}

// existingSignalTable answers reads of the signal table with a valid table,
// so a test reaches the quarantine table without the signal table's own
// creation path.
func existingSignalTable(
	t *testing.T, table string, tableSchema *storagepb.TableSchema,
) map[string]fakeTableMetadataResponse {
	t.Helper()
	return map[string]fakeTableMetadataResponse{
		table: {metadata: &bq.TableMetadata{Schema: testsupport.MustBigQuerySchema(t, tableSchema)}},
	}
}

const quarantineTableID = "my-project.otel.otel_quarantine"

// Without quarantine.enabled, startup neither probes nor creates the
// quarantine table, even when it may create tables.
func TestPrepareDestinationQuarantineTableIsOptIn(t *testing.T) {
	cfg := validConfig()
	cfg.AutoCreate.Tables = true
	admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(admin.tableReadIDs, defaultQuarantineTable) {
		t.Errorf("table reads = %v, want no quarantine table probe", admin.tableReadIDs)
	}
	if _, ok := admin.createdTables[defaultQuarantineTable]; ok {
		t.Error("the quarantine table was created with quarantine disabled")
	}
}

// An existing quarantine table is validated like a signal table and never
// replaced: one that cannot take quarantine rows fails startup by name.
func TestPrepareDestinationValidatesExistingQuarantineTable(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(bq.Schema)
		nilMD   bool
		wantErr string
	}{
		{name: "matches"},
		{
			name:    "type drift",
			mutate:  mutateField("error_code", func(f *bq.FieldSchema) { f.Type = bq.IntegerFieldType }),
			wantErr: "quarantine table " + quarantineTableID + " does not match schema",
		},
		{
			name:    "nested drift",
			mutate:  mutateField("payload_ref", func(f *bq.FieldSchema) { f.Schema[0].Type = bq.IntegerFieldType }),
			wantErr: "quarantine table " + quarantineTableID + " does not match schema",
		},
		{name: "nil metadata", nilMD: true, wantErr: "quarantine table " + quarantineTableID + " returned nil metadata"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := quarantineDestinationConfig()
			byID := existingSignalTable(t, cfg.Traces.Table, schema.SpansTableSchema())
			var md *bq.TableMetadata
			if !tc.nilMD {
				actual := testsupport.MustBigQuerySchema(t, schema.QuarantineTableSchema())
				if tc.mutate != nil {
					tc.mutate(actual)
				}
				md = &bq.TableMetadata{Schema: actual}
			}
			byID[defaultQuarantineTable] = fakeTableMetadataResponse{metadata: md}
			admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataByID: byID}
			e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

			err := e.prepareDestination(context.Background(), admin)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("valid quarantine table rejected: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
			if len(admin.createdTables) != 0 {
				t.Errorf("created %v, want nothing created", slices.Sorted(maps.Keys(admin.createdTables)))
			}
			if !equalStrings(admin.tableReadIDs, []string{cfg.Traces.Table, defaultQuarantineTable}) {
				t.Errorf("table reads = %v, want the signal table then the quarantine table", admin.tableReadIDs)
			}
		})
	}
}

func TestPrepareDestinationMissingQuarantineTableRequiresAutoCreate(t *testing.T) {
	cfg := quarantineDestinationConfig()
	admin := &fakeDestinationAdmin{
		datasetMetadata:   &bq.DatasetMetadata{},
		tableMetadataByID: existingSignalTable(t, cfg.Logs.Table, schema.LogsTableSchema()),
		tableMetadataErr:  notFound(),
	}
	e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	want := "quarantine table " + quarantineTableID + " does not exist; create it or enable auto_create.tables"
	if err == nil || err.Error() != want {
		t.Fatalf("error = %v, want %q", err, want)
	}
	if len(admin.createdTables) != 0 {
		t.Errorf("created %v with table creation disabled", slices.Sorted(maps.Keys(admin.createdTables)))
	}
}

// Either exporter may create the shared quarantine table: day partitions on
// ingest_time that expire after 30 days, clustered for triage, with no dedup
// view of its own.
func TestPrepareDestinationCreatesQuarantineTable(t *testing.T) {
	for _, tc := range []struct {
		name            string
		table           string
		tableSchema     *storagepb.TableSchema
		quarantineTable string
	}{
		{"traces", defaultSpansTable, schema.SpansTableSchema(), defaultQuarantineTable},
		{"logs", defaultLogsTable, schema.LogsTableSchema(), defaultQuarantineTable},
		{"custom table", defaultSpansTable, schema.SpansTableSchema(), "dead_letters"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := quarantineDestinationConfig()
			cfg.AutoCreate.Tables = true
			cfg.Quarantine.Table = tc.quarantineTable
			admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
			e := newTestSignalExporter(cfg, tc.table, tc.tableSchema)

			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatal(err)
			}
			md := admin.createdTables[tc.quarantineTable]
			if md == nil {
				t.Fatalf("created %v, want the quarantine table %q", slices.Sorted(maps.Keys(admin.createdTables)), tc.quarantineTable)
			}
			if tp := md.TimePartitioning; tp == nil || tp.Type != bq.DayPartitioningType ||
				tp.Field != "ingest_time" || tp.Expiration != 30*24*time.Hour {
				t.Errorf("partitioning = %#v, want daily on ingest_time expiring after 30 days", tp)
			}
			if got := clusteringFields(md); !equalStrings(got, []string{"signal", "error_code", "service_name"}) {
				t.Errorf("clustering = %v, want [signal error_code service_name]", got)
			}
			if err := validateSchemaOf(md, schema.QuarantineTableSchema(), "created table"); err != nil {
				t.Errorf("created quarantine table fails startup validation: %v", err)
			}
			want := []string{tc.table, tc.table + "_dedup", tc.quarantineTable}
			if got := slices.Sorted(maps.Keys(admin.createdTables)); !equalStrings(got, slices.Sorted(slices.Values(want))) {
				t.Errorf("created %v, want %v and no quarantine dedup view", got, want)
			}
		})
	}
}

// The traces and logs exporters share the quarantine table, so the other one
// can win a creation race. The winner is validated like any existing table.
func TestPrepareDestinationValidatesConcurrentQuarantineCreateWinner(t *testing.T) {
	wrong := testsupport.MustBigQuerySchema(t, schema.QuarantineTableSchema())
	mutateField("signal", func(f *bq.FieldSchema) { f.Type = bq.IntegerFieldType })(wrong)
	for _, tc := range []struct {
		name    string
		winner  fakeTableMetadataResponse
		wantErr string
		wrapped error
	}{
		{name: "matches", winner: fakeTableMetadataResponse{
			metadata: &bq.TableMetadata{Schema: testsupport.MustBigQuerySchema(t, schema.QuarantineTableSchema())},
		}},
		{
			name:    "drifted",
			winner:  fakeTableMetadataResponse{metadata: &bq.TableMetadata{Schema: wrong}},
			wantErr: "quarantine table " + quarantineTableID + " does not match schema",
		},
		{
			name:    "unreadable",
			winner:  fakeTableMetadataResponse{err: forbidden()},
			wantErr: "validating concurrently created quarantine table " + quarantineTableID,
			wrapped: forbidden(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := quarantineDestinationConfig()
			cfg.AutoCreate.Tables = true
			admin := &fakeDestinationAdmin{
				datasetMetadata:   &bq.DatasetMetadata{},
				tableMetadataByID: existingSignalTable(t, cfg.Traces.Table, schema.SpansTableSchema()),
				tableResponses:    []fakeTableMetadataResponse{{err: notFound()}, tc.winner},
				createErrByID:     map[string]error{defaultQuarantineTable: alreadyExists()},
			}
			e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

			err := e.prepareDestination(context.Background(), admin)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("valid concurrent winner rejected: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
			if tc.wrapped != nil && !strings.Contains(err.Error(), tc.wrapped.Error()) {
				t.Errorf("error = %v, want it to carry the read failure %v", err, tc.wrapped)
			}
			if admin.tableReads != 2 {
				t.Errorf("quarantine table reads = %d, want the initial probe and the winner validation", admin.tableReads)
			}
		})
	}
}

// Unreadable quarantine metadata defers to the first quarantine append when
// creation is disabled, and otherwise attempts the idempotent creation.
func TestPrepareDestinationUnreadableQuarantineTable(t *testing.T) {
	for _, tc := range []struct {
		name       string
		autoCreate bool
		wantLog    string
	}{
		{
			name:    "creation disabled",
			wantLog: "quarantine table metadata is unreadable; deferring authorization to the first quarantine append",
		},
		{
			name:       "creation enabled",
			autoCreate: true,
			wantLog:    "quarantine table metadata is unreadable; attempting idempotent creation because auto_create.tables is enabled",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := quarantineDestinationConfig()
			cfg.AutoCreate.Tables = tc.autoCreate
			byID := existingSignalTable(t, cfg.Traces.Table, schema.SpansTableSchema())
			byID[defaultQuarantineTable] = fakeTableMetadataResponse{err: forbidden()}
			admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataByID: byID}
			core, logs := observer.New(zap.WarnLevel)
			e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
			e.logger = zap.New(core)

			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatalf("unreadable quarantine metadata must not fail startup: %v", err)
			}
			if _, created := admin.createdTables[defaultQuarantineTable]; created != tc.autoCreate {
				t.Errorf("quarantine table created = %v, want %v", created, tc.autoCreate)
			}
			if got := logs.FilterMessage(tc.wantLog).Len(); got != 1 {
				t.Errorf("warnings %q = %d, want 1", tc.wantLog, got)
			}
		})
	}
}

func TestPrepareDestinationQuarantineMetadataDeadlineFailsStartup(t *testing.T) {
	cfg := quarantineDestinationConfig()
	cfg.AutoCreate.Tables = true
	byID := existingSignalTable(t, cfg.Traces.Table, schema.SpansTableSchema())
	byID[defaultQuarantineTable] = fakeTableMetadataResponse{err: context.DeadlineExceeded}
	admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataByID: byID}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want %v", err, context.DeadlineExceeded)
	}
	if !strings.Contains(err.Error(), "reading quarantine table "+quarantineTableID+" metadata") {
		t.Errorf("error %q must name the quarantine table", err)
	}
	if _, ok := admin.createdTables[defaultQuarantineTable]; ok {
		t.Error("creation was attempted after the metadata read ran out of time")
	}
}

func TestPrepareDestinationReturnsQuarantineCreationFailure(t *testing.T) {
	cfg := quarantineDestinationConfig()
	cfg.AutoCreate.Tables = true
	createErr := status.Error(codes.Unavailable, "control plane unavailable")
	admin := &fakeDestinationAdmin{
		datasetMetadata:  &bq.DatasetMetadata{},
		tableMetadataErr: notFound(),
		createErrByID:    map[string]error{defaultQuarantineTable: createErr},
	}
	e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	if !errors.Is(err, createErr) {
		t.Fatalf("error = %v, want %v", err, createErr)
	}
	if !strings.Contains(err.Error(), "creating quarantine table "+quarantineTableID) {
		t.Errorf("error %q must name the quarantine table", err)
	}
}

// The signal destination is prepared first: when it fails, the quarantine
// table is not touched.
func TestPrepareDestinationSignalFailureSkipsQuarantine(t *testing.T) {
	cfg := quarantineDestinationConfig()
	admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	err := e.prepareDestination(context.Background(), admin)
	if err == nil || !strings.Contains(err.Error(), "destination table my-project.otel.otel_spans does not exist") {
		t.Fatalf("error = %v, want the missing signal table", err)
	}
	if !equalStrings(admin.tableReadIDs, []string{cfg.Traces.Table}) {
		t.Errorf("table reads = %v, want only the signal table", admin.tableReadIDs)
	}
}

func TestClientOptionsSeparateMetadataFromStorageEndpoint(t *testing.T) {
	cfg := validConfig()
	cfg.Credentials.File = writeCredentialsFile(t, authorizedUserFile)
	cfg.Endpoint.URL = "localhost:9050"
	cfg.Endpoint.Insecure = true
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	metadataOpts, err := e.metadataClientOptions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	writerOpts, err := e.writerClientOptions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(metadataOpts) != 3 {
		t.Fatalf("metadata options = %d, want configured credential, explicit scope, and user-agent", len(metadataOpts))
	}
	if len(writerOpts) != 9 {
		t.Fatalf("writer options = %d, want credential, explicit scope, endpoint, transport, multiplexing, default inflight requests/bytes, pool size, and user-agent", len(writerOpts))
	}
}

func TestAuthenticationOptionsApplyScopesToADC(t *testing.T) {
	cfg := validConfig()
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	metadataOpts, err := e.metadataClientOptions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	writerOpts, err := e.writerClientOptions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(metadataOpts) != 2 || len(writerOpts) != 6 {
		t.Fatalf("ADC options metadata=%d writer=%d, want 2 metadata options (scope, user-agent) and 6 writer options (scope, multiplexing, default inflight requests/bytes, pool, user-agent)", len(metadataOpts), len(writerOpts))
	}
}

func TestWriterClientOptionsWithoutAuthenticationSkipAuthOptions(t *testing.T) {
	cfg := validConfig()
	cfg.Credentials.File = "/credentials-that-must-not-be-used.json"
	cfg.Endpoint.URL = "localhost:9050"
	cfg.Endpoint.Insecure = true
	cfg.Endpoint.WithoutAuthentication = true
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	opts, err := e.writerClientOptions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(opts) != 8 {
		t.Fatalf("no-auth writer options = %d, want endpoint, transport, WithoutAuthentication, multiplexing, default inflight requests/bytes, pool size, and user-agent", len(opts))
	}
}

func TestWriterClientOptionsMultiplexingKeepaliveAndCompression(t *testing.T) {
	cfg := validConfig()
	cfg.Write.EnableMultiplexing = false
	cfg.Write.ConnectionPoolSize = 0
	cfg.Write.Compression = "gzip"
	cfg.Write.Keepalive = KeepaliveConfig{
		Time:                30 * time.Second,
		Timeout:             10 * time.Second,
		PermitWithoutStream: true,
	}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	opts, err := e.writerClientOptions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// 1 ADC scope + 2 default inflight options + 1 keepalive dial option + 1 gzip compressor dial option + 1 user-agent = 6.
	if len(opts) != 6 {
		t.Fatalf("writer options = %d, want 6 (ADC scope, default inflight requests/bytes, keepalive, gzip, user-agent)", len(opts))
	}
}

func TestWriterClientOptionsStreamPoolUsesDedicatedConnections(t *testing.T) {
	cfg := validConfig()
	cfg.Write.EnableMultiplexing = true
	cfg.Write.StreamPoolSize = 8
	cfg.Write.ConnectionPoolSize = 4
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	opts, err := e.writerClientOptions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// 1 ADC scope + 2 default inflight options + 1 gRPC connection pool (max(4,8)=8) + 1 user-agent = 5 (no WithMultiplexing).
	if len(opts) != 5 {
		t.Fatalf("stream pool writer options = %d, want 5 (ADC scope, default inflight requests/bytes, connection pool without multiplexing, user-agent)", len(opts))
	}

	clientUsesMultiplex := func(t *testing.T, poolSize int) bool {
		t.Helper()
		c := validConfig()
		c.Endpoint.URL = "localhost:9050"
		c.Endpoint.Insecure = true
		c.Endpoint.WithoutAuthentication = true
		c.Write.EnableMultiplexing = true
		c.Write.StreamPoolSize = poolSize
		c.Write.ConnectionPoolSize = 4
		se := newTestSignalExporter(c, c.Traces.Table, schema.SpansTableSchema())
		wopts, werr := se.writerClientOptions(context.Background())
		if werr != nil {
			t.Fatal(werr)
		}
		client, cerr := newManagedWriterClient(context.Background(), c.Project, wopts...)
		if cerr != nil {
			t.Fatal(cerr)
		}
		defer func() { _ = client.Close() }()
		cfgVal := reflect.ValueOf(client).Elem().FieldByName("cfg").Elem()
		if gotBytes := cfgVal.FieldByName("defaultInflightBytes").Int(); gotBytes != int64(c.Write.MaxInflightBytes) {
			t.Fatalf("stream_pool_size=%d defaultInflightBytes = %d, want full MaxInflightBytes %d",
				poolSize, gotBytes, c.Write.MaxInflightBytes)
		}
		return cfgVal.FieldByName("useMultiplex").Bool()
	}
	if clientUsesMultiplex(t, 8) {
		t.Fatal("stream_pool_size=8 with enable_multiplexing=true constructed a multiplexed client, want dedicated connections (useMultiplex=false)")
	}
	if !clientUsesMultiplex(t, 1) {
		t.Fatal("stream_pool_size=1 with enable_multiplexing=true constructed a non-multiplexed client, want useMultiplex=true")
	}
}

func TestMetadataScopesAreLeastPrivilege(t *testing.T) {
	cfg := validConfig()
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
	if got := e.metadataScopes(); !equalStrings(got, []string{scopeRead}) {
		t.Fatalf("creation disabled scopes = %v, want readonly", got)
	}

	cfg.AutoCreate.Dataset = true
	if got := e.metadataScopes(); !equalStrings(got, []string{bigqueryapi.BigqueryScope}) {
		t.Fatalf("dataset creation scopes = %v, want admin", got)
	}
	cfg.AutoCreate.Dataset = false
	cfg.AutoCreate.Tables = true
	if got := e.metadataScopes(); !equalStrings(got, []string{bigqueryapi.BigqueryScope}) {
		t.Fatalf("table creation scopes = %v, want admin", got)
	}
	cfg.AutoCreate.Tables = false
	cfg.AutoCreate.SearchIndexes = true
	if got := e.metadataScopes(); !equalStrings(got, []string{bigqueryapi.BigqueryScope}) {
		t.Fatalf("search index creation scopes = %v, want admin", got)
	}
	cfg.AutoCreate.SearchIndexes = false
	cfg.AutoCreate.CompanionTVFs = true
	if got := e.metadataScopes(); !equalStrings(got, []string{bigqueryapi.BigqueryScope}) {
		t.Fatalf("companion TVF creation scopes = %v, want admin", got)
	}
}

func TestPrepareDestinationAppliesPartitionLifecycleOptions(t *testing.T) {
	cfg := validConfig()
	cfg.AutoCreate.Tables = true
	cfg.Traces.PartitionExpirationDays = 14
	cfg.Traces.RequirePartitionFilter = true
	cfg.Quarantine.Enabled = true
	cfg.Quarantine.PartitionExpirationDays = 7
	cfg.Quarantine.RequirePartitionFilter = true
	admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatal(err)
	}
	spansMD := admin.createdTables[cfg.Traces.Table]
	if spansMD == nil || spansMD.TimePartitioning == nil {
		t.Fatalf("spans table metadata = %#v, want TimePartitioning", spansMD)
	}
	if spansMD.TimePartitioning.Expiration != 14*24*time.Hour || !spansMD.RequirePartitionFilter {
		t.Errorf("spans TimePartitioning = %#v, RequirePartitionFilter = %v, want 14d expiration and true", spansMD.TimePartitioning, spansMD.RequirePartitionFilter)
	}
	quarantineMD := admin.createdTables[cfg.Quarantine.Table]
	if quarantineMD == nil || quarantineMD.TimePartitioning == nil {
		t.Fatalf("quarantine table metadata = %#v, want TimePartitioning", quarantineMD)
	}
	if quarantineMD.TimePartitioning.Expiration != 7*24*time.Hour || !quarantineMD.RequirePartitionFilter {
		t.Errorf("quarantine TimePartitioning = %#v, RequirePartitionFilter = %v, want 7d expiration and true", quarantineMD.TimePartitioning, quarantineMD.RequirePartitionFilter)
	}

	cfgZero := validConfig()
	cfgZero.AutoCreate.Tables = true
	cfgZero.Quarantine.Enabled = true
	cfgZero.Quarantine.PartitionExpirationDays = 0
	adminZero := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
	eZero := newTestSignalExporter(cfgZero, cfgZero.Traces.Table, schema.SpansTableSchema())
	if err := eZero.prepareDestination(context.Background(), adminZero); err != nil {
		t.Fatal(err)
	}
	zeroQMD := adminZero.createdTables[cfgZero.Quarantine.Table]
	if zeroQMD == nil || zeroQMD.TimePartitioning == nil {
		t.Fatalf("zero-expiration quarantine table metadata = %#v, want TimePartitioning", zeroQMD)
	}
	if zeroQMD.TimePartitioning.Expiration != 0 {
		t.Errorf("zero-expiration quarantine TimePartitioning.Expiration = %v, want 0", zeroQMD.TimePartitioning.Expiration)
	}
}

func TestPrepareDestinationReconcilesAdditiveSchemaWithETag(t *testing.T) {
	full := testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())
	var withoutObjectRefs bq.Schema
	for _, f := range full {
		if f.Name == "object_refs" {
			continue
		}
		withoutObjectRefs = append(withoutObjectRefs, f)
	}

	t.Run("auto_create.tables enabled patches schema in place with ETag", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata:   &bq.TableMetadata{Schema: withoutObjectRefs, ETag: "etag-42"},
			createViewErr:   alreadyExists(),
		}
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed: %v", err)
		}
		upd, ok := admin.updatedTables[cfg.Traces.Table]
		if !ok || upd.Schema == nil {
			t.Fatalf("updatedTables[%q] = %#v, want additive schema update", cfg.Traces.Table, upd)
		}
		if got := admin.updatedETags[cfg.Traces.Table]; got != "etag-42" {
			t.Errorf("updatedETags[%q] = %q, want etag-42", cfg.Traces.Table, got)
		}
		if err := validateSchemaOf(&bq.TableMetadata{Schema: upd.Schema}, schema.SpansTableSchema(), "reconciled"); err != nil {
			t.Errorf("reconciled schema fails full validation: %v", err)
		}
	})

	t.Run("auto_create.tables disabled fails with clear instruction", func(t *testing.T) {
		cfg := validConfig()
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata:   &bq.TableMetadata{Schema: withoutObjectRefs, ETag: "etag-42"},
		}
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

		err := e.prepareDestination(context.Background(), admin)
		if err == nil || !strings.Contains(err.Error(), "object_refs is missing") {
			t.Fatalf("error = %v, want missing column reported when auto_create.tables is disabled", err)
		}
		if _, ok := admin.updatedTables[cfg.Traces.Table]; ok {
			t.Error("table must not be patched when auto_create.tables is disabled")
		}
	})
}

// TestPrepareDestinationKeepsPolicyTagsThroughSchemaReconcile runs the
// additive schema update over the REST wire against the fake, which stores
// an update's schema exactly as sent. A table that lacks a column gets it
// with every existing policy tag sent back, and a restart against the
// completed schema writes nothing.
func TestPrepareDestinationKeepsPolicyTagsThroughSchemaReconcile(t *testing.T) {
	const tag = "projects/my-project/locations/us/taxonomies/1/policyTags/2"
	defaults := validConfig()
	for _, tc := range []struct {
		name         string
		table        string
		tableSchema  *storagepb.TableSchema
		signalTable  string
		signalSchema *storagepb.TableSchema
		quarantine   bool
		drop         string
		tagged       []string
	}{
		{
			name:         "otel_spans",
			table:        defaults.Traces.Table,
			tableSchema:  schema.SpansTableSchema(),
			signalTable:  defaults.Traces.Table,
			signalSchema: schema.SpansTableSchema(),
			drop:         "object_refs.details",
			tagged:       []string{"status.message", "object_refs.uri"},
		},
		{
			name:         "otel_logs",
			table:        defaults.Logs.Table,
			tableSchema:  schema.LogsTableSchema(),
			signalTable:  defaults.Logs.Table,
			signalSchema: schema.LogsTableSchema(),
			drop:         "insert_id",
			tagged:       []string{"severity_text"},
		},
		{
			name:         "otel_metrics",
			table:        defaults.Metrics.Table,
			tableSchema:  schema.MetricsTableSchema(),
			signalTable:  defaults.Metrics.Table,
			signalSchema: schema.MetricsTableSchema(),
			drop:         "scope_schema_url",
			tagged:       []string{"metric_description"},
		},
		{
			// Whichever signal starts prepares the quarantine table. Here the
			// spans exporter does, after creating its own table.
			name:         "otel_quarantine",
			table:        defaults.Quarantine.Table,
			tableSchema:  schema.QuarantineTableSchema(),
			signalTable:  defaults.Traces.Table,
			signalSchema: schema.SpansTableSchema(),
			quarantine:   true,
			drop:         "exporter_instance",
			tagged:       []string{"raw_payload", "error_message"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := bqfake.NewServer(t)
			wireFakeHooks(t, srv)
			ctx := context.Background()
			cfg := validConfig()
			cfg.AutoCreate.Tables = true
			cfg.Quarantine.Enabled = tc.quarantine
			admin, err := newDestinationAdmin(ctx, cfg.Project, cfg.Dataset)
			if err != nil {
				t.Fatalf("newDestinationAdmin: %v", err)
			}
			t.Cleanup(func() { _ = admin.Close() })

			// The table predates one column and has policy tags on some of
			// the columns it does have.
			srv.SeedDataset(cfg.Project, cfg.Dataset, "US")
			seeded := withoutBigQueryField(t, testsupport.MustBigQuerySchema(t, tc.tableSchema), tc.drop)
			wantTags := make(map[string][]string, len(tc.tagged))
			for _, path := range tc.tagged {
				bigQueryFieldAt(t, seeded, path).PolicyTags = &bq.PolicyTagList{Names: []string{tag}}
				wantTags[path] = []string{tag}
			}
			if err := admin.CreateTable(ctx, tc.table, &bq.TableMetadata{Schema: seeded}); err != nil {
				t.Fatalf("creating the tagged %s: %v", tc.table, err)
			}
			fakeTable := func() *bigqueryapi.Table {
				t.Helper()
				tbl, ok := srv.Table(cfg.Project, cfg.Dataset, tc.table)
				if !ok {
					t.Fatalf("%s does not exist", tc.table)
				}
				return tbl
			}
			start := func() {
				t.Helper()
				e := newTestSignalExporter(cfg, tc.signalTable, tc.signalSchema)
				if err := e.prepareDestination(ctx, admin); err != nil {
					t.Fatalf("prepareDestination: %v", err)
				}
			}
			seededETag := fakeTable().Etag

			// The first start adds the missing column and sends every
			// existing policy tag back with the rest of the schema.
			start()
			updated := fakeTable()
			if updated.Etag == seededETag {
				t.Fatalf("%s kept ETag %s, want the missing column %s added", tc.table, seededETag, tc.drop)
			}
			if restFieldAt(updated.Schema.Fields, tc.drop) == nil {
				t.Errorf("%s still lacks %s after the schema update", tc.table, tc.drop)
			}
			if got := restPolicyTagsByPath(updated.Schema.Fields); !maps.EqualFunc(got, wantTags, slices.Equal) {
				t.Errorf("policy tags after the schema update = %v, want %v", got, wantTags)
			}

			// A restart against the completed schema writes nothing, so
			// policy tags that want lacks never cause an update.
			start()
			restarted := fakeTable()
			if restarted.Etag != updated.Etag {
				t.Errorf("restart rewrote %s: ETag %s, want %s", tc.table, restarted.Etag, updated.Etag)
			}
			if got := restPolicyTagsByPath(restarted.Schema.Fields); !maps.EqualFunc(got, wantTags, slices.Equal) {
				t.Errorf("policy tags after a restart = %v, want %v", got, wantTags)
			}
		})
	}
}

// withoutBigQueryField returns s without the field at the dotted path, which
// must exist. The records on the way to it are copied, so s is unchanged.
func withoutBigQueryField(t *testing.T, s bq.Schema, path string) bq.Schema {
	t.Helper()
	name, rest, nested := strings.Cut(path, ".")
	out := make(bq.Schema, 0, len(s))
	found := false
	for _, f := range s {
		switch {
		case f.Name != name:
			out = append(out, f)
		case nested:
			copied := *f
			copied.Schema = withoutBigQueryField(t, f.Schema, rest)
			out = append(out, &copied)
			found = true
		default:
			found = true
		}
	}
	if !found {
		t.Fatalf("schema has no field %s", path)
	}
	return out
}

// bigQueryFieldAt returns the field at the dotted path of s, which must
// exist.
func bigQueryFieldAt(t *testing.T, s bq.Schema, path string) *bq.FieldSchema {
	t.Helper()
	name, rest, nested := strings.Cut(path, ".")
	for _, f := range s {
		if f.Name != name {
			continue
		}
		if !nested {
			return f
		}
		return bigQueryFieldAt(t, f.Schema, rest)
	}
	t.Fatalf("schema has no field %s", path)
	return nil
}

// restFieldAt returns the field at the dotted path of fields, or nil if
// there is none.
func restFieldAt(fields []*bigqueryapi.TableFieldSchema, path string) *bigqueryapi.TableFieldSchema {
	name, rest, nested := strings.Cut(path, ".")
	for _, f := range fields {
		if f.Name != name {
			continue
		}
		if !nested {
			return f
		}
		return restFieldAt(f.Fields, rest)
	}
	return nil
}

// restPolicyTagsByPath maps the dotted path of every field that carries
// policy tags, nested fields included, to the tag names.
func restPolicyTagsByPath(fields []*bigqueryapi.TableFieldSchema) map[string][]string {
	out := make(map[string][]string)
	var walk func(prefix string, fields []*bigqueryapi.TableFieldSchema)
	walk = func(prefix string, fields []*bigqueryapi.TableFieldSchema) {
		for _, f := range fields {
			if f.PolicyTags != nil {
				out[prefix+f.Name] = f.PolicyTags.Names
			}
			walk(prefix+f.Name+".", f.Fields)
		}
	}
	walk("", fields)
	return out
}

func TestPrepareDestinationCreatesSearchIndexesWhenEnabled(t *testing.T) {
	for _, tc := range []struct {
		name        string
		table       string
		tableSchema *storagepb.TableSchema
		wantDDL     string
	}{
		{
			name:        "traces",
			table:       defaultSpansTable,
			tableSchema: schema.SpansTableSchema(),
			wantDDL:     fmt.Sprintf(schema.SpansSearchIndexDDL, "my-project", "otel", defaultSpansTable),
		},
		{
			name:        "logs",
			table:       defaultLogsTable,
			tableSchema: schema.LogsTableSchema(),
			wantDDL:     fmt.Sprintf(schema.LogsSearchIndexDDL, "my-project", "otel", defaultLogsTable),
		},
		{
			name:        "metrics",
			table:       defaultMetricsTable,
			tableSchema: schema.MetricsTableSchema(),
			wantDDL:     fmt.Sprintf(schema.MetricsSearchIndexDDL, "my-project", "otel", defaultMetricsTable),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.AutoCreate.Tables = true
			cfg.AutoCreate.SearchIndexes = true
			admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
			e := newTestSignalExporter(cfg, tc.table, tc.tableSchema)

			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatalf("prepareDestination failed: %v", err)
			}
			if !equalStrings(admin.ranDDLs, []string{tc.wantDDL}) {
				t.Fatalf("ranDDLs = %v, want [%q]", admin.ranDDLs, tc.wantDDL)
			}
		})
	}

	t.Run("search index already exists is treated as idempotent", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.SearchIndexes = true
		admin := &fakeDestinationAdmin{
			datasetMetadata:  &bq.DatasetMetadata{},
			tableMetadataErr: notFound(),
			runDDLErr:        &googleapi.Error{Code: 400, Message: "Already exists: Search index idx_otel_metrics_search"},
		}
		e := newTestSignalExporter(cfg, defaultMetricsTable, schema.MetricsTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed on idempotent search index error: %v", err)
		}
	})

	t.Run("custom logs search_index uses BuildSearchIndexDDL", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.SearchIndexes = true
		cfg.Logs.SearchIndex = SearchIndexConfig{
			Columns:  []string{"trace_id", "body", "attributes"},
			Analyzer: schema.SearchAnalyzerLog,
		}
		admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
		e := newTestSignalExporter(cfg, defaultLogsTable, schema.LogsTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed: %v", err)
		}
		wantDDL := "\nCREATE SEARCH INDEX IF NOT EXISTS `otel_logs_search_idx`\nON `my-project.otel.otel_logs` (trace_id, body, attributes) OPTIONS (analyzer = 'LOG_ANALYZER');\n"
		if !equalStrings(admin.ranDDLs, []string{wantDDL}) {
			t.Fatalf("ranDDLs = %v, want [%q]", admin.ranDDLs, wantDDL)
		}
	})

	t.Run("NV-19 differently named existing search index logs WARN and succeeds", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.SearchIndexes = true
		cfg.Logs.SearchIndex = SearchIndexConfig{
			Columns:  []string{"trace_id", "body"},
			Analyzer: schema.SearchAnalyzerLog,
		}
		core, logs := observer.New(zap.WarnLevel)
		admin := &fakeDestinationAdmin{
			datasetMetadata:  &bq.DatasetMetadata{},
			tableMetadataErr: notFound(),
			runDDLErr: &googleapi.Error{
				Code:    stdhttp.StatusConflict,
				Message: "Already Exists: SearchIndex Table 'my-project:otel.otel_logs' already has 1 search index on it, so can't create a new search index.",
			},
		}
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, defaultLogsTable, schema.LogsTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination must warn and succeed on NV-19 duplicate search index, got err: %v", err)
		}
		warns := logs.FilterMessage("destination table already has a search index; leaving existing index untouched (create-only policy, BigQuery limit 1 index per table)").All()
		if len(warns) != 1 {
			t.Fatalf("WARN entries = %d, want 1 (all logs: %+v)", len(warns), logs.All())
		}
	})

	t.Run("NV-19 non-409 single-index-limit message without already-exists logs WARN and succeeds", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.SearchIndexes = true
		cfg.Logs.SearchIndex = SearchIndexConfig{
			Columns:  []string{"trace_id", "body"},
			Analyzer: schema.SearchAnalyzerLog,
		}
		core, logs := observer.New(zap.WarnLevel)
		admin := &fakeDestinationAdmin{
			datasetMetadata:  &bq.DatasetMetadata{},
			tableMetadataErr: notFound(),
			runDDLErr: &googleapi.Error{
				Code:    stdhttp.StatusBadRequest,
				Message: "Search index cannot be created because table my-project:otel.otel_logs already has 1 search index on it",
			},
		}
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, defaultLogsTable, schema.LogsTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination must warn and succeed on non-409 NV-19 message, got err: %v", err)
		}
		warns := logs.FilterMessage("destination table already has a search index; leaving existing index untouched (create-only policy, BigQuery limit 1 index per table)").All()
		if len(warns) != 1 {
			t.Fatalf("WARN entries = %d, want 1 (all logs: %+v)", len(warns), logs.All())
		}
	})
}

func TestReconcileTableSchemaRetriesOnPreconditionFailedAndLogsWarningOnIncompatibleSchema(t *testing.T) {
	fullSpans := testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())
	var withoutObjectRefs bq.Schema
	for _, f := range fullSpans {
		if f.Name == "object_refs" {
			continue
		}
		withoutObjectRefs = append(withoutObjectRefs, f)
	}

	t.Run("retries once on HTTP 412 Precondition Failed with refreshed ETag", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableResponses: []fakeTableMetadataResponse{
				{metadata: &bq.TableMetadata{Schema: withoutObjectRefs, ETag: "etag-stale"}},
				{metadata: &bq.TableMetadata{Schema: withoutObjectRefs, ETag: "etag-fresh"}},
			},
			createViewErr: alreadyExists(),
		}
		var updateCalls int
		admin.updateTableErr = &googleapi.Error{Code: stdhttp.StatusPreconditionFailed, Message: "Precondition Failed"}
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

		// Wrap admin so first UpdateTable returns 412 and second succeeds.
		retryingAdmin := &conditionalUpdateAdmin{
			fakeDestinationAdmin: admin,
			onUpdate: func(call int, etag string) error {
				updateCalls = call
				if call == 1 {
					if etag != "etag-stale" {
						t.Errorf("first UpdateTable etag = %q, want etag-stale", etag)
					}
					return &googleapi.Error{Code: stdhttp.StatusPreconditionFailed, Message: "Precondition Failed"}
				}
				if etag != "etag-fresh" {
					t.Errorf("second UpdateTable etag = %q, want etag-fresh", etag)
				}
				return nil
			},
		}

		if err := e.prepareDestination(context.Background(), retryingAdmin); err != nil {
			t.Fatalf("prepareDestination failed after 412 retry: %v", err)
		}
		if updateCalls != 2 {
			t.Fatalf("UpdateTable calls = %d, want 2", updateCalls)
		}
	})

	t.Run("logs warning when additive schema reconciliation is skipped due to incompatible type", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		incompatible := make(bq.Schema, len(withoutObjectRefs))
		for i, f := range withoutObjectRefs {
			cp := *f
			incompatible[i] = &cp
		}
		incompatible[0].Type = bq.StringFieldType

		core, recorded := observer.New(zap.WarnLevel)
		set := component.TelemetrySettings{Logger: zap.New(core)}
		e := newSignalExporter(set, cfg, cfg.Traces.Table, schema.SpansTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata:   &bq.TableMetadata{Schema: incompatible, ETag: "etag-1"},
		}
		if err := e.prepareDestination(context.Background(), admin); err == nil {
			t.Fatal("expected error for incompatible schema")
		}
		if recorded.FilterMessage("additive schema reconciliation skipped due to incompatible existing schema").Len() != 1 {
			t.Fatalf("expected warning log for skipped additive schema reconciliation, got %v", recorded.All())
		}
	})
}

type conditionalUpdateAdmin struct {
	*fakeDestinationAdmin
	calls    int
	onUpdate func(call int, etag string) error
}

func (c *conditionalUpdateAdmin) UpdateTable(ctx context.Context, id string, md bq.TableMetadataToUpdate, etag string) error {
	c.calls++
	_ = c.fakeDestinationAdmin.UpdateTable(ctx, id, md, etag)
	return c.onUpdate(c.calls, etag)
}

func TestPrepareDestinationAppliesGovernanceOptionsToDatasetTablesAndViews(t *testing.T) {
	cfg := validConfig()
	cfg.AutoCreate.Dataset = true
	cfg.AutoCreate.Tables = true
	cfg.AutoCreate.CompanionViews = true
	cfg.Quarantine.Enabled = true
	cfg.KMSKeyName = "projects/my-project/locations/us/keyRings/ring/cryptoKeys/default-key"
	cfg.Labels = map[string]string{
		"env":   "prod",
		"owner": "platform",
	}
	cfg.Logs.KMSKeyName = "projects/my-project/locations/us/keyRings/ring/cryptoKeys/logs-key"
	cfg.Logs.Labels = map[string]string{
		"owner":  "observability",
		"signal": "logs",
	}
	cfg.Logs.MaxStaleness = "15m"
	cfg.Quarantine.Labels = map[string]string{
		"tier": "quarantine",
	}
	cfg.Quarantine.MaxStaleness = "30m"

	admin := &fakeDestinationAdmin{
		datasetMetadataErr: notFound(),
		tableMetadataErr:   notFound(),
		tableMetadataByID: map[string]fakeTableMetadataResponse{
			defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
		},
	}
	e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())
	if err := e.prepareDestination(context.Background(), admin); err != nil {
		t.Fatalf("prepareDestination failed: %v", err)
	}

	if admin.createdDataset == nil || admin.createdDataset.DefaultEncryptionConfig == nil ||
		admin.createdDataset.DefaultEncryptionConfig.KMSKeyName != cfg.KMSKeyName {
		t.Fatalf("createdDataset DefaultEncryptionConfig = %#v, want KMSKeyName %q", admin.createdDataset, cfg.KMSKeyName)
	}
	if !maps.Equal(admin.createdDataset.Labels, cfg.Labels) {
		t.Errorf("createdDataset.Labels = %v, want %v", admin.createdDataset.Labels, cfg.Labels)
	}

	logsMD := admin.createdTables[cfg.Logs.Table]
	if logsMD == nil || logsMD.EncryptionConfig == nil || logsMD.EncryptionConfig.KMSKeyName != cfg.Logs.KMSKeyName {
		t.Fatalf("logs table EncryptionConfig = %#v, want %q", logsMD, cfg.Logs.KMSKeyName)
	}
	wantLogsLabels := map[string]string{"env": "prod", "owner": "observability", "signal": "logs"}
	wantLogsTableLabels := maps.Clone(wantLogsLabels)
	maps.Copy(wantLogsTableLabels, schema.ContractLabels(schema.ContractV1Candidate))
	if !maps.Equal(logsMD.Labels, wantLogsTableLabels) {
		t.Errorf("logs table Labels = %v, want %v", logsMD.Labels, wantLogsTableLabels)
	}
	if logsMD.MaxStaleness == nil || *logsMD.MaxStaleness != *bq.IntervalValueFromDuration(15 * time.Minute) {
		t.Errorf("logs table MaxStaleness = %v, want 15m", logsMD.MaxStaleness)
	}

	dedupMD := admin.createdTables[cfg.Logs.Table+"_dedup"]
	if dedupMD == nil || !maps.Equal(dedupMD.Labels, wantLogsLabels) {
		t.Errorf("dedup view Labels = %v, want %v", dedupMD, wantLogsLabels)
	}
	if dedupMD.EncryptionConfig != nil || dedupMD.MaxStaleness != nil {
		t.Errorf("dedup view must not set EncryptionConfig (%v) or MaxStaleness (%v)", dedupMD.EncryptionConfig, dedupMD.MaxStaleness)
	}
	compMD := admin.createdTables[schema.GenAILogsViewName]
	if compMD == nil || !maps.Equal(compMD.Labels, wantLogsLabels) {
		t.Errorf("companion view Labels = %v, want %v", compMD, wantLogsLabels)
	}
	if compMD.EncryptionConfig != nil || compMD.MaxStaleness != nil {
		t.Errorf("companion view must not set EncryptionConfig (%v) or MaxStaleness (%v)", compMD.EncryptionConfig, compMD.MaxStaleness)
	}

	qMD := admin.createdTables[cfg.Quarantine.Table]
	if qMD == nil || qMD.EncryptionConfig == nil || qMD.EncryptionConfig.KMSKeyName != cfg.KMSKeyName {
		t.Fatalf("quarantine table EncryptionConfig = %#v, want fallback %q", qMD, cfg.KMSKeyName)
	}
	wantQLabels := map[string]string{"env": "prod", "owner": "platform", "tier": "quarantine"}
	maps.Copy(wantQLabels, schema.ContractLabels(schema.ContractV1Candidate))
	if !maps.Equal(qMD.Labels, wantQLabels) {
		t.Errorf("quarantine table Labels = %v, want %v", qMD.Labels, wantQLabels)
	}
	if qMD.MaxStaleness == nil || *qMD.MaxStaleness != *bq.IntervalValueFromDuration(30 * time.Minute) {
		t.Errorf("quarantine table MaxStaleness = %v, want 30m", qMD.MaxStaleness)
	}
}

func TestAuthenticationAndEndpointOptionsSupportEnterpriseCredentials(t *testing.T) {
	t.Run("credentials.json external_account with delegates, quota_project, universe_domain, and admin_url", func(t *testing.T) {
		cfg := validConfig()
		cfg.Credentials.JSON = `{
			"type": "external_account",
			"audience": "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
			"subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
			"token_url": "https://sts.googleapis.com/v1/token",
			"credential_source": {"file": "/var/run/secrets/token"}
		}`
		cfg.Credentials.ImpersonateServiceAccount = "writer@my-project.iam.gserviceaccount.com"
		cfg.Credentials.ImpersonateDelegates = []string{"delegate-1@my-project.iam.gserviceaccount.com"}
		cfg.Credentials.QuotaProject = "billing-project"
		cfg.Credentials.UniverseDomain = "apis-tpclp.goog"
		cfg.Endpoint.URL = "localhost:9050"
		cfg.Endpoint.AdminURL = "http://localhost:9051/bigquery/v2/"
		cfg.Endpoint.Insecure = true
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())

		metaOpts, err := e.metadataClientOptions(context.Background())
		if err != nil {
			t.Fatalf("metadataClientOptions failed: %v", err)
		}
		writerOpts, err := e.writerClientOptions(context.Background())
		if err != nil {
			t.Fatalf("writerClientOptions failed: %v", err)
		}
		// auth: TokenSource + Scopes + QuotaProject + UniverseDomain = 4; metadata adds AdminURL + UserAgent = 6; writer adds URL + transport + multiplexing + inflight requests + inflight bytes + pool + UserAgent = 11.
		if len(metaOpts) != 6 {
			t.Errorf("len(metaOpts) = %d, want 6", len(metaOpts))
		}
		if len(writerOpts) != 11 {
			t.Errorf("len(writerOpts) = %d, want 11", len(writerOpts))
		}
	})

	t.Run("credentials.json authorized_user and impersonated_service_account without target principal", func(t *testing.T) {
		for _, credJSON := range []string{
			`{"type":"authorized_user","client_id":"cid","client_secret":"csec","refresh_token":"rtok"}`,
			`{"type":"impersonated_service_account","service_account_impersonation_url":"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@p.iam.gserviceaccount.com:generateAccessToken","source_credentials":{"type":"authorized_user","client_id":"cid","client_secret":"csec","refresh_token":"rtok"}}`,
		} {
			cfg := validConfig()
			cfg.Credentials.JSON = configopaque.String(credJSON)
			e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
			opts, err := e.writerClientOptions(context.Background())
			if err != nil {
				t.Fatalf("writerClientOptions failed: %v", err)
			}
			if len(opts) != 7 {
				t.Errorf("len(opts) = %d, want 7 (TokenSource + Scopes + multiplexing + inflight requests + inflight bytes + pool + user-agent)", len(opts))
			}
		}
	})

	t.Run("credentials.json rejects unknown credential type", func(t *testing.T) {
		cfg := validConfig()
		cfg.Credentials.JSON = `{"type":"unknown_custom_type"}`
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
		if _, err := e.writerClientOptions(context.Background()); err == nil {
			t.Fatal("expected error for unknown credential type, got nil")
		}
	})
}

func clusteringFields(md *bq.TableMetadata) []string {
	if md.Clustering == nil {
		return nil
	}
	return md.Clustering.Fields
}

// mutateField returns a schema mutation that applies fn to the top-level
// field called name. If no field has that name the schema is left unchanged,
// so a drift test using it fails rather than passing vacuously.
func mutateField(name string, fn func(*bq.FieldSchema)) func(bq.Schema) {
	return func(s bq.Schema) {
		for _, f := range s {
			if f.Name == name {
				fn(f)
			}
		}
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

type roundTripFunc func(*stdhttp.Request) (*stdhttp.Response, error)

func (f roundTripFunc) RoundTrip(req *stdhttp.Request) (*stdhttp.Response, error) {
	return f(req)
}

func TestNewDestinationAdminAppliesAdminURL(t *testing.T) {
	var gotURL string
	origHTTP := newBigQueryHTTPClient
	t.Cleanup(func() { newBigQueryHTTPClient = origHTTP })
	newBigQueryHTTPClient = func(context.Context, ...option.ClientOption) (*stdhttp.Client, *stdhttp.Transport, error) {
		client := &stdhttp.Client{
			Transport: roundTripFunc(func(req *stdhttp.Request) (*stdhttp.Response, error) {
				gotURL = req.URL.String()
				return &stdhttp.Response{
					StatusCode: stdhttp.StatusOK,
					Header:     stdhttp.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{}`)),
				}, nil
			}),
		}
		return client, &stdhttp.Transport{}, nil
	}

	cfg := validConfig()
	cfg.Endpoint.AdminURL = "https://private.example.test/bigquery/v2/"
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
	metaOpts, err := e.metadataClientOptions(context.Background())
	if err != nil {
		t.Fatalf("metadataClientOptions() error = %v", err)
	}

	admin, err := newDestinationAdmin(context.Background(), cfg.Project, cfg.Dataset, metaOpts...)
	if err != nil {
		t.Fatalf("newDestinationAdmin() error = %v", err)
	}
	defer func() { _ = admin.Close() }()

	if _, err := admin.DatasetMetadata(context.Background()); err != nil {
		t.Fatalf("DatasetMetadata() error = %v", err)
	}
	wantPrefix := "https://private.example.test/bigquery/v2/projects/my-project/datasets/otel"
	if !strings.HasPrefix(gotURL, wantPrefix) {
		t.Fatalf("DatasetMetadata request URL = %q, want prefix %q", gotURL, wantPrefix)
	}
}

func TestNewDestinationAdminAppliesUniverseDomain(t *testing.T) {
	origHTTP := newBigQueryHTTPClient
	t.Cleanup(func() { newBigQueryHTTPClient = origHTTP })
	newBigQueryHTTPClient = func(context.Context, ...option.ClientOption) (*stdhttp.Client, *stdhttp.Transport, error) {
		client := &stdhttp.Client{
			Transport: roundTripFunc(func(_ *stdhttp.Request) (*stdhttp.Response, error) {
				return &stdhttp.Response{
					StatusCode: stdhttp.StatusOK,
					Header:     stdhttp.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{}`)),
				}, nil
			}),
		}
		return client, &stdhttp.Transport{}, nil
	}

	cfg := validConfig()
	cfg.Credentials.UniverseDomain = "my-universe.goog"
	e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
	metaOpts, err := e.metadataClientOptions(context.Background())
	if err != nil {
		t.Fatalf("metadataClientOptions() error = %v", err)
	}

	admin, err := newDestinationAdmin(context.Background(), cfg.Project, cfg.Dataset, metaOpts...)
	if err != nil {
		t.Fatalf("newDestinationAdmin() error = %v", err)
	}
	defer func() { _ = admin.Close() }()

	if _, err := admin.DatasetMetadata(context.Background()); err != nil {
		t.Fatalf("DatasetMetadata() error = %v", err)
	}
}

func TestSignalExporterStartBoundsEachMetadataCallRatherThanWholeSequence(t *testing.T) {
	t.Run("cold start sequence exceeding single-call timeout succeeds when each call fits", func(t *testing.T) {
		originalAdmin := newDestinationAdmin
		originalWriter := newManagedWriterClient
		t.Cleanup(func() {
			newDestinationAdmin = originalAdmin
			newManagedWriterClient = originalWriter
		})

		admin := &fakeDestinationAdmin{
			datasetMetadataErr: notFound(),
			tableMetadataErr:   notFound(),
			perCallDelay:       15 * time.Millisecond,
		}
		newDestinationAdmin = func(
			context.Context, string, string, ...option.ClientOption,
		) (destinationAdmin, error) {
			return admin, nil
		}
		newManagedWriterClient = func(
			context.Context, string, ...option.ClientOption,
		) (*managedwriter.Client, error) {
			return &managedwriter.Client{}, nil
		}

		cfg := companionViewConfig()
		cfg.AutoCreate.Dataset = true
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionViews = true
		cfg.AutoCreate.SearchIndexes = true
		cfg.Quarantine.Enabled = true
		// 20+ sequential metadata/DDL calls * 15ms > 100ms total, but each
		// individual call takes 15ms < 100ms per-call timeout.
		cfg.TimeoutSettings.Timeout = 100 * time.Millisecond

		e := newSignalExporter(componentTelemetryForTest(), cfg, cfg.Traces.Table, schema.SpansTableSchema())
		if err := e.start(context.Background(), nil); err != nil {
			t.Fatalf("start() failed when cumulative cold-start duration exceeded per-call timeout: %v", err)
		}
		for _, viewName := range []string{schema.GenAIAgentTrajectoryViewName, schema.MCPToolUsageViewName} {
			if admin.createdTables[viewName] == nil {
				t.Fatalf("expected %s to be created during cold start", viewName)
			}
		}
		e.client = nil
		e.quarantineClient = nil
		if err := e.shutdown(context.Background()); err != nil {
			t.Fatalf("shutdown() error = %v", err)
		}
	})

	t.Run("blocking late view creation times out at per-call deadline", func(t *testing.T) {
		originalAdmin := newDestinationAdmin
		originalWriter := newManagedWriterClient
		t.Cleanup(func() {
			newDestinationAdmin = originalAdmin
			newManagedWriterClient = originalWriter
		})

		admin := &fakeDestinationAdmin{
			datasetMetadataErr: notFound(),
			tableMetadataErr:   notFound(),
			blockCreateByID: map[string]bool{
				schema.MCPToolUsageViewName: true,
			},
		}
		newDestinationAdmin = func(
			context.Context, string, string, ...option.ClientOption,
		) (destinationAdmin, error) {
			return admin, nil
		}
		newManagedWriterClient = func(
			context.Context, string, ...option.ClientOption,
		) (*managedwriter.Client, error) {
			t.Fatal("writer construction must not run after view creation times out")
			return nil, nil
		}

		cfg := companionViewConfig()
		cfg.AutoCreate.Dataset = true
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionViews = true
		cfg.TimeoutSettings.Timeout = 25 * time.Millisecond

		e := newSignalExporter(componentTelemetryForTest(), cfg, cfg.Traces.Table, schema.SpansTableSchema())
		started := time.Now()
		err := e.start(context.Background(), nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("start() error = %v, want %v", err, context.DeadlineExceeded)
		}
		if !strings.Contains(err.Error(), schema.MCPToolUsageViewName) {
			t.Fatalf("start() error = %q, want it to name %s", err, schema.MCPToolUsageViewName)
		}
		if elapsed := time.Since(started); elapsed > time.Second {
			t.Fatalf("blocking late view creation returned after %v, want < 1s", elapsed)
		}
	})

	t.Run("canceling Start ctx cancels an in-flight blocked metadata call", func(t *testing.T) {
		originalAdmin := newDestinationAdmin
		originalWriter := newManagedWriterClient
		t.Cleanup(func() {
			newDestinationAdmin = originalAdmin
			newManagedWriterClient = originalWriter
		})

		admin := &fakeDestinationAdmin{
			datasetMetadataErr: notFound(),
			tableMetadataErr:   notFound(),
			blockCreateByID: map[string]bool{
				schema.MCPToolUsageViewName: true,
			},
		}
		newDestinationAdmin = func(
			context.Context, string, string, ...option.ClientOption,
		) (destinationAdmin, error) {
			return admin, nil
		}
		newManagedWriterClient = func(
			context.Context, string, ...option.ClientOption,
		) (*managedwriter.Client, error) {
			t.Fatal("writer construction must not run after Start ctx is canceled")
			return nil, nil
		}

		cfg := companionViewConfig()
		cfg.AutoCreate.Dataset = true
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionViews = true
		cfg.TimeoutSettings.Timeout = 5 * time.Second

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			time.Sleep(25 * time.Millisecond)
			cancel()
		}()

		e := newSignalExporter(componentTelemetryForTest(), cfg, cfg.Traces.Table, schema.SpansTableSchema())
		started := time.Now()
		err := e.start(ctx, nil)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("start() error = %v, want %v", err, context.Canceled)
		}
		if !strings.Contains(err.Error(), schema.MCPToolUsageViewName) {
			t.Fatalf("start() error = %q, want it to name %s", err, schema.MCPToolUsageViewName)
		}
		if elapsed := time.Since(started); elapsed > time.Second {
			t.Fatalf("canceled Start ctx returned after %v, want < 1s", elapsed)
		}
	})
}

func TestRunDDLSetsJobReferenceLocation(t *testing.T) {
	run := func(t *testing.T, preloadMetadata bool) {
		t.Helper()
		var datasetGets int
		var jobLocations []string

		origHTTP := newBigQueryHTTPClient
		t.Cleanup(func() { newBigQueryHTTPClient = origHTTP })
		newBigQueryHTTPClient = func(context.Context, ...option.ClientOption) (*stdhttp.Client, *stdhttp.Transport, error) {
			client := &stdhttp.Client{
				Transport: roundTripFunc(func(req *stdhttp.Request) (*stdhttp.Response, error) {
					switch {
					case req.Method == stdhttp.MethodGet && strings.HasSuffix(req.URL.Path, "/projects/my-project/datasets/otel"):
						datasetGets++
						return &stdhttp.Response{
							StatusCode: stdhttp.StatusOK,
							Header:     stdhttp.Header{"Content-Type": []string{"application/json"}},
							Body:       io.NopCloser(strings.NewReader(`{"datasetReference":{"projectId":"my-project","datasetId":"otel"},"location":"EU"}`)),
						}, nil
					case req.Method == stdhttp.MethodPost && strings.HasSuffix(req.URL.Path, "/projects/my-project/jobs"):
						var payload struct {
							JobReference struct {
								Location string `json:"location"`
							} `json:"jobReference"`
						}
						if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
							return nil, err
						}
						jobLocations = append(jobLocations, payload.JobReference.Location)
						return &stdhttp.Response{
							StatusCode: stdhttp.StatusOK,
							Header:     stdhttp.Header{"Content-Type": []string{"application/json"}},
							Body:       io.NopCloser(strings.NewReader(`{"jobReference":{"projectId":"my-project","jobId":"job-1","location":"EU"},"status":{"state":"DONE"}}`)),
						}, nil
					case req.Method == stdhttp.MethodGet && strings.Contains(req.URL.Path, "/projects/my-project/jobs/"):
						if got := req.URL.Query().Get("location"); got != "EU" {
							return nil, fmt.Errorf("GET job location query = %q, want EU", got)
						}
						return &stdhttp.Response{
							StatusCode: stdhttp.StatusOK,
							Header:     stdhttp.Header{"Content-Type": []string{"application/json"}},
							Body:       io.NopCloser(strings.NewReader(`{"jobReference":{"projectId":"my-project","jobId":"job-1","location":"EU"},"status":{"state":"DONE"}}`)),
						}, nil
					default:
						return nil, fmt.Errorf("unexpected HTTP request %s %s", req.Method, req.URL.Path)
					}
				}),
			}
			return client, &stdhttp.Transport{}, nil
		}

		admin, err := newDestinationAdmin(context.Background(), "my-project", "otel", option.WithoutAuthentication())
		if err != nil {
			t.Fatalf("newDestinationAdmin() error = %v", err)
		}
		defer func() { _ = admin.Close() }()

		if preloadMetadata {
			if _, err := admin.DatasetMetadata(context.Background()); err != nil {
				t.Fatalf("DatasetMetadata() error = %v", err)
			}
		}
		if err := admin.RunDDL(context.Background(), "CREATE SEARCH INDEX idx ON otel.otel_spans(ALL COLUMNS)"); err != nil {
			t.Fatalf("RunDDL() error = %v", err)
		}
		if datasetGets != 1 {
			t.Errorf("dataset GET count = %d, want 1", datasetGets)
		}
		if !slices.Equal(jobLocations, []string{"EU"}) {
			t.Errorf("jobs.insert jobReference.location = %v, want [EU]", jobLocations)
		}
	}

	t.Run("uses cached dataset location", func(t *testing.T) { run(t, true) })
	t.Run("fetches dataset location when uncached", func(t *testing.T) { run(t, false) })
}

func TestValidateTableMetadataWarnsOnPartitioningOrClusteringDrift(t *testing.T) {
	const layoutWarnMsg = "existing destination table layout differs from canonical partitioning or clustering; queries over views may not prune partitions or clusters"

	type signalCase struct {
		name        string
		table       string
		tableSchema *storagepb.TableSchema
		wantPart    *bq.TimePartitioning
		wantCluster *bq.Clustering
	}
	signals := []signalCase{
		{
			name:        "spans",
			table:       defaultSpansTable,
			tableSchema: schema.SpansTableSchema(),
			wantPart:    &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: "start_time"},
			wantCluster: &bq.Clustering{Fields: []string{"service_name", "trace_id", "name"}},
		},
		{
			name:        "logs",
			table:       defaultLogsTable,
			tableSchema: schema.LogsTableSchema(),
			wantPart:    &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "timestamp"},
			wantCluster: &bq.Clustering{Fields: []string{"service_name", "trace_id", "severity_number"}},
		},
		{
			name:        "metrics",
			table:       defaultMetricsTable,
			tableSchema: schema.MetricsTableSchema(),
			wantPart:    &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "timestamp"},
			wantCluster: &bq.Clustering{Fields: []string{"service_name", "metric_name", "metric_type"}},
		},
	}

	for _, sig := range signals {
		t.Run(sig.name+"/canonical layout logs zero warnings", func(t *testing.T) {
			cfg := validConfig()
			core, logs := observer.New(zap.WarnLevel)
			e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, sig.table, sig.tableSchema)
			admin := &fakeDestinationAdmin{
				datasetMetadata: &bq.DatasetMetadata{},
				tableMetadata: &bq.TableMetadata{
					Schema:           testsupport.MustBigQuerySchema(t, sig.tableSchema),
					Labels:           schema.ContractLabels(schema.ContractV1Candidate),
					TimePartitioning: sig.wantPart,
					Clustering:       sig.wantCluster,
				},
			}
			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatalf("prepareDestination failed: %v", err)
			}
			if logs.Len() != 0 {
				t.Fatalf("expected 0 warnings for canonical layout, got %+v", logs.All())
			}
		})

		t.Run(sig.name+"/unpartitioned and unclustered table logs warning and allows startup", func(t *testing.T) {
			cfg := validConfig()
			core, logs := observer.New(zap.WarnLevel)
			e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, sig.table, sig.tableSchema)
			admin := &fakeDestinationAdmin{
				datasetMetadata: &bq.DatasetMetadata{},
				tableMetadata: &bq.TableMetadata{
					Schema: testsupport.MustBigQuerySchema(t, sig.tableSchema),
				},
			}
			if err := e.prepareDestination(context.Background(), admin); err != nil {
				t.Fatalf("layout drift must warn without failing startup: %v", err)
			}
			entries := logs.FilterMessage(layoutWarnMsg).All()
			if len(entries) != 1 {
				t.Fatalf("warning entries = %d, want 1 (all logs: %+v)", len(entries), logs.All())
			}
			fields := entries[0].ContextMap()
			if gotDest, _ := fields["destination"].(string); gotDest != "my-project.otel."+sig.table {
				t.Errorf("destination field = %q, want my-project.otel.%s", gotDest, sig.table)
			}
			diffs, _ := fields["differences"].([]any)
			var joined []string
			for _, d := range diffs {
				if s, ok := d.(string); ok {
					joined = append(joined, s)
				}
			}
			diffText := strings.Join(joined, "; ")
			if !strings.Contains(diffText, "time partitioning is missing (<none>)") || !strings.Contains(diffText, "clustering is missing") {
				t.Errorf("differences = %v, want missing partitioning (<none>) and missing clustering details", diffs)
			}
			if note, _ := fields["note"].(string); note != partitioningDriftNote+"; "+clusteringDriftNote {
				t.Errorf("note field = %q, want the partitioning note followed by the clustering note", note)
			}
		})
	}

	t.Run("spans/wrong partitioning type and wrong clustering order logs exact differences", func(t *testing.T) {
		cfg := validConfig()
		core, logs := observer.New(zap.WarnLevel)
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Traces.Table, schema.SpansTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				Schema:           testsupport.MustBigQuerySchema(t, schema.SpansTableSchema()),
				TimePartitioning: &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "start_time"},
				Clustering:       &bq.Clustering{Fields: []string{"trace_id", "service_name"}},
			},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("layout drift must warn without failing startup: %v", err)
		}
		entries := logs.FilterMessage(layoutWarnMsg).All()
		if len(entries) != 1 {
			t.Fatalf("warning entries = %d, want 1", len(entries))
		}
		diffs, _ := entries[0].ContextMap()["differences"].([]any)
		if len(diffs) != 2 {
			t.Fatalf("differences = %v, want 2 entries (partitioning and clustering)", diffs)
		}
		if note, _ := entries[0].ContextMap()["note"].(string); note != partitioningDriftNote+"; "+clusteringDriftNote {
			t.Errorf("note field = %q, want the partitioning note followed by the clustering note", note)
		}
	})

	// Only partitioning needs a new table: BigQuery can change the clustering
	// columns of an existing table in place, so the note must not send an
	// operator into a migration for clustering alone.
	t.Run("spans/clustering-only drift notes clustering can change in place without recreating the table", func(t *testing.T) {
		cfg := validConfig()
		core, logs := observer.New(zap.WarnLevel)
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Traces.Table, schema.SpansTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				Schema:           testsupport.MustBigQuerySchema(t, schema.SpansTableSchema()),
				Labels:           schema.ContractLabels(schema.ContractV1Candidate),
				TimePartitioning: &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: "start_time"},
				Clustering:       &bq.Clustering{Fields: []string{"trace_id", "service_name"}},
			},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("clustering drift must warn without failing startup: %v", err)
		}
		entries := logs.FilterMessage(layoutWarnMsg).All()
		if len(entries) != 1 {
			t.Fatalf("warning entries = %d, want 1 (all logs: %+v)", len(entries), logs.All())
		}
		fields := entries[0].ContextMap()
		diffs, _ := fields["differences"].([]any)
		if len(diffs) != 1 || diffs[0] != "clustering fields are [trace_id service_name], want [service_name trace_id name]" {
			t.Errorf("differences = %v, want only the clustering difference", diffs)
		}
		note, _ := fields["note"].(string)
		for _, want := range []string{
			"the exporter does not change the clustering of an existing table",
			"BigQuery can update clustering columns in place without recreating the table",
			"clusters data written after the update by the new columns",
		} {
			if !strings.Contains(note, want) {
				t.Errorf("note field = %q, want it to say %q", note, want)
			}
		}
		for _, unwanted := range []string{"partitioning", "recreate the table or copy", "recluster existing tables in place"} {
			if strings.Contains(note, unwanted) {
				t.Errorf("note field = %q for clustering-only drift, want no %q", note, unwanted)
			}
		}
	})

	t.Run("logs/partitioning-only drift notes partitioning needs a new table", func(t *testing.T) {
		cfg := validConfig()
		core, logs := observer.New(zap.WarnLevel)
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Logs.Table, schema.LogsTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				Schema:           testsupport.MustBigQuerySchema(t, schema.LogsTableSchema()),
				Labels:           schema.ContractLabels(schema.ContractV1Candidate),
				TimePartitioning: &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: "timestamp"},
				Clustering:       &bq.Clustering{Fields: []string{"service_name", "trace_id", "severity_number"}},
			},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("partitioning drift must warn without failing startup: %v", err)
		}
		entries := logs.FilterMessage(layoutWarnMsg).All()
		if len(entries) != 1 {
			t.Fatalf("warning entries = %d, want 1 (all logs: %+v)", len(entries), logs.All())
		}
		fields := entries[0].ContextMap()
		diffs, _ := fields["differences"].([]any)
		if len(diffs) != 1 || diffs[0] != "time partitioning is HOUR on timestamp, want DAY on timestamp" {
			t.Errorf("differences = %v, want only the partitioning difference", diffs)
		}
		note, _ := fields["note"].(string)
		for _, want := range []string{
			"BigQuery cannot change the time partitioning of an existing table",
			"recreate the table or copy its data into a new one",
		} {
			if !strings.Contains(note, want) {
				t.Errorf("note field = %q, want it to say %q", note, want)
			}
		}
		if strings.Contains(note, "clustering") {
			t.Errorf("note field = %q for partitioning-only drift, want no clustering advice", note)
		}
	})

	t.Run("logs/configured HOUR partitioning and custom clustering differ from existing DAY table notes both", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.Logs.PartitionGranularity = schema.PartitionGranularityHour
		cfg.Logs.Clustering = []string{"log_name", "service_name", "trace_id", "insert_id"}
		core, logs := observer.New(zap.WarnLevel)
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Logs.Table, schema.LogsTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				Schema:           testsupport.MustBigQuerySchema(t, schema.LogsTableSchema()),
				Labels:           schema.ContractLabels(schema.ContractV1Candidate),
				TimePartitioning: &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "timestamp"},
				Clustering:       &bq.Clustering{Fields: []string{"service_name", "trace_id", "severity_number"}},
			},
			createViewErr: alreadyExists(),
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination must warn rather than fail on existing table layout drift: %v", err)
		}
		entries := logs.FilterMessage(layoutWarnMsg).All()
		if len(entries) != 1 {
			t.Fatalf("warning entries = %d, want 1", len(entries))
		}
		note, _ := entries[0].ContextMap()["note"].(string)
		for _, want := range []string{
			"BigQuery cannot change the time partitioning of an existing table",
			"BigQuery can update clustering columns in place without recreating the table",
		} {
			if !strings.Contains(note, want) {
				t.Errorf("note field = %q, want it to say %q", note, want)
			}
		}
		if strings.Contains(note, "recluster existing tables in place") {
			t.Errorf("note field = %q, want no claim that clustering cannot change in place", note)
		}
	})

	t.Run("logs/auto_create creates HOUR-partitioned table with configured clustering", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.Logs.PartitionGranularity = schema.PartitionGranularityHour
		cfg.Logs.Clustering = []string{"log_name", "service_name", "trace_id", "insert_id"}
		admin := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
		e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed: %v", err)
		}
		created, ok := admin.createdTables[cfg.Logs.Table]
		if !ok || created == nil {
			t.Fatalf("createdTables = %+v, want entry for %q", admin.createdTables, cfg.Logs.Table)
		}
		if created.TimePartitioning == nil || created.TimePartitioning.Type != bq.HourPartitioningType {
			t.Errorf("created TimePartitioning = %+v, want HOUR", created.TimePartitioning)
		}
		if created.Clustering == nil || !equalStrings(created.Clustering.Fields, cfg.Logs.Clustering) {
			t.Errorf("created Clustering = %+v, want %v", created.Clustering, cfg.Logs.Clustering)
		}
	})

	t.Run("case-insensitive partitioning and clustering names match canonical layout", func(t *testing.T) {
		cfg := validConfig()
		core, logs := observer.New(zap.WarnLevel)
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Traces.Table, schema.SpansTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				Schema:           testsupport.MustBigQuerySchema(t, schema.SpansTableSchema()),
				Labels:           schema.ContractLabels(schema.ContractV1Candidate),
				TimePartitioning: &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: "START_TIME"},
				Clustering:       &bq.Clustering{Fields: []string{"SERVICE_NAME", "TRACE_ID", "NAME"}},
			},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed: %v", err)
		}
		if logs.Len() != 0 {
			t.Fatalf("expected 0 warnings for case-insensitive canonical layout, got %+v", logs.All())
		}
	})

	t.Run("ingestion-time actual and expected partitioning format symmetrically", func(t *testing.T) {
		wantIngestion := &bq.TableMetadata{
			TimePartitioning: &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: ""},
		}
		haveField := &bq.TableMetadata{
			TimePartitioning: &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "start_time"},
		}
		diffs, clustering := tableLayoutDifferences(wantIngestion, haveField)
		if len(diffs) != 1 || diffs[0] != "time partitioning is DAY on start_time, want HOUR on <ingestion-time>" || len(clustering) != 0 {
			t.Fatalf("partitioning diffs = %v, clustering diffs = %v, want symmetric <ingestion-time> want formatting and no clustering difference", diffs, clustering)
		}

		wantField := &bq.TableMetadata{
			TimePartitioning: &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: "start_time"},
		}
		haveIngestion := &bq.TableMetadata{
			TimePartitioning: &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: ""},
		}
		diffs, clustering = tableLayoutDifferences(wantField, haveIngestion)
		if len(diffs) != 1 || diffs[0] != "time partitioning is HOUR on <ingestion-time>, want HOUR on start_time" || len(clustering) != 0 {
			t.Fatalf("partitioning diffs = %v, clustering diffs = %v, want symmetric <ingestion-time> actual formatting and no clustering difference", diffs, clustering)
		}

		diffs, clustering = tableLayoutDifferences(wantField, &bq.TableMetadata{})
		if len(diffs) != 1 || diffs[0] != "time partitioning is missing (<none>), want HOUR on start_time" || len(clustering) != 0 {
			t.Fatalf("partitioning diffs = %v, clustering diffs = %v, want missing (<none>) formatting when actual is nil and no clustering difference", diffs, clustering)
		}
	})

	t.Run("partitioning and clustering differences are reported separately", func(t *testing.T) {
		want := &bq.TableMetadata{
			TimePartitioning: &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "timestamp"},
			Clustering:       &bq.Clustering{Fields: []string{"service_name", "trace_id"}},
		}
		partitioning, clustering := tableLayoutDifferences(want, &bq.TableMetadata{
			TimePartitioning: &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "timestamp"},
			Clustering:       &bq.Clustering{Fields: []string{"trace_id"}},
		})
		if len(partitioning) != 0 || !slices.Equal(clustering, []string{"clustering fields are [trace_id], want [service_name trace_id]"}) {
			t.Errorf("clustering-only drift = (%v, %v), want only the clustering difference", partitioning, clustering)
		}
		partitioning, clustering = tableLayoutDifferences(want, &bq.TableMetadata{
			TimePartitioning: &bq.TimePartitioning{Type: bq.HourPartitioningType, Field: "timestamp"},
			Clustering:       &bq.Clustering{Fields: []string{"service_name", "trace_id"}},
		})
		if !slices.Equal(partitioning, []string{"time partitioning is HOUR on timestamp, want DAY on timestamp"}) || len(clustering) != 0 {
			t.Errorf("partitioning-only drift = (%v, %v), want only the partitioning difference", partitioning, clustering)
		}
		for _, tc := range []struct {
			partitioning, clustering bool
			want                     string
		}{
			{false, false, ""},
			{true, false, partitioningDriftNote},
			{false, true, clusteringDriftNote},
			{true, true, partitioningDriftNote + "; " + clusteringDriftNote},
		} {
			if got := layoutDriftNote(tc.partitioning, tc.clustering); got != tc.want {
				t.Errorf("layoutDriftNote(%v, %v) = %q, want %q", tc.partitioning, tc.clustering, got, tc.want)
			}
		}
	})
}

func TestPrepareDestinationContractV1CandidateLabelsAndAdmission(t *testing.T) {
	t.Run("auto_create stamps otel_schema_* labels alongside customer labels on signal and quarantine tables", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Dataset = true
		cfg.AutoCreate.Tables = true
		cfg.Location = "US"
		cfg.Labels = map[string]string{"env": "prod"}
		cfg.Logs.Labels = map[string]string{"signal": "logs"}
		cfg.Quarantine.Enabled = true
		cfg.Quarantine.Table = defaultQuarantineTable
		cfg.Quarantine.Labels = map[string]string{"tier": "quarantine"}

		admin := &fakeDestinationAdmin{
			datasetMetadataErr: notFound(),
			tableMetadataErr:   notFound(),
		}
		e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination: %v", err)
		}

		logsMD := admin.createdTables[cfg.Logs.Table]
		if logsMD == nil {
			t.Fatalf("logs table was not created")
		}
		if logsMD.Labels["env"] != "prod" || logsMD.Labels["signal"] != "logs" ||
			logsMD.Labels[schema.LabelSchemaMajor] != "1" || logsMD.Labels[schema.LabelSchemaMinor] != "0" ||
			logsMD.Labels[schema.LabelSchemaPatch] != "0" || logsMD.Labels[schema.LabelSchemaVariant] != "default" {
			t.Fatalf("created logs table labels = %v", logsMD.Labels)
		}

		qMD := admin.createdTables[defaultQuarantineTable]
		if qMD == nil {
			t.Fatalf("quarantine table was not created")
		}
		if qMD.Labels["env"] != "prod" || qMD.Labels["tier"] != "quarantine" ||
			qMD.Labels[schema.LabelSchemaMajor] != "1" || qMD.Labels[schema.LabelSchemaMinor] != "0" ||
			qMD.Labels[schema.LabelSchemaPatch] != "0" || qMD.Labels[schema.LabelSchemaVariant] != "default" {
			t.Fatalf("created quarantine table labels = %v", qMD.Labels)
		}
	})

	t.Run("1.0.0 writer admits 1.0.0 table cleanly", func(t *testing.T) {
		cfg := validConfig()
		core, logs := observer.New(zap.WarnLevel)
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Logs.Table, schema.LogsTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				Schema:           testsupport.MustBigQuerySchema(t, schema.LogsTableSchema()),
				Labels:           schema.ContractLabels(schema.ContractV1),
				TimePartitioning: &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "timestamp"},
				Clustering:       &bq.Clustering{Fields: []string{"service_name", "trace_id", "severity_number"}},
			},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed on 1.0.0 table: %v", err)
		}
		if logs.Len() != 0 {
			t.Fatalf("unexpected warnings on 1.0.0 table: %+v", logs.All())
		}
	})

	t.Run("bidirectional 1.0.0 writer admits 0.3.0 candidate table with promotion warning", func(t *testing.T) {
		cfg := validConfig()
		core, logs := observer.New(zap.WarnLevel)
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Logs.Table, schema.LogsTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				FullID:           "my-project:otel.otel_logs",
				Schema:           testsupport.MustBigQuerySchema(t, schema.LogsTableSchema()),
				Labels:           schema.ContractLabels(schema.ContractV0Alpha3Candidate),
				TimePartitioning: &bq.TimePartitioning{Type: bq.DayPartitioningType, Field: "timestamp"},
				Clustering:       &bq.Clustering{Fields: []string{"service_name", "trace_id", "severity_number"}},
			},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed on 0.3.0 candidate table: %v", err)
		}
		if logs.Len() != 1 {
			t.Fatalf("got %d warnings on 0.3.0 candidate table, want 1: %+v", logs.Len(), logs.All())
		}
		entry := logs.All()[0]
		if !strings.Contains(entry.Message, "bq update --set_label") || !strings.Contains(entry.Message, "'my-project:otel.otel_logs'") {
			t.Fatalf("promotion warning message = %q, want bq update command for 'my-project:otel.otel_logs'", entry.Message)
		}
		if got := entry.ContextMap()["destination"]; got != "destination table my-project.otel.otel_logs" {
			t.Fatalf("promotion warning destination = %v, want %q", got, "destination table my-project.otel.otel_logs")
		}
	})

	t.Run("v0alpha2 table rejected with actionable migration link", func(t *testing.T) {
		cfg := validConfig()
		e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())
		v0a2Schema := append(
			testsupport.MustBigQuerySchema(t, schema.LogsTableSchema()),
			&bq.FieldSchema{Name: "attributes_schema", Type: bq.JSONFieldType},
			&bq.FieldSchema{Name: "record_fingerprint", Type: bq.StringFieldType},
			&bq.FieldSchema{Name: "schema_version", Type: bq.StringFieldType, Required: true},
		)
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				Schema: v0a2Schema,
			},
		}
		err := e.prepareDestination(context.Background(), admin)
		if err == nil || !strings.Contains(err.Error(), "docs/migration.md") {
			t.Fatalf("err = %v, want actionable error pointing to docs/migration.md", err)
		}
		if !strings.Contains(err.Error(), "legacy v0alpha2 column attributes_schema is present") {
			t.Fatalf("err = %v, want it to name the first legacy column, attributes_schema", err)
		}
	})

	// A labelled v0alpha3 table may carry extra NULLABLE customer columns whose
	// names only resemble retired v0alpha2 ones; startup must admit it, and
	// additive reconciliation must still run on it.
	withCustomerColumns := func(t *testing.T) bq.Schema {
		t.Helper()
		s := testsupport.MustBigQuerySchema(t, schema.LogsTableSchema())
		mutateField("resource", func(f *bq.FieldSchema) {
			f.Schema = append(slices.Clone(f.Schema), &bq.FieldSchema{Name: "k8s_schema", Type: bq.JSONFieldType})
		})(s)
		return append(s,
			&bq.FieldSchema{Name: "tenant_schema", Type: bq.StringFieldType},
			&bq.FieldSchema{Name: "custom_struct", Type: bq.RecordFieldType, Schema: bq.Schema{
				{Name: "schema_version", Type: bq.StringFieldType},
				{Name: "payload_refs", Type: bq.StringFieldType, Repeated: true},
				{Name: "record_fingerprint", Type: bq.StringFieldType},
			}},
		)
	}

	t.Run("labelled v0alpha3 table with customer columns resembling v0alpha2 ones is admitted", func(t *testing.T) {
		cfg := validConfig()
		e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata: &bq.TableMetadata{
				Schema: withCustomerColumns(t),
				Labels: schema.ContractLabels(schema.ContractV1Candidate),
			},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination refused a labelled v0alpha3 table with extra NULLABLE customer columns: %v", err)
		}
	})

	t.Run("additive reconciliation skips only tables with a retired v0alpha2 column and names it", func(t *testing.T) {
		// Without the optional object_refs column, reconciliation has a column
		// to add, so an UpdateTable call shows that it ran.
		withoutObjectRefs := func(s bq.Schema) bq.Schema {
			return slices.DeleteFunc(s, func(f *bq.FieldSchema) bool { return f.Name == "object_refs" })
		}
		legacy := withoutObjectRefs(withCustomerColumns(t))
		mutateField("resource", func(f *bq.FieldSchema) {
			f.Schema = append(slices.Clone(f.Schema), &bq.FieldSchema{Name: "attributes_schema", Type: bq.JSONFieldType})
		})(legacy)
		for _, tc := range []struct {
			name        string
			schema      bq.Schema
			wantColumn  string
			wantUpdates int
		}{
			{name: "customer columns only", schema: withoutObjectRefs(withCustomerColumns(t)), wantUpdates: 1},
			{name: "retired resource.attributes_schema", schema: legacy, wantColumn: "resource.attributes_schema"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := validConfig()
				cfg.AutoCreate.Tables = true
				core, logs := observer.New(zap.WarnLevel)
				e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Logs.Table, schema.LogsTableSchema())
				admin := &fakeDestinationAdmin{}
				md := &bq.TableMetadata{Schema: tc.schema, Labels: schema.ContractLabels(schema.ContractV1Candidate), ETag: "etag-1"}
				if _, err := e.reconcileTableSchema(context.Background(), admin, cfg.Logs.Table, md, schema.LogsTableSchema(), "destination table my-project.otel.otel_logs"); err != nil {
					t.Fatalf("reconcileTableSchema: %v", err)
				}
				if len(admin.updates) != tc.wantUpdates {
					t.Fatalf("UpdateTable called %d times, want %d", len(admin.updates), tc.wantUpdates)
				}
				skipped := logs.FilterMessageSnippet("older v0alpha2 table shape").All()
				if tc.wantColumn == "" {
					if len(skipped) != 0 {
						t.Fatalf("reconciliation skipped a v0alpha3 table as v0alpha2: %v", logs.All())
					}
					return
				}
				if len(skipped) != 1 || skipped[0].ContextMap()["legacy_column"] != tc.wantColumn {
					t.Fatalf("skip warnings = %v, want one naming legacy_column=%s", logs.All(), tc.wantColumn)
				}
			})
		}
	})

	t.Run("GetTable PERMISSION_DENIED warns and defers when auto_create.tables is false", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = false
		core, logs := observer.New(zap.WarnLevel)
		e := newSignalExporter(component.TelemetrySettings{Logger: zap.New(core)}, cfg, cfg.Logs.Table, schema.LogsTableSchema())
		admin := &fakeDestinationAdmin{
			datasetMetadata:  &bq.DatasetMetadata{},
			tableMetadataErr: &googleapi.Error{Code: stdhttp.StatusForbidden, Message: "bigquery.tables.get denied"},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination should warn and defer on GetTable PERMISSION_DENIED with auto_create.tables=false, got: %v", err)
		}
		if logs.FilterMessageSnippet("deferring authorization").Len() == 0 {
			t.Fatalf("expected deferring authorization warning, got %v", logs.All())
		}
	})

	t.Run("REQUIRED to NULLABLE relaxation admitted while NULLABLE to REQUIRED rejected", func(t *testing.T) {
		cfg := validConfig()
		e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())
		v1Labels := schema.ContractLabels(schema.ContractV1Candidate)

		relaxedSchema := testsupport.MustBigQuerySchema(t, schema.LogsTableSchema())
		mutateField("time_unix_nano", func(f *bq.FieldSchema) { f.Required = false })(relaxedSchema)
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadata:   &bq.TableMetadata{Schema: relaxedSchema, Labels: v1Labels},
		}
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination rejected REQUIRED -> NULLABLE relaxation: %v", err)
		}

		tightenedSchema := testsupport.MustBigQuerySchema(t, schema.LogsTableSchema())
		mutateField("insert_id", func(f *bq.FieldSchema) { f.Required = true })(tightenedSchema)
		admin.tableMetadata = &bq.TableMetadata{Schema: tightenedSchema, Labels: v1Labels}
		err := e.prepareDestination(context.Background(), admin)
		if err == nil || !strings.Contains(err.Error(), "insert_id has mode REQUIRED, want NULLABLE") {
			t.Fatalf("err = %v, want insert_id mode tightening error", err)
		}
	})

	t.Run("createCompanionViews under ContractV1Candidate emits v1 SQL without dropped v0 columns", func(t *testing.T) {
		cfg := companionViewConfig()
		admin := &fakeDestinationAdmin{
			datasetMetadata:  &bq.DatasetMetadata{},
			tableMetadataErr: notFound(),
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				cfg.Logs.Table + "_dedup": {metadata: &bq.TableMetadata{Type: bq.ViewTable}},
			},
		}
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination: %v", err)
		}

		wantV1 := map[string]string{
			schema.SpansAsAllSpansViewName: fmt.Sprintf(schema.SpansAsAllSpansViewQuery, "my-project", "otel", cfg.Traces.Table),
			schema.GenAISpansViewName:      fmt.Sprintf(schema.GenAISpansViewQuery, "my-project", "otel", cfg.Traces.Table),
			schema.MCPSpansViewName:        fmt.Sprintf(schema.MCPSpansViewQuery, "my-project", "otel", cfg.Traces.Table),
			schema.GenAILogsViewName:       fmt.Sprintf(schema.GenAILogsViewQuery, "my-project", "otel", cfg.Logs.Table, cfg.Traces.Table),
		}
		for id, wantSQL := range wantV1 {
			md := admin.createdTables[id]
			if md == nil || md.ViewQuery != wantSQL {
				t.Fatalf("v1 companion view %s = %#v, want v1 ViewQuery", id, md)
			}
			if strings.Contains(md.ViewQuery, "payload_refs") || strings.Contains(md.ViewQuery, "attributes_schema") {
				t.Errorf("v1 companion view %s still references dropped v0alpha2 columns:\n%s", id, md.ViewQuery)
			}
		}
	})

	t.Run("auto_create pre-reconcile label guard never calls UpdateTable on incompatible labels or unlabeled v0alpha2", func(t *testing.T) {
		// Omit optional object_refs from a v1-shaped schema to confirm reconciliation
		// would otherwise have attempted an UpdateTable call if not blocked up front.
		partialV1Spans := testsupport.MustBigQuerySchema(t, schema.SpansTableSchema())
		partialV1Spans = slices.DeleteFunc(partialV1Spans, func(f *bq.FieldSchema) bool { return f.Name == "object_refs" })

		v0a2Spans := append(
			slices.Clone(partialV1Spans),
			&bq.FieldSchema{Name: "attributes_schema", Type: bq.JSONFieldType},
			&bq.FieldSchema{Name: "schema_version", Type: bq.StringFieldType, Required: true},
		)

		cases := []struct {
			name   string
			schema bq.Schema
			labels map[string]string
			want   string
		}{
			{
				name:   "variant lean",
				schema: partialV1Spans,
				labels: map[string]string{schema.LabelSchemaMajor: "0", schema.LabelSchemaMinor: "3", schema.LabelSchemaPatch: "0", schema.LabelSchemaVariant: "lean"},
				want:   "unsupported otel_schema_variant",
			},
			{
				name:   "major 2.0.0",
				schema: partialV1Spans,
				labels: map[string]string{schema.LabelSchemaMajor: "2", schema.LabelSchemaMinor: "0", schema.LabelSchemaPatch: "0", schema.LabelSchemaVariant: "default"},
				want:   "incompatible with writer",
			},
			{
				name:   "minor 0.2.0",
				schema: partialV1Spans,
				labels: map[string]string{schema.LabelSchemaMajor: "0", schema.LabelSchemaMinor: "2", schema.LabelSchemaPatch: "0", schema.LabelSchemaVariant: "default"},
				want:   "incompatible with writer",
			},
			{
				name:   "malformed major",
				schema: partialV1Spans,
				labels: map[string]string{schema.LabelSchemaMajor: "abc", schema.LabelSchemaMinor: "3", schema.LabelSchemaPatch: "0", schema.LabelSchemaVariant: "default"},
				want:   "invalid otel_schema_* labels",
			},
			{
				name:   "unlabeled v0alpha2 spans table missing object_refs",
				schema: v0a2Spans,
				labels: nil,
				want:   "docs/migration.md",
			},
		}

		for _, tc := range cases {
			t.Run("signal/"+tc.name, func(t *testing.T) {
				cfg := validConfig()
				cfg.AutoCreate.Tables = true
				admin := &fakeDestinationAdmin{
					datasetMetadata: &bq.DatasetMetadata{},
					tableMetadata:   &bq.TableMetadata{Schema: tc.schema, Labels: tc.labels, ETag: "etag-1"},
				}
				e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
				err := e.prepareDestination(context.Background(), admin)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("err = %v, want %q", err, tc.want)
				}
				if len(admin.updates) != 0 {
					t.Fatalf("UpdateTable called %d times (%+v), want 0", len(admin.updates), admin.updates)
				}
			})
		}

		t.Run("quarantine/incompatible labels with missing optional column", func(t *testing.T) {
			cfg := validConfig()
			cfg.AutoCreate.Tables = true
			cfg.Quarantine.Enabled = true
			cfg.Quarantine.Table = defaultQuarantineTable

			partialV1Q := testsupport.MustBigQuerySchema(t, schema.QuarantineTableSchema())
			partialV1Q = slices.DeleteFunc(partialV1Q, func(f *bq.FieldSchema) bool { return f.Name == "exporter_instance" })

			admin := &fakeDestinationAdmin{
				datasetMetadata: &bq.DatasetMetadata{},
				tableMetadataByID: map[string]fakeTableMetadataResponse{
					cfg.Logs.Table: {metadata: &bq.TableMetadata{
						Schema: testsupport.MustBigQuerySchema(t, schema.LogsTableSchema()),
						Labels: schema.ContractLabels(schema.ContractV1Candidate),
					}},
					defaultQuarantineTable: {metadata: &bq.TableMetadata{
						Schema: partialV1Q,
						Labels: map[string]string{
							schema.LabelSchemaMajor: "2", schema.LabelSchemaMinor: "0", schema.LabelSchemaPatch: "0", schema.LabelSchemaVariant: "default",
						},
						ETag: "q-etag-1",
					}},
				},
			}
			e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())
			err := e.prepareDestination(context.Background(), admin)
			if err == nil || !strings.Contains(err.Error(), "incompatible with writer") {
				t.Fatalf("err = %v, want incompatible with writer error", err)
			}
			if len(admin.updates) != 0 {
				t.Fatalf("UpdateTable called %d times (%+v), want 0", len(admin.updates), admin.updates)
			}
		})
	})
}

func TestPrepareDestinationCompanionTVFs(t *testing.T) {
	wantDDLs := schema.CompanionTVFDDLs("my-project", "otel", defaultSpansTable, defaultLogsTable)

	t.Run("disabled by default runs no TVF DDL", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionViews = true
		if cfg.AutoCreate.CompanionTVFs {
			t.Fatal("AutoCreate.CompanionTVFs should default to false")
		}
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultSpansTable:              {err: notFound()},
				defaultLogsTable + "_dedup":    {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
				defaultMetricsTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
			},
		}
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed: %v", err)
		}
		if len(admin.ranDDLs) != 0 {
			t.Fatalf("ranDDLs = %v, want none when companion_tvfs is false", admin.ranDDLs)
		}
	})

	t.Run("require_partition_filter skips unprunable views and creates all three companion TVFs", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionViews = true
		cfg.AutoCreate.CompanionTVFs = true
		cfg.Traces.RequirePartitionFilter = true
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() unexpected error: %v", err)
		}

		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultSpansTable:              {err: notFound()},
				defaultLogsTable + "_dedup":    {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
				defaultMetricsTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
			},
		}
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed: %v", err)
		}
		// Unprunable views must stay skipped while all three bounded TVFs are created.
		for _, skippedView := range []string{
			schema.GenAIAgentTrajectoryViewName,
			schema.GenAILogsViewName,
			schema.GenAIMetricExemplarsViewName,
		} {
			if _, created := admin.createdTables[skippedView]; created {
				t.Errorf("unprunable view %s should stay skipped when require_partition_filter is true", skippedView)
			}
		}
		wantOrder := []string{
			wantDDLs[schema.GenAIAgentTrajectoryTVFName],
			wantDDLs[schema.GenAILogsTVFName],
			wantDDLs[schema.GenAIMetricExemplarsTVFName],
		}
		if !equalStrings(admin.ranDDLs, wantOrder) {
			t.Fatalf("ranDDLs count=%d, want %d\ngot:  %v\nwant: %v", len(admin.ranDDLs), len(wantOrder), admin.ranDDLs, wantOrder)
		}
	})

	t.Run("traces single-signal creates trajectory TVF and skips missing peer TVFs with info", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionViews = true
		cfg.AutoCreate.CompanionTVFs = true
		cfg.Traces.RequirePartitionFilter = true

		core, logs := observer.New(zap.InfoLevel)
		admin := &fakeDestinationAdmin{
			datasetMetadata:  &bq.DatasetMetadata{},
			tableMetadataErr: notFound(),
		}
		e := newSignalExporter(
			component.TelemetrySettings{Logger: zap.New(core)},
			cfg, cfg.Traces.Table, schema.SpansTableSchema(),
		)
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("prepareDestination failed: %v", err)
		}
		want := []string{wantDDLs[schema.GenAIAgentTrajectoryTVFName]}
		if !equalStrings(admin.ranDDLs, want) {
			t.Fatalf("ranDDLs = %v, want only trajectory TVF", admin.ranDDLs)
		}
		if logs.FilterMessage("prerequisite view does not exist; skipping companion TVF until a later start").Len() != 2 {
			t.Fatalf("expected 2 info logs for skipped peer TVFs, got %+v", logs.All())
		}
	})

	t.Run("logs exporter creates tvf_gen_ai_logs once spans dedup view exists", func(t *testing.T) {
		// Peer missing: skips cleanly.
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionTVFs = true
		adminMissing := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
		e := newTestSignalExporter(cfg, cfg.Logs.Table, schema.LogsTableSchema())
		if err := e.prepareDestination(context.Background(), adminMissing); err != nil {
			t.Fatalf("prepareDestination (missing peer) failed: %v", err)
		}
		if len(adminMissing.ranDDLs) != 0 {
			t.Fatalf("ranDDLs = %v, want none while spans dedup view is absent", adminMissing.ranDDLs)
		}

		// Peer present: creates tvf_gen_ai_logs even with companion_views=false.
		adminPresent := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultLogsTable:             {err: notFound()},
				defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
			},
		}
		if err := e.prepareDestination(context.Background(), adminPresent); err != nil {
			t.Fatalf("prepareDestination (present peer) failed: %v", err)
		}
		want := []string{wantDDLs[schema.GenAILogsTVFName]}
		if !equalStrings(adminPresent.ranDDLs, want) {
			t.Fatalf("ranDDLs = %v, want %v", adminPresent.ranDDLs, want)
		}
	})

	t.Run("metrics exporter creates tvf_gen_ai_metric_exemplars when prerequisites exist", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionViews = true
		cfg.AutoCreate.CompanionTVFs = true
		cfg.Traces.RequirePartitionFilter = true

		// Without spans dedup view, TVF is skipped.
		adminNoSpans := &fakeDestinationAdmin{datasetMetadata: &bq.DatasetMetadata{}, tableMetadataErr: notFound()}
		e := newTestSignalExporter(cfg, cfg.Metrics.Table, schema.MetricsTableSchema())
		if err := e.prepareDestination(context.Background(), adminNoSpans); err != nil {
			t.Fatalf("prepareDestination (no spans) failed: %v", err)
		}
		if len(adminNoSpans.ranDDLs) != 0 {
			t.Fatalf("ranDDLs = %v, want none while spans dedup view is absent", adminNoSpans.ranDDLs)
		}

		// With spans dedup view present (and v_gen_ai_metrics ensured by companion_views), TVF is created.
		adminReady := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultMetricsTable:          {err: notFound()},
				defaultSpansTable:            {metadata: &bq.TableMetadata{RequirePartitionFilter: true}},
				defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
			},
		}
		if err := e.prepareDestination(context.Background(), adminReady); err != nil {
			t.Fatalf("prepareDestination (ready) failed: %v", err)
		}
		want := []string{wantDDLs[schema.GenAIMetricExemplarsTVFName]}
		if !equalStrings(adminReady.ranDDLs, want) {
			t.Fatalf("ranDDLs = %v, want %v", adminReady.ranDDLs, want)
		}

		// With companion_views=false, v_gen_ai_metrics is probed: absent skips, externally present creates.
		cfgNoViews := validConfig()
		cfgNoViews.AutoCreate.Tables = true
		cfgNoViews.AutoCreate.CompanionTVFs = true
		eNoViews := newTestSignalExporter(cfgNoViews, cfgNoViews.Metrics.Table, schema.MetricsTableSchema())

		adminMissingMetricsView := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultMetricsTable:          {err: notFound()},
				schema.GenAIMetricsViewName:  {err: notFound()},
				defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
			},
		}
		if err := eNoViews.prepareDestination(context.Background(), adminMissingMetricsView); err != nil {
			t.Fatalf("prepareDestination (no v_gen_ai_metrics) failed: %v", err)
		}
		if len(adminMissingMetricsView.ranDDLs) != 0 {
			t.Fatalf("ranDDLs = %v, want none when v_gen_ai_metrics is absent", adminMissingMetricsView.ranDDLs)
		}

		adminExternalMetricsView := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultMetricsTable:          {err: notFound()},
				schema.GenAIMetricsViewName:  {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
				defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
			},
		}
		if err := eNoViews.prepareDestination(context.Background(), adminExternalMetricsView); err != nil {
			t.Fatalf("prepareDestination (external v_gen_ai_metrics) failed: %v", err)
		}
		if !equalStrings(adminExternalMetricsView.ranDDLs, want) {
			t.Fatalf("ranDDLs = %v, want %v", adminExternalMetricsView.ranDDLs, want)
		}
	})

	t.Run("unreadable prerequisite warns and skips while context cancellation and DDL errors fail startup", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionTVFs = true

		core, logs := observer.New(zap.WarnLevel)
		adminUnreadable := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultLogsTable:             {err: notFound()},
				defaultSpansTable + "_dedup": {err: forbidden()},
			},
		}
		e := newSignalExporter(
			component.TelemetrySettings{Logger: zap.New(core)},
			cfg, cfg.Logs.Table, schema.LogsTableSchema(),
		)
		if err := e.prepareDestination(context.Background(), adminUnreadable); err != nil {
			t.Fatalf("unreadable prerequisite should warn and skip, got err: %v", err)
		}
		if len(adminUnreadable.ranDDLs) != 0 {
			t.Fatalf("ranDDLs = %v, want none on unreadable prerequisite", adminUnreadable.ranDDLs)
		}
		if logs.FilterMessage("prerequisite view metadata is unreadable; skipping companion TVF").Len() != 1 {
			t.Fatalf("expected 1 warn log for unreadable prerequisite, got %+v", logs.All())
		}

		adminCanceled := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultLogsTable:             {err: notFound()},
				defaultSpansTable + "_dedup": {err: context.DeadlineExceeded},
			},
		}
		if err := e.prepareDestination(context.Background(), adminCanceled); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("context error on prerequisite probe = %v, want context.DeadlineExceeded", err)
		}

		adminDDLErr := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultLogsTable:             {err: notFound()},
				defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
			},
			runDDLErr: forbidden(),
		}
		if err := e.prepareDestination(context.Background(), adminDDLErr); err == nil || !strings.Contains(err.Error(), schema.GenAILogsTVFName) {
			t.Fatalf("RunDDL error = %v, want error naming %s", err, schema.GenAILogsTVFName)
		}
	})

	t.Run("idempotent reconciliation on existing table and views runs CREATE OR REPLACE TABLE FUNCTION", func(t *testing.T) {
		cfg := validConfig()
		cfg.AutoCreate.Tables = true
		cfg.AutoCreate.CompanionTVFs = true
		cfg.Traces.RequirePartitionFilter = true

		spansMD := &bq.TableMetadata{
			Schema:                 testsupport.MustBigQuerySchema(t, schema.SpansTableSchema()),
			Labels:                 schema.ContractLabels(schema.ContractV1Candidate),
			RequirePartitionFilter: true,
		}
		admin := &fakeDestinationAdmin{
			datasetMetadata: &bq.DatasetMetadata{},
			tableMetadataByID: map[string]fakeTableMetadataResponse{
				defaultSpansTable:            {metadata: spansMD},
				defaultSpansTable + "_dedup": {metadata: &bq.TableMetadata{ViewQuery: fmt.Sprintf(schema.SpansDedupViewQuery, "my-project", "otel", defaultSpansTable)}},
				schema.GenAISpansViewName:    {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
				defaultLogsTable + "_dedup":  {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
				schema.GenAIMetricsViewName:  {metadata: &bq.TableMetadata{ViewQuery: "SELECT 1"}},
			},
			createErrByID: map[string]error{
				defaultSpansTable + "_dedup": alreadyExists(),
			},
		}
		e := newTestSignalExporter(cfg, cfg.Traces.Table, schema.SpansTableSchema())
		if err := e.prepareDestination(context.Background(), admin); err != nil {
			t.Fatalf("idempotent prepareDestination failed: %v", err)
		}
		wantOrder := []string{
			wantDDLs[schema.GenAIAgentTrajectoryTVFName],
			wantDDLs[schema.GenAILogsTVFName],
			wantDDLs[schema.GenAIMetricExemplarsTVFName],
		}
		if !equalStrings(admin.ranDDLs, wantOrder) {
			t.Fatalf("idempotent ranDDLs = %v, want %v", admin.ranDDLs, wantOrder)
		}
	})
}
