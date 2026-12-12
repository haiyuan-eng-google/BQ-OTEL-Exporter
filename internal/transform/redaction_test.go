// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package transform

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/redact"
)

// The secret below is long enough to cross the fake offloader's threshold on
// its own and distinctive enough that a substring search finds any leak.
const (
	leakedSecret  = "sk-live-0123456789abcdef0123456789abcdef0123456789abcdef"
	offloadCutoff = 64
	redactedMark  = "[REDACTED]"
)

// contentOffloader mimics the real offloader's contract closely enough to
// prove ordering: any string value longer than offloadCutoff is "uploaded"
// (recorded by the SHA-256 of its bytes, exactly as the GCS object key is
// derived) and replaced inline by a reference.
type contentOffloader struct {
	uploads map[string][]byte // sha256 hex -> uploaded bytes
}

func newContentOffloader() *contentOffloader {
	return &contentOffloader{uploads: map[string][]byte{}}
}

func (c *contentOffloader) offloadMap(m pcommon.Map, path string) []PayloadRef {
	var refs []PayloadRef
	for k, v := range m.All() {
		if v.Type() != pcommon.ValueTypeStr || len(v.Str()) <= offloadCutoff {
			continue
		}
		data := []byte(v.Str())
		sum := sha256.Sum256(data)
		key := hex.EncodeToString(sum[:])
		c.uploads[key] = append([]byte(nil), data...)
		v.SetStr("[offloaded]")
		refs = append(refs, PayloadRef{
			AttributePath: path + "." + k,
			ObjectRef:     ObjectRef{URI: "gs://bucket/" + key},
		})
	}
	return refs
}

func (c *contentOffloader) OffloadSpan(_ context.Context, span ptrace.Span, res pcommon.Resource, scope pcommon.InstrumentationScope) ([]PayloadRef, error) {
	var refs []PayloadRef
	refs = append(refs, c.offloadMap(res.Attributes(), "resource.attributes")...)
	refs = append(refs, c.offloadMap(scope.Attributes(), "instrumentation_scope.attributes")...)
	refs = append(refs, c.offloadMap(span.Attributes(), "attributes")...)
	return refs, nil
}

func (c *contentOffloader) OffloadLog(_ context.Context, lr plog.LogRecord, res pcommon.Resource, scope pcommon.InstrumentationScope) ([]PayloadRef, error) {
	var refs []PayloadRef
	refs = append(refs, c.offloadMap(res.Attributes(), "resource.attributes")...)
	refs = append(refs, c.offloadMap(scope.Attributes(), "instrumentation_scope.attributes")...)
	refs = append(refs, c.offloadMap(lr.Attributes(), "attributes")...)
	if lr.Body().Type() == pcommon.ValueTypeStr && len(lr.Body().Str()) > offloadCutoff {
		data := []byte(lr.Body().Str())
		sum := sha256.Sum256(data)
		key := hex.EncodeToString(sum[:])
		c.uploads[key] = append([]byte(nil), data...)
		lr.Body().SetStr("[offloaded]")
		refs = append(refs, PayloadRef{AttributePath: "body", ObjectRef: ObjectRef{URI: "gs://bucket/" + key}})
	}
	return refs, nil
}

func testRedactor(t *testing.T, logBody bool) *redact.Redactor {
	t.Helper()
	r, err := redact.New(redact.Config{
		BlockedKeys:          redact.DefaultBlockedKeys(),
		BlockedValuePatterns: []string{`sk-live-[0-9a-f]+`},
		MaskReplacement:      redactedMark,
		RedactLogBody:        logBody,
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// flattenRow renders every string and JSON column of a row (recursively
// through nested rows) so a substring search finds a leak anywhere.
func flattenRow(row Row) string {
	var b strings.Builder
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case Row:
			for _, k := range slices.Sorted(maps.Keys(x)) {
				b.WriteString(k)
				b.WriteByte('=')
				walk(x[k])
				b.WriteByte(';')
			}
		case []Row:
			for _, r := range x {
				walk(r)
			}
		case []byte:
			b.Write(x)
		default:
			fmt.Fprintf(&b, "%v", x)
		}
	}
	walk(row)
	return b.String()
}

func marshalTracesJSON(t *testing.T, td ptrace.Traces) string {
	t.Helper()
	b, err := (&ptrace.JSONMarshaler{}).MarshalTraces(td)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func marshalLogsJSON(t *testing.T, ld plog.Logs) string {
	t.Helper()
	b, err := (&plog.JSONMarshaler{}).MarshalLogs(ld)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func marshalMetricsJSON(t *testing.T, md pmetric.Metrics) string {
	t.Helper()
	b, err := (&pmetric.JSONMarshaler{}).MarshalMetrics(md)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestRedactionRunsBeforeOffloadAndFingerprint is the ordering gate for the
// redaction step. Each sub-test fails if redaction were moved after the
// stage it names.
func TestRedactionRunsBeforeOffloadAndFingerprint(t *testing.T) {
	t.Run("spans: offload sees redacted bytes and the object key hashes them", func(t *testing.T) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "checkout")
		span := validSpan(rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
		span.SetName("call_llm")
		// Oversized value whose middle carries a secret: value-pattern
		// redaction shrinks it but it stays above the offload cutoff, so the
		// offloader must receive the redacted form.
		prompt := strings.Repeat("prompt ", 20) + leakedSecret + strings.Repeat(" tail", 20)
		span.Attributes().PutStr("gen_ai.prompt", prompt)
		// Oversized value under a blocked key: key redaction collapses it to
		// the mask, which is below the cutoff, so it is never uploaded at all.
		span.Attributes().PutStr("authorization", "Bearer "+strings.Repeat("x", 200))
		before := marshalTracesJSON(t, td)

		off := newContentOffloader()
		opts := testOpts()
		opts.PayloadOffloader = off
		opts.Redactor = testRedactor(t, false)

		rows, rejects := SpanRows(td, opts)
		if len(rows) != 1 || len(rejects) != 0 {
			t.Fatalf("rows=%d rejects=%+v, want 1 row", len(rows), rejects)
		}
		if after := marshalTracesJSON(t, td); after != before {
			t.Fatal("caller's ptrace.Traces was mutated by SpanRows")
		}

		wantUploaded := strings.ReplaceAll(prompt, leakedSecret, redactedMark)
		wantSum := sha256.Sum256([]byte(wantUploaded))
		wantKey := hex.EncodeToString(wantSum[:])
		if len(off.uploads) != 1 {
			t.Fatalf("uploads = %d, want exactly the redacted prompt (authorization must shrink below the cutoff)", len(off.uploads))
		}
		got, ok := off.uploads[wantKey]
		if !ok {
			t.Fatalf("object key was not the SHA-256 of the redacted bytes; have keys %v", keysOf(off.uploads))
		}
		if strings.Contains(string(got), leakedSecret) || !strings.Contains(string(got), redactedMark) {
			t.Fatalf("uploaded bytes leak the secret: %q", got)
		}
		refs, _ := rows[0]["object_refs"].([]Row)
		var gotURI any
		if len(refs) == 1 {
			gotURI = refs[0]["uri"]
		}
		if gotURI != "gs://bucket/"+wantKey {
			t.Fatalf("object_refs = %#v, want one ref keyed by the redacted digest", rows[0]["object_refs"])
		}
		flat := flattenRow(rows[0])
		if strings.Contains(flat, leakedSecret) || strings.Contains(flat, "Bearer") {
			t.Fatalf("row leaks cleartext: %s", flat)
		}
	})

	t.Run("spans: key redaction shrinks an oversized value below max_value_bytes", func(t *testing.T) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "checkout")
		span := validSpan(rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
		span.Attributes().PutStr("api_key", strings.Repeat("k", 300))

		opts := testOpts()
		opts.Limits.MaxValueBytes = 128

		if _, rejects := SpanRows(td, opts); len(rejects) != 1 || rejects[0].Reason != ReasonValueSize {
			t.Fatalf("without redaction the span must be rejected for value_size, got %+v", rejects)
		}
		opts.Redactor = testRedactor(t, false)
		rows, rejects := SpanRows(td, opts)
		if len(rows) != 1 || len(rejects) != 0 {
			t.Fatalf("with redaction before limits the span must pass: rows=%d rejects=%+v", len(rows), rejects)
		}
		if got := asString(rows[0]["attributes"]); !strings.Contains(got, redactedMark) || strings.Contains(got, "kkk") {
			t.Fatalf("attributes = %s", got)
		}
	})

	t.Run("logs: insert_id derives from the redacted record", func(t *testing.T) {
		build := func() plog.Logs {
			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			rl.Resource().Attributes().PutStr("service.name", "checkout")
			lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
			lr.Attributes().PutStr("session_token", "tok-123")
			lr.Attributes().PutStr("note", "value "+leakedSecret)
			lr.Body().SetStr("body with " + leakedSecret + " inside")
			return ld
		}
		ld := build()
		before := marshalLogsJSON(t, ld)

		opts := testOpts()
		plain, _ := LogRows(build(), opts)

		opts.Redactor = testRedactor(t, true)
		rows, rejects := LogRows(ld, opts)
		if len(rows) != 1 || len(rejects) != 0 {
			t.Fatalf("rows=%d rejects=%+v", len(rows), rejects)
		}
		if marshalLogsJSON(t, ld) != before {
			t.Fatal("caller's plog.Logs was mutated by LogRows")
		}

		// Expected identity: what LogRows computes for a batch that was
		// already redacted before it arrived. If redaction ran after the
		// fingerprint, the row would instead carry plain's insert_id.
		expectedInput := build()
		opts.Redactor.RedactLogs(expectedInput)
		expected, _ := LogRows(expectedInput, testOpts())

		if rows[0]["insert_id"] != expected[0]["insert_id"] {
			t.Fatalf("insert_id = %v, want %v (digest of the redacted record)",
				rows[0]["insert_id"], expected[0]["insert_id"])
		}
		if rows[0]["insert_id"] == plain[0]["insert_id"] {
			t.Fatal("insert_id equals the cleartext digest: redaction ran after hashing")
		}
		flat := flattenRow(rows[0])
		if strings.Contains(flat, leakedSecret) || strings.Contains(flat, "tok-123") {
			t.Fatalf("row leaks cleartext: %s", flat)
		}
		if body := asString(rows[0]["body"]); !strings.Contains(body, redactedMark) {
			t.Fatalf("body = %s, want the mask (redact_log_body)", body)
		}
	})

	t.Run("logs: offload receives the redacted body", func(t *testing.T) {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", "checkout")
		lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
		body := strings.Repeat("log ", 30) + leakedSecret
		lr.Body().SetStr(body)

		off := newContentOffloader()
		opts := testOpts()
		opts.PayloadOffloader = off
		opts.Redactor = testRedactor(t, true)
		rows, rejects := LogRows(ld, opts)
		if len(rows) != 1 || len(rejects) != 0 {
			t.Fatalf("rows=%d rejects=%+v", len(rows), rejects)
		}
		wantSum := sha256.Sum256([]byte(strings.ReplaceAll(body, leakedSecret, redactedMark)))
		if _, ok := off.uploads[hex.EncodeToString(wantSum[:])]; !ok || len(off.uploads) != 1 {
			t.Fatalf("uploaded body was not the redacted one; keys %v", keysOf(off.uploads))
		}
	})

	t.Run("metrics: point_fingerprint derives from the redacted point", func(t *testing.T) {
		build := func() pmetric.Metrics {
			md := pmetric.NewMetrics()
			rm := md.ResourceMetrics().AppendEmpty()
			rm.Resource().Attributes().PutStr("service.name", "checkout")
			m := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
			m.SetName("gen_ai.client.token.usage")
			m.Metadata().PutStr("client_secret", "cs")
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
			dp.SetIntValue(7)
			dp.Attributes().PutStr("access_token", "at")
			dp.Attributes().PutStr("note", leakedSecret)
			dp.Exemplars().AppendEmpty().FilteredAttributes().PutStr("password", "pw")
			return md
		}
		md := build()
		before := marshalMetricsJSON(t, md)
		plain, _ := MetricRows(build(), testOpts())

		opts := testOpts()
		opts.Redactor = testRedactor(t, false)
		rows, rejects := MetricRows(md, opts)
		if len(rows) != 1 || len(rejects) != 0 {
			t.Fatalf("rows=%d rejects=%+v", len(rows), rejects)
		}
		if marshalMetricsJSON(t, md) != before {
			t.Fatal("caller's pmetric.Metrics was mutated by MetricRows")
		}
		expectedInput := build()
		opts.Redactor.RedactMetrics(expectedInput)
		expected, _ := MetricRows(expectedInput, testOpts())
		if rows[0]["point_fingerprint"] != expected[0]["point_fingerprint"] {
			t.Fatalf("point_fingerprint = %v, want %v", rows[0]["point_fingerprint"], expected[0]["point_fingerprint"])
		}
		if rows[0]["point_fingerprint"] == plain[0]["point_fingerprint"] {
			t.Fatal("point_fingerprint equals the cleartext fingerprint: redaction ran after hashing")
		}
		flat := flattenRow(rows[0])
		for _, leak := range []string{leakedSecret, `"at"`, `"cs"`, `"pw"`} {
			if strings.Contains(flat, leak) {
				t.Fatalf("row leaks %q: %s", leak, flat)
			}
		}
	})

	t.Run("quarantine: raw_payload and raw_attributes are redacted for all three signals", func(t *testing.T) {
		opts := quarantineOpts()
		opts.Redactor = testRedactor(t, true)

		// Spans: an invalid trace ID forces rejection.
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "checkout")
		rs.Resource().Attributes().PutStr("cloud.account.password", "acct-pw")
		sp := validSpan(rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
		sp.SetTraceID(pcommon.NewTraceIDEmpty())
		sp.Attributes().PutStr("authorization", "Bearer abc")
		sp.Attributes().PutStr("note", leakedSecret)
		sp.Events().AppendEmpty().Attributes().PutStr("x-api-key", "ev")
		tdBefore := marshalTracesJSON(t, td)
		_, spanRejects := SpanRows(td, opts)
		spanQ := SpanQuarantineRows(td, entriesFor(spanRejects), opts)
		if len(spanQ) != 1 {
			t.Fatalf("span quarantine rows = %d", len(spanQ))
		}
		if marshalTracesJSON(t, td) != tdBefore {
			t.Fatal("SpanQuarantineRows mutated the caller's batch")
		}
		assertQuarantineRedacted(t, "spans", spanQ[0], []string{leakedSecret, "Bearer abc", "acct-pw", `"ev"`})

		// Logs: a record with no timestamps still produces a row, so force a
		// rejection through a structural limit instead.
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", "checkout")
		lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
		lr.Attributes().PutStr("refresh_token", "rt")
		lr.Body().SetStr("body " + leakedSecret)
		for i := 0; i < opts.Limits.MaxAttributeCount+1; i++ {
			lr.Attributes().PutStr("k"+strconv.Itoa(i), "v")
		}
		_, logRejects := LogRows(ld, opts)
		if len(logRejects) != 1 {
			t.Fatalf("expected one log rejection, got %+v", logRejects)
		}
		logQ := LogQuarantineRows(ld, entriesFor(logRejects), opts)
		if len(logQ) != 1 {
			t.Fatalf("log quarantine rows = %d", len(logQ))
		}
		assertQuarantineRedacted(t, "logs", logQ[0], []string{leakedSecret, `"rt"`})

		// Metrics: a NaN-free but attribute-overflowing point.
		md := pmetric.NewMetrics()
		rm := md.ResourceMetrics().AppendEmpty()
		rm.Resource().Attributes().PutStr("service.name", "checkout")
		m := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
		m.SetName("g")
		m.Metadata().PutStr("id_token", "idt")
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
		dp.SetIntValue(1)
		dp.Attributes().PutStr("private_key", "pk")
		dp.Attributes().PutStr("note", leakedSecret)
		for i := 0; i < opts.Limits.MaxAttributeCount+1; i++ {
			dp.Attributes().PutStr("k"+strconv.Itoa(i), "v")
		}
		_, metricRejects := MetricRows(md, opts)
		if len(metricRejects) != 1 {
			t.Fatalf("expected one metric rejection, got %+v", metricRejects)
		}
		metricQ := MetricQuarantineRows(md, entriesFor(metricRejects), opts)
		if len(metricQ) != 1 {
			t.Fatalf("metric quarantine rows = %d", len(metricQ))
		}
		assertQuarantineRedacted(t, "metrics", metricQ[0], []string{leakedSecret, `"pk"`, `"idt"`})
	})

	t.Run("quarantine: the offloaded payload is the redacted one", func(t *testing.T) {
		opts := quarantineOpts()
		opts.Redactor = testRedactor(t, false)
		var uploaded []byte
		opts.QuarantinePayloadOffloader = func(_ context.Context, _ string, payload []byte) ObjectRef {
			uploaded = append([]byte(nil), payload...)
			return ObjectRef{URI: "gs://bucket/q.json"}
		}
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "checkout")
		sp := validSpan(rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
		sp.SetTraceID(pcommon.NewTraceIDEmpty())
		sp.Attributes().PutStr("password", "hunter2")
		_, rejects := SpanRows(td, opts)
		rows := SpanQuarantineRows(td, entriesFor(rejects), opts)
		if len(rows) != 1 || uploaded == nil {
			t.Fatalf("rows=%d uploaded=%v", len(rows), uploaded != nil)
		}
		if strings.Contains(string(uploaded), "hunter2") || !strings.Contains(string(uploaded), redactedMark) {
			t.Fatalf("quarantine offload received cleartext: %s", uploaded)
		}
	})
}

func assertQuarantineRedacted(t *testing.T, signal string, row Row, leaks []string) {
	t.Helper()
	if row["signal"] != signal {
		t.Fatalf("signal = %v, want %s", row["signal"], signal)
	}
	payload, _ := row["raw_payload"].(string)
	if payload == "" {
		t.Fatalf("%s: raw_payload is empty", signal)
	}
	attrs, _ := row["raw_attributes"].(string)
	for _, leak := range leaks {
		if strings.Contains(payload, leak) {
			t.Errorf("%s raw_payload leaks %q: %s", signal, leak, payload)
		}
		if strings.Contains(attrs, leak) {
			t.Errorf("%s raw_attributes leaks %q: %s", signal, leak, attrs)
		}
	}
	if !strings.Contains(payload, redactedMark) {
		t.Errorf("%s raw_payload carries no mask: %s", signal, payload)
	}
}

// asString renders a row column that may be a string or JSON bytes.
func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprintf("%v", x)
	}
}

func keysOf(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// TestRedactionNilRedactorIsZeroCost pins that an unset Redactor leaves the
// pipeline byte-for-byte identical, so enabling the option is the only way
// row content can change.
func TestRedactionNilRedactorIsZeroCost(t *testing.T) {
	td, _ := newTraces()
	with, _ := SpanRows(td, testOpts())
	opts := testOpts()
	opts.Redactor = nil
	without, _ := SpanRows(td, opts)
	if flattenRow(with[0]) != flattenRow(without[0]) {
		t.Fatal("nil Redactor changed row content")
	}
}

func buildDeepValueForTest(dst pcommon.Value, depth int, shape, leaf string) {
	cur := dst
	for level := 1; level < depth; level++ {
		if shape == "slice" || (shape == "mixed" && level%2 == 0) {
			cur = cur.SetEmptySlice().AppendEmpty()
		} else {
			cur = cur.SetEmptyMap().PutEmpty("k")
		}
	}
	cur.SetStr(leaf)
}

// otlpAnyValueJSONDepth returns the nesting depth of an OTLP/JSON AnyValue
// object using the same convention as Limits.MaxNestingDepth (scalar = 1,
// kvlistValue/arrayValue = 1 + max child depth).
func otlpAnyValueJSONDepth(v any) int {
	obj, ok := v.(map[string]any)
	if !ok {
		return 0
	}
	if kv, ok := obj["kvlistValue"].(map[string]any); ok {
		best := 1
		if vals, ok := kv["values"].([]any); ok {
			for _, item := range vals {
				if entry, ok := item.(map[string]any); ok {
					if d := 1 + otlpAnyValueJSONDepth(entry["value"]); d > best {
						best = d
					}
				}
			}
		}
		return best
	}
	if arr, ok := obj["arrayValue"].(map[string]any); ok {
		best := 1
		if vals, ok := arr["values"].([]any); ok {
			for _, child := range vals {
				if d := 1 + otlpAnyValueJSONDepth(child); d > best {
					best = d
				}
			}
		}
		return best
	}
	return 1
}

// otlpPayloadMaxAnyValueDepth parses an OTLP/JSON quarantine raw_payload and
// returns the maximum nesting depth of any attribute value or log body inside.
func otlpPayloadMaxAnyValueDepth(t *testing.T, rawPayload string) int {
	t.Helper()
	var root any
	if err := json.Unmarshal([]byte(rawPayload), &root); err != nil {
		t.Fatalf("unmarshal quarantine raw_payload JSON: %v", err)
	}
	maxDepth := 0
	var walk func(any)
	walk = func(node any) {
		switch x := node.(type) {
		case map[string]any:
			if attrs, ok := x["attributes"].([]any); ok {
				for _, item := range attrs {
					if kv, ok := item.(map[string]any); ok {
						if d := otlpAnyValueJSONDepth(kv["value"]); d > maxDepth {
							maxDepth = d
						}
					}
				}
			}
			if body, ok := x["body"]; ok {
				if d := otlpAnyValueJSONDepth(body); d > maxDepth {
					maxDepth = d
				}
			}
			for k, child := range x {
				if k == "attributes" || k == "body" {
					continue
				}
				walk(child)
			}
		case []any:
			for _, child := range x {
				walk(child)
			}
		}
	}
	walk(root)
	return maxDepth
}

// TestRedactionMaxNestingDepthParityAndRejection verifies that redact's default
// nesting ceiling matches DefaultLimits().MaxNestingDepth and that adversarial
// depth=2000 payloads carrying an unpatterned leaf across spans, logs
// (attributes, body with redact_log_body enabled, and body with redact_log_body
// disabled), and metrics are scrubbed fail-closed without stack overflow,
// rejected with ReasonNestingDepth, and quarantined with neither the deep leaf
// nor more than Max+1 nesting levels in raw_payload.
func TestRedactionMaxNestingDepthParityAndRejection(t *testing.T) {
	if redact.DefaultMaxNestingDepth != DefaultLimits().MaxNestingDepth {
		t.Fatalf("redact.DefaultMaxNestingDepth = %d, want DefaultLimits().MaxNestingDepth (%d)",
			redact.DefaultMaxNestingDepth, DefaultLimits().MaxNestingDepth)
	}

	const (
		deepDepth           = 2000
		unpatternedDeepLeaf = "unpatterned-deep-leaf-sentinel-9911"
	)
	shapes := []string{"map", "slice", "mixed"}

	assertQuarantineDepthAndNoLeak := func(t *testing.T, qRow Row, wantMaxDepth int) {
		t.Helper()
		if got := qRow["error_code"]; got != "NESTING_DEPTH" {
			t.Fatalf("quarantine error_code = %v, want NESTING_DEPTH", got)
		}
		rawPayload, ok := qRow["raw_payload"].(string)
		if !ok || rawPayload == "" {
			t.Fatalf("quarantine row missing raw_payload: %#v", qRow)
		}
		flat := flattenRow(qRow)
		if strings.Contains(flat, unpatternedDeepLeaf) {
			t.Fatalf("quarantine row leaked unpatterned over-depth leaf: %s", flat)
		}
		if !strings.Contains(flat, redactedMark) {
			t.Fatalf("quarantine row missing redaction mask: %s", flat)
		}
		if gotDepth := otlpPayloadMaxAnyValueDepth(t, rawPayload); gotDepth != wantMaxDepth+1 {
			t.Fatalf("quarantine raw_payload max AnyValue depth = %d, want %d (Max+1)", gotDepth, wantMaxDepth+1)
		}
	}

	for _, shape := range shapes {
		t.Run("spans/"+shape, func(t *testing.T) {
			td := ptrace.NewTraces()
			rs := td.ResourceSpans().AppendEmpty()
			rs.Resource().Attributes().PutStr("service.name", "checkout")
			sp := validSpan(rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
			buildDeepValueForTest(sp.Attributes().PutEmpty("deep"), deepDepth, shape, unpatternedDeepLeaf)

			opts := testOpts()
			opts.Redactor = testRedactor(t, true)
			rows, rejects := SpanRows(td, opts)
			if len(rows) != 0 || len(rejects) != 1 || rejects[0].Reason != ReasonNestingDepth {
				t.Fatalf("SpanRows = (rows=%d, rejects=%+v), want 1 ReasonNestingDepth rejection", len(rows), rejects)
			}

			qRows := SpanQuarantineRows(td, []QuarantineEntry{{Rejection: rejects[0]}}, opts)
			if len(qRows) != 1 {
				t.Fatalf("SpanQuarantineRows = %d, want 1", len(qRows))
			}
			assertQuarantineDepthAndNoLeak(t, qRows[0], opts.Limits.MaxNestingDepth)
		})

		t.Run("logs_attrs/"+shape, func(t *testing.T) {
			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			rl.Resource().Attributes().PutStr("service.name", "checkout")
			lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
			lr.Body().SetStr("plain body")
			buildDeepValueForTest(lr.Attributes().PutEmpty("deep"), deepDepth, shape, unpatternedDeepLeaf)

			opts := testOpts()
			opts.Redactor = testRedactor(t, false)
			rows, rejects := LogRows(ld, opts)
			if len(rows) != 0 || len(rejects) != 1 || rejects[0].Reason != ReasonNestingDepth {
				t.Fatalf("LogRows = (rows=%d, rejects=%+v), want 1 ReasonNestingDepth rejection", len(rows), rejects)
			}

			qRows := LogQuarantineRows(ld, []QuarantineEntry{{Rejection: rejects[0]}}, opts)
			if len(qRows) != 1 {
				t.Fatalf("LogQuarantineRows = %d, want 1", len(qRows))
			}
			assertQuarantineDepthAndNoLeak(t, qRows[0], opts.Limits.MaxNestingDepth)
		})

		t.Run("logs_body/"+shape, func(t *testing.T) {
			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			rl.Resource().Attributes().PutStr("service.name", "checkout")
			lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
			buildDeepValueForTest(lr.Body(), deepDepth, shape, unpatternedDeepLeaf)

			opts := testOpts()
			opts.Redactor = testRedactor(t, true)
			rows, rejects := LogRows(ld, opts)
			if len(rows) != 0 || len(rejects) != 1 || rejects[0].Reason != ReasonNestingDepth {
				t.Fatalf("LogRows = (rows=%d, rejects=%+v), want 1 ReasonNestingDepth rejection", len(rows), rejects)
			}

			qRows := LogQuarantineRows(ld, []QuarantineEntry{{Rejection: rejects[0]}}, opts)
			if len(qRows) != 1 {
				t.Fatalf("LogQuarantineRows = %d, want 1", len(qRows))
			}
			assertQuarantineDepthAndNoLeak(t, qRows[0], opts.Limits.MaxNestingDepth)
		})

		t.Run("logs_body_redact_disabled/"+shape, func(t *testing.T) {
			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			rl.Resource().Attributes().PutStr("service.name", "checkout")
			lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			lr.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
			buildDeepValueForTest(lr.Body(), deepDepth, shape, unpatternedDeepLeaf)

			opts := testOpts()
			opts.Redactor = testRedactor(t, false)
			rows, rejects := LogRows(ld, opts)
			if len(rows) != 0 || len(rejects) != 1 || rejects[0].Reason != ReasonNestingDepth {
				t.Fatalf("LogRows = (rows=%d, rejects=%+v), want 1 ReasonNestingDepth rejection", len(rows), rejects)
			}

			qRows := LogQuarantineRows(ld, []QuarantineEntry{{Rejection: rejects[0]}}, opts)
			if len(qRows) != 1 {
				t.Fatalf("LogQuarantineRows = %d, want 1", len(qRows))
			}
			assertQuarantineDepthAndNoLeak(t, qRows[0], opts.Limits.MaxNestingDepth)
		})

		t.Run("metrics/"+shape, func(t *testing.T) {
			md := pmetric.NewMetrics()
			rm := md.ResourceMetrics().AppendEmpty()
			rm.Resource().Attributes().PutStr("service.name", "checkout")
			m := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
			m.SetName("deep_metric")
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
			dp.SetIntValue(1)
			buildDeepValueForTest(dp.Attributes().PutEmpty("deep"), deepDepth, shape, unpatternedDeepLeaf)

			opts := testOpts()
			opts.Redactor = testRedactor(t, true)
			rows, rejects := MetricRows(md, opts)
			if len(rows) != 0 || len(rejects) != 1 || rejects[0].Reason != ReasonNestingDepth {
				t.Fatalf("MetricRows = (rows=%d, rejects=%+v), want 1 ReasonNestingDepth rejection", len(rows), rejects)
			}

			qRows := MetricQuarantineRows(md, []QuarantineEntry{{Rejection: rejects[0]}}, opts)
			if len(qRows) != 1 {
				t.Fatalf("MetricQuarantineRows = %d, want 1", len(qRows))
			}
			assertQuarantineDepthAndNoLeak(t, qRows[0], opts.Limits.MaxNestingDepth)
		})
	}
}

// TestQuarantineBoundedCopyDepth5000UnderSmallStack verifies that end-to-end
// row building and quarantine builders across spans, logs (with redact_log_body
// disabled), and metrics stay bounded on depth-5000 inputs under a 512 KiB
// goroutine stack limit.
func TestQuarantineBoundedCopyDepth5000UnderSmallStack(t *testing.T) {
	const (
		deepDepth           = 5000
		unpatternedDeepLeaf = "unpatterned-quarantine-5000-sentinel"
		stackLimit          = 512 * 1024
	)

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	sp := validSpan(rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
	buildDeepValueForTest(sp.Attributes().PutEmpty("deep"), deepDepth, "mixed", unpatternedDeepLeaf)

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "checkout")
	lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	lr.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
	buildDeepValueForTest(lr.Body(), deepDepth, "mixed", unpatternedDeepLeaf)

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "checkout")
	m := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	m.SetName("deep_metric")
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
	dp.SetIntValue(1)
	buildDeepValueForTest(dp.Attributes().PutEmpty("deep"), deepDepth, "mixed", unpatternedDeepLeaf)

	opts := testOpts()
	opts.Redactor = testRedactor(t, false)
	wantDepth := opts.Limits.MaxNestingDepth + 1

	prev := debug.SetMaxStack(stackLimit)
	defer debug.SetMaxStack(prev)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, sRej := SpanRows(td, opts)
		if len(sRej) != 1 || sRej[0].Reason != ReasonNestingDepth {
			t.Errorf("SpanRows rejects = %+v, want 1 ReasonNestingDepth", sRej)
			return
		}
		sq := SpanQuarantineRows(td, []QuarantineEntry{{Rejection: sRej[0]}}, opts)
		if len(sq) != 1 || strings.Contains(flattenRow(sq[0]), unpatternedDeepLeaf) {
			t.Errorf("SpanQuarantineRows failed or leaked deep leaf: %d", len(sq))
		} else if got := otlpPayloadMaxAnyValueDepth(t, sq[0]["raw_payload"].(string)); got != wantDepth {
			t.Errorf("SpanQuarantineRows depth = %d, want %d", got, wantDepth)
		}

		_, lRej := LogRows(ld, opts)
		if len(lRej) != 1 || lRej[0].Reason != ReasonNestingDepth {
			t.Errorf("LogRows rejects = %+v, want 1 ReasonNestingDepth", lRej)
			return
		}
		lq := LogQuarantineRows(ld, []QuarantineEntry{{Rejection: lRej[0]}}, opts)
		if len(lq) != 1 || strings.Contains(flattenRow(lq[0]), unpatternedDeepLeaf) {
			t.Errorf("LogQuarantineRows failed or leaked deep leaf: %d", len(lq))
		} else if got := otlpPayloadMaxAnyValueDepth(t, lq[0]["raw_payload"].(string)); got != wantDepth {
			t.Errorf("LogQuarantineRows depth = %d, want %d", got, wantDepth)
		}

		_, mRej := MetricRows(md, opts)
		if len(mRej) != 1 || mRej[0].Reason != ReasonNestingDepth {
			t.Errorf("MetricRows rejects = %+v, want 1 ReasonNestingDepth", mRej)
			return
		}
		mq := MetricQuarantineRows(md, []QuarantineEntry{{Rejection: mRej[0]}}, opts)
		if len(mq) != 1 || strings.Contains(flattenRow(mq[0]), unpatternedDeepLeaf) {
			t.Errorf("MetricQuarantineRows failed or leaked deep leaf: %d", len(mq))
		} else if got := otlpPayloadMaxAnyValueDepth(t, mq[0]["raw_payload"].(string)); got != wantDepth {
			t.Errorf("MetricQuarantineRows depth = %d, want %d", got, wantDepth)
		}
	}()
	<-done
}

type recordingSpanOffloader struct {
	seenName      string
	seenStatusMsg string
	seenEventName string
}

func (r *recordingSpanOffloader) OffloadSpan(_ context.Context, span ptrace.Span, _ pcommon.Resource, _ pcommon.InstrumentationScope) ([]PayloadRef, error) {
	r.seenName = span.Name()
	r.seenStatusMsg = span.Status().Message()
	if span.Events().Len() > 0 {
		r.seenEventName = span.Events().At(0).Name()
	}
	return nil, nil
}

func (r *recordingSpanOffloader) OffloadLog(_ context.Context, _ plog.LogRecord, _ pcommon.Resource, _ pcommon.InstrumentationScope) ([]PayloadRef, error) {
	return nil, nil
}

func TestRedactionScrubsSpanFieldsBeforeOffloadRowAndQuarantine(t *testing.T) {
	t.Run("SpanRows and PayloadOffloader receive scrubbed span name, status message, and event name", func(t *testing.T) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "checkout")
		sp := validSpan(rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
		sp.SetName("POST /auth/" + leakedSecret)
		sp.Status().SetCode(ptrace.StatusCodeError)
		sp.Status().SetMessage("rejected key " + leakedSecret)
		sp.Events().AppendEmpty().SetName("token_refresh_" + leakedSecret)
		before := marshalTracesJSON(t, td)

		rec := &recordingSpanOffloader{}
		opts := testOpts()
		opts.PayloadOffloader = rec
		opts.Redactor = testRedactor(t, false)

		rows, rejects := SpanRows(td, opts)
		if len(rows) != 1 || len(rejects) != 0 {
			t.Fatalf("rows=%d rejects=%+v, want 1 row", len(rows), rejects)
		}
		if after := marshalTracesJSON(t, td); after != before {
			t.Fatal("caller's ptrace.Traces was mutated by SpanRows")
		}
		for label, seen := range map[string]string{
			"offloader span.Name":           rec.seenName,
			"offloader span.Status.Message": rec.seenStatusMsg,
			"offloader event.Name":          rec.seenEventName,
			"flattened row":                 flattenRow(rows[0]),
		} {
			if strings.Contains(seen, leakedSecret) {
				t.Errorf("%s leaks cleartext: %s", label, seen)
			}
			if !strings.Contains(seen, redactedMark) {
				t.Errorf("%s missing %s: %s", label, redactedMark, seen)
			}
		}
	})

	t.Run("SpanQuarantineRows scrubs span name, status message, and event name in raw_payload and offload", func(t *testing.T) {
		buildQuarantineSpan := func() ptrace.Traces {
			td := ptrace.NewTraces()
			rs := td.ResourceSpans().AppendEmpty()
			rs.Resource().Attributes().PutStr("service.name", "checkout")
			sp := validSpan(rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
			sp.SetTraceID(pcommon.NewTraceIDEmpty()) // force quarantine rejection
			sp.SetName("span_" + leakedSecret)
			sp.Status().SetCode(ptrace.StatusCodeError)
			sp.Status().SetMessage("status_" + leakedSecret)
			sp.Events().AppendEmpty().SetName("event_" + leakedSecret)
			return td
		}

		// Inline quarantine path: raw_payload holds the redacted OTLP JSON.
		inlineOpts := quarantineOpts()
		inlineOpts.QuarantinePayloadOffloader = nil
		inlineOpts.Redactor = testRedactor(t, false)
		td := buildQuarantineSpan()
		before := marshalTracesJSON(t, td)
		_, rejects := SpanRows(td, inlineOpts)
		qRows := SpanQuarantineRows(td, entriesFor(rejects), inlineOpts)
		if len(qRows) != 1 {
			t.Fatalf("inline qRows=%d, want 1", len(qRows))
		}
		if after := marshalTracesJSON(t, td); after != before {
			t.Fatal("SpanQuarantineRows mutated caller's batch")
		}
		assertQuarantineRedacted(t, "spans", qRows[0], []string{leakedSecret})

		// Offloaded quarantine path: GCS payload offloader receives the redacted OTLP JSON.
		offOpts := quarantineOpts()
		offOpts.Redactor = testRedactor(t, false)
		var uploaded []byte
		offOpts.QuarantinePayloadOffloader = func(_ context.Context, _ string, payload []byte) ObjectRef {
			uploaded = append([]byte(nil), payload...)
			return ObjectRef{URI: "gs://bucket/q.json"}
		}
		tdOff := buildQuarantineSpan()
		_, offRejects := SpanRows(tdOff, offOpts)
		offRows := SpanQuarantineRows(tdOff, entriesFor(offRejects), offOpts)
		if len(offRows) != 1 || uploaded == nil {
			t.Fatalf("offRows=%d uploaded=%v", len(offRows), uploaded != nil)
		}
		if strings.Contains(string(uploaded), leakedSecret) || !strings.Contains(string(uploaded), redactedMark) {
			t.Fatalf("quarantine offloaded payload leaked secret: %s", uploaded)
		}
	})
}
