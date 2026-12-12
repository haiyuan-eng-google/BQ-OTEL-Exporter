// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"bytes"
	"runtime/debug"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/xpdata/entity"
)

const secret = "sk-live-0123456789abcdef"

func mustNew(t *testing.T, cfg Config) *Redactor {
	t.Helper()
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func defaultRedactor(t *testing.T, patterns ...string) *Redactor {
	t.Helper()
	return mustNew(t, Config{
		BlockedKeys:          DefaultBlockedKeys(),
		BlockedValuePatterns: patterns,
		RedactLogBody:        true,
	})
}

func TestNewRejectsInvalidInputs(t *testing.T) {
	cases := map[string]Config{
		"bad regex":     {BlockedKeys: []string{"a"}, BlockedValuePatterns: []string{"("}},
		"empty pattern": {BlockedKeys: []string{"a"}, BlockedValuePatterns: []string{"  "}},
		"empty key":     {BlockedKeys: []string{"ok", " "}},
		"nothing":       {},
	}
	for name, cfg := range cases {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestCompilePatternsNamesTheOffendingEntry(t *testing.T) {
	_, err := CompilePatterns([]string{"ok", "(unclosed"})
	if err == nil || !strings.Contains(err.Error(), "blocked_value_patterns[1]") {
		t.Fatalf("error = %v, want position of the invalid pattern", err)
	}
}

func TestKeyBlockedExactAndGlobCaseInsensitive(t *testing.T) {
	r := mustNew(t, Config{BlockedKeys: []string{"Authorization", "*Token*", "x-*-key", "*_secret"}})
	yes := []string{"authorization", "AUTHORIZATION", " authorization ", "access_token", "TOKEN", "refresh-token-v2", "x-api-key", "x--key", "client_secret"}
	no := []string{"author", "authorization_header", "x-key", "secret_client", "toke", "", "service.name"}
	for _, k := range yes {
		if !r.KeyBlocked(k) {
			t.Errorf("KeyBlocked(%q) = false, want true", k)
		}
	}
	for _, k := range no {
		if r.KeyBlocked(k) {
			t.Errorf("KeyBlocked(%q) = true, want false", k)
		}
	}
	var nilR *Redactor
	if nilR.KeyBlocked("authorization") {
		t.Error("nil Redactor must block nothing")
	}
}

func TestWildcardMatch(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"*", "", true},
		{"*", "anything", true},
		{"**", "x", true},
		{"a*", "abc", true},
		{"a*", "ba", false},
		{"*c", "abc", true},
		{"*c", "abcd", false},
		{"a*c", "ac", true},
		{"a*c", "abbbc", true},
		{"a*c", "abbbd", false},
		{"a*b*c", "aXbYc", true},
		{"a*b*c", "aXcYb", false},
		{"abc", "abc", true},
		{"abc", "abd", false},
		{"", "", true},
		{"", "a", false},
	}
	for _, tc := range cases {
		if got := wildcardMatch(tc.pattern, tc.s); got != tc.want {
			t.Errorf("wildcardMatch(%q, %q) = %v, want %v", tc.pattern, tc.s, got, tc.want)
		}
	}
}

func TestRedactMapKeysValuesAndNesting(t *testing.T) {
	r := defaultRedactor(t, `sk-live-[0-9a-f]+`, `(?i)bearer\s+\S+`)
	m := pcommon.NewMap()
	m.PutStr("service.name", "checkout")
	m.PutStr("Authorization", "Bearer abc.def")
	m.PutInt("api_key", 42) // non-string value under a blocked key is replaced too
	m.PutStr("note", "token is "+secret+" ok")
	nested := m.PutEmptyMap("http")
	nested.PutStr("cookie", "session=1")
	nested.PutStr("header", "Bearer zzz")
	deep := nested.PutEmptyMap("client_secret")
	deep.PutStr("inner", "should vanish with the parent")
	sl := m.PutEmptySlice("list")
	sl.AppendEmpty().SetStr("plain")
	sl.AppendEmpty().SetStr(secret)
	sl.AppendEmpty().SetInt(7)
	m.PutDouble("price", 1.5)
	m.PutBool("ok", true)
	m.PutEmptyBytes("blob").FromRaw([]byte(secret))

	keys, values := r.RedactMap(m)
	if keys != 4 {
		t.Errorf("keys = %d, want 4 (Authorization, api_key, http.cookie, http.client_secret)", keys)
	}
	if values != 3 {
		t.Errorf("values = %d, want 3 (note, http.header, list[1])", values)
	}

	get := func(path ...string) pcommon.Value {
		t.Helper()
		cur := m
		for i, p := range path {
			v, ok := cur.Get(p)
			if !ok {
				t.Fatalf("missing %v", path[:i+1])
			}
			if i == len(path)-1 {
				return v
			}
			cur = v.Map()
		}
		return pcommon.NewValueEmpty()
	}
	if got := get("service.name").Str(); got != "checkout" {
		t.Errorf("service.name = %q, must be untouched", got)
	}
	if got := get("Authorization").Str(); got != DefaultMaskReplacement {
		t.Errorf("Authorization = %q", got)
	}
	if v := get("api_key"); v.Type() != pcommon.ValueTypeStr || v.Str() != DefaultMaskReplacement {
		t.Errorf("api_key = %v (%s), want masked string", v.AsString(), v.Type())
	}
	if got := get("note").Str(); got != "token is "+DefaultMaskReplacement+" ok" {
		t.Errorf("note = %q", got)
	}
	if got := get("http", "cookie").Str(); got != DefaultMaskReplacement {
		t.Errorf("http.cookie = %q", got)
	}
	if got := get("http", "header").Str(); got != DefaultMaskReplacement {
		t.Errorf("http.header = %q", got)
	}
	if v := get("http", "client_secret"); v.Type() != pcommon.ValueTypeStr || v.Str() != DefaultMaskReplacement {
		t.Errorf("http.client_secret = %v, want the whole nested map replaced", v.AsString())
	}
	list := get("list").Slice()
	if list.At(0).Str() != "plain" || list.At(1).Str() != DefaultMaskReplacement || list.At(2).Int() != 7 {
		t.Errorf("list = %v", list.AsRaw())
	}
	if !bytes.Equal(get("blob").Bytes().AsRaw(), []byte(secret)) {
		t.Error("bytes values must not be scanned or modified")
	}
	if get("price").Double() != 1.5 || !get("ok").Bool() {
		t.Error("scalar non-string values must be untouched")
	}
}

func TestMaskReplacementIsLiteralNotTemplate(t *testing.T) {
	r := mustNew(t, Config{BlockedValuePatterns: []string{`(sk-\w+)`}, MaskReplacement: "$1<hidden>"})
	m := pcommon.NewMap()
	m.PutStr("k", "x sk-abc y")
	r.RedactMap(m)
	v, _ := m.Get("k")
	if v.Str() != "x $1<hidden> y" {
		t.Fatalf("got %q, want the mask inserted literally", v.Str())
	}
}

func TestEmptyMaskFallsBackToDefault(t *testing.T) {
	r := mustNew(t, Config{BlockedKeys: []string{"password"}})
	m := pcommon.NewMap()
	m.PutStr("password", "hunter2")
	r.RedactMap(m)
	v, _ := m.Get("password")
	if v.Str() != DefaultMaskReplacement {
		t.Fatalf("got %q", v.Str())
	}
}

func buildTraces(withSecret bool) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "svc")
	if withSecret {
		rs.Resource().Attributes().PutStr("cloud.account.password", "p")
	}
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("scope")
	ss.Scope().Attributes().PutStr("scope.note", "k")
	for i := 0; i < 3; i++ {
		sp := ss.Spans().AppendEmpty()
		sp.SetName("span")
		sp.SetTraceID(pcommon.TraceID([16]byte{byte(i + 1)}))
		sp.SetSpanID(pcommon.SpanID([8]byte{byte(i + 1)}))
		sp.Attributes().PutStr("gen_ai.prompt", "hello")
		if withSecret {
			sp.Attributes().PutStr("gen_ai.prompt.session_token", "x")
			sp.Events().AppendEmpty().Attributes().PutStr("value", "Bearer "+secret)
			sp.Links().AppendEmpty().Attributes().PutStr("authorization", "x")
		}
	}
	return td
}

func marshalTraces(t *testing.T, td ptrace.Traces) []byte {
	t.Helper()
	b, err := (&ptrace.JSONMarshaler{}).MarshalTraces(td)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestTracesCopyOnWriteNeverMutatesInputAndReturnsSameWhenClean(t *testing.T) {
	var gotKeys, gotValues int
	r := mustNew(t, Config{
		BlockedKeys:          DefaultBlockedKeys(),
		BlockedValuePatterns: []string{`(?i)bearer\s+\S+`},
		OnRedact: func(mt string, n int) {
			switch mt {
			case MatchKey:
				gotKeys += n
			case MatchValue:
				gotValues += n
			default:
				t.Errorf("unexpected match type %q", mt)
			}
		},
	})

	// Clean batch: the same pdata object comes back, no clone, no callback.
	clean := buildTraces(false)
	cleanBefore := marshalTraces(t, clean)
	out := r.Traces(clean)
	if out != clean {
		t.Error("clean batch must be returned as-is (no clone)")
	}
	if gotKeys+gotValues != 0 {
		t.Errorf("OnRedact fired on a clean batch: keys=%d values=%d", gotKeys, gotValues)
	}
	if after := marshalTraces(t, clean); !bytes.Equal(cleanBefore, after) {
		t.Fatal("clean input was mutated")
	}

	in := buildTraces(true)
	before := marshalTraces(t, in)
	gotKeys, gotValues = 0, 0
	out = r.Traces(in)
	if out == in {
		t.Fatal("matching batch must be cloned, not returned as-is")
	}
	if after := marshalTraces(t, in); !bytes.Equal(before, after) {
		t.Fatal("input traces were mutated")
	}
	js := string(marshalTraces(t, out))
	for _, leak := range []string{secret, `"p"`, `"x"`} {
		if strings.Contains(js, leak) {
			t.Errorf("redacted output still contains %q:\n%s", leak, js)
		}
	}
	if !strings.Contains(js, "hello") {
		t.Error("non-sensitive attribute was dropped")
	}
	// resource password (1) + per span: session_token key + link authorization key (2*3) = 7 keys
	if gotKeys != 7 {
		t.Errorf("OnRedact keys = %d, want 7", gotKeys)
	}
	// per span: one event value containing a bearer token = 3 values
	if gotValues != 3 {
		t.Errorf("OnRedact values = %d, want 3", gotValues)
	}
}

func TestTracesScanCoversScopeOnly(t *testing.T) {
	r := mustNew(t, Config{BlockedKeys: []string{"scope.note"}})
	in := buildTraces(false)
	out := r.Traces(in)
	if out == in {
		t.Fatal("a scope-level match must trigger the clone")
	}
	v, _ := out.ResourceSpans().At(0).ScopeSpans().At(0).Scope().Attributes().Get("scope.note")
	if v.Str() != DefaultMaskReplacement {
		t.Fatalf("scope attribute = %q", v.Str())
	}
	orig, _ := in.ResourceSpans().At(0).ScopeSpans().At(0).Scope().Attributes().Get("scope.note")
	if orig.Str() != "k" {
		t.Fatal("input scope attribute was mutated")
	}
}

func TestLogsRedactBodyOnlyWhenEnabled(t *testing.T) {
	build := func() plog.Logs {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", "svc")
		lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.Attributes().PutStr("user", "u1")
		body := lr.Body().SetEmptyMap()
		body.PutStr("message", "token "+secret)
		body.PutStr("password", "pw")
		return ld
	}
	marshal := func(ld plog.Logs) string {
		b, err := (&plog.JSONMarshaler{}).MarshalLogs(ld)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}

	withBody := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys(), BlockedValuePatterns: []string{`sk-live-\w+`}, RedactLogBody: true})
	in := build()
	before := marshal(in)
	out := withBody.Logs(in)
	if out == in {
		t.Fatal("body match must clone")
	}
	if marshal(in) != before {
		t.Fatal("input logs mutated")
	}
	js := marshal(out)
	if strings.Contains(js, secret) || strings.Contains(js, `"pw"`) {
		t.Fatalf("body not redacted: %s", js)
	}

	withoutBody := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys(), BlockedValuePatterns: []string{`sk-live-\w+`}, RedactLogBody: false})
	in2 := build()
	if out2 := withoutBody.Logs(in2); out2 != in2 {
		t.Fatal("with redact_log_body off and clean attributes, the batch must be returned as-is")
	}
}

func buildMetrics() pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "svc")
	sm := rm.ScopeMetrics().AppendEmpty()
	g := sm.Metrics().AppendEmpty()
	g.SetName("gauge")
	g.Metadata().PutStr("x-api-key", "meta")
	dp := g.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(1)
	dp.Attributes().PutStr("access_token", "t")
	ex := dp.Exemplars().AppendEmpty()
	ex.FilteredAttributes().PutStr("note", "Bearer "+secret)
	h := sm.Metrics().AppendEmpty()
	h.SetName("hist")
	hp := h.SetEmptyHistogram().DataPoints().AppendEmpty()
	hp.Attributes().PutStr("client_secret", "c")
	hp.Exemplars().AppendEmpty().FilteredAttributes().PutStr("password", "p")
	e := sm.Metrics().AppendEmpty()
	e.SetName("exp")
	ep := e.SetEmptyExponentialHistogram().DataPoints().AppendEmpty()
	ep.Attributes().PutStr("id_token", "i")
	s := sm.Metrics().AppendEmpty()
	s.SetName("sum")
	s.SetEmptySum().DataPoints().AppendEmpty().Attributes().PutStr("refresh_token", "r")
	su := sm.Metrics().AppendEmpty()
	su.SetName("summary")
	su.SetEmptySummary().DataPoints().AppendEmpty().Attributes().PutStr("private_key", "k")
	return md
}

func TestMetricsRedactMetadataPointsAndExemplarsAcrossAllTypes(t *testing.T) {
	r := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys(), BlockedValuePatterns: []string{`(?i)bearer\s+\S+`}})
	in := buildMetrics()
	marshal := func(md pmetric.Metrics) string {
		b, err := (&pmetric.JSONMarshaler{}).MarshalMetrics(md)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	before := marshal(in)
	out := r.Metrics(in)
	if out == in {
		t.Fatal("expected clone")
	}
	if marshal(in) != before {
		t.Fatal("input metrics mutated")
	}
	js := marshal(out)
	for _, leak := range []string{secret, `"meta"`, `"t"`, `"c"`, `"p"`, `"i"`, `"r"`, `"k"`} {
		if strings.Contains(js, leak) {
			t.Errorf("leak %q in %s", leak, js)
		}
	}
	keys, values := r.RedactMetrics(in) // in-place variant on the original now
	if keys != 7 || values != 1 {
		t.Errorf("RedactMetrics = (%d keys, %d values), want (7, 1)", keys, values)
	}
	if marshal(in) != js {
		t.Error("in-place redaction must produce the same result as the copy-on-write path")
	}
}

func TestNilRedactorIsANoOp(t *testing.T) {
	var r *Redactor
	td := buildTraces(true)
	if r.Traces(td) != td {
		t.Error("nil.Traces must return input")
	}
	ld := plog.NewLogs()
	if r.Logs(ld) != ld {
		t.Error("nil.Logs must return input")
	}
	md := buildMetrics()
	if r.Metrics(md) != md {
		t.Error("nil.Metrics must return input")
	}
	if k, v := r.RedactTraces(td); k != 0 || v != 0 {
		t.Error("nil.RedactTraces must count nothing")
	}
	if k, v := r.RedactLogs(ld); k != 0 || v != 0 {
		t.Error("nil.RedactLogs must count nothing")
	}
	if k, v := r.RedactMap(pcommon.NewMap()); k != 0 || v != 0 {
		t.Error("nil.RedactMap must count nothing")
	}
}

func TestOnRedactNeverFiresFromInPlaceVariants(t *testing.T) {
	fired := 0
	r := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys(), OnRedact: func(string, int) { fired++ }})
	r.RedactTraces(buildTraces(true))
	r.RedactLogs(plog.NewLogs())
	r.RedactMetrics(buildMetrics())
	m := pcommon.NewMap()
	m.PutStr("password", "x")
	r.RedactMap(m)
	if fired != 0 {
		t.Fatalf("OnRedact fired %d times from in-place variants; want 0", fired)
	}
	r.Traces(buildTraces(true))
	if fired == 0 {
		t.Fatal("OnRedact must fire from the copy-on-write path")
	}
}

// TestDefaultBlockedKeysSpareGenAISemconv pins the boundary of the default
// list: credential-shaped keys are masked, including camelCase and mid-key
// forms of secret, password, and private_key, while the GenAI usage counters
// and enums that the GenAI views read are not.
func TestDefaultBlockedKeysSpareGenAISemconv(t *testing.T) {
	r := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys()})
	blocked := []string{
		"authorization", "Proxy-Authorization", "http.request.header.authorization",
		"cookie", "set-cookie", "http.response.header.set-cookie",
		"x-api-key", "http.request.header.x-api-key", "api_key", "apikey", "openai_api_key", "OPENAI_APIKEY", "llm.api_key",
		"secret", "client_secret", "webhook-secret", "app.secret", "secret_key", "aws_secret_access_key", "secret_question",
		"db.secret.value", "oauthClientSecret", "secrets_manager.version",
		"access_token", "refresh_token", "id_token", "token", "session_token", "x-auth-token", "auth.token", "csrf_token",
		"accessToken", "authToken", "k8s.serviceaccount.token",
		"password", "passwd", "db.password", "smtp_password", "password_hash", "ldap_passwd", "db.passwd", "userPassword", "passwordless",
		"private_key", "ssh.private_key", "tls_private_key", "private_key_pem", "my_private_key_id", "credentials",
	}
	spared := []string{
		"gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens", "gen_ai.usage.cache_read.input_tokens",
		"gen_ai.usage.cache_creation_input_tokens", "gen_ai.usage.reasoning_tokens", "gen_ai.usage.prompt_tokens",
		"gen_ai.token.type", "llm.token_count.prompt", "llm.token_count.completion", "llm.usage.total_tokens",
		"gen_ai.request.max_tokens", "tokenizer", "token_endpoint", "tokens_per_second",
		"service.name", "gen_ai.system", "gen_ai.request.model", "gen_ai.conversation.id", "session.id", "user.id",
		"author", "authorization_scope", "cookies_enabled",
	}
	for _, k := range blocked {
		if !r.KeyBlocked(k) {
			t.Errorf("default list must block %q", k)
		}
	}
	for _, k := range spared {
		if r.KeyBlocked(k) {
			t.Errorf("default list must not block %q", k)
		}
	}
}

// TestBroadTokenGlobIsOptIn documents the one place the default list is
// narrower than a plain "*token*": a key with the word in the middle or a
// plural is left alone by default, and an operator who wants the broader form
// adds it to blocked_keys, accepting that the GenAI usage counters go with it.
func TestBroadTokenGlobIsOptIn(t *testing.T) {
	def := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys()})
	broad := mustNew(t, Config{BlockedKeys: append(DefaultBlockedKeys(), "*token*")})
	for _, k := range []string{"auth.tokens", "token_value", "gen_ai.usage.input_tokens"} {
		if def.KeyBlocked(k) {
			t.Errorf("default list must not block %q", k)
		}
		if !broad.KeyBlocked(k) {
			t.Errorf("adding *token* to blocked_keys must block %q", k)
		}
	}
}

func buildNestedValue(dst pcommon.Value, depth int, shape string, leaf string) {
	cur := dst
	for level := 1; level < depth; level++ {
		useSlice := shape == "slice" || (shape == "mixed" && level%2 == 0)
		if useSlice {
			cur = cur.SetEmptySlice().AppendEmpty()
		} else {
			cur = cur.SetEmptyMap().PutEmpty("k")
		}
	}
	cur.SetStr(leaf)
}

func maxNestedDepth(v pcommon.Value) int {
	switch v.Type() {
	case pcommon.ValueTypeMap:
		best := 1
		for _, child := range v.Map().All() {
			if d := 1 + maxNestedDepth(child); d > best {
				best = d
			}
		}
		return best
	case pcommon.ValueTypeSlice:
		best := 1
		for _, child := range v.Slice().All() {
			if d := 1 + maxNestedDepth(child); d > best {
				best = d
			}
		}
		return best
	default:
		return 1
	}
}

func TestRedactorMaxNestingDepthFailClosed(t *testing.T) {
	const deepSecret = "sk-live-deep-secret-token-999999"

	t.Run("default and explicit MaxNestingDepth", func(t *testing.T) {
		def := mustNew(t, Config{BlockedKeys: []string{"password"}})
		if got := def.MaxNestingDepth(); got != DefaultMaxNestingDepth {
			t.Fatalf("default MaxNestingDepth() = %d, want %d", got, DefaultMaxNestingDepth)
		}
		neg := mustNew(t, Config{BlockedKeys: []string{"password"}, MaxNestingDepth: -5})
		if got := neg.MaxNestingDepth(); got != DefaultMaxNestingDepth {
			t.Fatalf("negative MaxNestingDepth() = %d, want %d", got, DefaultMaxNestingDepth)
		}
		custom := mustNew(t, Config{BlockedKeys: []string{"password"}, MaxNestingDepth: 4})
		if got := custom.MaxNestingDepth(); got != 4 {
			t.Fatalf("custom MaxNestingDepth() = %d, want 4", got)
		}
	})

	t.Run("zero-value Redactor stays no-op", func(t *testing.T) {
		var zero Redactor
		m := pcommon.NewMap()
		buildNestedValue(m.PutEmpty("deep"), 20, "map", deepSecret)
		if k, v := zero.RedactMap(m); k != 0 || v != 0 {
			t.Fatalf("zero-value Redactor modified map: keys=%d values=%d", k, v)
		}
	})

	t.Run("exact boundary depth is scanned cleanly without false positive", func(t *testing.T) {
		r := mustNew(t, Config{
			BlockedKeys:          []string{"password"},
			BlockedValuePatterns: []string{`sk-live-[a-z0-9-]+`},
			RedactLogBody:        true,
			MaxNestingDepth:      4,
		})
		for _, shape := range []string{"map", "slice", "mixed"} {
			t.Run(shape+"/clean", func(t *testing.T) {
				td := ptrace.NewTraces()
				sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
				buildNestedValue(sp.Attributes().PutEmpty("ok"), 4, shape, "benign")
				if out := r.Traces(td); out != td {
					t.Fatalf("clean depth==MaxNestingDepth (%s) should return input uncloned", shape)
				}
			})
			t.Run(shape+"/secret_at_exact_boundary", func(t *testing.T) {
				m := pcommon.NewMap()
				buildNestedValue(m.PutEmpty("edge"), 4, shape, "tok="+deepSecret)
				_, values := r.RedactMap(m)
				if values != 1 {
					t.Fatalf("values = %d, want 1", values)
				}
				v, _ := m.Get("edge")
				if got := maxNestedDepth(v); got != 4 {
					t.Fatalf("depth = %d, want 4", got)
				}
			})
		}
	})

	t.Run("adversarial depth 2000 fails closed across shapes and signals", func(t *testing.T) {
		const (
			capDepth  = 16
			deepDepth = 2000
		)
		r := mustNew(t, Config{
			BlockedKeys:          DefaultBlockedKeys(),
			BlockedValuePatterns: []string{`sk-live-[a-z0-9-]+`},
			RedactLogBody:        true,
			MaxNestingDepth:      capDepth,
		})

		for _, shape := range []string{"map", "slice", "mixed"} {
			t.Run("traces/"+shape, func(t *testing.T) {
				td := ptrace.NewTraces()
				sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
				sp.Attributes().PutStr("sibling_secret", deepSecret)
				buildNestedValue(sp.Attributes().PutEmpty("payload"), deepDepth, shape, deepSecret)

				out := r.Traces(td)
				if out == td {
					t.Fatal("over-depth traces must be cloned and redacted")
				}
				js := string(marshalTraces(t, out))
				if strings.Contains(js, deepSecret) {
					t.Fatalf("redacted traces leaked deep secret (shape=%s)", shape)
				}
				v, ok := out.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().Get("payload")
				if !ok {
					t.Fatal("missing payload attribute")
				}
				if got := maxNestedDepth(v); got != capDepth+1 {
					t.Fatalf("redacted depth = %d, want %d (must stay > MaxNestingDepth for Limits)", got, capDepth+1)
				}
				sib, _ := out.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().Get("sibling_secret")
				if sib.Str() != DefaultMaskReplacement {
					t.Fatalf("sibling_secret = %q, want %q", sib.Str(), DefaultMaskReplacement)
				}
				// Input must remain untouched.
				orig, _ := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().Get("payload")
				if got := maxNestedDepth(orig); got != deepDepth {
					t.Fatalf("input depth mutated to %d, want %d", got, deepDepth)
				}
			})

			t.Run("logs_body/"+shape, func(t *testing.T) {
				ld := plog.NewLogs()
				lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
				buildNestedValue(lr.Body(), deepDepth, shape, deepSecret)

				out := r.Logs(ld)
				if out == ld {
					t.Fatal("over-depth log body must be cloned and redacted")
				}
				b, err := (&plog.JSONMarshaler{}).MarshalLogs(out)
				if err != nil {
					t.Fatalf("MarshalLogs: %v", err)
				}
				if strings.Contains(string(b), deepSecret) {
					t.Fatalf("redacted logs leaked deep secret (shape=%s)", shape)
				}
				outBody := out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body()
				if got := maxNestedDepth(outBody); got != capDepth+1 {
					t.Fatalf("redacted body depth = %d, want %d", got, capDepth+1)
				}
			})

			t.Run("metrics/"+shape, func(t *testing.T) {
				md := pmetric.NewMetrics()
				m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
				m.SetName("deep_metric")
				dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
				buildNestedValue(dp.Attributes().PutEmpty("payload"), deepDepth, shape, deepSecret)

				out := r.Metrics(md)
				if out == md {
					t.Fatal("over-depth metrics must be cloned and redacted")
				}
				b, err := (&pmetric.JSONMarshaler{}).MarshalMetrics(out)
				if err != nil {
					t.Fatalf("MarshalMetrics: %v", err)
				}
				if strings.Contains(string(b), deepSecret) {
					t.Fatalf("redacted metrics leaked deep secret (shape=%s)", shape)
				}
				outAttr, _ := out.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints().At(0).Attributes().Get("payload")
				if got := maxNestedDepth(outAttr); got != capDepth+1 {
					t.Fatalf("redacted metric attr depth = %d, want %d", got, capDepth+1)
				}
			})
		}
	})

	t.Run("depth_only_config_is_not_noop", func(t *testing.T) {
		r := mustNew(t, Config{MaxNestingDepth: 4})
		if r.isNoOp() {
			t.Fatal("Redactor with explicit MaxNestingDepth must not be a no-op")
		}
		const plainLeaf = "unpatterned-depth-only-leaf"

		// Clean depth == 4 must stay uncloned.
		clean := ptrace.NewTraces()
		buildNestedValue(clean.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().Attributes().PutEmpty("ok"), 4, "map", plainLeaf)
		if out := r.Traces(clean); out != clean {
			t.Fatal("clean depth==4 traces should return input uncloned")
		}

		// Depth 20 must be scrubbed fail-closed to depth 5 without keys or patterns.
		deep := ptrace.NewTraces()
		buildNestedValue(deep.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().Attributes().PutEmpty("deep"), 20, "mixed", plainLeaf)
		out := r.Traces(deep)
		if out == deep {
			t.Fatal("over-depth traces must be cloned and redacted by depth-only redactor")
		}
		js := string(marshalTraces(t, out))
		if strings.Contains(js, plainLeaf) {
			t.Fatalf("depth-only redactor leaked deep leaf: %s", js)
		}
		if !strings.Contains(js, DefaultMaskReplacement) {
			t.Fatalf("depth-only redactor missing mask replacement: %s", js)
		}
		v, _ := out.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().Get("deep")
		if got := maxNestedDepth(v); got != 5 {
			t.Fatalf("redacted depth = %d, want 5", got)
		}
	})

	t.Run("log_body_depth_capped_even_when_redact_log_body_is_false", func(t *testing.T) {
		r := mustNew(t, Config{
			BlockedKeys:          []string{"password"},
			BlockedValuePatterns: []string{`sk-live-[a-z0-9-]+`},
			RedactLogBody:        false,
			MaxNestingDepth:      4,
		})

		// Normal depth log body with secret must stay untouched when RedactLogBody is false.
		clean := plog.NewLogs()
		cleanBody := clean.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetEmptyMap()
		cleanBody.PutStr("password", "keep-when-disabled")
		cleanBody.PutStr("note", deepSecret)
		if out := r.Logs(clean); out != clean {
			t.Fatal("normal-depth log body must not trigger cloning when RedactLogBody is false")
		}

		// Over-depth log body must still be depth-capped to Max+1 without leaking deep leaf,
		// while preserving shallow body fields because RedactLogBody is false.
		const plainLeaf = "unpatterned-deep-body-leaf"
		deep := plog.NewLogs()
		lr := deep.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		bodyMap := lr.Body().SetEmptyMap()
		bodyMap.PutStr("password", "shallow-kept")
		buildNestedValue(bodyMap.PutEmpty("deep"), 200, "mixed", plainLeaf)

		out := r.Logs(deep)
		if out == deep {
			t.Fatal("over-depth log body must be cloned and depth-capped even when RedactLogBody is false")
		}
		b, err := (&plog.JSONMarshaler{}).MarshalLogs(out)
		if err != nil {
			t.Fatalf("MarshalLogs: %v", err)
		}
		if strings.Contains(string(b), plainLeaf) {
			t.Fatalf("over-depth log body leaked deep leaf: %s", string(b))
		}
		outBody := out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body()
		if got := maxNestedDepth(outBody); got != 5 {
			t.Fatalf("redacted body depth = %d, want 5", got)
		}
		if pw, ok := outBody.Map().Get("password"); !ok || pw.Str() != "shallow-kept" {
			t.Fatalf("shallow body password = %q (ok=%v), want %q when RedactLogBody is false", pw.Str(), ok, "shallow-kept")
		}
	})
}

func TestBoundedCopyMatchesCopyToParity(t *testing.T) {
	r := mustNew(t, Config{
		BlockedKeys:          []string{"password"},
		BlockedValuePatterns: []string{`sk-live-[a-z0-9-]+`},
		RedactLogBody:        true,
		MaxNestingDepth:      16,
	})

	t.Run("traces", func(t *testing.T) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.SetSchemaUrl("https://opentelemetry.io/schemas/1.24.0")
		rs.Resource().SetDroppedAttributesCount(2)
		rs.Resource().Attributes().PutStr("service.name", "checkout")
		rs.Resource().Attributes().PutStr("password", "res-secret")
		eref := entity.ResourceEntityRefs(rs.Resource()).AppendEmpty()
		eref.SetSchemaUrl("https://opentelemetry.io/schemas/1.24.0")
		eref.SetType("service")
		eref.IdKeys().FromRaw([]string{"service.name"})
		eref.DescriptionKeys().FromRaw([]string{"service.version"})
		ss := rs.ScopeSpans().AppendEmpty()
		ss.SetSchemaUrl("https://opentelemetry.io/schemas/scope")
		ss.Scope().SetName("my-scope")
		ss.Scope().SetVersion("1.2.3")
		ss.Scope().SetDroppedAttributesCount(1)
		ss.Scope().Attributes().PutStr("scope.note", "tok="+secret)
		sp := ss.Spans().AppendEmpty()
		sp.SetTraceID(pcommon.TraceID([16]byte{1, 2, 3, 4}))
		sp.SetSpanID(pcommon.SpanID([8]byte{5, 6, 7, 8}))
		sp.SetParentSpanID(pcommon.SpanID([8]byte{9, 10}))
		sp.TraceState().FromRaw("vendor=opaque")
		sp.SetFlags(1)
		sp.SetName("GET /checkout/" + secret)
		sp.SetKind(ptrace.SpanKindServer)
		sp.SetStartTimestamp(100)
		sp.SetEndTimestamp(200)
		sp.SetDroppedAttributesCount(3)
		sp.SetDroppedEventsCount(4)
		sp.SetDroppedLinksCount(5)
		sp.Status().SetCode(ptrace.StatusCodeError)
		sp.Status().SetMessage("boom " + secret)
		sp.Attributes().PutInt("i", 7)
		sp.Attributes().PutDouble("d", 1.5)
		sp.Attributes().PutBool("b", true)
		sp.Attributes().PutEmptyBytes("raw").FromRaw([]byte{1, 2, 3})
		sp.Attributes().PutEmpty("empty")
		sp.Attributes().PutStr("password", "span-secret")
		ev := sp.Events().AppendEmpty()
		ev.SetTimestamp(150)
		ev.SetName("exception " + secret)
		ev.SetDroppedAttributesCount(1)
		ev.Attributes().PutStr("msg", secret)
		evClean := sp.Events().AppendEmpty()
		evClean.SetTimestamp(175)
		evClean.SetName("clean-event")
		ln := sp.Links().AppendEmpty()
		ln.SetTraceID(pcommon.TraceID([16]byte{11}))
		ln.SetSpanID(pcommon.SpanID([8]byte{12}))
		ln.TraceState().FromRaw("link=1")
		ln.SetFlags(2)
		ln.SetDroppedAttributesCount(1)
		ln.Attributes().PutStr("password", "link-secret")

		got := r.Traces(td)
		want := ptrace.NewTraces()
		td.CopyTo(want)
		r.RedactTraces(want)

		if !bytes.Equal(marshalTraces(t, got), marshalTraces(t, want)) {
			t.Fatalf("Traces bounded copy mismatch:\ngot:  %s\nwant: %s", marshalTraces(t, got), marshalTraces(t, want))
		}
	})

	t.Run("logs", func(t *testing.T) {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.SetSchemaUrl("https://opentelemetry.io/schemas/1.24.0")
		rl.Resource().SetDroppedAttributesCount(1)
		rl.Resource().Attributes().PutStr("service.name", "auth")
		sl := rl.ScopeLogs().AppendEmpty()
		sl.SetSchemaUrl("https://opentelemetry.io/schemas/scope")
		sl.Scope().SetName("log-scope")
		sl.Scope().SetVersion("0.9")
		sl.Scope().SetDroppedAttributesCount(2)
		lr := sl.LogRecords().AppendEmpty()
		lr.SetTimestamp(1000)
		lr.SetObservedTimestamp(1005)
		lr.SetSeverityNumber(plog.SeverityNumberWarn)
		lr.SetSeverityText("WARN")
		lr.SetFlags(plog.DefaultLogRecordFlags.WithIsSampled(true))
		lr.SetTraceID(pcommon.TraceID([16]byte{3}))
		lr.SetSpanID(pcommon.SpanID([8]byte{4}))
		lr.SetEventName("user.login")
		lr.SetDroppedAttributesCount(2)
		lr.Attributes().PutStr("password", "pw")
		bm := lr.Body().SetEmptyMap()
		bm.PutStr("detail", "bearer "+secret)
		slVal := bm.PutEmptySlice("items")
		slVal.AppendEmpty().SetInt(9)
		slVal.AppendEmpty().SetStr(secret)

		got := r.Logs(ld)
		want := plog.NewLogs()
		ld.CopyTo(want)
		r.RedactLogs(want)

		m := &plog.JSONMarshaler{}
		gotB, err := m.MarshalLogs(got)
		if err != nil {
			t.Fatal(err)
		}
		wantB, err := m.MarshalLogs(want)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotB, wantB) {
			t.Fatalf("Logs bounded copy mismatch:\ngot:  %s\nwant: %s", gotB, wantB)
		}
	})

	t.Run("metrics", func(t *testing.T) {
		md := pmetric.NewMetrics()
		rm := md.ResourceMetrics().AppendEmpty()
		rm.SetSchemaUrl("https://opentelemetry.io/schemas/1.24.0")
		rm.Resource().Attributes().PutStr("service.name", "billing")
		sm := rm.ScopeMetrics().AppendEmpty()
		sm.Scope().SetName("m-scope")
		sm.Scope().SetVersion("2.0")

		g := sm.Metrics().AppendEmpty()
		g.SetName("g")
		g.SetDescription("gauge")
		g.SetUnit("1")
		g.Metadata().PutStr("password", "meta-secret")
		gdp := g.SetEmptyGauge().DataPoints().AppendEmpty()
		gdp.SetStartTimestamp(1)
		gdp.SetTimestamp(2)
		gdp.SetIntValue(42)
		gdp.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(false))
		gdp.Attributes().PutStr("k", secret)
		ex := gdp.Exemplars().AppendEmpty()
		ex.SetTimestamp(2)
		ex.SetDoubleValue(3.14)
		ex.SetTraceID(pcommon.TraceID([16]byte{7}))
		ex.SetSpanID(pcommon.SpanID([8]byte{8}))
		ex.FilteredAttributes().PutStr("password", "ex-secret")

		s := sm.Metrics().AppendEmpty()
		s.SetName("s")
		sum := s.SetEmptySum()
		sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
		sum.SetIsMonotonic(true)
		sdp := sum.DataPoints().AppendEmpty()
		sdp.SetDoubleValue(9.5)
		sdp.Attributes().PutStr("password", "sum-secret")

		h := sm.Metrics().AppendEmpty()
		h.SetName("h")
		hist := h.SetEmptyHistogram()
		hist.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
		hdp := hist.DataPoints().AppendEmpty()
		hdp.SetCount(3)
		hdp.SetSum(6.0)
		hdp.SetMin(1.0)
		hdp.SetMax(3.0)
		hdp.BucketCounts().FromRaw([]uint64{1, 2})
		hdp.ExplicitBounds().FromRaw([]float64{2.0})
		hdp.Attributes().PutStr("note", secret)

		eh := sm.Metrics().AppendEmpty()
		eh.SetName("eh")
		ehist := eh.SetEmptyExponentialHistogram()
		ehist.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
		ehdp := ehist.DataPoints().AppendEmpty()
		ehdp.SetCount(4)
		ehdp.SetSum(8.0)
		ehdp.SetMin(1.0)
		ehdp.SetMax(4.0)
		ehdp.SetScale(1)
		ehdp.SetZeroCount(1)
		ehdp.SetZeroThreshold(0.01)
		ehdp.Positive().SetOffset(0)
		ehdp.Positive().BucketCounts().FromRaw([]uint64{1, 2})
		ehdp.Negative().SetOffset(1)
		ehdp.Negative().BucketCounts().FromRaw([]uint64{1})
		ehdp.Attributes().PutStr("password", "eh-secret")

		smry := sm.Metrics().AppendEmpty()
		smry.SetName("summary")
		smryDP := smry.SetEmptySummary().DataPoints().AppendEmpty()
		smryDP.SetCount(2)
		smryDP.SetSum(5.0)
		qv := smryDP.QuantileValues().AppendEmpty()
		qv.SetQuantile(0.5)
		qv.SetValue(2.5)
		smryDP.Attributes().PutStr("password", "summary-secret")

		got := r.Metrics(md)
		want := pmetric.NewMetrics()
		md.CopyTo(want)
		r.RedactMetrics(want)

		m := &pmetric.JSONMarshaler{}
		gotB, err := m.MarshalMetrics(got)
		if err != nil {
			t.Fatal(err)
		}
		wantB, err := m.MarshalMetrics(want)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotB, wantB) {
			t.Fatalf("Metrics bounded copy mismatch:\ngot:  %s\nwant: %s", gotB, wantB)
		}
	})
}

// TestBoundedCopyDepth5000UnderSmallStack proves Traces, Logs, Metrics,
// CloneLogs, CloneMetrics, and single-record Copy* helpers never recurse into
// pdata's unbounded CopyTo on depth-5000 inputs. Under a 512 KiB stack cap,
// pdata.CopyTo overflows inside CopyKeyValueSlice, whereas depth-bounded
// copy-and-redact finishes cleanly and caps output at MaxNestingDepth+1.
func TestBoundedCopyDepth5000UnderSmallStack(t *testing.T) {
	const (
		capDepth   = 16
		deepDepth  = 5000
		plainLeaf  = "unpatterned-depth-5000-sentinel"
		stackLimit = 512 * 1024
	)
	r := mustNew(t, Config{
		BlockedKeys:     DefaultBlockedKeys(),
		RedactLogBody:   false,
		MaxNestingDepth: capDepth,
	})

	// Build depth-5000 fixtures iteratively before lowering the stack limit.
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	buildNestedValue(sp.Attributes().PutEmpty("deep"), deepDepth, "mixed", plainLeaf)

	ld := plog.NewLogs()
	lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	buildNestedValue(lr.Attributes().PutEmpty("deep_attr"), deepDepth, "map", plainLeaf)
	buildNestedValue(lr.Body(), deepDepth, "slice", plainLeaf)

	md := pmetric.NewMetrics()
	dp := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints().AppendEmpty()
	buildNestedValue(dp.Attributes().PutEmpty("deep"), deepDepth, "mixed", plainLeaf)

	prev := debug.SetMaxStack(stackLimit)
	defer debug.SetMaxStack(prev)

	done := make(chan struct{})
	go func() {
		defer close(done)
		outT := r.Traces(td)
		vT, _ := outT.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().Get("deep")
		if got := maxNestedDepth(vT); got != capDepth+1 {
			t.Errorf("Traces depth = %d, want %d", got, capDepth+1)
		}
		if strings.Contains(string(marshalTraces(t, outT)), plainLeaf) {
			t.Error("Traces leaked depth-5000 leaf")
		}

		outL := r.Logs(ld)
		outLR := outL.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
		vLA, _ := outLR.Attributes().Get("deep_attr")
		if got := maxNestedDepth(vLA); got != capDepth+1 {
			t.Errorf("Logs attr depth = %d, want %d", got, capDepth+1)
		}
		if got := maxNestedDepth(outLR.Body()); got != capDepth+1 {
			t.Errorf("Logs body depth = %d, want %d", got, capDepth+1)
		}

		clonedL := r.CloneLogs(ld)
		if clonedL == ld {
			t.Error("CloneLogs should return a depth-capped clone")
		}

		outM := r.Metrics(md)
		vM, _ := outM.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints().At(0).Attributes().Get("deep")
		if got := maxNestedDepth(vM); got != capDepth+1 {
			t.Errorf("Metrics depth = %d, want %d", got, capDepth+1)
		}
		clonedM := r.CloneMetrics(md)
		if clonedM == md {
			t.Error("CloneMetrics should return a depth-capped clone")
		}

		singleSpan := ptrace.NewSpan()
		r.CopySpan(singleSpan, sp)
		vSS, _ := singleSpan.Attributes().Get("deep")
		if got := maxNestedDepth(vSS); got != capDepth+1 {
			t.Errorf("CopySpan depth = %d, want %d", got, capDepth+1)
		}

		singleLR := plog.NewLogRecord()
		r.CopyLogRecord(singleLR, lr)
		if got := maxNestedDepth(singleLR.Body()); got != capDepth+1 {
			t.Errorf("CopyLogRecord body depth = %d, want %d", got, capDepth+1)
		}

		singleDP := pmetric.NewNumberDataPoint()
		r.CopyNumberDataPoint(singleDP, dp)
		vDP, _ := singleDP.Attributes().Get("deep")
		if got := maxNestedDepth(vDP); got != capDepth+1 {
			t.Errorf("CopyNumberDataPoint depth = %d, want %d", got, capDepth+1)
		}
	}()
	<-done
}

func TestDefaultBlockedKeysSemconvHeaderVariants(t *testing.T) {
	r := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys()})
	for _, k := range []string{
		"http.request.header.api-key",
		"proxy_authorization",
		"http.request.header.proxy_authorization",
	} {
		if !r.KeyBlocked(k) {
			t.Errorf("DefaultBlockedKeys must block %q", k)
		}
	}
}

func TestCompilePatternsRejectsEmptyMatchingRegex(t *testing.T) {
	for _, bad := range []string{"sk-[0-9]+|", "(?:secret)?", ".*"} {
		if _, err := CompilePatterns([]string{bad}); err == nil {
			t.Errorf("CompilePatterns(%q) = nil, want error rejecting empty-string match", bad)
		}
	}
}

func TestDefaultBlockedKeysCoversAdditionalCredentialShapes(t *testing.T) {
	r := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys()})
	for _, k := range []string{
		"private-key",
		"tls-private-key-id",
		"private.key",
		"tls.private.key",
		"privatekey",
		"ssh.privatekey.pem",
		"passphrase",
		"ssh_passphrase",
		"credential",
		"gcp.credential",
		"api.key",
		"service.api.key",
		"service.api-key",
		"custom_authorization",
	} {
		if !r.KeyBlocked(k) {
			t.Errorf("DefaultBlockedKeys must block %q", k)
		}
	}
	seen := make(map[string]bool)
	for _, k := range DefaultBlockedKeys() {
		if k == "" {
			t.Fatal("DefaultBlockedKeys contains empty entry")
		}
		if seen[k] {
			t.Errorf("DefaultBlockedKeys contains duplicate entry %q", k)
		}
		seen[k] = true
	}
}

func TestTracesScrubSpanNameStatusMessageAndEventName(t *testing.T) {
	newBatch := func(spanName, statusMsg, ev1Name, ev2Name string) ptrace.Traces {
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(pcommon.TraceID([16]byte{1}))
		sp.SetSpanID(pcommon.SpanID([8]byte{1}))
		sp.SetName(spanName)
		sp.Status().SetCode(ptrace.StatusCodeError)
		sp.Status().SetMessage(statusMsg)
		sp.Events().AppendEmpty().SetName(ev1Name)
		sp.Events().AppendEmpty().SetName(ev2Name)
		return td
	}

	t.Run("copy-on-write and in-place scrub all three fields and count matches", func(t *testing.T) {
		var gotKeys, gotValues int
		r := mustNew(t, Config{
			BlockedKeys:          DefaultBlockedKeys(),
			BlockedValuePatterns: []string{`sk-live-[0-9a-f]+`, `(?i)bearer\s+\S+`},
			OnRedact: func(mt string, n int) {
				switch mt {
				case MatchKey:
					gotKeys += n
				case MatchValue:
					gotValues += n
				}
			},
		})

		in := newBatch(
			"GET /callback?key="+secret,
			"upstream rejected Bearer "+secret+" token",
			"retry Bearer "+secret,
			"clean-event",
		)
		before := marshalTraces(t, in)
		out := r.Traces(in)
		if out == in {
			t.Fatal("expected matching span fields to trigger clone")
		}
		if after := marshalTraces(t, in); !bytes.Equal(before, after) {
			t.Fatal("input traces were mutated")
		}
		if gotKeys != 0 {
			t.Errorf("OnRedact keys = %d, want 0", gotKeys)
		}
		if gotValues != 3 {
			t.Errorf("OnRedact values = %d, want 3 (span name, status message, event[0] name)", gotValues)
		}

		sp := out.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
		if got := sp.Name(); got != "GET /callback?key="+DefaultMaskReplacement {
			t.Errorf("span.Name = %q", got)
		}
		if got := sp.Status().Message(); got != "upstream rejected "+DefaultMaskReplacement+" token" {
			t.Errorf("span.Status.Message = %q", got)
		}
		if got := sp.Events().At(0).Name(); got != "retry "+DefaultMaskReplacement {
			t.Errorf("event[0].Name = %q", got)
		}
		if got := sp.Events().At(1).Name(); got != "clean-event" {
			t.Errorf("event[1].Name = %q, want clean-event", got)
		}

		// Single-span CopySpan must also scrub all three fields without firing OnRedact.
		copiedSpan := ptrace.NewSpan()
		r.CopySpan(copiedSpan, in.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0))
		if gotKeys != 0 || gotValues != 3 {
			t.Errorf("CopySpan fired OnRedact: keys=%d values=%d, want (0, 3)", gotKeys, gotValues)
		}
		if got := copiedSpan.Name(); got != "GET /callback?key="+DefaultMaskReplacement {
			t.Errorf("CopySpan Name = %q", got)
		}
		if got := copiedSpan.Status().Message(); got != "upstream rejected "+DefaultMaskReplacement+" token" {
			t.Errorf("CopySpan Status.Message = %q", got)
		}
		if got := copiedSpan.Events().At(0).Name(); got != "retry "+DefaultMaskReplacement {
			t.Errorf("CopySpan event[0].Name = %q", got)
		}
		if got := copiedSpan.Events().At(1).Name(); got != "clean-event" {
			t.Errorf("CopySpan event[1].Name = %q, want clean-event", got)
		}

		// In-place RedactTraces must match copy-on-write output and counts.
		k, v := r.RedactTraces(in)
		if k != 0 || v != 3 {
			t.Errorf("RedactTraces = (%d, %d), want (0, 3)", k, v)
		}
		if !bytes.Equal(marshalTraces(t, in), marshalTraces(t, out)) {
			t.Error("in-place RedactTraces disagrees with copy-on-write Traces")
		}
	})

	t.Run("each span text field independently triggers clone", func(t *testing.T) {
		r := mustNew(t, Config{BlockedValuePatterns: []string{`sk-live-[0-9a-f]+`}})
		cases := []struct {
			name      string
			in        ptrace.Traces
			checkSpan func(t *testing.T, sp ptrace.Span)
		}{
			{
				name: "span.Name only",
				in:   newBatch("op "+secret, "ok", "ev", "ev2"),
				checkSpan: func(t *testing.T, sp ptrace.Span) {
					if sp.Name() != "op "+DefaultMaskReplacement {
						t.Fatalf("span.Name = %q", sp.Name())
					}
				},
			},
			{
				name: "span.Status.Message only",
				in:   newBatch("op", "err "+secret, "ev", "ev2"),
				checkSpan: func(t *testing.T, sp ptrace.Span) {
					if sp.Status().Message() != "err "+DefaultMaskReplacement {
						t.Fatalf("span.Status.Message = %q", sp.Status().Message())
					}
				},
			},
			{
				name: "event.Name only",
				in:   newBatch("op", "ok", "ev", "boom "+secret),
				checkSpan: func(t *testing.T, sp ptrace.Span) {
					if sp.Events().At(1).Name() != "boom "+DefaultMaskReplacement {
						t.Fatalf("event[1].Name = %q", sp.Events().At(1).Name())
					}
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				out := r.Traces(tc.in)
				if out == tc.in {
					t.Fatal("expected clone when span text field matches")
				}
				tc.checkSpan(t, out.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0))
			})
		}
	})

	t.Run("literal mask expansion is prevented and keys-only leaves span text untouched", func(t *testing.T) {
		lit := mustNew(t, Config{
			BlockedValuePatterns: []string{`(sk-\w+)`},
			MaskReplacement:      "$1<hidden>",
		})
		in := newBatch("sk-abc", "failed sk-abc", "ev sk-abc", "")
		out := lit.Traces(in)
		sp := out.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
		if sp.Name() != "$1<hidden>" || sp.Status().Message() != "failed $1<hidden>" || sp.Events().At(0).Name() != "ev $1<hidden>" {
			t.Fatalf("unexpected literal mask output: name=%q msg=%q ev=%q", sp.Name(), sp.Status().Message(), sp.Events().At(0).Name())
		}

		keysOnly := mustNew(t, Config{BlockedKeys: DefaultBlockedKeys()})
		clean := newBatch("password", "authorization", "api_key", "")
		if got := keysOnly.Traces(clean); got != clean {
			t.Fatal("keys-only redactor must not alter or clone span/status/event names")
		}
	})

	t.Run("empty span text strings fast-path with zero allocations", func(t *testing.T) {
		r := mustNew(t, Config{BlockedValuePatterns: []string{`sk-live-[0-9a-f]+`}})
		clean := ptrace.NewTraces()
		sp := clean.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		sp.SetTraceID(pcommon.TraceID([16]byte{1}))
		sp.SetSpanID(pcommon.SpanID([8]byte{1}))
		sp.Events().AppendEmpty() // empty event name

		if out := r.Traces(clean); out != clean {
			t.Fatal("clean batch with empty span strings must not clone")
		}
		allocs := testing.AllocsPerRun(100, func() {
			if out := r.Traces(clean); out != clean {
				t.Fatal("unexpected clone")
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})
}
