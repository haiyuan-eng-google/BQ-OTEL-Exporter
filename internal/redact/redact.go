// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

// Package redact scrubs sensitive attribute keys and string values from
// OTLP telemetry before the exporter offloads, size-checks, fingerprints,
// or serializes it.
//
// The ordering matters more than the matching. GCS object keys and the
// synthesized insert_id / point_fingerprint columns are content-addressed, so a
// secret that is only masked at JSON-encoding time would still be uploaded in
// cleartext and would still leak through its digest. Callers therefore run a
// Redactor as step 0 of every transform and feed the redacted copy to every
// later stage.
//
// Redaction never mutates the batch it is given. Traces, Logs, and Metrics
// scan first and return the input untouched when nothing matches; only when
// a key or value matches is the batch cloned, once, and redacted in place.
// That keeps the no-match hot path allocation-free, and a matching batch
// costs one clone rather than one per record. Resource and
// InstrumentationScope attributes are shared by every record in their group,
// so they are scanned and masked once per group, not once per record.
package redact // import "github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/redact"

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/xpdata/entity"
)

// Match types reported to OnRedact. They are the only two values the
// redacted_values metric's match_type label ever takes.
const (
	MatchKey   = "key"
	MatchValue = "value"
)

// DefaultMaskReplacement replaces a blocked key's value or a matched value
// substring when the configuration names no replacement.
const DefaultMaskReplacement = "[REDACTED]"

// DefaultMaxNestingDepth is the default recursion depth ceiling applied when
// Config.MaxNestingDepth is unset (<= 0). It matches
// transform.DefaultLimits().MaxNestingDepth (depth 1 is a scalar attribute
// value or top-level log body).
const DefaultMaxNestingDepth = 16

// DefaultBlockedKeys returns the key names and globs that are blocked unless
// the configuration disables them. Matching is case-insensitive; a name
// containing '*' is a glob.
//
// The list is the exact names credentials travel under (headers, query
// parameters, SDK option names) plus globs for the words that name a secret:
// "secret", "password", "passwd", "passphrase", "credential", "api.key", and
// "private_key" / "private-key" / "private.key" / "privatekey" anywhere in a
// key, and "token" at the end of one. Masking too much costs a column of
// "[REDACTED]"; masking too little leaks, so these globs are deliberately
// broad.
//
// Token is the one word that is not matched in the middle of a key. A
// "*token*" glob would also mask gen_ai.usage.input_tokens,
// gen_ai.usage.output_tokens, and gen_ai.token.type, which are counts and
// enums rather than credentials. The GenAI views read the counts with
// LAX_INT64, so a masked count turns those view columns to NULL. Keys are
// compared lower-cased, so "*token" still covers access_token,
// session_token, x-auth-token, and camelCase forms such as accessToken. A
// key that puts the word first or in the middle, such as token_value or a
// plural "tokens", is not matched; operators add those to blocked_keys.
func DefaultBlockedKeys() []string {
	return []string{
		// Exact header, parameter, and field names.
		"authorization",
		"proxy-authorization",
		"cookie",
		"set-cookie",
		"x-api-key",
		"api_key",
		"api-key",
		"api.key",
		"apikey",
		"client_secret",
		"access_token",
		"refresh_token",
		"id_token",
		"token",
		"password",
		"passwd",
		"passphrase",
		"secret",
		"private_key",
		"private-key",
		"private.key",
		"privatekey",
		"credential",
		"credentials",
		// Broad globs: these words name a secret wherever they appear.
		"*secret*",
		"*password*",
		"*passwd*",
		"*passphrase*",
		"*private_key*",
		"*private-key*",
		"*private.key*",
		"*privatekey*",
		"*credential*",
		"*api.key*",
		// End-anchored on purpose; see above.
		"*token",
		// Suffix forms of the exact names above, including the semconv
		// http.request.header.* shapes such as ...header.authorization.
		"*_api_key",
		"*-api-key",
		"*.api_key",
		"*.api-key",
		"*apikey",
		"*.authorization",
		"*-authorization",
		"*_authorization",
		"*cookie",
	}
}

// Config builds a Redactor.
type Config struct {
	// BlockedKeys are attribute keys whose entire value is replaced by
	// MaskReplacement. A key is matched case-insensitively; a key containing
	// '*' is a glob where '*' matches any run of characters.
	BlockedKeys []string
	// BlockedValuePatterns are RE2 regular expressions. Every match inside a
	// string attribute value, span name, span status message, span event name,
	// or (when RedactLogBody is set) string log body is replaced by
	// MaskReplacement.
	BlockedValuePatterns []string
	// MaskReplacement is the replacement text. Empty means
	// DefaultMaskReplacement.
	MaskReplacement string
	// RedactLogBody applies value patterns (and, for map bodies, key
	// matching) to plog.LogRecord.Body as well as to attributes. Regardless of
	// this flag, values in plog.LogRecord.Body nested beyond MaxNestingDepth
	// are still scrubbed to MaskReplacement without recursing deeper.
	RedactLogBody bool
	// MaxNestingDepth bounds recursive map/slice traversal during redaction,
	// using the same depth model as transform.Limits.MaxNestingDepth (depth 1
	// is a scalar attribute value or top-level log body). Values <= 0 default
	// to DefaultMaxNestingDepth. Any value nested beyond MaxNestingDepth is
	// replaced with MaskReplacement without recursing deeper so adversarial
	// nesting cannot overflow the stack or leak deep cleartext while still
	// preserving the depth > MaxNestingDepth violation for downstream Limits.
	MaxNestingDepth int
	// OnRedact, when set, is called once per redacted batch and match type
	// with the number of keys or values replaced. It never receives key names
	// or values.
	OnRedact func(matchType string, n int)
}

// Redactor applies a compiled Config. The zero value and a nil *Redactor are
// both no-ops, so callers can hold one unconditionally.
type Redactor struct {
	exact map[string]struct{}
	// Globs are split by shape so a single-star suffix or prefix form, such
	// as "*token" or "x-*", is a HasSuffix / HasPrefix instead of a wildcard
	// walk.
	suffixes []string
	prefixes []string
	globs    []string
	// valuePattern is every configured value pattern folded into one
	// alternation, so each string value is scanned once however many
	// patterns are configured. Nil when there are none.
	valuePattern    *regexp.Regexp
	mask            string
	logBody         bool
	maxNestingDepth int
	onRedact        func(matchType string, n int)
}

// CompilePatterns compiles RE2 value patterns, reporting the first invalid
// one by position so a configuration error names the offending entry.
func CompilePatterns(patterns []string) ([]*regexp.Regexp, error) {
	out := make([]*regexp.Regexp, 0, len(patterns))
	for i, p := range patterns {
		if strings.TrimSpace(p) == "" {
			return nil, fmt.Errorf("blocked_value_patterns[%d] is empty", i)
		}
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, fmt.Errorf("blocked_value_patterns[%d] %q is not a valid RE2 regular expression: %w", i, p, err)
		}
		if re.MatchString("") {
			return nil, fmt.Errorf("blocked_value_patterns[%d] %q matches empty strings", i, p)
		}
		out = append(out, re)
	}
	return out, nil
}

// New compiles cfg. It fails only on an invalid value pattern or an empty
// blocked key, both of which Config validation is expected to have rejected
// already.
func New(cfg Config) (*Redactor, error) {
	// Compile individually first so an invalid entry is reported by position,
	// then fold them into one alternation for execution.
	if _, err := CompilePatterns(cfg.BlockedValuePatterns); err != nil {
		return nil, err
	}
	maxDepth := cfg.MaxNestingDepth
	if maxDepth <= 0 {
		maxDepth = DefaultMaxNestingDepth
	}
	r := &Redactor{
		exact:           make(map[string]struct{}, len(cfg.BlockedKeys)),
		mask:            cfg.MaskReplacement,
		logBody:         cfg.RedactLogBody,
		maxNestingDepth: maxDepth,
		onRedact:        cfg.OnRedact,
	}
	if len(cfg.BlockedValuePatterns) > 0 {
		parts := make([]string, 0, len(cfg.BlockedValuePatterns))
		for _, p := range cfg.BlockedValuePatterns {
			parts = append(parts, "(?:"+p+")")
		}
		combined, err := regexp.Compile(strings.Join(parts, "|"))
		if err != nil {
			return nil, fmt.Errorf("blocked_value_patterns cannot be combined: %w", err)
		}
		r.valuePattern = combined
	}
	if r.mask == "" {
		r.mask = DefaultMaskReplacement
	}
	for i, k := range cfg.BlockedKeys {
		k = normalizeKey(k)
		if k == "" {
			return nil, fmt.Errorf("blocked_keys[%d] is empty", i)
		}
		stars := strings.Count(k, "*")
		switch {
		case stars == 0:
			r.exact[k] = struct{}{}
		case stars == 1 && strings.HasPrefix(k, "*"):
			r.suffixes = append(r.suffixes, k[1:])
		case stars == 1 && strings.HasSuffix(k, "*"):
			r.prefixes = append(r.prefixes, k[:len(k)-1])
		default:
			r.globs = append(r.globs, k)
		}
	}
	if len(r.exact) == 0 && len(r.suffixes) == 0 && len(r.prefixes) == 0 && len(r.globs) == 0 && r.valuePattern == nil && cfg.MaxNestingDepth <= 0 {
		return nil, errors.New("redaction has no blocked keys and no value patterns")
	}
	return r, nil
}

func normalizeKey(k string) string {
	return strings.ToLower(strings.TrimSpace(k))
}

// KeyBlocked reports whether an attribute key would have its value masked.
func (r *Redactor) KeyBlocked(key string) bool {
	if r == nil {
		return false
	}
	k := normalizeKey(key)
	if _, ok := r.exact[k]; ok {
		return true
	}
	for _, s := range r.suffixes {
		if strings.HasSuffix(k, s) {
			return true
		}
	}
	for _, p := range r.prefixes {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	for _, g := range r.globs {
		if wildcardMatch(g, k) {
			return true
		}
	}
	return false
}

// wildcardMatch reports whether s matches pattern, where '*' matches any
// (possibly empty) run of bytes and every other byte matches itself. Both
// arguments are expected to be lower-cased already.
func wildcardMatch(pattern, s string) bool {
	p, i := 0, 0
	star, mark := -1, 0
	for i < len(s) {
		switch {
		case p < len(pattern) && pattern[p] == '*':
			star, mark = p, i
			p++
		case p < len(pattern) && pattern[p] == s[i]:
			p++
			i++
		case star >= 0:
			p = star + 1
			mark++
			i = mark
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

// counts accumulates replacements made by one apply pass.
type counts struct {
	keys, values int
}

func (r *Redactor) report(c counts) {
	if r == nil || r.onRedact == nil {
		return
	}
	if c.keys > 0 {
		r.onRedact(MatchKey, c.keys)
	}
	if c.values > 0 {
		r.onRedact(MatchValue, c.values)
	}
}

func (r *Redactor) isNoOp() bool {
	return r == nil ||
		(len(r.exact) == 0 && len(r.suffixes) == 0 && len(r.prefixes) == 0 && len(r.globs) == 0 && r.valuePattern == nil && r.maxNestingDepth <= 0)
}

func (r *Redactor) maskText() string {
	if r == nil || r.mask == "" {
		return DefaultMaskReplacement
	}
	return r.mask
}

func (r *Redactor) maxDepth() int {
	if r == nil || r.maxNestingDepth <= 0 {
		return DefaultMaxNestingDepth
	}
	return r.maxNestingDepth
}

// MaxNestingDepth returns the effective recursion depth ceiling enforced by r.
func (r *Redactor) MaxNestingDepth() int {
	return r.maxDepth()
}

// Traces returns td unchanged when nothing in it matches, and otherwise a
// depth-bounded redacted deep copy. The input is never mutated.
func (r *Redactor) Traces(td ptrace.Traces) ptrace.Traces {
	if r.isNoOp() || !r.walkTraces(td, false, nil) {
		return td
	}
	out := ptrace.NewTraces()
	var c counts
	r.copyTraces(out, td, &c)
	r.report(c)
	return out
}

// Logs returns ld unchanged when nothing in it matches, and otherwise a
// depth-bounded redacted deep copy. The input is never mutated.
func (r *Redactor) Logs(ld plog.Logs) plog.Logs {
	if r.isNoOp() || !r.walkLogs(ld, false, nil) {
		return ld
	}
	out := plog.NewLogs()
	var c counts
	r.copyLogs(out, ld, &c)
	r.report(c)
	return out
}

// Metrics returns md unchanged when nothing in it matches, and otherwise a
// depth-bounded redacted deep copy. The input is never mutated.
func (r *Redactor) Metrics(md pmetric.Metrics) pmetric.Metrics {
	if r.isNoOp() || !r.walkMetrics(md, false, nil) {
		return md
	}
	out := pmetric.NewMetrics()
	var c counts
	r.copyMetrics(out, md, &c)
	r.report(c)
	return out
}

// CloneLogs returns ld unchanged when nothing matches, and otherwise a
// depth-bounded redacted copy without calling OnRedact. It is meant for
// secondary passes such as retry-peer fingerprinting whose matches were
// already counted by Logs.
func (r *Redactor) CloneLogs(ld plog.Logs) plog.Logs {
	if r.isNoOp() || !r.walkLogs(ld, false, nil) {
		return ld
	}
	out := plog.NewLogs()
	r.copyLogs(out, ld, nil)
	return out
}

// CloneMetrics is CloneLogs for metrics.
func (r *Redactor) CloneMetrics(md pmetric.Metrics) pmetric.Metrics {
	if r.isNoOp() || !r.walkMetrics(md, false, nil) {
		return md
	}
	out := pmetric.NewMetrics()
	r.copyMetrics(out, md, nil)
	return out
}

// CopyResource overwrites dst with src while redacting and depth-capping its
// attributes in a single bounded pass, without calling OnRedact. When r is nil
// or a no-op, it falls back to src.CopyTo(dst). Callers typically pass a fresh
// dst (from AppendEmpty or New*).
func (r *Redactor) CopyResource(dst, src pcommon.Resource) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copyResource(dst, src, nil)
}

// CopyScope overwrites dst with src while redacting and depth-capping its
// attributes in a single bounded pass, without calling OnRedact. When r is nil
// or a no-op, it falls back to src.CopyTo(dst). Callers typically pass a fresh
// dst (from AppendEmpty or New*).
func (r *Redactor) CopyScope(dst, src pcommon.InstrumentationScope) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copyScope(dst, src, nil)
}

// CopyMap overwrites dst with src while redacting and depth-capping entries in
// a single bounded pass, without calling OnRedact. When r is nil or a no-op, it
// falls back to src.CopyTo(dst). Callers typically pass a fresh dst.
func (r *Redactor) CopyMap(dst, src pcommon.Map) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copyMapRedacted(dst, src, 1, true, nil)
}

// CopySpan overwrites dst with src while scrubbing span name, status message,
// and event names and redacting and depth-capping span, event, and link
// attributes in a single bounded pass, without calling OnRedact. When r is nil
// or a no-op, it falls back to src.CopyTo(dst). Callers typically pass a fresh
// dst (from AppendEmpty or NewSpan).
func (r *Redactor) CopySpan(dst, src ptrace.Span) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copySpan(dst, src, nil)
}

// CopyLogRecord overwrites dst with src while redacting and depth-capping its
// attributes and body in a single bounded pass, without calling OnRedact. When
// r is nil or a no-op, it falls back to src.CopyTo(dst). Callers typically pass
// a fresh dst (from AppendEmpty or NewLogRecord).
func (r *Redactor) CopyLogRecord(dst, src plog.LogRecord) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copyLogRecord(dst, src, nil)
}

// CopyNumberDataPoint overwrites dst with src while redacting and depth-capping
// data-point and exemplar attributes in a single bounded pass, without calling
// OnRedact. When r is nil or a no-op, it falls back to src.CopyTo(dst).
// Callers typically pass a fresh dst (from AppendEmpty or NewNumberDataPoint).
func (r *Redactor) CopyNumberDataPoint(dst, src pmetric.NumberDataPoint) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copyNumberDataPoint(dst, src, nil)
}

// CopyHistogramDataPoint is CopyNumberDataPoint for histogram data points.
func (r *Redactor) CopyHistogramDataPoint(dst, src pmetric.HistogramDataPoint) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copyHistogramDataPoint(dst, src, nil)
}

// CopyExponentialHistogramDataPoint is CopyNumberDataPoint for exponential
// histogram data points.
func (r *Redactor) CopyExponentialHistogramDataPoint(dst, src pmetric.ExponentialHistogramDataPoint) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copyExponentialHistogramDataPoint(dst, src, nil)
}

// CopySummaryDataPoint is CopyNumberDataPoint for summary data points.
func (r *Redactor) CopySummaryDataPoint(dst, src pmetric.SummaryDataPoint) {
	if r.isNoOp() {
		src.CopyTo(dst)
		return
	}
	r.copySummaryDataPoint(dst, src, nil)
}

// RedactTraces redacts td in place and returns how many keys and values were
// replaced. It does not call OnRedact: it is meant for copies the caller has
// already made, such as the single-record payload of a quarantine row, whose
// matches were counted when the batch went through Traces.
func (r *Redactor) RedactTraces(td ptrace.Traces) (keys, values int) {
	if r.isNoOp() {
		return 0, 0
	}
	var c counts
	r.walkTraces(td, true, &c)
	return c.keys, c.values
}

// RedactLogs is RedactTraces for logs.
func (r *Redactor) RedactLogs(ld plog.Logs) (keys, values int) {
	if r.isNoOp() {
		return 0, 0
	}
	var c counts
	r.walkLogs(ld, true, &c)
	return c.keys, c.values
}

// RedactMetrics is RedactTraces for metrics.
func (r *Redactor) RedactMetrics(md pmetric.Metrics) (keys, values int) {
	if r.isNoOp() {
		return 0, 0
	}
	var c counts
	r.walkMetrics(md, true, &c)
	return c.keys, c.values
}

// RedactMap redacts one attribute map in place and returns how many keys and
// values were replaced. It does not call OnRedact.
func (r *Redactor) RedactMap(m pcommon.Map) (keys, values int) {
	if r.isNoOp() {
		return 0, 0
	}
	var c counts
	r.walkMap(m, true, &c)
	return c.keys, c.values
}

// The walk functions share one traversal for the dry-run scan and the apply
// pass. With apply false they return at the first match and never touch c;
// with apply true they visit everything, replace, and count into c.

func (r *Redactor) walkTraces(td ptrace.Traces, apply bool, c *counts) (hit bool) {
	for _, rs := range td.ResourceSpans().All() {
		if r.walkMap(rs.Resource().Attributes(), apply, c) {
			if !apply {
				return true
			}
			hit = true
		}
		for _, ss := range rs.ScopeSpans().All() {
			if r.walkMap(ss.Scope().Attributes(), apply, c) {
				if !apply {
					return true
				}
				hit = true
			}
			for _, span := range ss.Spans().All() {
				if r.walkSpan(span, apply, c) {
					if !apply {
						return true
					}
					hit = true
				}
			}
		}
	}
	return hit
}

func (r *Redactor) walkSpan(span ptrace.Span, apply bool, c *counts) (hit bool) {
	if r.valuePattern != nil {
		if out, ok := r.scrubString(span.Name(), apply, c); ok {
			if !apply {
				return true
			}
			span.SetName(out)
			hit = true
		}
		if out, ok := r.scrubString(span.Status().Message(), apply, c); ok {
			if !apply {
				return true
			}
			span.Status().SetMessage(out)
			hit = true
		}
	}
	if r.walkMap(span.Attributes(), apply, c) {
		if !apply {
			return true
		}
		hit = true
	}
	for _, ev := range span.Events().All() {
		if r.valuePattern != nil {
			if out, ok := r.scrubString(ev.Name(), apply, c); ok {
				if !apply {
					return true
				}
				ev.SetName(out)
				hit = true
			}
		}
		if r.walkMap(ev.Attributes(), apply, c) {
			if !apply {
				return true
			}
			hit = true
		}
	}
	for _, ln := range span.Links().All() {
		if r.walkMap(ln.Attributes(), apply, c) {
			if !apply {
				return true
			}
			hit = true
		}
	}
	return hit
}

func (r *Redactor) walkLogs(ld plog.Logs, apply bool, c *counts) (hit bool) {
	for _, rl := range ld.ResourceLogs().All() {
		if r.walkMap(rl.Resource().Attributes(), apply, c) {
			if !apply {
				return true
			}
			hit = true
		}
		for _, sl := range rl.ScopeLogs().All() {
			if r.walkMap(sl.Scope().Attributes(), apply, c) {
				if !apply {
					return true
				}
				hit = true
			}
			for _, lr := range sl.LogRecords().All() {
				if r.walkMap(lr.Attributes(), apply, c) {
					if !apply {
						return true
					}
					hit = true
				}
				if r.walkValueAtDepth(lr.Body(), 1, r.logBody, apply, c) {
					if !apply {
						return true
					}
					hit = true
				}
			}
		}
	}
	return hit
}

func (r *Redactor) walkMetrics(md pmetric.Metrics, apply bool, c *counts) (hit bool) {
	for _, rm := range md.ResourceMetrics().All() {
		if r.walkMap(rm.Resource().Attributes(), apply, c) {
			if !apply {
				return true
			}
			hit = true
		}
		for _, sm := range rm.ScopeMetrics().All() {
			if r.walkMap(sm.Scope().Attributes(), apply, c) {
				if !apply {
					return true
				}
				hit = true
			}
			for _, m := range sm.Metrics().All() {
				if r.walkMetric(m, apply, c) {
					if !apply {
						return true
					}
					hit = true
				}
			}
		}
	}
	return hit
}

func (r *Redactor) walkMetric(m pmetric.Metric, apply bool, c *counts) (hit bool) {
	if r.walkMap(m.Metadata(), apply, c) {
		if !apply {
			return true
		}
		hit = true
	}
	point := func(attrs pcommon.Map, exemplars pmetric.ExemplarSlice) bool {
		if r.walkMap(attrs, apply, c) {
			if !apply {
				return true
			}
			hit = true
		}
		for _, ex := range exemplars.All() {
			if r.walkMap(ex.FilteredAttributes(), apply, c) {
				if !apply {
					return true
				}
				hit = true
			}
		}
		return false
	}
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		for _, dp := range m.Gauge().DataPoints().All() {
			if point(dp.Attributes(), dp.Exemplars()) {
				return true
			}
		}
	case pmetric.MetricTypeSum:
		for _, dp := range m.Sum().DataPoints().All() {
			if point(dp.Attributes(), dp.Exemplars()) {
				return true
			}
		}
	case pmetric.MetricTypeHistogram:
		for _, dp := range m.Histogram().DataPoints().All() {
			if point(dp.Attributes(), dp.Exemplars()) {
				return true
			}
		}
	case pmetric.MetricTypeExponentialHistogram:
		for _, dp := range m.ExponentialHistogram().DataPoints().All() {
			if point(dp.Attributes(), dp.Exemplars()) {
				return true
			}
		}
	case pmetric.MetricTypeSummary:
		for _, dp := range m.Summary().DataPoints().All() {
			if point(dp.Attributes(), pmetric.NewExemplarSlice()) {
				return true
			}
		}
	}
	return hit
}

// walkMap matches keys first: a blocked key has its whole value replaced,
// whatever its type, so a nested map under a blocked key is not descended
// into. Other values are scanned for value patterns up to r.maxDepth().
func (r *Redactor) walkMap(m pcommon.Map, apply bool, c *counts) bool {
	return r.walkMapAtDepth(m, 1, true, apply, c)
}

func (r *Redactor) walkMapAtDepth(m pcommon.Map, valueDepth int, redactContent, apply bool, c *counts) (hit bool) {
	maxDepth := r.maxDepth()
	mask := r.maskText()
	for k, v := range m.All() {
		if redactContent && r.KeyBlocked(k) {
			if !apply {
				return true
			}
			v.SetStr(mask)
			if c != nil {
				c.keys++
			}
			hit = true
			continue
		}
		if valueDepth > maxDepth {
			if !apply {
				return true
			}
			v.SetStr(mask)
			if c != nil {
				c.values++
			}
			hit = true
			continue
		}
		if r.walkValueAtDepth(v, valueDepth, redactContent, apply, c) {
			if !apply {
				return true
			}
			hit = true
		}
	}
	return hit
}

func (r *Redactor) scrubString(s string, apply bool, c *counts) (string, bool) {
	if r.valuePattern == nil || s == "" {
		return "", false
	}
	if !apply {
		return "", r.valuePattern.MatchString(s)
	}
	// Literal replacement: a mask such as "$1" must not expand.
	out := r.valuePattern.ReplaceAllLiteralString(s, r.maskText())
	if out == s {
		return "", false
	}
	if c != nil {
		c.values++
	}
	return out, true
}

func (r *Redactor) walkValueAtDepth(v pcommon.Value, depth int, redactContent, apply bool, c *counts) (hit bool) {
	if depth > r.maxDepth() {
		if !apply {
			return true
		}
		v.SetStr(r.maskText())
		if c != nil {
			c.values++
		}
		return true
	}
	switch v.Type() {
	case pcommon.ValueTypeStr:
		if !redactContent {
			return false
		}
		if out, ok := r.scrubString(v.Str(), apply, c); ok {
			if !apply {
				return true
			}
			v.SetStr(out)
			return true
		}
		return false
	case pcommon.ValueTypeMap:
		return r.walkMapAtDepth(v.Map(), depth+1, redactContent, apply, c)
	case pcommon.ValueTypeSlice:
		for _, el := range v.Slice().All() {
			if r.walkValueAtDepth(el, depth+1, redactContent, apply, c) {
				if !apply {
					return true
				}
				hit = true
			}
		}
		return hit
	}
	// Ints, doubles, bools, bytes, and empty values are never scanned: byte
	// payloads are opaque and the others cannot carry a secret string.
	return false
}

// Single-pass depth-bounded copy-and-redact helpers. Unlike pdata's recursive
// CopyTo, these stop at r.maxDepth()+1 and mask blocked keys and over-depth
// subtrees without recursing into or copying deeper nodes.

func (r *Redactor) copyTraces(dst, src ptrace.Traces, c *counts) {
	srcRS := src.ResourceSpans()
	dstRS := dst.ResourceSpans()
	dstRS.EnsureCapacity(srcRS.Len())
	for _, rs := range srcRS.All() {
		drs := dstRS.AppendEmpty()
		r.copyResource(drs.Resource(), rs.Resource(), c)
		drs.SetSchemaUrl(rs.SchemaUrl())
		srcSS := rs.ScopeSpans()
		dstSS := drs.ScopeSpans()
		dstSS.EnsureCapacity(srcSS.Len())
		for _, ss := range srcSS.All() {
			dss := dstSS.AppendEmpty()
			r.copyScope(dss.Scope(), ss.Scope(), c)
			dss.SetSchemaUrl(ss.SchemaUrl())
			srcSpans := ss.Spans()
			dstSpans := dss.Spans()
			dstSpans.EnsureCapacity(srcSpans.Len())
			for _, sp := range srcSpans.All() {
				r.copySpan(dstSpans.AppendEmpty(), sp, c)
			}
		}
	}
}

func (r *Redactor) copyLogs(dst, src plog.Logs, c *counts) {
	srcRL := src.ResourceLogs()
	dstRL := dst.ResourceLogs()
	dstRL.EnsureCapacity(srcRL.Len())
	for _, rl := range srcRL.All() {
		drl := dstRL.AppendEmpty()
		r.copyResource(drl.Resource(), rl.Resource(), c)
		drl.SetSchemaUrl(rl.SchemaUrl())
		srcSL := rl.ScopeLogs()
		dstSL := drl.ScopeLogs()
		dstSL.EnsureCapacity(srcSL.Len())
		for _, sl := range srcSL.All() {
			dsl := dstSL.AppendEmpty()
			r.copyScope(dsl.Scope(), sl.Scope(), c)
			dsl.SetSchemaUrl(sl.SchemaUrl())
			srcLRs := sl.LogRecords()
			dstLRs := dsl.LogRecords()
			dstLRs.EnsureCapacity(srcLRs.Len())
			for _, lr := range srcLRs.All() {
				r.copyLogRecord(dstLRs.AppendEmpty(), lr, c)
			}
		}
	}
}

func (r *Redactor) copyMetrics(dst, src pmetric.Metrics, c *counts) {
	srcRM := src.ResourceMetrics()
	dstRM := dst.ResourceMetrics()
	dstRM.EnsureCapacity(srcRM.Len())
	for _, rm := range srcRM.All() {
		drm := dstRM.AppendEmpty()
		r.copyResource(drm.Resource(), rm.Resource(), c)
		drm.SetSchemaUrl(rm.SchemaUrl())
		srcSM := rm.ScopeMetrics()
		dstSM := drm.ScopeMetrics()
		dstSM.EnsureCapacity(srcSM.Len())
		for _, sm := range srcSM.All() {
			dsm := dstSM.AppendEmpty()
			r.copyScope(dsm.Scope(), sm.Scope(), c)
			dsm.SetSchemaUrl(sm.SchemaUrl())
			srcMs := sm.Metrics()
			dstMs := dsm.Metrics()
			dstMs.EnsureCapacity(srcMs.Len())
			for _, m := range srcMs.All() {
				r.copyMetric(dstMs.AppendEmpty(), m, c)
			}
		}
	}
}

func (r *Redactor) copyResource(dst, src pcommon.Resource, c *counts) {
	dst.SetDroppedAttributesCount(src.DroppedAttributesCount())
	r.copyMapRedacted(dst.Attributes(), src.Attributes(), 1, true, c)
	entity.ResourceEntityRefs(src).CopyTo(entity.ResourceEntityRefs(dst))
}

func (r *Redactor) copyScope(dst, src pcommon.InstrumentationScope, c *counts) {
	dst.SetName(src.Name())
	dst.SetVersion(src.Version())
	dst.SetDroppedAttributesCount(src.DroppedAttributesCount())
	r.copyMapRedacted(dst.Attributes(), src.Attributes(), 1, true, c)
}

func (r *Redactor) copySpan(dst, src ptrace.Span, c *counts) {
	dst.SetTraceID(src.TraceID())
	dst.SetSpanID(src.SpanID())
	dst.TraceState().FromRaw(src.TraceState().AsRaw())
	dst.SetParentSpanID(src.ParentSpanID())
	dst.SetFlags(src.Flags())
	if out, ok := r.scrubString(src.Name(), true, c); ok {
		dst.SetName(out)
	} else {
		dst.SetName(src.Name())
	}
	dst.SetKind(src.Kind())
	dst.SetStartTimestamp(src.StartTimestamp())
	dst.SetEndTimestamp(src.EndTimestamp())
	r.copyMapRedacted(dst.Attributes(), src.Attributes(), 1, true, c)
	dst.SetDroppedAttributesCount(src.DroppedAttributesCount())
	srcEvents := src.Events()
	dstEvents := dst.Events()
	if dstEvents.Len() > 0 {
		dstEvents.RemoveIf(func(ptrace.SpanEvent) bool { return true })
	}
	dstEvents.EnsureCapacity(srcEvents.Len())
	for _, ev := range srcEvents.All() {
		dev := dstEvents.AppendEmpty()
		dev.SetTimestamp(ev.Timestamp())
		if out, ok := r.scrubString(ev.Name(), true, c); ok {
			dev.SetName(out)
		} else {
			dev.SetName(ev.Name())
		}
		r.copyMapRedacted(dev.Attributes(), ev.Attributes(), 1, true, c)
		dev.SetDroppedAttributesCount(ev.DroppedAttributesCount())
	}
	dst.SetDroppedEventsCount(src.DroppedEventsCount())
	srcLinks := src.Links()
	dstLinks := dst.Links()
	if dstLinks.Len() > 0 {
		dstLinks.RemoveIf(func(ptrace.SpanLink) bool { return true })
	}
	dstLinks.EnsureCapacity(srcLinks.Len())
	for _, ln := range srcLinks.All() {
		dln := dstLinks.AppendEmpty()
		dln.SetTraceID(ln.TraceID())
		dln.SetSpanID(ln.SpanID())
		dln.TraceState().FromRaw(ln.TraceState().AsRaw())
		r.copyMapRedacted(dln.Attributes(), ln.Attributes(), 1, true, c)
		dln.SetDroppedAttributesCount(ln.DroppedAttributesCount())
		dln.SetFlags(ln.Flags())
	}
	dst.SetDroppedLinksCount(src.DroppedLinksCount())
	src.Status().CopyTo(dst.Status())
	if out, ok := r.scrubString(src.Status().Message(), true, c); ok {
		dst.Status().SetMessage(out)
	}
}

func (r *Redactor) copyLogRecord(dst, src plog.LogRecord, c *counts) {
	dst.SetTimestamp(src.Timestamp())
	dst.SetObservedTimestamp(src.ObservedTimestamp())
	dst.SetSeverityNumber(src.SeverityNumber())
	dst.SetSeverityText(src.SeverityText())
	if dst.Body().Type() != pcommon.ValueTypeEmpty {
		pcommon.NewValueEmpty().CopyTo(dst.Body())
	}
	r.copyValueRedacted(dst.Body(), src.Body(), 1, r.logBody, c)
	r.copyMapRedacted(dst.Attributes(), src.Attributes(), 1, true, c)
	dst.SetDroppedAttributesCount(src.DroppedAttributesCount())
	dst.SetFlags(src.Flags())
	dst.SetTraceID(src.TraceID())
	dst.SetSpanID(src.SpanID())
	dst.SetEventName(src.EventName())
}

func (r *Redactor) copyMetric(dst, src pmetric.Metric, c *counts) {
	dst.SetName(src.Name())
	dst.SetDescription(src.Description())
	dst.SetUnit(src.Unit())
	r.copyMapRedacted(dst.Metadata(), src.Metadata(), 1, true, c)
	switch src.Type() {
	case pmetric.MetricTypeGauge:
		srcDPs := src.Gauge().DataPoints()
		dstDPs := dst.SetEmptyGauge().DataPoints()
		dstDPs.EnsureCapacity(srcDPs.Len())
		for _, dp := range srcDPs.All() {
			r.copyNumberDataPoint(dstDPs.AppendEmpty(), dp, c)
		}
	case pmetric.MetricTypeSum:
		ss := src.Sum()
		ds := dst.SetEmptySum()
		ds.SetAggregationTemporality(ss.AggregationTemporality())
		ds.SetIsMonotonic(ss.IsMonotonic())
		srcDPs := ss.DataPoints()
		dstDPs := ds.DataPoints()
		dstDPs.EnsureCapacity(srcDPs.Len())
		for _, dp := range srcDPs.All() {
			r.copyNumberDataPoint(dstDPs.AppendEmpty(), dp, c)
		}
	case pmetric.MetricTypeHistogram:
		sh := src.Histogram()
		dh := dst.SetEmptyHistogram()
		dh.SetAggregationTemporality(sh.AggregationTemporality())
		srcDPs := sh.DataPoints()
		dstDPs := dh.DataPoints()
		dstDPs.EnsureCapacity(srcDPs.Len())
		for _, dp := range srcDPs.All() {
			r.copyHistogramDataPoint(dstDPs.AppendEmpty(), dp, c)
		}
	case pmetric.MetricTypeExponentialHistogram:
		seh := src.ExponentialHistogram()
		deh := dst.SetEmptyExponentialHistogram()
		deh.SetAggregationTemporality(seh.AggregationTemporality())
		srcDPs := seh.DataPoints()
		dstDPs := deh.DataPoints()
		dstDPs.EnsureCapacity(srcDPs.Len())
		for _, dp := range srcDPs.All() {
			r.copyExponentialHistogramDataPoint(dstDPs.AppendEmpty(), dp, c)
		}
	case pmetric.MetricTypeSummary:
		srcDPs := src.Summary().DataPoints()
		dstDPs := dst.SetEmptySummary().DataPoints()
		dstDPs.EnsureCapacity(srcDPs.Len())
		for _, dp := range srcDPs.All() {
			r.copySummaryDataPoint(dstDPs.AppendEmpty(), dp, c)
		}
	}
}

func (r *Redactor) copyExemplars(dst, src pmetric.ExemplarSlice, c *counts) {
	if dst.Len() > 0 {
		dst.RemoveIf(func(pmetric.Exemplar) bool { return true })
	}
	dst.EnsureCapacity(src.Len())
	for _, ex := range src.All() {
		dex := dst.AppendEmpty()
		r.copyMapRedacted(dex.FilteredAttributes(), ex.FilteredAttributes(), 1, true, c)
		dex.SetTimestamp(ex.Timestamp())
		switch ex.ValueType() {
		case pmetric.ExemplarValueTypeInt:
			dex.SetIntValue(ex.IntValue())
		case pmetric.ExemplarValueTypeDouble:
			dex.SetDoubleValue(ex.DoubleValue())
		}
		dex.SetTraceID(ex.TraceID())
		dex.SetSpanID(ex.SpanID())
	}
}

func (r *Redactor) copyNumberDataPoint(dst, src pmetric.NumberDataPoint, c *counts) {
	r.copyMapRedacted(dst.Attributes(), src.Attributes(), 1, true, c)
	dst.SetStartTimestamp(src.StartTimestamp())
	dst.SetTimestamp(src.Timestamp())
	switch src.ValueType() {
	case pmetric.NumberDataPointValueTypeInt:
		dst.SetIntValue(src.IntValue())
	case pmetric.NumberDataPointValueTypeDouble:
		dst.SetDoubleValue(src.DoubleValue())
	}
	r.copyExemplars(dst.Exemplars(), src.Exemplars(), c)
	dst.SetFlags(src.Flags())
}

func (r *Redactor) copyHistogramDataPoint(dst, src pmetric.HistogramDataPoint, c *counts) {
	r.copyMapRedacted(dst.Attributes(), src.Attributes(), 1, true, c)
	dst.SetStartTimestamp(src.StartTimestamp())
	dst.SetTimestamp(src.Timestamp())
	dst.SetCount(src.Count())
	if src.HasSum() {
		dst.SetSum(src.Sum())
	} else {
		dst.RemoveSum()
	}
	src.BucketCounts().CopyTo(dst.BucketCounts())
	src.ExplicitBounds().CopyTo(dst.ExplicitBounds())
	r.copyExemplars(dst.Exemplars(), src.Exemplars(), c)
	dst.SetFlags(src.Flags())
	if src.HasMin() {
		dst.SetMin(src.Min())
	} else {
		dst.RemoveMin()
	}
	if src.HasMax() {
		dst.SetMax(src.Max())
	} else {
		dst.RemoveMax()
	}
}

func (r *Redactor) copyExponentialHistogramDataPoint(dst, src pmetric.ExponentialHistogramDataPoint, c *counts) {
	r.copyMapRedacted(dst.Attributes(), src.Attributes(), 1, true, c)
	dst.SetStartTimestamp(src.StartTimestamp())
	dst.SetTimestamp(src.Timestamp())
	dst.SetCount(src.Count())
	if src.HasSum() {
		dst.SetSum(src.Sum())
	} else {
		dst.RemoveSum()
	}
	dst.SetScale(src.Scale())
	dst.SetZeroCount(src.ZeroCount())
	src.Positive().CopyTo(dst.Positive())
	src.Negative().CopyTo(dst.Negative())
	dst.SetFlags(src.Flags())
	r.copyExemplars(dst.Exemplars(), src.Exemplars(), c)
	if src.HasMin() {
		dst.SetMin(src.Min())
	} else {
		dst.RemoveMin()
	}
	if src.HasMax() {
		dst.SetMax(src.Max())
	} else {
		dst.RemoveMax()
	}
	dst.SetZeroThreshold(src.ZeroThreshold())
}

func (r *Redactor) copySummaryDataPoint(dst, src pmetric.SummaryDataPoint, c *counts) {
	r.copyMapRedacted(dst.Attributes(), src.Attributes(), 1, true, c)
	dst.SetStartTimestamp(src.StartTimestamp())
	dst.SetTimestamp(src.Timestamp())
	dst.SetCount(src.Count())
	dst.SetSum(src.Sum())
	src.QuantileValues().CopyTo(dst.QuantileValues())
	dst.SetFlags(src.Flags())
}

func (r *Redactor) copyMapRedacted(dst, src pcommon.Map, valueDepth int, redactContent bool, c *counts) {
	maxDepth := r.maxDepth()
	mask := r.maskText()
	if dst.Len() > 0 {
		dst.Clear()
	}
	dst.EnsureCapacity(src.Len())
	for k, v := range src.All() {
		dv := dst.PutEmpty(k)
		if redactContent && r.KeyBlocked(k) {
			dv.SetStr(mask)
			if c != nil {
				c.keys++
			}
			continue
		}
		if valueDepth > maxDepth {
			dv.SetStr(mask)
			if c != nil {
				c.values++
			}
			continue
		}
		r.copyValueRedacted(dv, v, valueDepth, redactContent, c)
	}
}

func (r *Redactor) copyValueRedacted(dst, src pcommon.Value, depth int, redactContent bool, c *counts) {
	if depth > r.maxDepth() {
		dst.SetStr(r.maskText())
		if c != nil {
			c.values++
		}
		return
	}
	switch src.Type() {
	case pcommon.ValueTypeEmpty:
		// dst is already empty.
	case pcommon.ValueTypeStr:
		s := src.Str()
		if redactContent {
			if out, ok := r.scrubString(s, true, c); ok {
				dst.SetStr(out)
				return
			}
		}
		dst.SetStr(s)
	case pcommon.ValueTypeInt:
		dst.SetInt(src.Int())
	case pcommon.ValueTypeDouble:
		dst.SetDouble(src.Double())
	case pcommon.ValueTypeBool:
		dst.SetBool(src.Bool())
	case pcommon.ValueTypeBytes:
		dst.SetEmptyBytes().FromRaw(src.Bytes().AsRaw())
	case pcommon.ValueTypeMap:
		r.copyMapRedacted(dst.SetEmptyMap(), src.Map(), depth+1, redactContent, c)
	case pcommon.ValueTypeSlice:
		srcSlice := src.Slice()
		dstSlice := dst.SetEmptySlice()
		dstSlice.EnsureCapacity(srcSlice.Len())
		for _, el := range srcSlice.All() {
			r.copyValueRedacted(dstSlice.AppendEmpty(), el, depth+1, redactContent, c)
		}
	}
}
