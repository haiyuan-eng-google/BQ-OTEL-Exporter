# Schema and delivery rationale

This page explains why the BigQuery tables, the deduplication views and the
write path look the way they do. It describes the `v1.0.0`
contract (table labels `otel_schema_major = "1"`, `otel_schema_minor = "0"`,
`otel_schema_patch = "0"`, `otel_schema_variant = "default"`). The definitions
themselves live in code, so this page does not repeat them:

- table DDL, deduplication SQL and companion views:
  [`internal/schema/schema.go`](../internal/schema/schema.go)
- the typed contract the exporter writes against:
  [`internal/schema/tableschema.go`](../internal/schema/tableschema.go)
- how append failures are classified:
  [`internal/bigquery/errors.go`](../internal/bigquery/errors.go)

Code comments that need this background point to this page instead of to an
external document, so each section is written to stand on its own.

> **The contract is frozen at `v1.0.0`.** Within `1.x` minor releases, only additive changes (new `NULLABLE` or `REPEATED` columns, companion views, TVFs, or search indexes) and relaxing an existing `REQUIRED` column to `NULLABLE` are permitted; any breaking column removal, rename, retype, or mode tightening (`NULLABLE` → `REQUIRED`) requires `v2.0.0` and a documented migration path in [`docs/migration.md`](migration.md).

## The design principle

The tables are a **versioned relational projection of the supported, validated
OTLP trace and log fields**. Application semantic conventions are interpreted in
views, not stored in columns, and `service_name` is the one deliberately
promoted attribute.

Keeping application semantics out of the columns matters because GenAI and agent
attribute names are still moving. The shipped views already coalesce
`gen_ai.system` with its successor `gen_ai.provider.name`, and read
`gcp.vertex.agent.*` attributes next to `gen_ai.*` ones. A view absorbs a change
like that with a `CREATE OR REPLACE`; a column set that encoded the conventions
would need a table migration each time.

Preservation is bounded. The contract keeps every field it supports and says
what happens to the rest: a record that cannot fit is rejected and counted (see
[Rejection and structural limits](#rejection-and-structural-limits)). It is not
a promise to reconstruct every conceivable OTLP payload.

## Table contract

Each row of the table below is a decision and the constraint that forced it.

| Decision | What forced it |
| --- | --- |
| **Every timestamp is stored twice**: a `TIMESTAMP` and the exact OTLP nanoseconds as `INT64` (`*_unix_nano`). | BigQuery `TIMESTAMP` has microsecond precision and OTLP carries nanoseconds. The `TIMESTAMP` is for querying and partitioning; the `INT64` keeps the exact value and orders retries whose microsecond times tie. OTLP nanoseconds are an unsigned 64-bit value, so a record whose nanoseconds exceed the `INT64` maximum is rejected (`timestamp_overflow`) instead of being stored wrongly. |
| **Zero is data, not absence.** A raw `*_unix_nano` column keeps a zero exactly as sent; the matching `TIMESTAMP` is `NULL` rather than claiming the Unix epoch. | OTLP lets an event or log record omit its times. Writing 1970-01-01 would look like a real time to every query. |
| `duration_nano` is precomputed as `INT64`. | Duration analysis is common, and the unit belongs in the name. Clock skew between hosts can put a span's end before its start, so a negative value is clamped to zero while the raw times stay as sent. |
| `kind` and `status.code` are stored as the **integer and the enum name** (`kind_name`, `status.code_name`). | The integer is the stable OTLP wire value and survives a number the producer sent outside the known enum. The name makes SQL readable without a join or a `CASE`, and is `NULL` for a value outside the enum. |
| Attributes, resource and scope attributes, event and link attributes, and the log body are **plain JSON without `attributes_schema` sidecars**. | Attribute keys are open-ended and vary by signal and framework, so no fixed column set covers them, and a repeated key/value record would force an `UNNEST` into every query. Plain JSON keeps one attribute a path expression (`JSON_VALUE`, `LAX_INT64`). Dropping the `*_schema` sidecars trades OTLP leaf-type preservation for a ~40%+ per-row wire and storage reduction (`v0alpha2` sidecars previously carried an explicit type map): an `int64` still travels as a decimal string so values outside $2^{53}-1$ never lose precision, and `bytes` serialize as base64 strings, so readers cannot distinguish `bytes` from base64 strings or quoted decimal integers from string attributes without application conventions. Keys are written in sorted order, so one logical record always encodes to the same bytes. |
| `service_name` is copied out of the `service.name` resource attribute into a column. | It appears in nearly every query and is the leading clustering column. The attribute also stays in `resource.attributes`. Nothing else is promoted: a second exception would start the slide into a semantic schema. |
| `events` and `links` are `REPEATED` records on the span row, not side tables. | A span stays atomic: one append, one row, one identity for deduplication. Side tables would each need their own identity, their own deduplication SQL, and a join for the common case. |
| Schema version is carried in **`otel_schema_*` table metadata labels** rather than a per-row column. | `otel_schema_major`, `otel_schema_minor`, `otel_schema_patch`, and `otel_schema_variant` identify the table layout at `CreateTable` / `GetTable` time (reserving 4 of BigQuery's 64 table label slots so users can attach up to 60 custom labels) without repeating a constant `schema_version` string on every row. |
| `receive_time` and `receive_time_unix_nano` are `REQUIRED`. | They record when the exporter received the batch and break ties in deduplication ordering. They are ingestion-local, so they are excluded from log ID synthesis and metric fingerprints. |
| **`REQUIRED` versus `NULLABLE` follows the rejection rules.** A column is `REQUIRED` exactly when a record without it is rejected. | `trace_id`, `span_id` and a span's start and end times are `REQUIRED`, and a span without them is rejected. `parent_span_id` is `NULLABLE` because an absent parent is a valid root span: empty is not the same as `NULL`. A log record may leave both of its times unset, so a log's raw `*_unix_nano` columns are `REQUIRED` but may hold zero, and its partition `timestamp` falls back instead (below). `otel_logs.insert_id` is `NULLABLE` so operators who disable `logs.synthesize_insert_id` can store `NULL` instead of paying per-row hash bytes. |
| By default `otel_spans` is partitioned **hourly** on `start_time`, and `otel_logs` and `otel_metrics` **daily** on `timestamp`; `traces.partition_granularity`, `logs.partition_granularity`, and `metrics.partition_granularity` choose the other granularity when the collector creates the table (Terraform: hourly spans, `logs_partition_type` for logs, daily metrics). | Time is the universal predicate for trace and log analytics, so the partition column must always be populated. Hourly partitions prune more tightly for narrow time windows, at the cost of BigQuery's limit of 10,000 partitions per table (about 416 days of hourly partitions), which applies to every hourly table, logs and metrics included; the README's "Operating v1.0.0 tables" section covers `partition_expiration_days`. |
| A log's `timestamp` **falls back** from event time to observed time to exporter receive time, and `timestamp_source` (`event`, `observed`, `exporter`) records which one was used. | The partition column cannot be `NULL`, and OTLP permits both record times to be zero. |
| Clustering is `(service_name, trace_id, name)` for spans and `(service_name, trace_id, severity_number)` for logs. | Per-service scans, trace lookup and, for logs, severity filters stay pruned. These choices come from expected query patterns and have not been benchmarked at volume. |
| `object_refs` is a `REPEATED` record of 4-field BigQuery `ObjectRef` values (`uri`, `version`, `authorizer`, `details`) on spans and logs. | Large prompts, completions and multimodal payloads live in object storage and stay reachable via `OBJ.FETCH_METADATA` / `OBJ.GET_ACCESS_URL` without paying 6 extra outer wrapper columns per row. |
| `otel_metrics` is a 37-column table storing all five OTLP metric data-point types (`GAUGE`, `SUM`, `HISTOGRAM`, `EXPONENTIAL_HISTOGRAM`, `SUMMARY`) in a single relational table, partitioned daily on `timestamp` by default and clustered by `(service_name, metric_name, metric_type)`. | A unified table avoids the fan-out and joins of one table per data-point type. `metric_type` is in the clustering key because metrics analytics often filters by type. `point_fingerprint` is the dedup key. |
| `otel_quarantine` is an 11-column dead-letter table partitioned daily on `ingest_time` with 30-day expiration and clustered by `(signal, error_code, service_name)`. | Permanently rejected records are preserved for replay (via `cmd/bq-quarantine-replay`) instead of being silently dropped. The short retention keeps storage bounded. |

## Log identity and synthesized insert IDs

A log record has no natural unique key in OTLP, so the table borrows the
identity Cloud Logging uses, `(log_name, insert_id)`:

- `log_name` is taken from the configured attribute, then from well-known
  attributes, then from `service_name`, then `"default"`.
- `insert_id` is taken from `logs.insert_id_attribute` or well-known insert ID
  attributes (`logging.googleapis.com/insertId`, `gcp.insert.id`,
  `gcp.insert_id`, `log.record.uid`) when instrumentation supplies one.
- When no upstream ID attribute is present and `logs.synthesize_insert_id` is
  `true` (default), `insert_id` is set to a 26-character `"id1:"` digest: the
  4-byte `"id1:"` prefix followed by the 22-character unpadded base64url encoding
  of the first 128 bits (16 bytes) of the SHA-256 of a canonical form of the
  record. The canonical form covers every non-derived OTLP field of the record,
  its resource and its scope, and ends with the record's `intra_batch_ordinal`.
- **When `logs.synthesize_insert_id` is `false`**, ID-less log records emit
  `insert_id = NULL`, and `otel_logs_dedup` preserves all rows where
  `insert_id IS NULL` (`QUALIFY insert_id IS NULL OR ROW_NUMBER() OVER (...) = 1`).
  **Retry deduplication guarantees are explicitly withdrawn for ID-less logs when
  `logs.synthesize_insert_id` is `false`**: retried batches that lack upstream
  insert IDs will append duplicate rows rather than collapsing in `otel_logs_dedup`.
  If you set `logs.synthesize_insert_id: false` to save compute/bytes on
  high-volume access logs, attach unique upstream insert IDs or accept
  at-least-once duplicates on retry.

Several choices in synthesized log IDs matter:

- **Values are streamed directly into SHA-256 with OTLP type tags.**
  Each `AnyValue` and attribute map is hashed with an explicit OTLP type tag
  (for example, distinguishing `int64(42)` from string `"42"` and `bytes` from
  a base64 string) without building intermediate JSON strings or `*_schema`
  sidecars, so identical plain JSON renderings of distinct OTLP types still
  produce distinct synthesized `insert_id` values.
- **Times are the raw OTLP nanoseconds**, not the truncated microsecond
  `TIMESTAMP` values.
- **Receive time is excluded.** It differs on every retry, so including it
  would defeat the mechanism.
- **The `intra_batch_ordinal` separates identical records within one export
  batch**, while a retry of the batch repeats its records in the same order and
  therefore reproduces every fingerprint. Only kept records consume an ordinal;
  a rejected record is rejected again on every retry, so the ordinals of the
  others still repeat.
- **The JSON writer is hand-written.** `encoding/json` escapes `<`, `>` and `&`
  for HTML safety. Those escapes are legal JSON, but they would make the
  fingerprint depend on an encoder policy instead of on the record's content.

An upstream `insert_id` is trusted as the record's identity. Multi-tenant
collectors that accept untrusted OTLP should strip or namespace those attributes
before export, as the README explains.

## Deduplication

Delivery is at-least-once (see [Write path and delivery](#write-path-and-delivery)),
so every row carries an identity and the shipped `_dedup` views keep one row per
identity.

- **Spans** are identified by
  `(start_time, start_time_unix_nano, service_name, trace_id, span_id)`.
  Every retry of a span carries the same start time and service, so this is the
  span identity plus the partitioning column (`start_time`, kept first for
  BigQuery partition pruning) and the leading clustering columns. Including
  `start_time_unix_nano` preserves nanosecond resolution so distinct spans
  that share `(trace_id, span_id)` within the same microsecond-truncated
  `start_time` do not collide, while exact retries collapse. The window also
  partitions on `name`, the last clustering column: it is fixed for a span, so
  it never splits the retries of one. A filter on any of them can be pushed
  below the window function, so a query over the view still prunes partitions
  and clusters. Among copies, the one with the latest `end_time_unix_nano`
  wins, then the latest `receive_time_unix_nano`. Ordering uses the raw
  nanoseconds because the microsecond `end_time` alone can tie across retries.
- **Logs** are identified by
  `(timestamp, time_unix_nano, service_name, log_name, insert_id)`. The
  partitioning column and leading clustering column come first for the same
  pruning reason, and `time_unix_nano` keeps apart records that share a
  microsecond. The window also partitions on `trace_id`, `span_id`, and
  `severity_number`, the remaining clustering and search-index columns. The
  synthesized insert_id ("id1:...") covers them, so retries of one record agree on them. The
  most recently received copy wins.
- **Metrics** are identified by
  `(timestamp, time_unix_nano, service_name, metric_name, point_fingerprint)`.
  The window also partitions on `metric_type`, the last clustering column, which
  the fingerprint covers. The most recently received copy wins.

The promise is deliberately narrow: **the views remove retry duplicates**.

- Identical log records sent without an upstream `insert_id` in separate batches
  at the same nanosecond collapse into one row, because the fingerprint
  separates identical records only within a batch.
- A log record with neither an event nor an observed time is stamped with the
  receive time, which differs on every retry, so its retries are not collapsed.
- Equal ordering keys can still tie. Across exporter retries,
  `receive_time_unix_nano` stamps exporter wall-clock `time.Now().UnixNano()`,
  which ordinarily advances across backoff retries; because retry copies of an
  unmutated batch carry identical OTLP payloads, keeping any copy is
  payload-equivalent even when two attempts tie on a coarse clock or step
  backward across an NTP adjustment or persistent-queue restart. For
  payload-divergent rows that tie on every `v1.0.0` ordering key
  (`otel_spans_dedup`: `ORDER BY end_time_unix_nano DESC, receive_time_unix_nano DESC`;
  `otel_logs_dedup`: `ORDER BY receive_time_unix_nano DESC, receive_time DESC`;
  `otel_metrics_dedup`: `ORDER BY receive_time_unix_nano DESC`),
  `ROW_NUMBER()` intentionally selects an arbitrary winner (see the settled
  tie-ordering contract below, including the reserved
  `COALESCE(is_truncated, FALSE) ASC` leading term for `v1.1` (`v0.5.0`)).
- Duplicates from outside the retry window (fan-out to several pipelines,
  several collectors exporting the same telemetry, upstream SDK retries) are
  outside what the exporter can bound. The view is the correctness backstop for
  those as well.

### Materializing the dedup view (scheduled MERGE)

If per-query scan cost matters, materialize it — but **not** as a
non-incremental materialized view. Background refresh and runtime merge read the
full baseline table, and only query jobs get partition and cluster pruning, so
at telemetry volume every refresh interval becomes a full-table scan.

Use a **scheduled `MERGE`** into a clean table instead, bounded to a recent
partition window. DML against rows written by the gRPC Storage Write API has no
streaming-buffer blackout, so a `MERGE` can run right up to the head of the
stream.

Keep the view regardless: duplicate classes outside the retry window (pipeline
fanout, multiple collectors exporting the same telemetry, upstream SDK retries)
are not bounded by the `MERGE` lookback. The view is the correctness backstop;
the `MERGE` is only ever the optimization.

## Rejection and structural limits

A record that cannot become a valid row is rejected as a **permanent,
row-scoped failure**. Retrying produces the same result, and one pathological
record must not block the telemetry around it, so the record is counted and
dropped (or quarantined) while the rest of the batch continues.

There are three kinds of rejection, in the order they are checked:

1. **Contract violations**: an all-zero trace or span ID (`invalid_id`), a span
   without a start or end time (`missing_timestamp`), or nanoseconds that do not
   fit `INT64` (`timestamp_overflow`). These records have no valid row at all:
   writing one anyway would fail the whole append or store a value the column
   does not mean.
2. **Structural limits**, enforced **before serialization**: attribute, event
   and link counts, nesting depth, collection size and the size of a single
   string or bytes value (`limits.*` in the configuration). These limits are
   about shape, not encoded size: a payload can be structurally pathological, a
   deeply self-nested attribute or a million events, and still serialize small.
   The defaults are deliberately generous. They exist to stop pathological
   payloads from becoming unqueryable rows or consuming unbounded memory, not to
   shape ordinary telemetry.
3. **Encoded-size limits**, enforced **after serialization**: a row that cannot
   be serialized is rejected (`serialization`), as is a row above
   `write.max_row_bytes` (`row_bytes`), and requests are split to stay under
   `write.max_request_bytes`. Rows the service itself rejects are reported as
   `row_error`.

Every rejection increments `rejected_rows{reason}`. The `reason` domain is
closed and never derived from telemetry content. When `quarantine.enabled` is
`true` the record is also written to `otel_quarantine`, with the reason in
`error_code`, the record as OTLP JSON in `raw_payload`, and a 30-day partition
expiry because the table is a triage queue rather than an archive. The
quarantine table has no deduplication view: a record whose whole batch is
retried can be quarantined more than once.

## Diagnostics carry no telemetry content

Raw trace IDs, span IDs, source record IDs and record fingerprints are kept out
of normal logs, along with attribute keys, attribute values and log bodies. That
includes the stable cross-system correlators: a trace ID in a log line is
exactly as identifying as the span it names, and it is the thing an operator is
most tempted to log.

What is left is enough to debug with: the destination, an error code, a row
index, a sanitized field path (the shape of the path only, never an attribute
key), a serialized size, and a random operation ID that ties log lines to each
other without tying them to data. The operation ID is random rather than
derived, because a hash of the payload would be a stable correlator across
systems.

The same rule bounds metric labels: every label domain is closed, because
content-derived labels would be unbounded cardinality and would leak payload
into the metrics pipeline.

## Write path and delivery

**At-least-once on the default stream.** The exporter writes on the Storage
Write API default stream, which is offset-free and needs no stream-offset
bookkeeping. A retried append can therefore land the same logical record twice.
This is a deliberate choice rather than a limitation being worked around: read
time deduplication is the proportionate answer for most consumers, while
exactly-once would mean committed-mode streams with per-stream offset
management, lower default quotas and materially more server-side orchestration.

**Three failure classes, exactly one owner each.** An append failure is
`permanent` (it will never succeed on retry), `retryable` (transient) or
`uncertain` (the append may or may not have been applied). The exporter handles
permanent failures itself, and returns retryable and uncertain ones so that
`exporterhelper` owns backoff and replay. Exactly one owner per class is the
point: two components retrying the same failure would multiply attempts and make
the duplicate bound below meaningless. The metric label for each failure kind is
drawn from a closed list. `Classify` in `internal/bigquery/errors.go` is the
authoritative table.

**The duplicate bound.** In-process replays are triggered by an uncertain
acknowledgement, for example a deadline that fires after dispatch. `N` such
replays permit at most `N + 1` physical copies of a logical record, and
`uncertain_ack_replays` counts them. Crash replays from a persistent queue are
explicitly out of scope and are not counted. The retry horizon must also be
finite: an unbounded `retry_on_failure.max_elapsed_time` would remove the bound.

**Subset retry on row errors.** When `AppendRows` reports row errors, no rows in
that request were appended. A row error is therefore not just "that row
failed": every other row that shared the request must be sent again, minus the
invalid ones.

**Adaptive AIMD backpressure.** When `write.backpressure.enabled` is set, the
writer adjusts its effective per-request byte split threshold and in-flight
request limit using additive-increase / multiplicative-decrease (AIMD) control.
Congestion verdicts (`quota_exhausted`, multi-row `oversize_request`,
`unavailable`, `uncertain_ack`) and slow acknowledgements step down the split
threshold and concurrency window; clean acknowledgements after
`recovery_interval` step them back up toward the configured ceiling. The writer
never retries internally: `exporterhelper` remains the single retry owner.

## Partition pruning, `allow_unprunable_views`, and bounded-window TVFs

Seven of the ten GenAI and MCP semantic views (`v_gen_ai_spans`, `v_gen_ai_metrics`,
`v_gen_ai_model_costs`, `v_gen_ai_sessions`, `v_gen_ai_tool_usage`,
`v_mcp_spans`, and `v_mcp_tool_usage`, alongside `otel_spans_as_allspans`,
`otel_logs_as_alllogs`, and the three `*_dedup` views) preserve static
partition pruning when queried with a filter on `start_time`, `timestamp`,
`usage_hour`, or `session_start_date`.

`otel_logs_as_alllogs` intentionally reads **raw `otel_logs`** rather than
`otel_logs_dedup` (unlike `otel_spans_as_allspans`, which reads
`otel_spans_dedup`) so search-index and cluster predicates push down to base
storage without a `ROW_NUMBER()` barrier. See the three-tier log read stance in
the root README (`otel_logs` / `otel_logs_as_alllogs` -> bounded-window
`otel_logs_dedup` -> incremental `m_otel_log_volume_rollup.sqlx`). Its
JSON-synthesized `STRUCT` fields (`http_request.*`, `resource.type`,
`resource.labels`) provide Cloud Logging `_AllLogs` SQL compatibility rather than
physical column pruning, and producer-omitted fields remain `NULL`.

Three companion views join `otel_spans_dedup` on a per-row correlation window
(cross-signal join or per-parent `[-24h, +1h]` span lookup):

- `v_gen_ai_logs`: joins `otel_logs_dedup l` to `otel_spans_dedup s` on
  `s.start_time BETWEEN TIMESTAMP_SUB(l.timestamp, INTERVAL 24 HOUR) AND TIMESTAMP_ADD(l.timestamp, INTERVAL 1 HOUR)`.
- `v_gen_ai_metric_exemplars`: joins `v_gen_ai_metrics m` to
  `otel_spans_dedup s` on
  `s.start_time BETWEEN TIMESTAMP_SUB(m.timestamp, INTERVAL 24 HOUR) AND TIMESTAMP_ADD(m.timestamp, INTERVAL 1 HOUR)`.
- `v_gen_ai_agent_trajectory`: reconstructs parent-child span trees over
  `v_gen_ai_spans` via a single-scan per-`(trace_id, service_name)` GoogleSQL
  array graph walk (`topo_raw` -> `topo_edges` -> `topo_walks` ->
  `topo_emitted` -> `topo_ancestors` -> `topo_cov` -> `resolved_topology` ->
  `trajectory`) using a `[-24h, +1h]` parent/child window, emitted tree depth
  capped at `16` (cycles without an out-of-window break reach `depth = 17` and
  are excluded), and 1..32-hop emitted-ancestor `is_token_leaf` resolution.

When `require_partition_filter = true` is enabled on `otel_spans`, BigQuery's
static partition-filter validator cannot push an outer `WHERE` predicate
through the per-row join window or per-`(trace_id, service_name)` graph walk,
and rejects queries over those three views. By default, both the exporter
(`auto_create.allow_unprunable_views: false`) and the Terraform module
(`allow_unprunable_views = false`) skip creating those three views when
`otel_spans` requires a partition filter.

For deployments that enforce `require_partition_filter = true`, three
Table-Valued Functions (TVFs) — provisioned via `deploy/terraform`
(`google_bigquery_routine`) or operator DDL (`schema.CompanionTVFDDLs`; runtime
`auto_create.companion_views` creates `VIEW` resources only, not routines) —
provide identical output schemas with static partition bounds pushed directly
into the base deduplication views:

- `tvf_gen_ai_logs(start_ts TIMESTAMP, end_ts TIMESTAMP)` and
  `tvf_gen_ai_metric_exemplars(start_ts TIMESTAMP, end_ts TIMESTAMP)` are
  exact full-parity bounded-window counterparts of `v_gen_ai_logs` and
  `v_gen_ai_metric_exemplars` over `[start_ts, end_ts)` because their single-hop
  `[-24h, +1h]` span join window is closed under `[start_ts - 24h, end_ts + 1h]`.
- `tvf_gen_ai_agent_trajectory(start_ts TIMESTAMP, end_ts TIMESTAMP, context_start_ts TIMESTAMP, context_end_ts TIMESTAMP)`
  is a **caller-bounded context-horizon** TVF: because `require_partition_filter = true`
  requires a static partition predicate on `otel_spans`, it pushes
  `[context_start_ts, context_end_ts)` directly into `v_gen_ai_spans` (in the
  `spans` CTE), packs compact per-`(trace_id, service_name)` graph metadata into
  `topo_nodes` (`topo_raw`), resolves the `0..16`-hop tree walk (`topo_edges` ->
  `topo_walks` -> `topo_emitted`, detecting orphan roots and excluding cycles via
  `depth < 16` parent checks without multi-way self-joins), computes 1..32-hop
  emitted-ancestor `is_token_leaf` coverage with mutual-reachability cycle
  tie-breaking on `(start_time, span_id)` (`topo_ancestors` -> `topo_cov` ->
  `resolved_topology`, where `resolved_topology` computes `step_index` via
  `ROW_NUMBER() OVER (PARTITION BY g.trace_id, g.service_name ORDER BY n.start_time ASC, n.span_id ASC)`
  over `[context_start_ts, context_end_ts)`), joins back to `spans` once in
  `trajectory` to project `r.step_index`, and applies the outer
  `[start_ts, end_ts)` output filter. It matches `v_gen_ai_agent_trajectory`
  when all spans of a trace fall within `[context_start_ts, context_end_ts)`,
  and otherwise computes `depth`, `root_span_id`, `is_orphan`, `is_leaf`,
  `is_token_leaf`, and `step_index` strictly within
  `[context_start_ts, context_end_ts)` rather than table-wide:

| Unprunable View | Partition-Prunable TVF Signature | Pushed Partition & Output Bounds |
| --- | --- | --- |
| `v_gen_ai_logs` | `tvf_gen_ai_logs(start_ts, end_ts)` | `otel_logs_dedup.timestamp >= start_ts AND < end_ts` and `otel_spans_dedup.start_time >= start_ts - 24h AND <= end_ts + 1h` |
| `v_gen_ai_metric_exemplars` | `tvf_gen_ai_metric_exemplars(start_ts, end_ts)` | `v_gen_ai_metrics.timestamp >= start_ts AND < end_ts` and `otel_spans_dedup.start_time >= start_ts - 24h AND <= end_ts + 1h` |
| `v_gen_ai_agent_trajectory` | `tvf_gen_ai_agent_trajectory(start_ts, end_ts, context_start_ts, context_end_ts)` | `v_gen_ai_spans.start_time >= context_start_ts AND < context_end_ts` in the `spans` CTE, and `t.start_time >= start_ts AND < end_ts` on the outer `SELECT` |

Example query on a partition-filter-enforced dataset (output window `[now - 6h, now)` with a 30-hour context horizon `[now - 30h, now + 1h)`):

```sql
SELECT trace_id, span_id, depth, agent_path, step_index, is_token_leaf
FROM `my-project.otel.tvf_gen_ai_agent_trajectory`(
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 6 HOUR),
  CURRENT_TIMESTAMP(),
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 HOUR),
  TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
)
WHERE service_name = 'checkout-agent';
```

## What was rejected and why

- **Typed wrappers around every attribute value and per-row `attributes_schema` sidecars.**
  An earlier pre-alpha revision stored attributes in a tagged JSON encoding, and
  `v0alpha2` stored plain JSON plus companion `attributes_schema` columns. Both
  approaches imposed excessive per-row wire and storage costs; `v1.0.0` (staged via `v0alpha3`)
  retires `attributes_schema` while encoding `int64` values as decimal JSON
  strings to preserve precision beyond $2^{53}-1$.
- **The Cloud Logging sink schema.** It is log-oriented, not designed for span
  analytics, and adds an intermediate product hop.
- **A `gen_ai.*`-shaped agent-trace table.** The conventions are still moving,
  so semantic opinion belongs in a view that can be revised without a table
  migration.
- **Promoted typed columns via Collector `transformprocessor` (deferred out of `1.0.0`, ADR-14).** Adding extra `NULLABLE` typed columns to a table does not populate them at ingestion time because `internal/protoenc/protoenc.go` serializes rows against the fixed canonical table descriptor (failing on unmapped row keys and leaving out-of-band `NULLABLE` columns `NULL`). In addition, `internal/otlpjson/anyvalue.go` encodes `int64` attributes as decimal JSON strings to preserve full 64-bit precision. Typed projections belong in downstream derived/rollup tables or scheduled views (`SAFE_CAST(JSON_VALUE(attributes, '$.key') AS INT64)`), keeping the exporter schema fixed and drift-free.
- **Multiple search indexes or automatic drop/rebuild on config drift (ADR-15).** BigQuery restricts every base table to one search index, one analyzer (`NO_OP_ANALYZER`, `LOG_ANALYZER`, or `PATTERN_ANALYZER`), and 20 search index DDL operations per table per day. Startup and Terraform enforce a strict create-only contract (`CREATE SEARCH INDEX IF NOT EXISTS`) and leave a differently named existing index in place rather than failing or rebuilding: startup logs a warning, and the Terraform job skips a table that `INFORMATION_SCHEMA.SEARCH_INDEXES` shows already has an index. `terraform apply` waits for each job, for up to `search_index_job_wait_timeout_seconds`, and fails when the job ends with any other error or is not done in time; a failed job then fails every later plan until it is retried with `terraform apply -replace` under a fresh job ID. A job follows its table: Terraform reruns it when the table is renamed, replaced, or created again after it was deleted outside Terraform, and never when the table is updated in place. Changing `logs_search_index_columns` or `logs_search_index_analyzer` on an indexed table changes neither the job nor the index, and the `search_index_definitions` check warns on every plan and apply until the index is rebuilt or the variables are set back. Operators indexing high-volume regional log tables (>= 20 TB single-region or 100 TB `US`/`EU` org-wide logical base-table bytes) must provision a BigQuery `BACKGROUND` reservation on Day 1; note also that BigQuery search indexes only accelerate `SEARCH`, `=`, `IN`, prefix `LIKE`, `STARTS_WITH`, and `ENDS_WITH` (not arbitrary regexes, BI Engine, or `body`/`attributes` predicates pushed below `otel_logs_dedup`'s window) and stay inactive below the 10 GiB base-table threshold.
- **Side tables for events and links.** See the table contract above.
- **Exactly-once delivery.** See the write path above.

## What is not settled

- **Creation-time partitioning granularity & dedup-window clustering defaults (ADR-13).**
  `otel_spans` defaults to `HOUR` partitioning and `(service_name, trace_id, name)` clustering; `otel_logs` defaults to `DAY` partitioning and `(service_name, trace_id, severity_number)` clustering (`logs.partition_granularity` allows opting into `HOUR` at table creation). Because BigQuery cannot change the time partitioning of an existing table and rejects `JSON` clustering keys (`attributes`, `body`), operators may customize `1..4` clustering columns solely within each signal's `*_dedup` `PARTITION BY` window so filter pushdown continues to prune partitions and clusters. Clustering, unlike partitioning, can be updated on an existing table in place, and BigQuery clusters the data written after the update by the new columns; the exporter only warns about either difference and never mutates an existing table.
- **Synthesized `insert_id` for records with an upstream `insert_id` or opt-out (`logs.synthesize_insert_id: false`).**
  Settled in `v1.0.0` (staged in `v0alpha3`): upstream `insert_id` attributes bypass synthesis, and
  operators may set `logs.synthesize_insert_id: false` on high-volume access-log
  pipelines at the explicit cost of withdrawing retry deduplication for ID-less logs.
- **Deterministic `*_dedup` full-tie ordering.**
  Settled in `v1.0.0`: each signal's `*_dedup` view orders candidates strictly
  on its documented window keys (`otel_spans_dedup`:
  `ORDER BY end_time_unix_nano DESC, receive_time_unix_nano DESC`;
  `otel_logs_dedup`:
  `ORDER BY receive_time_unix_nano DESC, receive_time DESC`;
  `otel_metrics_dedup`: `ORDER BY receive_time_unix_nano DESC`). Across
  exporter retries, `receive_time_unix_nano` stamps exporter wall-clock
  `time.Now().UnixNano()`, which ordinarily advances across backoff retries;
  because retry copies of an unmutated batch carry identical OTLP payloads,
  keeping any copy is payload-equivalent even when two attempts tie on a coarse
  clock or step backward across an NTP adjustment or persistent-queue restart.
  For payload-divergent rows from distinct producers or parallel collectors
  that tie on every `v1.0.0` ordering key, `ROW_NUMBER()` intentionally picks
  an arbitrary winner rather than hashing `JSON` payload columns at query time.
  Once truncate-and-flag lands in `v1.1` (`v0.5.0`),
  `COALESCE(is_truncated, FALSE) ASC` is reserved as the leading `ORDER BY`
  term so a full copy always outranks a truncated copy before the timestamp
  tie-breakers run.

## Why the schema is the durable artifact

A future Collector, managed endpoint or SDK writer can target the same table
contract if it implements the same versioned mapping, validation, identity and
evolution rules. Transport choice alone does not ensure compatible rows. The
table contract, the deduplication SQL and the views are what survive whichever
transport wins, which is the strongest argument for getting the contract right
and against rushing a major schema transition.

## Requirement shorthand in code comments

A few comments in the code use short requirement labels. They mean:

| Label | Meaning |
| --- | --- |
| FR6 | Row-error subset retry: after row errors, resend the other rows of the request, minus the invalid ones (see [Write path and delivery](#write-path-and-delivery)). |
| FR7 | Encoded-size enforcement after serialization (`write.max_row_bytes`, `write.max_request_bytes`). |
| FR8 | Structural limits before serialization (`limits.*`). |
| FR13 | No telemetry content in logs or diagnostics (see [Diagnostics carry no telemetry content](#diagnostics-carry-no-telemetry-content)). |

The architecture review that led to this page is tracked in
[issue #9](https://github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/issues/9).
