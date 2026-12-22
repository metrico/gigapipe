# Configuration

## Docker Quickstart

Pull and run the latest image:

```bash
docker run -d \
  --name gigapipe \
  -p 3100:3100 \
  -e CLICKHOUSE_SERVER=clickhouse.example.com \
  -e CLICKHOUSE_AUTH=admin:password \
  ghcr.io/metrico/gigapipe:latest
```

The container image is published to `ghcr.io/metrico/gigapipe:latest` with multi-arch support (linux/amd64, linux/arm64). Gigapipe exposes port `3100` by default.

## ClickHouse Connection

- **`CLICKHOUSE_SERVER`** - ClickHouse server hostname or IP address (default: `localhost`)
- **`CLICKHOUSE_PORT`** - ClickHouse TCP port (default: `9000`)
- **`CLICKHOUSE_DB`** - Database name (default: `cloki`)
- **`CLICKHOUSE_AUTH`** - Authentication credentials in format `username:password`
- **`CLICKHOUSE_PROTO`** - Protocol to use: `http`, `https`, or `tls` (default: `http`)
- **`SELF_SIGNED_CERT`** - Skip TLS certificate verification for self-signed certificates (`true`, `false`)

## Cluster Configuration

- **`CLUSTER_NAME`** - Enables clustered mode and sets the cluster name. When set, gigapipe operates in distributed mode.
- **`CLICKHOUSE_READ_DIST_SUFFIX`** - Suffix for read-path distributed tables (default: `_dist`). Used for cross-cluster reads in multi-cluster deployments. See [Cross-Cluster Deployment](#cross-cluster-deployment) below.

### Metrics on a cluster

With `CLUSTER_NAME` set, every metric table has a `Distributed` table over it, named with the `_dist` suffix:

| Table | Distributed table | Sharding key |
|---|---|---|
| `metric_samples_in` (staging, stores nothing) | `metric_samples_in_dist` | `fingerprint` |
| `metric_samples` | `metric_samples_dist` | `fingerprint` |
| `metrics_1h` | `metrics_1h_dist` | `fingerprint` |
| `metric_series` | `metric_series_dist` | `fingerprint` |
| `metric_exemplars` | `metric_exemplars_dist` | `fingerprint` |
| `metric_metadata` | `metric_metadata_dist` | `cityHash64(name)` |
| `metric_label_names` | `metric_label_names_dist` | `rand()` |

- **Shard placement.** Samples are written to `metric_samples_in_dist`. Each block lands on the shard of its series' fingerprint, and that shard's materialized views fill its raw samples and both aggregate tiers, so a series' raw samples, tier buckets, series row and exemplars are all on one shard.
- **Reads.** PromQL reads the `_dist` tables, and each shard filters its own samples by its own `metric_series` rows.
- **Sharding keys.** Reads are correct only while the samples, tier, series and exemplar tables are all sharded by `fingerprint`; do not change the keys above.
- **Label names.** Each shard keeps the label names of its own series in `metric_label_names`, so one name has rows on several shards; `/api/v1/labels` without a selector merges them on the initiator. The `rand()` key of its `Distributed` table places only rows inserted through it.
- **Sender affinity.** With several writers, every sample of one series must reach the same writer, for example through a load balancer that is sticky per sender. In-order remote write already needs this. Without it the aggregate tiers can miss pairs of samples, so `rate`, `increase`, `resets` and `changes` served from a tier can be wrong. Raw samples stay exact.

## Environment variable names

Gigapipe's own variables are prefixed **`GIGAPIPE_`**. New deployments should
use that prefix.

The former `QRYN_` and `CLOKI_` prefixes are still accepted so existing
deployments keep working unchanged. At start-up each `GIGAPIPE_` variable is
applied to its legacy equivalent, so when both are set the `GIGAPIPE_` value is
the one that takes effect. Setting only a legacy name logs a deprecation
warning naming the variable to move to. Setting `METRICS_15S_ENABLED` or
`COMPAT_4_0_19`, which nothing reads, logs a warning that it has no effect.

Variables that are not Gigapipe-specific — `CLICKHOUSE_*`, `PORT`, `HOST`,
`BULK_*` and so on — are unprefixed and unchanged.

## Authentication

- **`GIGAPIPE_LOGIN`** - Username for HTTP basic authentication
- **`GIGAPIPE_PASSWORD`** - Password for HTTP basic authentication
- **`QRYN_LOGIN`**, **`QRYN_PASSWORD`** - deprecated aliases
- **`CLOKI_LOGIN`**, **`CLOKI_PASSWORD`** - deprecated aliases

## HTTP Settings

- **`PORT`** - HTTP server port (default: `3100`)
- **`HOST`** - HTTP server bind address (default: `0.0.0.0`)
- **`CORS_ALLOW_ORIGIN`** - Enable CORS and set allowed origin (e.g., `https://example.com`)

## Write Settings

- **`BULK_MAX_SIZE_BYTES`** - Maximum batch size in bytes before flushing to ClickHouse
- **`BULK_MAX_AGE_MS`** - Maximum age in milliseconds before flushing batch (default: `100`)
- **`GIGAPIPE_SYSTEM_SETTINGS_OTLP_MAX_MESSAGE_SIZE`** - Maximum decompressed size in bytes of a single OTLP export request, applied to both the OTLP/HTTP body limit and the OTLP/gRPC max receive message size (default: `67108864`, i.e. 64 MiB). The same limit caps the decompressed size of any HTTP ingest body sent with `Content-Encoding: gzip` or `snappy`; larger bodies get HTTP 413. Also settable in the config file as `system_settings.otlp_max_message_size`.

## Advanced Settings

- **`ADVANCED_SAMPLES_ORDERING`** - ClickHouse `ORDER BY` clause for the `samples_v3` table (default: `timestamp_ns`). Applies **only when the table is first created** — setting it on a deployment that already has `samples_v3` has no effect, and the sort key cannot be changed by `ALTER`. The value is interpolated into DDL without validation. See [Table Ordering](table-ordering.md).
- **`ADVANCED_PROMETHEUS_MAX_SAMPLES`** - Maximum number of samples returned in Prometheus queries
- **`ADVANCED_OMIT_EMPTY_VALUES`** - Omit empty values in query results (`true`, `false`)
- **`OMIT_CREATE_TABLES`** - Skip the schema step (table creation and upgrade) on start in `all`, `writer` and `init_only` mode (`true`, `false`)

## Storage and Retention

- **`SAMPLES_DAYS`** - TTL in days for logs, traces and profiles, and the default lifetime of raw metric samples (default: `7`). A request's `X-Ttl-Days` header (`x-ttl-days` gRPC metadata) or a `__ttl_days__` label sets the TTL of the log rows it carries; metric samples ignore both and live as long as their tier (see [Metric retention tiers](#metric-retention-tiers)), and `__ttl_days__` is dropped from their labels.
- **`STORAGE_POLICY`** - ClickHouse storage policy name for data placement
- **`METRICS_15S_TTL_DAYS`** - TTL in days for the `metrics_15s` table, the 15-second log rollup that LogQL `rate` and `count_over_time` over a plain stream selector read (default: the database's samples TTL). A value that is not a positive whole number logs a warning at start-up, and the default applies. This sets when rollup rows are dropped; any move-to-disk rules from the samples retention policy still apply to the table unchanged, so a longer rollup TTL keeps rows past the point where the policy has already moved them to colder storage.
  - LogQL `rate` and `count_over_time` with no parser, `keep`, `drop`, `unwrap` or non-empty line filter read `metrics_15s` when every evaluation time, the range and the offset are multiples of 15 seconds, so that the window at `T` counts Loki's `(T-R, T]`; otherwise they read every raw line.
  - The schema upgrade records a cutoff: a 15-second cell boundary at least a minute after the later of the upgrade and the newest stored cell (on a fresh install, the start of time). For lines before the cutoff, these queries also read the raw lines exactly on a window edge, so those windows need the raw retention too. Keep both TTLs equal while such windows are queried: where one table holds lines the other lacks (past either TTL, or before `metrics_15s` was created), these counts are wrong. From the cutoff on, `metrics_15s` alone serves them.
  - Unless the query is a `sum` over them, these read `metrics_15s` per stream and hold one value per stream and evaluation time while they run (`max`, `min`, `count`, `avg`, `stddev` or `stdvar` by, `topk`, or no aggregation). Operators cap that in the ClickHouse server profile: `max_memory_usage` limits a query, and `max_bytes_before_external_group_by` and `max_bytes_before_external_sort` let its aggregations and sorts spill to disk.

### Metric retention tiers

Metric samples are kept in two retention tiers, each a table with its own lifetime in whole days. Each database sets its lifetimes in its `database_data` entry; without a config file, the environment variables set them for the one database:

| Tier | Table | Resolution | Config key | Environment variable | Default |
|---|---|---|---|---|---|
| raw | `metric_samples` | as received | `metrics_raw_days` | `GIGAPIPE_METRICS_RAW_DAYS` | `30` |
| 1h | `metrics_1h` | 1 hour | `metrics_1h_days` | `GIGAPIPE_METRICS_1H_DAYS` | the larger of `90` and the raw tier's days |

- **`metrics_raw_days`** / **`GIGAPIPE_METRICS_RAW_DAYS`** - Lifetime in days of raw metric samples and their exemplars, independent of `SAMPLES_DAYS` and `ttl_days`.
- **`metrics_1h_days`** / **`GIGAPIPE_METRICS_1H_DAYS`** - Lifetime in days of the 1-hour tier. The series index lives as long as this tier, so every stored bucket keeps its labels.

Each value must be a positive whole number of days, and the 1h tier must live at least as long as raw. An unset 1h lifetime follows raw up, so only values that are set can break the rule. Neither problem stops start-up: an environment variable that is not a positive whole number logs a warning naming the variable and the value, and the default applies; a 1h lifetime set shorter than raw logs a warning naming the database and takes raw's lifetime. Both tiers are always written; to keep no long history, give the 1h tier the same lifetime as raw.

The lifetimes, the `STORAGE_POLICY` and the move-to-disk rules of the retention policy are applied to the metric tables each time start-up initializes the database (every start in `all`, `writer` and `init_only` mode unless `OMIT_CREATE_TABLES` is set), as they are to the other tables.

A PromQL query is served whole from one tier of the database it runs against. While its earliest read (the query start less its longest range, offset and the 5-minute lookback) lies inside the database's raw lifetime, it reads raw samples; past it, it reads `metrics_1h`. A `metrics_1h` read snaps each evaluation timestamp down to the hour and widens each range to whole buckets, so such a query lags by less than one bucket and `rate(x[1m])` reads as `rate(x[1h])`.

A selector the engine reads from a tier gets a few samples per bucket at their own timestamps, chosen by the function around it:

| Function | Samples per bucket |
|---|---|
| `rate`, `increase`, `resets` | first and last, with one synthetic reset between them per counter reset inside the bucket |
| `max_over_time`, `min_over_time`, `last_over_time` | first, min, max and last |
| `sum_over_time` | one sample holding the bucket's sum, at the last sample's timestamp |
| other range functions | first and last |
| no range function (an instant selector) | last |

Over windows made of whole buckets, `increase`, `rate`, `resets` and `sum_over_time` of a regularly scraped non-negative counter, and `max_over_time`, `min_over_time` and `last_over_time`, answer as over raw samples, except as listed below. Other reads are approximate:

- `count_over_time`, `avg_over_time`, `quantile_over_time`, `stddev_over_time`, `stdvar_over_time` and the other engine-evaluated functions see only the samples above, not every sample.
- `irate` reads the bucket's first and last samples, since a tier keeps no second-to-last sample. `idelta` and `deriv` also see only those samples.
- A window that cuts a bucket sees that bucket's chosen samples, not the raw samples inside the cut. This holds for every function, gauge functions included.
- `rate` and `increase` extrapolate to the window's edges over far fewer samples than raw. Where a gap at a window edge exceeds 1.1 times the raw scrape interval (a series starting, ending or pausing), raw extrapolates less and the results differ. Within a bucket that had counter resets, the synthetic reset samples shorten the average sample spacing the engine extrapolates by, so rate and increase over it can differ from raw.
- A counter reset next to a stale marker or NaN inside a bucket is not recorded, so `rate`, `increase` and `resets` miss it.
- Synthetic resets need two free milliseconds each between the bucket's first and last samples; those that do not fit are dropped.

- **`GIGAPIPE_METRICS_READ_TIER`** - Test knob for compliance runs, not for production: `raw` or `1h` makes every PromQL query read that table, a `1h` read snapping timestamps and widening ranges as above (default: unset, the rules above pick the table). Any other value fails start-up.

## Mode

- **`MODE`** - Operating mode:
  - `all` - Run both reader and writer (default)
  - `reader` - Run query/read endpoints only
  - `writer` - Run ingestion/write endpoints only
  - `init_only` - Initialize database and exit
- **`READONLY`** - Set to `true` to force reader mode (equivalent to `MODE=reader`)

## Logging

- **`LOG_LEVEL`** - Log level: `debug`, `info`, `warn`, `error`

## Log Drilldown

- **`LOG_DRILLDOWN`** - Enable log pattern detection and drilldown features (`true`, `false`)
- **`LOG_PATTERN_SIMILARITY`** - Similarity threshold for pattern grouping, range 0-1 (default: `0.7`). Higher values require more similarity.
- **`LOG_PATTERN_READ_LIMIT`** - Maximum number of log patterns to read per request (default: `300`)
- **`GIGAPIPE_LOG_PATTERN_MAX_LINE_KB`** - Log lines longer than this many KB are left out of pattern extraction; they are still stored (default: `16`, `0` for no limit). An invalid value logs a warning and is ignored. Config key: `drilldown_settings.patterns_max_line_kb`
- **`GIGAPIPE_LOG_PATTERN_QUEUE_MB`** - Log text in MB that may wait for pattern extraction. Lines that do not fit are left out of patterns and counted in `pattern_lines_dropped_total` (default: `64`). An invalid value logs a warning and is ignored. Config key: `drilldown_settings.patterns_queue_mb`

## TraceQL

- **`GIGAPIPE_TRACEQL_ANCESTRY_ROUNDS`** - Number of rounds used to resolve span ancestry for TraceQL structural operators, an integer from `1` to `32` (default: `20`). With `R` rounds, traces up to `2^R` spans deep resolve. Spans of deeper traces, and of traces whose parent links form a cycle, are treated as unreachable. A trace takes one round per doubling of its span count, up to this limit. An invalid value stops Gigapipe at start-up. See [Depth limit](#depth-limit).
- **`GIGAPIPE_TRACEQL_AUTOCOMPLETE_MAX_BYTES`** - Largest response, in bytes of tag names or values, of the trace tag autocomplete endpoints (`/api/v2/search/tags` and `/api/v2/search/tag/{tag}/values`) (default: `1000000`). With a filtering `q`, the response ends before the first value, in sorted order, that doesn't fit. Without one, Gigapipe stops reading past the limit, and which values it returns can vary. `0` removes the limit. An invalid value stops Gigapipe at start-up.
- **`GIGAPIPE_TRACEQL_PORTION_SPANS`** - Most candidate spans a TraceQL search slice loads, across the shards, or a tag autocomplete reads per portion, a positive integer (default: `2500000`). A search counts the candidate spans of a slice: over the setting, the slice halves, down to 1 s or one candidate trace on one shard, and then runs anyway. A lone `{}` search has no span budget and loads `limit` traces per slice. An autocomplete runs in `ceil(estimate / setting)` portions: queries with a structural operator estimate every span in range, and others the spans their selectors match. A lone `{}` reads at once. Memory grows with the spans loaded at once, and a lower value means more statements, so it costs time. Metrics queries are not portioned. Set ClickHouse `max_memory_usage` as the backstop. An invalid value stops Gigapipe at start-up. See [Large queries](#large-queries).
- **`GIGAPIPE_TRACEQL_SEARCH_MAX_DURATION`** - Longest time range of a TraceQL search or tag autocomplete, a Go duration such as `168h` (default: `168h`). A longer request gets HTTP 400 with the plain-text body `range specified by start and end exceeds 168h0m0s. received start=<s> end=<e>`, as Tempo sends it. `0` turns the cap off. Applies to `/api/search` with `q`, and to `/api/v2/search/tags` and `/api/v2/search/tag/{tag}/values` with a non-zero `start`. Metrics queries, `/api/search` with `tags`, and tag lookups that read no time range are not capped. An invalid or negative value stops Gigapipe at start-up. See [Large queries](#large-queries).

Structural TraceQL queries need ClickHouse 24.9 or newer; see [Requirements](#requirements).

### Requirements

Queries that use a structural operator (`>`, `>>`, `<`, `<<`, `~` and their
`!`/`&` variants) need **ClickHouse 24.9 or newer**. On an older server they
fail with `TraceQL structural operators need ClickHouse 24.9 or newer`. All
other TraceQL queries keep working on older servers.

Structural queries need no schema migration, writer change or backfill: the
span tree is resolved at query time from the `parent_id` of the stored spans.
Clustered (Distributed) deployments return the same results as single-node
ones, whichever shards a trace's spans are stored on.

The nested-set intrinsics read values that a background numberer stores, which
needs ClickHouse 24.9 or newer; see [The numberer](#the-numberer).

### Depth limit

The span tree is built at query time from stored `parent_id`s:

- A span takes part in a structural relation only when its parent chain
  reaches a root span (a span without a parent).
- A span that can't reach a root, such as one in an orphan subtree whose
  parent was never ingested or in a trace with no root, never matches a
  positive or `&` operator, and always matches a `!` operator.
- A span whose ancestor hasn't been ingested yet starts matching once that
  ancestor arrives.
- When a trace has several roots, they are all siblings under `~`.

Ancestry is resolved in a limited number of rounds, set by
`GIGAPIPE_TRACEQL_ANCESTRY_ROUNDS`. With `R` rounds, traces up to `2^R` spans
deep resolve. The default of 20 covers traces about a million spans deep.

A span whose ancestry is still unresolved after the last round is either in
a trace deeper than the limit or has parent links that form a cycle. The
query doesn't fail. Instead:

- Under `>>`, `!>>` and the one-hop operators (`>`, `<`, `~` and their
  variants), unresolved spans are treated like orphans. The rest of the trace
  is evaluated normally.
- Under `<<`, `!<<`, `&>>` and `&<<`, the whole trace is skipped and returns
  no spans from that operator, including under `!`.

Only traces that are candidates for the operator are affected: traces with
spans on both sides of a `>>`/`<<` operator or its variants, and, for the
one-hop operators, traces that have a root and also a span whose parent is
missing.

### The numberer

The nested-set numberer computes `nestedSetLeft`, `nestedSetRight` and `nestedSetParent` for each span after ingestion and stores them in the `tempo_traces_nested_set` table; see [Nested-set intrinsics](../README.md#nested-set-intrinsics). It runs by default. In `all` or `writer` mode an invalid value of the settings below stops Gigapipe at start-up; a `reader` ignores them.

- **`GIGAPIPE_NESTED_SET_NUMBERER_ENABLED`** - Whether this instance takes part in the numberer (`true`, `false`, `1`, `0`, `yes`, `no`, `on`, `off`; default: `true`). Set it to `false` on every `all` and `writer` instance to stop numbering: stored values stay, and new traces read `0`/`0`/`0`. A trace whose last span arrived more than a day before numbering is turned back on is never numbered.
- **`GIGAPIPE_NESTED_SET_NUMBERER_IDLE`** - How long a trace must receive no spans before it is numbered, as a Go duration (default: `10s`).
- **`GIGAPIPE_NESTED_SET_NUMBERER_INTERVAL`** - Time between numbering passes, as a Go duration (default: `5s`).
- **`GIGAPIPE_NESTED_SET_NUMBERER_MAX_SPANS`** - Maximum number of spans one pass numbers, a positive integer (default: `200000`). The oldest traces go first and the rest wait for the next pass; a single larger trace is numbered alone. On a cluster each shard numbers the traces it received spans for, from their spans on every shard, so a trace whose spans are on several shards is numbered whole. The cap applies per shard and counts the shard's own spans.

- **Who takes part.** Every instance in `all` or `writer` mode takes part unless `GIGAPIPE_NESTED_SET_NUMBERER_ENABLED` is `false` there, and ClickHouse elects one of them to run the passes through a lease in the `tempo_traces_nested_set_lease` table. If the leader stops, or its passes keep failing, another takes over within 4 × `GIGAPIPE_NESTED_SET_NUMBERER_INTERVAL`, so values can lag that much longer. `reader` instances never take part.
- **Clocks.** Each instance judges the lease by the clock of the ClickHouse node it connects to, so on a cluster node clocks must agree to well within 3 × the interval. On a replicated cluster they must also agree within 2s and well within the idle period. NTP is enough.
- **ClickHouse version.** It needs ClickHouse 24.9 or newer. On an older server it logs an error and doesn't start, and every span reads `0`/`0`/`0`.
- **When values appear.** A trace is numbered once it has received no spans for the idle period. With the defaults, values appear about 15s after a trace's last span. A late span renumbers its whole trace.
- **Throughput.** A pass numbers at most `GIGAPIPE_NESTED_SET_NUMBERER_MAX_SPANS` spans per shard, and the next pass starts at the next interval after it ends. A shard that receives more than `MAX_SPANS` / `INTERVAL` spans per second for long (40,000 with the defaults, less when passes take a while) falls further behind with every pass: raise `MAX_SPANS`, or shorten `INTERVAL`. The leader logs an error when numbering is more than an hour behind, and that it has caught up.
- **The one-day window.** A pass looks back at most a day. A trace still waiting after a day, because numbering fell behind, was held back or was stopped, is never numbered and reads `0`/`0`/`0`; the leader logs the time range it skipped.
- **What holds numbering back.** A pass waits for running synchronous inserts into `tempo_traces` and for spans a lagging replica has yet to fetch. A long insert, such as a backfill, holds back every shard's traces touched after it started until it ends. A lagging replica delays its shard by a few times the lag; a replica that can't catch up (a broken part, fetches stopped), or whose tables have yet to receive their first insert, stops its shard until it does. The other shards keep numbering, but each pass re-reads traces touched since that shard stopped, up to a day back. A pass doesn't wait for inserts on a node it can't reach, and a node too slow to answer fails the pass until it answers. Async inserts are assumed to commit within the idle period; a trace whose spans commit later may not be numbered until it receives another span.
- **Lease outages.** While the lease can't be read or written, numbering pauses and the instances log the start and end of the outage. Traces whose only spans arrived more than about a day before numbering resumes stay `0`/`0`/`0`, or more than 5 minutes before if no pass has succeeded yet.
- **No backfill.** A trace that receives no spans once the `tempo_traces_touched` table exists is never numbered, and one whose last span arrived more than 5 minutes before the first successful pass may not be.

Instances log start-up, an instance turned off, failed passes, leadership changes, lease outages, numbering more than an hour behind and traces skipped past the one-day window. To see who leads and since when (on a cluster, query `tempo_traces_nested_set_lease_dist`):

```sql
SELECT term,
       if(countIf(NOT claim) > 0, argMaxIf(holder, (expires_at, holder), NOT claim),
          argMinIf(holder, (expires_at, holder), claim)) AS leader,
       min(expires_at) - INTERVAL 15 SECOND AS since,
       max(expires_at) AS until,
       until > now64(3) AS live
FROM tempo_traces_nested_set_lease
GROUP BY term
ORDER BY term DESC
LIMIT 1
```

`leader` is the hostname, PID and a random suffix of the leading process. `since` subtracts the lease length, 3 × the interval: `15 SECOND` holds only at the default. Rows are kept for a day after they expire, so for a term led longer than that, `since` shows about a day ago.

### Large queries

A TraceQL search walks the requested range in slices, newest first, and stops as
soon as its result is the exact newest `limit` traces, ranked by newest matched
span. The result doesn't depend on slice sizes. Slice sizes are fixed rules, not
settings:

- The first slice is the newest 1 minute, or the whole range if shorter than
  2 minutes.
- A slice with more than `GIGAPIPE_TRACEQL_PORTION_SPANS` candidate spans,
  counted across the shards, halves and counts again. At 1 s, or with one
  candidate trace on one shard, it runs anyway.
- After a slice with `found` traces ranked above its lower boundary, counted across
  the search so far, the next slice is `duration x (limit - found) / found`
  long, at least double. With none found, it's 4 times as long. At `limit` 0, it
  doubles.
- After a slice with no candidates, one statement finds the newest index row
  left in the range that a candidate can start on. It reads rows without
  grouping them into spans, so it holds no spans in memory. The next slice ends
  at that row, or the search ends when there is none.
- A slice that would leave less than its own length before the start of the
  range takes the whole rest.

A search of more than one slice logs one info-level `traceql portioned` line
with the query, range, estimate, setting and portion count. The portion count is
the slices that ran plus the newest-candidate statements, and the
estimate is the most candidate spans of any slice. A lone `{}` logs
that count too, though it loads only `limit` traces per slice.

A search response reports its slices in a `metrics` block after the trace array:
`"metrics":{"totalJobs":N,"completedJobs":N}`, with `N` the slices that ran
plus the newest-candidate statements, or `1` for one. Autocomplete
responses have no such block.

A tag autocomplete whose estimate exceeds `GIGAPIPE_TRACEQL_PORTION_SPANS` runs in
portions. Each portion reads a slice of the `trace_id` space in every read of its
statements, so `tempo_traces` reads narrow by the sort key; attribute index reads
still scan the whole requested range. Portions balance when trace ids are
uniformly distributed; ids with a time prefix concentrate in few portions. Each
portioned request logs the same `traceql portioned` line, with the estimate and
portion count.

`GIGAPIPE_TRACEQL_SEARCH_MAX_DURATION` caps the range at `168h` by default. A
longer request gets HTTP 400 instead of running.

Set ClickHouse `max_memory_usage` as the backstop: a query over it fails instead
of exhausting the node. The accepted risks are:

- A huge single trace isn't split. All its spans load in every search slice where
  it's a candidate, and in one autocomplete portion, whatever the setting.
- Long-lived traces cost more: a slice's load is about
  `rate x (slice + trace lifetime)`, and they can overrun memory only at the floor.
- A lone `{}` search has no span budget. Each slice loads up to `limit` traces,
  and at `limit` 0 every trace in the slice.
- The budget is per query. Concurrent queries each read up to it.
- The default is sized for 7 GiB nodes. Lower it on smaller ones.
- Autocomplete cost grows with range × portions, because every portion rescans
  the range.
- The reader holds up to `2 × limit` traces while it merges search slices, which
  `max_memory_usage` doesn't cover. At `limit` 0 it holds every trace.

The reader holds the result span ids of some metrics queries in its own memory,
which `max_memory_usage` doesn't cover. These are metrics queries and
`compare()` whose spanset relates spans across a trace: one with a spanset
operator, a scalar filter or `by()`. They run in two statements. The first lists
the trace and span ids of every result span in the range. The second reads
those spans' rows for the metric. The reader keeps a 16-byte trace id per trace
and an 8-byte span id per result span, plus Go's per-value overhead. That memory
grows with the range, since metrics queries are not portioned. Other metrics
queries read their spans in one statement.

`max_result_rows` on the reader user caps the rows of every statement the
reader sends. In the first statement, a row is a trace with the ids of its
result spans. With the default `result_overflow_mode=throw`, a request with a
statement over the cap fails with HTTP 500 and ClickHouse error code 396.

Don't set `result_overflow_mode=break` for the reader user. A truncated first
statement drops result spans, and the metrics come out too low without an
error.

## Recording Rules (Ruler)

The ruler evaluates LogQL and PromQL recording rules on a schedule and writes
the results back as new series. It is single-tenant and recording-only
(alerting rules may be stored but are never evaluated). It runs only in modes
`all`/`""`, after the writer and reader initialize.

- **`GIGAPIPE_RULER_ENABLED`** - Enable the ruler (`1`, `true`, `yes`, `on`; default: disabled). When disabled, the rule endpoints (`/api/v1/rules`, `/loki/api/v1/rules`, `/api/prom/rules`) are **not** served and return `404`.
- **`GIGAPIPE_RULER_POLL_INTERVAL`** - How often rule groups are reloaded from storage and rescheduled, as a Go duration (e.g. `15s`, `1m`; default: `30s`).
- **`GIGAPIPE_RULER_MAX_LOGQL_RESULT_BYTES`** - Maximum size, in bytes, of a single LogQL recording-rule result buffered before parsing; a rule exceeding it fails that evaluation (default: `10485760`, i.e. 10 MiB).

Set `GIGAPIPE_RULER_ENABLED` on exactly one instance. Instances do not coordinate: a second instance with the ruler enabled evaluates every rule again and double-counts recorded series in the aggregate tiers. The rule endpoints are served only where the ruler is enabled.

## Self-Profiling

- **`PYROSCOPE_SERVER_ADDRESS`** - Pyroscope server URL (e.g., `http://pyroscope:4040`)
- **`PYROSCOPE_APPLICATION_NAME`** - Application name in Pyroscope (default: `gigapipe`)

## Cross-Cluster Deployment

For multi-region or multi-cluster deployments, you can separate write and read paths using different distributed table configurations.

### Use Case

Use cross-cluster reads when you need to:
- Query data across multiple ClickHouse clusters
- Implement multi-region deployments with centralized querying
- Separate read and write workloads

### Architecture

Writes use local distributed tables (default `_dist` suffix) that target the local cluster. Reads can use tables with a custom suffix (configured via `CLICKHOUSE_READ_DIST_SUFFIX`) that target multiple clusters.

### Configuration Example

```bash
# Writer instances (local cluster writes)
MODE=writer
CLUSTER_NAME=local_cluster
CLICKHOUSE_SERVER=clickhouse-local.example.com

# Reader instances (cross-cluster reads)
MODE=reader
CLUSTER_NAME=local_cluster
CLICKHOUSE_SERVER=clickhouse-local.example.com
CLICKHOUSE_READ_DIST_SUFFIX=_dist_cross_cluster
```

In this setup:
- Write operations use `table_name_dist` (local cluster only)
- Read operations use `table_name_dist_cross_cluster` (can span multiple clusters)

### ClickHouse Setup

```sql
CREATE TABLE IF NOT EXISTS samples_v3_dist_cross_cluster ON CLUSTER '{cluster}'
AS samples_v3
ENGINE = Distributed(
  'cross_cluster_name',
  currentDatabase(),
  'samples_v3',
  rand()
)
SETTINGS skip_unavailable_shards = 1;
```

`skip_unavailable_shards=1` ensures queries continue even if some shards are temporarily unavailable.

Metrics are read the same way: `metric_samples`, `metrics_1h`, `metric_series`, `metric_exemplars`, `metric_metadata` and `metric_label_names` each need a table with the read suffix, sharded by the keys listed in [Metrics on a cluster](#metrics-on-a-cluster).

### Backward Compatibility

Without setting `CLICKHOUSE_READ_DIST_SUFFIX`, gigapipe uses the default `_dist` suffix for both reads and writes, maintaining backward compatibility with existing deployments.

## Example Configuration

Minimal single-node setup:

```bash
CLICKHOUSE_SERVER=clickhouse.example.com
CLICKHOUSE_PORT=9000
CLICKHOUSE_DB=gigapipe
CLICKHOUSE_AUTH=admin:password
PORT=3100
```

Production clustered setup:

```bash
CLICKHOUSE_SERVER=clickhouse.example.com
CLICKHOUSE_PORT=9000
CLICKHOUSE_DB=gigapipe
CLICKHOUSE_AUTH=admin:password
CLUSTER_NAME=production_cluster
STORAGE_POLICY=tiered_storage
SAMPLES_DAYS=30
BULK_MAX_AGE_MS=100
PORT=3100
QRYN_LOGIN=admin
QRYN_PASSWORD=secure_password
LOG_LEVEL=info
```
