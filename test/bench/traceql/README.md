# TraceQL benchmark

A fixed set of TraceQL queries over a seeded synthetic dataset, so each PR of the TraceQL stack can be compared with the same `master` baseline.

## Run

From the repository root, with Docker, Go and Python 3:

```sh
test/bench/traceql/run.sh        # 5 measured runs per query
test/bench/traceql/run.sh 3      # fewer runs
```

It builds the checked-out commit's image, starts the e2e two-shard stack (`scripts/test/e2e/docker-compose.yml`, with this directory's override), loads the dataset, compacts the trace tables, runs the queries, writes `results/<commit>.json` and tears the stack down. The ClickHouse version is the one in `scripts/test/docker-compose.clickhouse.yml`.

Compare results only between runs on the same machine. Rows read don't depend on the machine.

## Dataset

`gen` sends OTLP traces to the writer: 600,000 traces with seed 42 over 24 hours ending on the hour before the run, 9,183,974 spans. The same seed gives the same spans relative to that end.

- 11 services in the shape of the OpenTelemetry demo (`frontend`, `checkout`, `cart`, `payment`, …), with client and server spans for each call and database client spans (`db.system` = `postgresql` or `redis`).
- Traces up to about 9 levels deep, about 15 spans each.
- Server spans carry `http.method`, `http.url`, `http.route` and `http.status_code`.
- About 1% of server spans fail, and failures propagate to their callers. Durations are log-normal, with a 1% slow tail.

## Queries

Every query covers the full 24 hours. Search uses `limit=20` and metrics `step=300s`.

| Id | Endpoint | Query |
|---|---|---|
| S1–S7 | `/api/search` | `{}`, `{resource.service.name="frontend"}`, `{status=error}`, `{resource.service.name="frontend" && status=error}`, `{kind=server && duration>1s}`, `{span.http.status_code>=500}`, `{span.db.system="postgresql" && duration>100ms}` |
| M1–M5 | `/api/metrics/query_range` | `{} \| rate()`, `{} \| rate() by (resource.service.name)`, `{} \| quantile_over_time(duration, 0.95)`, `{kind=server} \| quantile_over_time(duration, 0.95) by (resource.service.name)`, `{status=error} \| rate() by (resource.service.name)` |
| A1–A2 | `/api/v2/search/tags` | no query, `{kind=client}` |
| A3–A6 | `/api/v2/search/tag/<tag>/values` | `span.http.url`; `span.http.url` with `{kind=server}`; `resource.service.name`; `span.db.operation` with `{span.db.system="postgresql"}` |

Each query runs once to warm up, then the measured runs. For each run, `bench.py` records the wall time, the HTTP status, the number of results and a hash of the body, then reads from `system.query_log` on both nodes the reader's queries in that time window: their count, failures, rows read, bytes read and peak memory.

## Results

| File | Commit | Machine |
|---|---|---|
| `results/master-a9fee178.json` | `master` at `a9fee178` | Apple M5 Pro, 18 cores; Docker Desktop VM with 18 CPUs and 15.6 GiB |

The `master` baseline was taken with the same generator, override and queries before `run.sh` was written; `run.sh` repeats those steps.
