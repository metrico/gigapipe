# PromQL parity with Prometheus

Runs the [PromQL compliance suite](https://github.com/prometheus/compliance/tree/main/promql) with a real Prometheus as the reference and gigapipe as the target. Every compliance query is sent to both, and a query whose answers differ shows up as a failing subtest.

```
make parity-prom
```

This needs Docker and Go. `run.sh`:

1. installs the Prometheus version gigapipe's `go.mod` uses, with `go install`, into `bin/<version>/` (the first build takes a few minutes; `prometheus --version` shows no version number, since `go install` doesn't set it)
2. starts ClickHouse and gigapipe built from this tree (the `test/integration` stack)
3. runs `go test -tags parity -json` from the repository root and prints how many queries agree, differ and were skipped; per-query results are in `out/parity.json`

`make parity-prom` is report-only: differences don't fail it. The suite skips a query whose error contains "501" (not supported), so skipped queries are counted separately.

## Baseline

`baseline.json` records every query's state (`agree`, `differ` or `skipped`) and, for each query that differs or was skipped, a `reason`.

```
make parity-prom-check      # fails if any query changed state since baseline.json
make parity-prom-baseline   # rewrites baseline.json from a fresh run
```

`parity-prom-check` fails when a query moved between agree, differ and skipped in either direction, a baselined query didn't run, or a new query isn't in the baseline yet. It lists each one.

`parity-prom-baseline` keeps the reasons already in the file and gives every new difference or skip the reason `unclassified`. Replace it with the real reason (an issue link, or why the difference is expected) before committing.

Each step has its own baseline: `baseline.json` for the suite's 10s step, and `baseline-step-<PARITY_STEP>.json` with `PARITY_STEP` set, for example `PARITY_STEP=60s make parity-prom-check` uses `baseline-step-60s.json`.

The comparison itself is in `compatibility/ratchet/`, shared with the other parity harnesses. It also runs on a saved result, from the repository root: `go run ./compatibility/ratchet check -results compatibility/prometheus/out/parity.json -baseline compatibility/prometheus/baseline.json`.

## How the data gets in

The suite replays a recorded 70-minute dataset (`demo_*` metrics) through a scrape endpoint, and Prometheus scrapes it. Gigapipe doesn't scrape, so the test's gigapipe target scrapes the replayer itself and sends the samples to `/api/v1/prom/remote/write`. It starts answering the suite's queries, by forwarding them to gigapipe, only after the replayer has served every snapshot and the reference holds the same data.

The replay is scraped every 250ms instead of the suite's 15ms, because Prometheus's scrape timeout is the interval: a scrape slower than that is abandoned, and its snapshot is lost on the reference side only. As a check, the reference must hold as many `demo_num_cpus` samples as were sent to gigapipe; if it doesn't, the setup fails with both counts instead of the run reporting differences that come from different data.

The reference Prometheus has a 2-hour out-of-order window: the replay's samples are up to 70 minutes old, but its `up` sample is stamped now, and without the window samples more than an hour older than the newest one are rejected.

## What is not covered

- **Native histograms** aren't sent (remote write here carries classic float samples), so the native-histogram queries differ.
- **`metrics_15s`**: the suite queries at a 10s step, and gigapipe reads raw samples for any step under 15s, so its 15-second rollup is never used. `PARITY_STEP=60s make parity-prom` runs the range queries at a 60s step on both sides instead, where the functions `metrics_15s` can serve are read from it.

## Settings

- `PARITY_STEP`: replaces the suite's 10s range query step on both sides, for example `60s`.
- `PARITY_KEEP_SERVICE_NAME=1`: also compare the `service_name` label, which gigapipe adds to every series and Prometheus doesn't. Left out by default.
- `run.sh` always starts its own gigapipe on `http://localhost:3100`. To test a gigapipe that is already running, skip `run.sh` and run, from the repository root:

  ```
  GIGAPIPE_URL=http://localhost:3100 PROMETHEUS_BINARY=/path/to/prometheus \
    go test -tags parity -v -run '^TestPromQLParity$' ./compatibility/prometheus/
  ```

The test is in gigapipe's main module behind the `parity` build tag, so `go test ./...` doesn't build it.
