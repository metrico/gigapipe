#!/usr/bin/env bash
# Runs the PromQL compliance suite against Prometheus and against gigapipe
# built from the current tree, then hands the results to
# compatibility/ratchet:
#
#   run.sh [report]  print how many queries agree, differ and were skipped
#                    (never fails on differences)
#   run.sh check     also fail if any query changed state since baseline.json
#   run.sh baseline  rewrite baseline.json from this run, keeping its reasons
#
# Every mode fails when the suite can't run (install, stack or setup failure).
#
# The reference Prometheus is the version gigapipe's go.mod uses, built with
# go install, so it changes when that dependency is updated.
#
# PARITY_STEP (for example 60s) replaces the suite's 10s range query step on
# both sides. Each step has its own baseline: baseline.json for the suite's
# step, baseline-step-<PARITY_STEP>.json otherwise.
set -euo pipefail

cd "$(dirname "$0")"

mode="${1:-report}"
case "$mode" in
  report | check | baseline) ;;
  *) echo "usage: $0 [report|check|baseline]" >&2; exit 2 ;;
esac
baseline=baseline.json
if [ -n "${PARITY_STEP:-}" ]; then
  baseline="baseline-step-$PARITY_STEP.json"
fi

# Build the checker first, so a broken checker fails before the long run. It
# lives in gigapipe's own module, shared with the other parity harnesses.
(cd ../.. && go build -o compatibility/prometheus/bin/ratchet ./compatibility/ratchet)

prom_version=$(cd ../.. && go list -m -f '{{.Version}}' github.com/prometheus/prometheus)
PROMETHEUS_BINARY="$PWD/bin/$prom_version/prometheus"
if [ ! -x "$PROMETHEUS_BINARY" ]; then
  echo "--- installing Prometheus $prom_version (from gigapipe's go.mod) ---"
  GOBIN="$PWD/bin/$prom_version" go install "github.com/prometheus/prometheus/cmd/prometheus@$prom_version"
fi
export PROMETHEUS_BINARY

# Same stack as the integration tests: ClickHouse plus gigapipe built from
# this tree, under its own project name. The test always talks to this
# gigapipe, never to one named in the caller's environment.
COMPOSE="docker compose -f ../../test/integration/docker-compose.yml -p gigapipe-parity"
export GIGAPIPE_URL=http://localhost:3100
# Use the legacy builder, as test/integration/run.sh does.
export DOCKER_BUILDKIT=0
export COMPOSE_DOCKER_CLI_BUILD=0

cleanup() {
  echo "--- tearing down stack ---"
  $COMPOSE down -v --remove-orphans || true
}
trap cleanup EXIT

echo "--- building + starting stack ---"
$COMPOSE up -d --build
for _ in $(seq 1 90); do
  curl -sf "$GIGAPIPE_URL/ready" >/dev/null && break
  sleep 1
done
curl -sf "$GIGAPIPE_URL/ready" >/dev/null || { echo "gigapipe at $GIGAPIPE_URL never became ready" >&2; exit 1; }

echo "--- running the PromQL compliance suite against $GIGAPIPE_URL ---"
mkdir -p out
results=out/parity.json
# The -run pattern must keep the suite's _setup subtest, which loads the data.
(cd ../.. && go test -tags parity -json -count=1 -timeout 20m -run '^TestPromQLParity$' ./compatibility/prometheus/) >"$results" 2>&1 || true

echo "per-query results: compatibility/prometheus/$results"
status=0
bin/ratchet "$mode" -results "$results" -baseline "$baseline" || status=$?
if [ "$status" -eq 2 ]; then
  echo "see compatibility/prometheus/$results" >&2
  tail -40 "$results" >&2
fi
exit "$status"
