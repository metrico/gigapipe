#!/bin/bash
# Runs the TraceQL benchmark against the checked-out commit.
#
#   test/bench/traceql/run.sh [runs]
#
# Builds the commit's image, starts the e2e two-shard stack, loads the seeded
# 24h dataset, compacts the trace tables, runs every query, writes
# test/bench/traceql/results/<commit>.json and tears the stack down.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
DIR=test/bench/traceql
RUNS=${1:-5}
SHA=$(git rev-parse --short HEAD)
export BENCH_IMAGE=gigapipe:bench-$SHA
COMPOSE=(docker compose -p bench -f scripts/test/e2e/docker-compose.yml -f $DIR/docker-compose.override.yml)

docker build -q -t "$BENCH_IMAGE" . >/dev/null
"${COMPOSE[@]}" up -d e2e-clickhouse e2e-clickhouse2 e2e-aio
trap '"${COMPOSE[@]}" down' EXIT
# The reader starts 15 s after its container and then creates the schema.
for i in $(seq 1 60); do
  curl -sf -u a:b http://localhost:3102/api/search/tags >/dev/null 2>&1 && break
  sleep 2
done

# The window ends on the hour before now; the dataset is the same relative to it.
END=$(( $(date +%s) / 3600 * 3600 ))
go run ./$DIR/gen -seed 42 -traces 600000 -end "$END" -window 24h
sleep 10
for n in e2e.clickhouse e2e.clickhouse2; do
  docker exec "$n" clickhouse-client -q "OPTIMIZE TABLE cloki.tempo_traces FINAL; OPTIMIZE TABLE cloki.tempo_traces_attrs_gin FINAL; OPTIMIZE TABLE cloki.tempo_traces_kv FINAL"
done
python3 $DIR/bench.py "$END" "$DIR/results/$SHA.json" "$RUNS"
