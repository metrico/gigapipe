#!/usr/bin/env bash
# Boots ClickHouse + gigapipe (built from the current tree) and runs the
# Go integration tests against the live stack.
set -euo pipefail

cd "$(dirname "$0")"

COMPOSE="docker compose -f $PWD/docker-compose.yml"
export GIGAPIPE_URL="${GIGAPIPE_URL:-http://localhost:3100}"
WAIT_TIMEOUT=180

# Use the legacy builder: some environments have a root-owned ~/.docker/buildx
# activity dir that makes BuildKit fail with "permission denied".
export DOCKER_BUILDKIT=0
export COMPOSE_DOCKER_CLI_BUILD=0

cleanup() {
  echo "--- tearing down stack ---"
  $COMPOSE logs gigapipe --tail=40 || true
  $COMPOSE down -v --remove-orphans || true
}
trap cleanup EXIT

echo "--- building + starting stack ---"
# --wait returns once every service healthcheck passes.
if ! $COMPOSE up -d --build --wait --wait-timeout "$WAIT_TIMEOUT"; then
  echo "stack did not become healthy within ${WAIT_TIMEOUT}s; see the gigapipe logs below" >&2
  exit 1
fi

echo "--- building the gigapipe binary the tests start themselves ---"
(cd ../.. && make build)

echo "--- running integration tests against $GIGAPIPE_URL ---"
# Subshell: cleanup must still run from this directory, where docker-compose.yml is.
(cd ../.. && make test-integration)
