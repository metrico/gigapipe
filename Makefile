docker-compose ?= docker compose

# The end-to-end suite lives in its own repository. Defined here so the
# Makefile is the single source of truth for both; CI calls `make e2e-deps`
# rather than duplicating the checkout.
E2E_TESTS_REPO ?= https://github.com/metrico/gigapipe-tests.git
E2E_TESTS_DIR ?= ./deps/gigapipe-tests
# Branch, tag or commit of the suite to run; a PR may pin its own tests branch.
E2E_TESTS_REF ?= main

# Enable the recording-rules ruler for e2e: exported so both the gigapipe
# server (via compose interpolation) and the test runner see the same value.
export QRYN_RULER_ENABLED ?= true

# TraceQL ancestry rounds for e2e: exported so the gigapipe server (via compose
# interpolation) and the TraceQL grid suite use the same limit.
export GIGAPIPE_TRACEQL_ANCESTRY_ROUNDS ?= 3

# Query heads with a parser fuzz target.
heads := promql logql traceql prof

# HEAD/DURATION are set on the command line, e.g. `make fuzz HEAD=promql`.
HEAD ?=
DURATION ?= 60s

# Only issues introduced since this revision are reported. CI passes the pull
# request's base commit.
LINT_NEW_FROM_REV ?= origin/master

.PHONY: docker e2e-deps e2e-build e2e-test e2e-cleanup e2e-full e2e-ci \
	fmt-check build test-unit integration-start test-integration test-integration-cluster \
	lint fuzz

docker:
	docker build -t gigapipe .

# Fail if any Go file is not gofmt-formatted, listing the offending files.
fmt-check:
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }

# Build the gigapipe binary the same way CI does.
build:
	go mod tidy
	CGO_ENABLED=0 go build -ldflags="-extldflags=-static" -o gigapipe ./cmd/gigapipe

# Run the full unit-test suite with the race detector, matching CI.
test-unit:
	go test -race ./...

# Start the binary built by `make build` in the background against the
# ClickHouse at CLICKHOUSE_SERVER:CLICKHOUSE_PORT and wait until it answers.
# Output goes to gigapipe.log. Used by the integration CI lane; locally,
# test/integration/run.sh starts ClickHouse and gigapipe in Docker instead.
integration-start:
	CLICKHOUSE_SERVER=$${CLICKHOUSE_SERVER:-localhost} CLICKHOUSE_PORT=$${CLICKHOUSE_PORT:-9000} \
		PORT=$${PORT:-3100} BULK_MAX_AGE_MS=$${BULK_MAX_AGE_MS:-100} \
		./gigapipe > gigapipe.log 2>&1 & echo $$! > gigapipe.pid
	@for i in $$(seq 1 60); do \
		if curl -sf http://localhost:$${PORT:-3100}/api/v1/status/buildinfo >/dev/null; then \
			echo "gigapipe ready"; exit 0; \
		fi; \
		sleep 1; \
	done; \
	echo "gigapipe never became ready; logs:"; cat gigapipe.log; exit 1

# Run the Go integration tests against the gigapipe at GIGAPIPE_URL
# (default http://localhost:3100).
test-integration:
	go test -tags integration -count=1 -v ./test/integration/...

# The two-node ClickHouse cluster of the e2e stack, with the host ports the
# cluster migration test needs (test/integration/cluster/docker-compose.yml).
CLUSTER_COMPOSE = docker compose -p gigapipe-migrations-cluster \
	-f scripts/test/e2e/docker-compose.yml -f test/integration/cluster/docker-compose.yml

# Run the cluster variant of the schema migration lane: start the cluster, run
# the test against it and stop the cluster afterwards, also when it fails to
# start. It publishes ClickHouse on 127.0.0.1 ports 9000, 8123 and 8124, so
# stop the stack of test/integration/run.sh first.
test-integration-cluster: build
	$(CLUSTER_COMPOSE) up -d --wait e2e-clickhouse e2e-clickhouse2; status=$$?; \
	if [ $$status -eq 0 ]; then \
		CLICKHOUSE_DB=default go test -tags integration,integration_cluster -count=1 -v -run TestSchemaMigrationsCluster ./test/integration/...; \
		status=$$?; \
	fi; \
	$(CLUSTER_COMPOSE) down -v --remove-orphans; \
	exit $$status

# Run golangci-lint with the repo's committed config, gating only issues
# introduced since LINT_NEW_FROM_REV so this doesn't fail on pre-existing
# repo-wide debt. golangci-lint is deliberately unpinned: @latest keeps up with
# new Go releases without a version to bump by hand, and the linters it runs
# are listed explicitly in .golangci.yml.
lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest run --new-from-rev=$(LINT_NEW_FROM_REV)

# Run the native Go parser fuzz target for one query head:
# make fuzz HEAD=promql|logql|traceql|prof [DURATION=60s]
fuzz:
	@case " $(heads) " in \
	  *" $(HEAD) "*) ;; \
	  *) echo "fuzz: unknown or missing HEAD '$(HEAD)' (expected one of: $(heads)); usage: make fuzz HEAD=promql [DURATION=60s]" >&2; exit 1 ;; \
	esac
	go test "./reader/$(HEAD)/$(HEAD)_parser" -run '^$$' -fuzz "FuzzParse" -fuzztime "$(DURATION)"

e2e-deps:
	if [ ! -d $(E2E_TESTS_DIR) ]; then git clone $(E2E_TESTS_REPO) $(E2E_TESTS_DIR); fi
	cd $(E2E_TESTS_DIR) && git fetch origin $(E2E_TESTS_REF) && git checkout --detach FETCH_HEAD

e2e-build:
	docker build -t gigapipe .

e2e-test:
	$(docker-compose) -f ./scripts/test/e2e/docker-compose.yml up -d
	sleep 60
	E2E_TESTS_PATH=$(abspath $(E2E_TESTS_DIR)) \
	  $(docker-compose) -f ./scripts/test/e2e/docker-compose.yml run --rm -T e2e-tests

e2e-cleanup:
	$(docker-compose) -f ./scripts/test/e2e/docker-compose.yml down

e2e-full: e2e-deps e2e-build e2e-test e2e-cleanup

e2e-ci: e2e-build e2e-test e2e-cleanup

# PromQL answers compared with a real Prometheus; see compatibility/prometheus/README.md.
.PHONY: parity-prom
parity-prom:
	compatibility/prometheus/run.sh report

# Fails if any query changed state since compatibility/prometheus/baseline.json.
.PHONY: parity-prom-check
parity-prom-check:
	compatibility/prometheus/run.sh check

# Rewrites compatibility/prometheus/baseline.json from a fresh run.
.PHONY: parity-prom-baseline
parity-prom-baseline:
	compatibility/prometheus/run.sh baseline

# LogQL answers compared with a real Loki; see compatibility/loki/README.md.
.PHONY: parity-logql
parity-logql:
	compatibility/loki/run.sh report

# Fails if any query changed state since compatibility/loki/baseline.json.
.PHONY: parity-logql-check
parity-logql-check:
	compatibility/loki/run.sh check

# Rewrites compatibility/loki/baseline.json from a fresh run.
.PHONY: parity-logql-baseline
parity-logql-baseline:
	compatibility/loki/run.sh baseline
