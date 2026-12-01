# Uses only GNU Make 3.81 features (no .ONESHELL, .RECIPEPREFIX, `!=`,
# grouped targets or `undefine`) so it runs on any stock make, old or new.
# CI calls these same targets.

GOLANGCI_LINT_VERSION := v2.15.0
BUF_VERSION           := v1.75.0
# Keep in step with the Python `protobuf` runtime (7.<PROTOC_VERSION>) in services/detector.
PROTOC_VERSION        := 36.2

UNAME_S := $(shell uname -s)
UNAME_M := $(shell uname -m)

BIN           := $(CURDIR)/bin
GOLANGCI_LINT := $(BIN)/golangci-lint-$(GOLANGCI_LINT_VERSION)
BUF           := $(BIN)/buf-$(BUF_VERSION)
# buf.gen.yaml points at bin/protoc/bin/protoc; the stamp file makes a version bump reinstall it.
PROTOC_DIR    := $(BIN)/protoc
PROTOC_STAMP  := $(PROTOC_DIR)/.version-$(PROTOC_VERSION)
ifeq ($(UNAME_S),Darwin)
PROTOC_PLATFORM := osx-universal_binary
else
PROTOC_PLATFORM := linux-$(subst aarch64,aarch_64,$(UNAME_M))
endif

INGESTOR := services/ingestor
DETECTOR := services/detector
COMPOSE  := docker compose -f deploy/docker-compose.yml

# Environment files read by `make run-ingestor` and `make run-detector`. Variables already set
# in the environment win.
INGESTOR_ENV ?= deploy/ingestor.env
# Where `make record` writes. Recordings of live feeds are large and gitignored.
RECORDING ?= fixtures/recordings/live-$(shell date -u +%Y%m%dT%H%M%SZ).ndjson.gz
DETECTOR_ENV ?= deploy/detector.env

# Output of `make gen`. Never edit these by hand.
GEN_DIRS := $(INGESTOR)/internal/gen $(DETECTOR)/src/arbscanner

.DEFAULT_GOAL := help

# Commits checked by `make check-commits`: everything not yet on origin/main by default.
RANGE ?= origin/main..HEAD

# Git ref that `make breaking` compares the protobuf schema against.
BREAKING_REF ?= main

.PHONY: help lint lint-go lint-py lint-proto test test-go test-py test-integration bench pipeline-stats lint-deploy fmt up up-replay e2e screenshots up-deps down migrate psql run-ingestor run-detector record demo-fixture gen breaking tools hooks check-commits

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-14s %s\n", $$1, $$2}'

lint: lint-go lint-py lint-proto ## Run all linters

test: test-go test-py ## Run all tests

lint-go: $(GOLANGCI_LINT) ## Lint Go (golangci-lint: linters + gofumpt/goimports)
	cd $(INGESTOR) && $(GOLANGCI_LINT) run ./...

test-go: ## Run Go tests with the race detector
	cd $(INGESTOR) && go test -race ./...

lint-py: ## Lint Python (ruff check, ruff format --check, ty)
	cd $(DETECTOR) && uv run --locked ruff check .
	cd $(DETECTOR) && uv run --locked ruff format --check .
	cd $(DETECTOR) && uv run --locked ty check

test-py: ## Run Python unit tests
	cd $(DETECTOR) && uv run --locked pytest

test-integration: ## Run the detector's integration tests against TimescaleDB in Docker (testcontainers)
	cd $(DETECTOR) && uv run --locked pytest -m integration

# `make test` runs the Python benchmarks once, untimed (--benchmark-disable), so they can't rot.
bench: ## Run the Go and Python micro-benchmarks
	cd $(INGESTOR) && go test -run '^$$' -bench . -benchmem ./...
	cd $(DETECTOR) && uv run --locked pytest tests/bench --benchmark-enable --benchmark-only --benchmark-columns=min,median,mean,rounds

pipeline-stats: ## Print the stack's latency and throughput quantiles from Prometheus (WINDOW, default 10m); run on `make up`
	sh scripts/pipeline-stats.sh

lint-proto: $(BUF) ## Lint and format-check the protobuf schema (buf)
	$(BUF) lint
	$(BUF) format --diff --exit-code

# Runs each tool from the image deploy/docker-compose.yml pins, so it needs Docker but nothing
# installed. Kept out of `lint`, which needs no Docker.
# The uids of deploy/grafana/provisioning/datasources/datasources.yaml.
DASHBOARD_DATASOURCES := ["prometheus", "loki", "timescale"]

lint-deploy: ## Check the observability config: Prometheus, alert rule tests, Alloy (in Docker), dashboards (jq)
	$(COMPOSE) run --rm --no-deps --entrypoint promtool prometheus check config /etc/prometheus/prometheus.yml
	$(COMPOSE) run --rm --no-deps --entrypoint promtool -w /etc/prometheus/tests prometheus test rules arbscanner_test.yml
	$(COMPOSE) run --rm --no-deps alloy validate /etc/alloy/config.alloy
	$(COMPOSE) run --rm --no-deps -T alloy fmt /etc/alloy/config.alloy | diff -u deploy/alloy/config.alloy -
	@for f in deploy/grafana/dashboards/*.json; do \
		echo "checking $$f"; \
		jq -e --argjson ok '$(DASHBOARD_DATASOURCES)' \
			'[.. | objects | .datasource? | objects | .uid] | all(. as $$u | $$ok | index($$u))' \
			"$$f" > /dev/null || { echo "$$f: invalid JSON or a datasource uid not in $(DASHBOARD_DATASOURCES)"; exit 1; }; \
	done

fmt: $(GOLANGCI_LINT) $(BUF) ## Auto-format Go, Python and protobuf code
	cd $(INGESTOR) && $(GOLANGCI_LINT) fmt ./...
	cd $(DETECTOR) && uv run --locked ruff check --fix .
	cd $(DETECTOR) && uv run --locked ruff format .
	$(BUF) format --write

up: ## Build and start the local stack (waits for healthchecks)
	$(COMPOSE) up -d --wait --build

up-replay: ## Build and start the local stack on the demo recording instead of the live exchanges (REPLAY, REPLAY_SPEED: see deploy/docker-compose.replay.yml)
	$(COMPOSE) -f deploy/docker-compose.replay.yml up -d --wait --build

e2e: ## Replay the demo recording through the whole pipeline, in a separate compose project, and check the opportunities stored
	sh scripts/e2e.sh

screenshots: ## Capture the README's dashboard screenshots and demo GIF into docs/images, from the stack on the demo recording (MIN_UPTIME)
	sh scripts/screenshots.sh

up-deps: ## Start NATS and TimescaleDB and apply migrations, for `make run-ingestor` and `make run-detector`
	$(COMPOSE) up -d --wait nats timescale
	$(COMPOSE) run --rm migrate

down: ## Stop the local stack
	$(COMPOSE) down

migrate: ## Apply pending database migrations (deploy/migrations) with dbmate; needs TimescaleDB running
	$(COMPOSE) run --rm migrate

psql: ## Open psql on the local TimescaleDB
	$(COMPOSE) exec timescale psql -U arbscanner arbscanner

run-ingestor: ## Run the ingestor locally with INGESTOR_ENV (default deploy/ingestor.env); needs NATS (`make up-deps`)
	cd $(INGESTOR) && sh $(CURDIR)/scripts/with-env.sh $(abspath $(INGESTOR_ENV)) go run ./cmd/ingestor

record: ## Run the ingestor live and record what the exchanges send to RECORDING, until Ctrl-C; needs `make up-deps`
	RECORD_FILE=$(abspath $(RECORDING)) $(MAKE) run-ingestor

demo-fixture: ## Regenerate the demo recording, fixtures/recordings/demo.ndjson, from its scenario (Go test)
	cd $(INGESTOR) && go test ./internal/exchange/replay -run TestDemoRecording -update

run-detector: ## Run the detector locally with DETECTOR_ENV (default deploy/detector.env); needs `make up-deps` and the ingestor
	cd $(DETECTOR) && sh $(CURDIR)/scripts/with-env.sh $(abspath $(DETECTOR_ENV)) uv run --locked detector

gen: $(BUF) $(PROTOC_STAMP) ## Generate Go and Python code from the protobuf schema
	rm -rf $(GEN_DIRS)
	$(BUF) generate

# Skipped when BREAKING_REF has no buf.yaml yet (the first commit that adds the schema).
breaking: $(BUF) ## Check the protobuf schema for breaking changes against BREAKING_REF (default main)
	@if git cat-file -e '$(BREAKING_REF):buf.yaml' 2>/dev/null; then \
		echo "$(BUF) breaking --against '.git#ref=$(BREAKING_REF)'"; \
		$(BUF) breaking --against '.git#ref=$(BREAKING_REF)'; \
	else \
		echo "no buf.yaml at $(BREAKING_REF), nothing to compare against: skipping"; \
	fi

tools: $(GOLANGCI_LINT) $(BUF) $(PROTOC_STAMP) ## Install pinned tool binaries into ./bin

hooks: ## Enable the repo git hooks (Conventional Commits check on commit)
	git config core.hooksPath .githooks

check-commits: ## Check commit messages in RANGE (default origin/main..HEAD)
	sh scripts/check-commits.sh $(RANGE)

# The version is part of the file name, so bumping GOLANGCI_LINT_VERSION triggers a fresh install.
$(GOLANGCI_LINT):
	mkdir -p $(BIN)
	curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/$(GOLANGCI_LINT_VERSION)/install.sh \
		| sh -s -- -b $(BIN) $(GOLANGCI_LINT_VERSION)
	mv $(BIN)/golangci-lint $(GOLANGCI_LINT)

$(BUF):
	mkdir -p $(BIN)
	curl -sSfL -o $@.tmp https://github.com/bufbuild/buf/releases/download/$(BUF_VERSION)/buf-$(UNAME_S)-$(UNAME_M)
	chmod +x $@.tmp
	mv $@.tmp $@

$(PROTOC_STAMP):
	rm -rf $(PROTOC_DIR)
	mkdir -p $(PROTOC_DIR)
	curl -sSfL -o $(PROTOC_DIR)/protoc.zip \
		https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-$(PROTOC_PLATFORM).zip
	unzip -q $(PROTOC_DIR)/protoc.zip -d $(PROTOC_DIR)
	rm $(PROTOC_DIR)/protoc.zip
	touch $@
