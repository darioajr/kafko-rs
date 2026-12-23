SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c

BIN := kafko-rs

export KAFKO_VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
export KAFKO_COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)

CONTAINER_ENGINE ?= $(shell command -v docker >/dev/null 2>&1 && echo docker || (command -v podman >/dev/null 2>&1 && echo podman))
KAFKA_IMAGE ?= docker.io/apache/kafka:latest
KAFKA_PORT  ?= 19092

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "}; /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: build
build: ## Release build into ./target/release/kafko-rs
	cargo build --release --locked

.PHONY: install
install: ## Install kafko-rs into ~/.cargo/bin
	cargo install --path . --locked

.PHONY: test
test: ## Unit tests
	cargo test --locked

.PHONY: it
it: ## Integration tests against $(KAFKA_PORT) (see kafka-up)
	KAFKO_TEST_BROKERS=localhost:$(KAFKA_PORT) cargo test --locked --test integration

.PHONY: bench
bench: ## Benchmark against kafko (Go), kcat... on $(KAFKA_PORT) (see bench/README.md)
	BROKERS=localhost:$(KAFKA_PORT) bench/bench.sh

.PHONY: lint
lint: ## rustfmt check + clippy (warnings are errors)
	cargo fmt --check
	cargo clippy --all-targets --locked -- -D warnings

.PHONY: fmt
fmt: ## Format sources
	cargo fmt

.PHONY: musl
musl: ## Static linux binaries via cargo-zigbuild (amd64 + arm64)
	cargo zigbuild --release --locked --target x86_64-unknown-linux-musl
	cargo zigbuild --release --locked --target aarch64-unknown-linux-musl

.PHONY: release-check
release-check: ## Validate .goreleaser.yaml
	goreleaser check

.PHONY: snapshot
snapshot: ## Local goreleaser dry run: all targets, archives, packages, formula (needs zig + cargo-zigbuild)
	goreleaser release --snapshot --clean --skip=publish

.PHONY: docker
docker: ## Build the FROM-scratch image (docker or podman)
	$(CONTAINER_ENGINE) build \
	  --build-arg KAFKO_VERSION=$(KAFKO_VERSION) --build-arg KAFKO_COMMIT=$(KAFKO_COMMIT) \
	  -t $(BIN):$(KAFKO_VERSION) -t $(BIN):latest .

.PHONY: kafka-up
kafka-up: ## Start a single-node KRaft broker on localhost:$(KAFKA_PORT)
	$(CONTAINER_ENGINE) run -d --rm --name kafko-dev-kafka -p $(KAFKA_PORT):$(KAFKA_PORT) \
	  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
	  -e KAFKA_LISTENERS=PLAINTEXT://:$(KAFKA_PORT),CONTROLLER://:9093 \
	  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:$(KAFKA_PORT) \
	  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
	  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
	  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
	  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
	  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
	  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
	  $(KAFKA_IMAGE)
	@for i in $$(seq 1 30); do ./target/debug/$(BIN) -b localhost:$(KAFKA_PORT) metadata >/dev/null 2>&1 && exit 0; sleep 1; done; \
	  echo "broker did not come up (build first: cargo build)"; exit 1

.PHONY: kafka-down
kafka-down: ## Stop the dev broker
	-$(CONTAINER_ENGINE) stop kafko-dev-kafka

.PHONY: clean
clean: ## Remove build artifacts
	cargo clean
	rm -rf dist
