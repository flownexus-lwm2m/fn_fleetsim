# Copyright (c) 2026 Jonas Remmert
# SPDX-License-Identifier: Apache-2.0

ZEPHYR_VENV ?= ../venv/bin/activate
ZEPHYR_BASE ?= $(abspath ../zephyr)
ZEPHYR_SDK_INSTALL_DIR ?= $(HOME)/zephyr-sdk-1.0.1
CLIENT_DIR := firmware/zephyr-client
CONFIG ?= examples/demo.yaml
TARGET ?= local

.PHONY: help build test check compliance fmt clippy docs run validate status \
	build-firmware build-firmware-dtls build-firmware-all

help:
	@echo "fn_fleetsim targets:"
	@echo "  make build                Build Rust simulator binary"
	@echo "  make test                 Run Rust unit and integration tests"
	@echo "  make compliance           Run fmt, clippy, and docs checks"
	@echo "  make check                Run compliance and cargo test"
	@echo "  make docs                 Build Sphinx + mgram HTML docs (-E -W)"
	@echo "  make build-firmware       Build plain CoAP native_sim binaries (U + UQ)"
	@echo "  make build-firmware-dtls  Build DTLS 1.2 native_sim binaries (U + UQ)"
	@echo "  make build-firmware-all   Build all 4 native_sim binaries"
	@echo "  make validate             Validate CONFIG (default: $(CONFIG))"
	@echo "  make run                  Run fleet against TARGET (default: $(TARGET))"
	@echo "  make status               Show running fleet status (--endpoints)"

build:
	cargo build

test:
	cargo test

fmt:
	cargo fmt --check

clippy:
	cargo clippy --all-targets -- -D warnings

docs:
	uv run sphinx-build -E -W doc/source doc/build/html

compliance: fmt clippy docs

check: compliance test

build-firmware:
	@bash -euo pipefail -c '\
		source "$(ZEPHYR_VENV)"; \
		export ZEPHYR_BASE="$(ZEPHYR_BASE)"; \
		export ZEPHYR_SDK_INSTALL_DIR="$(ZEPHYR_SDK_INSTALL_DIR)"; \
		cd "$(CLIENT_DIR)"; \
		west build -p auto -b native_sim/native/64 -d build .; \
		west build -p auto -b native_sim/native/64 -d build-queue . -- -DEXTRA_CONF_FILE=overlay-queue.conf \
	'

build-firmware-dtls:
	@bash -euo pipefail -c '\
		source "$(ZEPHYR_VENV)"; \
		export ZEPHYR_BASE="$(ZEPHYR_BASE)"; \
		export ZEPHYR_SDK_INSTALL_DIR="$(ZEPHYR_SDK_INSTALL_DIR)"; \
		cd "$(CLIENT_DIR)"; \
		west build -p auto -b native_sim/native/64 -d build-dtls . -- -DEXTRA_CONF_FILE=overlay-dtls.conf; \
		west build -p auto -b native_sim/native/64 -d build-dtls-queue . -- -DEXTRA_CONF_FILE="overlay-dtls.conf;overlay-queue.conf" \
	'

build-firmware-all: build-firmware build-firmware-dtls

validate:
	cargo run -- validate --config $(CONFIG) --target $(TARGET)

run:
	cargo run -- run --config $(CONFIG) --target $(TARGET)

status:
	cargo run -- status --endpoints
