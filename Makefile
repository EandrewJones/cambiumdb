PROTOC_VERSION := 25.1
PROTOC_DIR := .protoc
PROTOC := $(PROTOC_DIR)/bin/protoc
UNAME_S := $(shell uname -s)
UNAME_M := $(shell uname -m)

ifeq ($(UNAME_S),Linux)
	PROTOC_OS := linux
	ifeq ($(UNAME_M),x86_64)
		PROTOC_ARCH := x86_64
	else ifeq ($(UNAME_M),aarch64)
		PROTOC_ARCH := aarch_64
	endif
else ifeq ($(UNAME_S),Darwin)
	PROTOC_OS := osx
	ifeq ($(UNAME_M),arm64)
		PROTOC_ARCH := aarch_64
	else
		PROTOC_ARCH := x86_64
	endif
endif

PROTOC_ZIP := protoc-$(PROTOC_VERSION)-$(PROTOC_OS)-$(PROTOC_ARCH).zip
PROTOC_URL := https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/$(PROTOC_ZIP)

.PHONY: all setup build check test test-unit test-integration clean protoc clippy fmt dev deps deps-down up watch

all: check

protoc: $(PROTOC)

$(PROTOC):
	@mkdir -p $(PROTOC_DIR)
	curl -sSL $(PROTOC_URL) -o /tmp/$(PROTOC_ZIP)
	unzip -o /tmp/$(PROTOC_ZIP) -d $(PROTOC_DIR)
	rm /tmp/$(PROTOC_ZIP)
	chmod +x $(PROTOC)

setup:
	cargo install bacon

build: $(PROTOC)
	cargo build

check: $(PROTOC)
	cargo check

clippy: $(PROTOC)
	cargo clippy --all-targets --all-features -- -D warnings

fmt:
	cargo fmt

test: test-unit test-integration

test-unit: $(PROTOC)
	cargo test --test unit

test-integration: $(PROTOC)
	cargo test --test integration

# Start Redis + SeaweedFS (S3) for local development.
deps:
	docker compose up -d redis s3 s3-init

deps-down:
	docker compose down

# Run cambiumdb locally against `make deps`, loading settings from .env
# (copy .env.example to get started).
dev: $(PROTOC) deps
	set -a && . ./.env && set +a && cargo run

watch: $(PROTOC) deps
	set -a && . ./.env && set +a && bacon run

# Build and run the whole stack in Docker.
up:
	docker compose up --build

clean:
	cargo clean
	rm -rf $(PROTOC_DIR)
