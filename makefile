# Load .env file if it exists.
ifneq (,$(wildcard ./.env))
    include .env
    export
endif

VERSION ?= 0.0.1
POSTGRES_URL ?= postgres://postgres:postgres@localhost:5432/pensieve?sslmode=disable
COMPOSE_FILE ?= tests/docker-compose.yaml

LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

OS := $(shell uname | tr '[:upper:]' '[:lower:]')

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

.PHONY: build
build: $(LOCALBIN) ## build pensieve binaries for darwin and linux into ./bin
	GOOS=linux GOARCH=amd64 go build -o $(LOCALBIN)/pensieve-linux-amd64 ./cmd/pensieve
	GOOS=darwin GOARCH=arm64 go build -o $(LOCALBIN)/pensieve-darwin-arm64 ./cmd/pensieve

.PHONY: test
test: ## run unit tests (no external dependencies)
	go test ./...

.PHONY: test-integration
test-integration: ## run engine-backed tests (requires Docker for testcontainers)
	go test -tags=integration ./...

.PHONY: vet
vet: ## run go vet
	go vet ./...

.PHONY: proto
proto: ## regenerate Go code from proto/ (needs protoc + protoc-gen-go[-grpc])
	protoc \
		--go_out=. --go_opt=module=github.com/dbblackdiamond/pensieve \
		--go-grpc_out=. --go-grpc_opt=module=github.com/dbblackdiamond/pensieve \
		-I proto proto/pensieve/v1/pensieve.proto

.PHONY: local
local: ## run pensieve with in-memory/local backends (zero external deps)
	go run ./cmd/pensieve local

.PHONY: dev
dev: ## run pensieve against the external dev stack
	go run ./cmd/pensieve dev --config configs/dev.env

.PHONY: docker-compose
docker-compose: ## bring up dev dependencies (TimescaleDB, QuestDB)
	docker compose -f $(COMPOSE_FILE) up -d
	@echo "waiting for services to be healthy..."
	@sleep 5

.PHONY: docker-compose-down
docker-compose-down: ## tear down dev dependencies
	docker compose -f $(COMPOSE_FILE) down

.PHONY: reset
reset: ## reset the dev environment
	make docker-compose-down
	make docker-compose
	make migrate
	make dev

.PHONY: reembed
reembed: ## re-embed records whose vector stage failed (e.g. pre-chunking token-limit failures)
	go run ./cmd/pensieve reembed --config configs/dev.env

.PHONY: migrate
migrate: ## run database migrations up
	PENSIEVE_POSTGRES_CONNSTR="$(POSTGRES_URL)" go run ./cmd/pensieve migrate up

.PHONY: migrate-down
migrate-down: ## run database migrations down
	PENSIEVE_POSTGRES_CONNSTR="$(POSTGRES_URL)" go run ./cmd/pensieve migrate down

.PHONY: dep
dep: ## download and tidy go dependencies
	go mod tidy

.PHONY: dep-upgrade
dep-upgrade: ## upgrade go dependencies
	go get -u ./...
	go mod tidy
