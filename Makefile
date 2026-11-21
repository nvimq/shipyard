SHELL := /usr/bin/env bash
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
GOLANGCI_LINT ?= golangci-lint
PG_CONTAINER ?= shipyard-test-pg
PG_PORT ?= 55432
export SHIPYARD_TEST_DATABASE_URL ?= postgres://shipyard:shipyard@localhost:$(PG_PORT)/shipyard?sslmode=disable

CHART := deploy/helm/shipyard
KUBE_VERSION ?= 1.33.0
CRD_SCHEMAS := https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json

.PHONY: help build test test-unit pg-up pg-down lint vet image compose-up compose-down helm-lint ansible-check e2e clean

help: ## Show targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

build: ## Build bin/shipyard
	CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o bin/shipyard ./cmd/shipyard

test-unit: ## Unit tests only (PostgreSQL tests skip)
	SHIPYARD_TEST_DATABASE_URL= go test -race ./...

test: pg-up ## All tests incl. PostgreSQL integration (starts a postgres container)
	go test -race -count=1 ./...

pg-up: ## Start the test PostgreSQL container
	@docker inspect -f '{{.State.Running}}' $(PG_CONTAINER) 2>/dev/null | grep -q true || \
	  docker run -d --rm --name $(PG_CONTAINER) -e POSTGRES_USER=shipyard -e POSTGRES_PASSWORD=shipyard \
	    -e POSTGRES_DB=shipyard -p $(PG_PORT):5432 postgres:17-alpine >/dev/null
	@for i in $$(seq 1 30); do docker exec $(PG_CONTAINER) pg_isready -U shipyard -q && exit 0; sleep 1; done; exit 1

pg-down: ## Stop the test PostgreSQL container
	-docker rm -f $(PG_CONTAINER)

vet: ## go vet
	go vet ./...

lint: vet ## golangci-lint
	$(GOLANGCI_LINT) run ./...

image: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t shipyard:$(VERSION) .

compose-up: ## Start the local demo (postgres, prometheus, server, worker)
	docker compose up -d --build

compose-down: ## Stop the local demo and delete its data
	docker compose down -v

helm-lint: ## helm lint + kubeconform for both charts
	helm lint --strict $(CHART) -f $(CHART)/ci/test-values.yaml
	helm lint --strict examples/charts/hello
	helm template shipyard $(CHART) -f $(CHART)/ci/test-values.yaml | \
	  kubeconform -strict -summary -kubernetes-version $(KUBE_VERSION) \
	    -schema-location default -schema-location '$(CRD_SCHEMAS)'
	helm template hello examples/charts/hello | kubeconform -strict -summary -kubernetes-version $(KUBE_VERSION)

ansible-check: ## Syntax-check the example playbooks
	cd examples/ansible && ansible-playbook -i inventory.ini --syntax-check deploy-iis.yml

e2e: ## kind e2e: good version succeeds, faulty version is rolled back
	test/e2e/run.sh

clean: ## Remove build output
	rm -rf bin test/e2e/.work
