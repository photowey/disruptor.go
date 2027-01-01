SHELL := /bin/bash
.SHELLFLAGS := -eo pipefail -c
.DEFAULT_GOAL := help

GO ?= go
UV ?= uv
GOLANGCI_LINT ?= golangci-lint
BENCHSTAT ?= benchstat
COVERPROFILE ?= .tmp/coverage.out
BENCH_OUTPUT ?= bench.txt
BENCH_BASELINE ?=
BENCH ?= .
BENCHTIME ?= 100ms
BENCHCOUNT ?= 10
BENCHCPU ?= 1,2,4,8
LINT_TIMEOUT ?= 10m

# Resolve tooling separately so library consumers keep the root Go version.
export GO
LAYOUT = $(shell GOWORK=off $(GO) -C tools list -m -f '{{.Dir}}' github.com/longxi-go/golayout)
LANGUAGE = go$(shell awk '/^go / {print $$2}' go.mod)

.PHONY: help setup format fmt check-format fmt-check license-headers check-license-headers
.PHONY: verify-mod tidy-check tidy mod-download check ci compatibility test race vet lint
.PHONY: examples bench-smoke docs-setup docs-serve docs-build clean

help:
	@printf '%s\n' 'Usage: make <target>' '' \
	  '  setup                       Resolve the pinned Go formatter' \
	  '  format / check-format       Apply or verify Go layout' \
	  '  license-headers             Refresh notices from codequality/HEADER' \
	  '  verify-mod / tidy           Check or update module files' \
	  '  test / race / vet / lint    Run individual checks' \
	  '  check / ci                  Check code and smoke-test benchmarks' \
	  '  examples                    Run executable examples' \
	  '  bench-smoke / bench         Exercise all groups or measure BENCH' \
	  '  bench-release               Save a CPU matrix and optionally compare BENCH_BASELINE' \
	  '  docs-setup / docs-serve / docs-build  Manage the bilingual manual'

.PHONY: download-tools
download-tools:
	GOWORK=off $(GO) -C tools mod download

setup: download-tools
	GOWORK=off bash "$(LAYOUT)/scripts/format.sh" setup . tools $(LANGUAGE)

format check-format: setup
	GOWORK=off bash "$(LAYOUT)/scripts/format.sh" $(if $(filter check-format,$@),check,write) . tools $(LANGUAGE)

license-headers check-license-headers: setup
	GOWORK=off bash "$(LAYOUT)/scripts/license_headers.sh" $(if $(filter check-license-headers,$@),check,write) . tools

fmt: format
fmt-check: check-format

mod-download:
	GOWORK=off $(GO) mod download

tidy:
	GOWORK=off $(GO) mod tidy
	GOWORK=off $(GO) -C tools mod tidy

verify-mod:
	GOWORK=off $(GO) mod tidy -diff
	GOWORK=off $(GO) -C tools mod tidy -diff

tidy-check: verify-mod

compatibility:
	GOWORK=off $(GO) mod tidy -diff
	GOWORK=off $(GO) vet ./...
	GOWORK=off $(GO) test -shuffle=on ./...

check: verify-mod check-license-headers check-format vet test race lint bench-smoke
ci: check

test:
	mkdir -p $(dir $(COVERPROFILE))
	$(GO) test -shuffle=on -coverprofile=$(COVERPROFILE) ./...

.PHONY: coverage
coverage: test
	$(GO) tool cover -func=$(COVERPROFILE)

race:
	$(GO) test -race -shuffle=on ./...

vet:
	$(GO) vet ./...

lint:
	$(GOLANGCI_LINT) run --timeout=$(LINT_TIMEOUT)

examples:
	$(GO) test ./examples/...

bench-smoke:
	$(GO) test -run '^$$' -bench=. -benchmem -benchtime=100x -count=1 ./...

BENCH_FLAGS = -run '^$$' -bench='$(BENCH)' -benchmem -benchtime=$(BENCHTIME) -count=$(BENCHCOUNT)

.PHONY: bench bench-release
bench:
	$(GO) test $(BENCH_FLAGS) ./...

bench-release:
ifneq ($(strip $(BENCH_BASELINE)),)
	@if [[ ! -f "$(BENCH_BASELINE)" || "$(BENCH_BASELINE)" -ef "$(BENCH_OUTPUT)" ]]; then \
	  echo "BENCH_BASELINE must be an existing file distinct from BENCH_OUTPUT" >&2; exit 1; \
	fi
endif
	$(GO) test $(BENCH_FLAGS) -cpu=$(BENCHCPU) ./... | tee "$(BENCH_OUTPUT)"
ifneq ($(strip $(BENCH_BASELINE)),)
	$(BENCHSTAT) "$(BENCH_BASELINE)" "$(BENCH_OUTPUT)"
endif

docs-setup:
	$(UV) sync --locked --directory docs/design

docs-serve: docs-setup
	$(UV) run --locked --directory docs/design mkdocs serve

docs-build: docs-setup
	$(UV) run --locked --directory docs/design mkdocs build --strict
	$(UV) run --locked --directory docs/design python -m unittest discover -s tests -v

clean:
	rm -f "$(COVERPROFILE)" coverage.out coverage.html *.test bench.txt
	rm -rf docs/design/site
