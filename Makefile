# Development tasks. Run `make` or `make help` to list them.

GO    ?= go
BENCH ?= .
COUNT ?= 6
COVER_MIN ?= 95
# internal/integration is a separate module with the database drivers for
# make integration: its tests need Docker, so it is tidied and vetted but not
# tested by make check.
MODULES := . nats redis
ALL_MODULES := $(MODULES) internal/integration

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test race cover bench check integration clean

help: ## List the available targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-10s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

fmt: ## Format all Go files
	gofmt -w .

fmt-check: ## Fail if a Go file is not formatted
	@files="$$(gofmt -l .)"; if [ -n "$$files" ]; then echo "not formatted (run make fmt):"; echo "$$files"; exit 1; fi

tidy: ## Fail if go.mod or go.sum need tidying, in every module
	@set -e; for module in $(ALL_MODULES); do (cd "$$module" && $(GO) mod tidy -diff); done

vet: ## Run go vet in every module
	@set -e; for module in $(ALL_MODULES); do (cd "$$module" && $(GO) vet ./...); done

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@status=0; for mod in $$(find . -name go.mod -not -path './.git/*' | sort); do \
		dir=$$(dirname "$$mod"); out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
		if [ -n "$$out" ]; then printf '%s\n' "$$out"; status=1; fi; \
	done; exit $$status

test: ## Run the tests in every module
	$(call in_modules,$(GO) test -count=1 ./...)

race: ## Run the tests with the race detector, in random order, in every module
	$(call in_modules,$(GO) test -race -count=1 -shuffle=on ./...)

cover: ## Run shuffled race tests and check each module's library coverage against COVER_MIN percent
	@set -e; for module in $(MODULES); do (cd "$$module" && \
		$(GO) test -race -count=1 -shuffle=on -coverpkg=. -coverprofile=coverage.out ./... && \
		total=$$($(GO) tool cover -func=coverage.out | awk '/^total:/ { sub(/%/, "", $$NF); print $$NF }') && \
		echo "coverage: $$total% of the $$module package (minimum $(COVER_MIN)%)" && \
		{ awk -v total="$$total" -v min="$(COVER_MIN)" 'BEGIN { exit !(total >= min) }' || { echo "coverage is below $(COVER_MIN)%"; exit 1; }; }); done

bench: ## Run benchmarks (BENCH=regexp, COUNT=runs) and save them to bench.txt
	$(GO) test -run='^$$' -bench='$(BENCH)' -benchmem -count=$(COUNT) . | tee bench.txt


check: fmt-check tidy vet fix cover ## Run the same checks as CI

integration: ## Test the NATS and Redis stores and SQLCounterStore against real servers (needs Docker)
	./scripts/integration.sh

clean: ## Remove files created by cover and bench
	rm -f coverage.out nats/coverage.out redis/coverage.out bench.txt
