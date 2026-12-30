GO ?= go
export GOWORK := off

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test check vuln integration

help: ## List targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

fmt: ## Format Go files
	gofmt -w .

fmt-check: ## Check formatting
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

tidy: ## Verify module metadata against the published dependencies
	$(GO) mod tidy -diff
	cd integration && $(GO) mod tidy -diff

vet: ## Run static analysis
	$(GO) vet ./...
	cd integration && $(GO) vet -tags=integration ./...

fix: ## Fail if go fix would change a file (the CI gate)
	@out=$$($(GO) fix -diff ./...) || exit 1; if [ -n "$$out" ]; then printf '%s\n' "$$out"; exit 1; fi

test: ## Run randomized race tests
	$(GO) test -race -shuffle=on -count=1 ./...

integration: ## Run the PostgreSQL tests against a disposable server
	./scripts/integration.sh

vuln: ## Scan for reachable vulnerabilities
	govulncheck ./...

check: fmt-check tidy vet fix test ## Run the repository checks
