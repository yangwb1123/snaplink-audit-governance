GO ?= go
CLI ?= python3 cli.py

.PHONY: help check quality ci test race core-acceptance bench vet fmt build consistency-check predeploy proto migrate-pg check-routes check-openapi check-filesize complexity architecture directory-fanout root-files root-business-code make-help coverage lint security-scan web-install web-dev web-test web-build web-check web-stack-up web-stack-down web-auth-e2e web-evidence-e2e e2e-tenant-scope e2e-projector-permanent-dlq e2e-platform-vault-relay demo-up demo-seed demo-prove demo-down service-timing web-catalog-e2e web-facts-e2e web-scope-e2e

help:
	@echo "make targets: check quality ci test race core-acceptance bench vet fmt build consistency-check predeploy proto migrate-pg check-routes check-openapi check-filesize complexity architecture directory-fanout root-files root-business-code make-help coverage lint security-scan web-install web-dev web-test web-build web-check web-stack-up web-stack-down web-auth-e2e web-evidence-e2e e2e-tenant-scope e2e-projector-permanent-dlq e2e-platform-vault-relay demo-up demo-seed demo-prove demo-down service-timing web-catalog-e2e web-facts-e2e web-scope-e2e"

check:
	$(CLI) check

quality:
	$(CLI) quality

ci:
	$(CLI) ci

test:
	$(CLI) test

race:
	$(CLI) race

# Finite local HTTP evidence set; not full quality, platform or release approval.
core-acceptance:
	$(GO) test -race -count=1 -timeout=10m -v -run '^(TestHTTPCoreAcceptanceAuthorizationAndReceipt|TestHTTPCoreAcceptanceWithdrawalAndSelfAudit|TestHTTPCoreAcceptanceRestoreDecisionOnly|TestHTTPCoreAcceptanceRetentionAndCurrentHold|TestPlatformExplicitSelectionMatrix|TestHTTPGovernanceListsIsolationAndCapabilities|TestHTTPGovernanceStatusPermissionSectionsAndScope|TestHTTPReceiptReadMisboundIdentityFailsClosed|TestHTTPReadEndpointsFailClosedOnAppendFailure|TestHTTPExportHold403BodyLeaksNothingCrossTenant)$$' ./internal/httpapi

bench:
	$(CLI) bench

vet:
	$(CLI) vet

fmt:
	$(CLI) fmt

build:
	$(CLI) build

consistency-check:
	$(CLI) consistency-check

predeploy:
	$(CLI) predeploy

proto:
	python3 scripts/proto-gen.py

migrate-pg:
	go run ./cmd/audit-pg-migrate -confirm MIGRATE

check-routes:
	$(CLI) check-routes

check-openapi:
	$(CLI) check-openapi

check-filesize:
	$(CLI) check-filesize

complexity:
	$(CLI) complexity

architecture:
	$(CLI) architecture

directory-fanout:
	$(CLI) directory-fanout

root-files:
	$(CLI) root-files

root-business-code:
	$(CLI) root-business-code

make-help:
	$(CLI) make-help

coverage:
	$(CLI) coverage

lint:
	$(CLI) lint

security-scan:
	$(CLI) security-scan

web-install:
	corepack pnpm install --dir web

web-dev:
	corepack pnpm --dir web dev

web-test:
	corepack pnpm --dir web test

web-build:
	corepack pnpm --dir web build

web-check:
	corepack pnpm --dir web check

web-stack-up:
	bash test/e2e/web-stack.sh

web-stack-down:
	docker compose -f deploy/docker-compose.verify.yml --profile web down

web-auth-e2e:
	bash test/e2e/web-auth.sh

# Explicit opt-in, current production assets and a newly owned local Native API.
web-evidence-e2e:
	/usr/bin/python3 -B test/e2e/platform_web_evidence.py

# Separate, fixed two-case controlled catalog workflow; the original eleven stay unchanged.
web-catalog-e2e:
	/usr/bin/python3 -B test/e2e/platform_web_evidence.py --profile catalog

# Independent fixed two-case local fact-expectation UI; not a business relay.
web-facts-e2e:
	/usr/bin/python3 -B test/e2e/platform_web_fact_evidence.py

# Independent fixed two-case advanced governance-scope UI; controlled writes only.
web-scope-e2e:
	/usr/bin/python3 -B test/e2e/platform_web_scope_evidence.py

e2e-tenant-scope:
	test/e2e/consumer-tenant-scope.sh

e2e-projector-permanent-dlq:
	test/e2e/projector-permanent-dlq.sh

e2e-platform-vault-relay:
	python3 test/e2e/platform_vault_relay.py

demo-up:
	bash scripts/demo.sh up

demo-seed:
	bash scripts/demo.sh seed

demo-prove:
	bash scripts/demo.sh prove

demo-down:
	bash scripts/demo.sh down

service-timing:
	GO="$(GO)" SERVICE_TIMING_OUT="$(SERVICE_TIMING_OUT)" SERVICE_TIMING_RACE="$(SERVICE_TIMING_RACE)" python3 scripts/service_timing.py
