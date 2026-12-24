# pelican-ap-manager build.
#
# Two binaries: pelican-man (the polling/control daemon) and pelican-web (the
# HTTP surface -- sandbox API plus the golang-htcondor REST API). They share the
# module and most of their configuration; pelican-web exists so the serving work
# can be run, restarted and sized independently of the control loop. A third,
# pelican-shadow-hook, is the condor_shadow prepare-job hook.
#
# `go build` is itself incremental (build cache), so the phony targets just
# invoke it.

BIN_DIR ?= bin
PKG     := github.com/bbockelm/pelican-ap-manager

# Version stamped into both binaries' -version flag (main.version); a plain
# `go build` without this leaves it "dev".
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)

# The sibling modules (classad, cedar, golang-htcondor, htcondordb) are private
# and resolved directly from GitHub rather than through the module proxy, so a
# just-pushed dependency tag is usable immediately. GOFLAGS is cleared because
# the ambient environment often carries a -mod=vendor/-mod=readonly that would
# fight `go mod tidy`.
GOENV := GOFLAGS= GOPRIVATE=github.com/bbockelm,github.com/PelicanPlatform
GO    ?= go

.PHONY: all build manager web hook build-condor version test test-integration vet fmt tidy clean \
        check-action-pins fetch-job-epochs

all: build

build: manager web hook ## Build the binaries into $(BIN_DIR)

manager: ## Build the pelican-man polling/control daemon
	$(GOENV) $(GO) build -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/pelican-man ./cmd/pelican-man

web: ## Build the pelican-web HTTP daemon
	$(GOENV) $(GO) build -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/pelican-web ./cmd/pelican-web

hook: ## Build the pelican-shadow-hook prepare-job hook
	$(GOENV) $(GO) build -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/pelican-shadow-hook ./cmd/pelican-shadow-hook

build-condor: ## Build the binaries with the `condor` build tag
	$(GOENV) $(GO) build -tags condor -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/pelican-man ./cmd/pelican-man
	$(GOENV) $(GO) build -tags condor -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/pelican-web ./cmd/pelican-web
	$(GOENV) $(GO) build -tags condor -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/pelican-shadow-hook ./cmd/pelican-shadow-hook

version: ## Print the version that would be stamped
	@echo $(VERSION)

test: ## Run the unit test suite
	$(GOENV) $(GO) test ./...

test-integration: ## Run the tests that need a local HTCondor (condor_master on PATH)
	$(GOENV) $(GO) test -tags integration -timeout 30m ./integration/...

vet: ## Static checks, including the build-tagged sources
	$(GOENV) $(GO) vet ./...
	$(GOENV) $(GO) vet -tags integration,condor ./...

fmt: ## Rewrite sources with gofmt
	$(GOENV) gofmt -w $$($(GO) list -f '{{.Dir}}' ./...)

tidy: ## Reconcile go.mod / go.sum
	$(GOENV) $(GO) mod tidy

check-action-pins: ## Verify every GitHub Actions reference is pinned to a commit SHA
	./scripts/check-action-pins.sh

clean: ## Remove built binaries
	rm -rf $(BIN_DIR) pelican-man pelican-web pelican-shadow-hook

fetch-job-epochs:
	GOFLAGS= go run -tags condor ./tools/collect_job_epochs \
		$(if $(COLLECTOR_HOST),-collector $(COLLECTOR_HOST),) \
		$(if $(SCHEDD_NAME),-schedd $(SCHEDD_NAME),) \
		$(if $(SITE_ATTR),-site_attr $(SITE_ATTR),) \
		$(if $(FILTER),-filter $(FILTER),) \
		-limit $(or $(LIMIT),100) \
		-output internal/condor/testdata/sample_job_epochs_bulk.json

.PHONY: fetch-job-epochs-ap40
fetch-job-epochs-ap40:
	COLLECTOR_HOST=cm-1.ospool.osg-htc.org SCHEDD_NAME=ap40.uw.osg-htc.org $(MAKE) fetch-job-epochs

.PHONY: fetch-job-epochs-ap40-sanitized
fetch-job-epochs-ap40-sanitized:
	GOFLAGS= go run -tags condor ./tools/collect_job_epochs \
		-collector cm-1.ospool.osg-htc.org:9618 \
		-schedd ap40.uw.osg-htc.org \
		-limit 100 \
		-sanitize \
		-redact_dict internal/condor/testdata/redaction_dict.json \
		-raw_output internal/condor/testdata/sample_job_epochs.raw.json \
		-output internal/condor/testdata/sample_job_epochs.sanitized.json

.PHONY: fetch-transfers-ap40-sanitized
fetch-transfers-ap40-sanitized:
	GOFLAGS= go run -tags condor ./tools/collect_transfers \
		-collector cm-1.ospool.osg-htc.org:9618 \
		-schedd ap40.uw.osg-htc.org \
		-limit 100 \
		-job_limit 100 \
		-sanitize \
		-redact_dict internal/condor/testdata/redaction_dict.json \
		-raw_output internal/condor/testdata/transfers.raw.json \
		-output internal/condor/testdata/transfers.sanitized.json \
		-raw_job_output internal/condor/testdata/job_epochs_from_transfers.raw.json \
		-job_output internal/condor/testdata/job_epochs_from_transfers.sanitized.json

.PHONY: fetch-ap40-sanitized
fetch-ap40-sanitized: fetch-job-epochs-ap40-sanitized fetch-transfers-ap40-sanitized

.PHONY: regenerate-golden
regenerate-golden:
	GOFLAGS= go run ./tools/regenerate_golden

.PHONY: update-testdata
update-testdata: fetch-ap40-sanitized regenerate-golden

.PHONY: redact-testdata
redact-testdata:
	GOFLAGS= go run ./tools/internal/redact/cmd/resanitize \
		-input internal/condor/testdata/sample_job_epochs_bulk.raw.json \
		-output internal/condor/testdata/sample_job_epochs_bulk.json \
		-dict internal/condor/testdata/redaction_dict.json

.PHONY: run-ap40
run-ap40:
	@mkdir -p artifacts/ap40_run
	@echo "Running manager for ap40.uw.osg-htc.org..."
	@echo "JSON output will be written to artifacts/ap40_run/"
	@echo "Press Ctrl+C to stop"
	_condor_LOG=artifacts/ap40_run/log \
	_condor_PELICAN_MANAGER_STATE_PATH=artifacts/ap40_run/pelican_state.json \
	_condor_PELICAN_MANAGER_JOB_MIRROR_PATH=artifacts/ap40_run/job_mirror.json \
	_condor_PELICAN_MANAGER_POLL_INTERVAL=30s \
	_condor_PELICAN_MANAGER_ADVERTISE_INTERVAL=1m \
	_condor_PELICAN_MANAGER_STATS_WINDOW=1h \
	_condor_PELICAN_MANAGER_INFO_PATH=artifacts/ap40_run/pelican_summary.json \
	GOFLAGS= go run -tags condor ./cmd/pelican-man \
		-collector cm-1.ospool.osg-htc.org:9618 \
		-schedd ap40.uw.osg-htc.org

# --- RPM packaging -------------------------------------------------------

NFPM     ?= nfpm
PKG_ARCH ?= $(shell go env GOARCH)
PKG_DIR  ?= dist
# Where the payload is assembled for nfpm. Not derived from PKG_DIR and not
# overridable: nfpm globs contents.src literally, so packaging/nfpm.yaml
# spells this path out and the two must agree.
PKG_STAGE := packaging/staging
PKG_MAINTAINER ?= Brian Bockelman <bbockelman@morgridge.org>
PKG_VENDOR     ?= HTCondor / PATh
# Daemons, installed in /usr/sbin. Each also needs an entry in nfpm.yaml.
PKG_SBIN_CMDS := ./cmd/pelican-man ./cmd/pelican-web
# Helpers, installed in /usr/libexec/pelican-ap-manager. nfpm.yaml takes the
# whole directory, so a helper needs only to be listed here. The shadow hook
# is packaged once its source is in the tree.
PKG_LIBEXEC_CMDS := $(patsubst %/,./%,$(wildcard cmd/pelican-shadow-hook/))

.PHONY: rpm-build rpm

rpm-build: ## Cross-build every packaged binary into $(PKG_STAGE) for PKG_ARCH
	@rm -rf $(PKG_STAGE) && mkdir -p $(PKG_STAGE)/sbin $(PKG_STAGE)/libexec
	@echo "Building pelican-ap-manager $(VERSION) for linux/$(PKG_ARCH)..."
	@GOOS=linux GOARCH=$(PKG_ARCH) CGO_ENABLED=0 $(GOENV) $(GO) build -trimpath \
		-ldflags '-s -w $(LDFLAGS)' -o $(PKG_STAGE)/sbin/ $(PKG_SBIN_CMDS)
	$(if $(strip $(PKG_LIBEXEC_CMDS)),@GOOS=linux GOARCH=$(PKG_ARCH) CGO_ENABLED=0 $(GOENV) $(GO) build -trimpath \
		-ldflags '-s -w $(LDFLAGS)' -o $(PKG_STAGE)/libexec/ $(PKG_LIBEXEC_CMDS))
	@ls -1R $(PKG_STAGE)

rpm: rpm-build ## Build an RPM for linux/$(PKG_ARCH) (PKG_ARCH=amd64|arm64)
	@command -v $(NFPM) >/dev/null 2>&1 || { \
		echo "nfpm not found. Build the pinned version:"; \
		echo "  (cd .github/tools && GOWORK=off go build -o \"$$HOME/go/bin/nfpm\" github.com/goreleaser/nfpm/v2/cmd/nfpm)"; \
		echo "or point NFPM at one you already have: make rpm NFPM=/path/to/nfpm"; \
		exit 1; }
	# nfpm writes to --target as a FILE unless the path is an existing
	# directory, so this has to exist before it runs.
	@mkdir -p $(PKG_DIR)
	@set -e; \
	set -- $$(packaging/rpm-version.sh "$(VERSION)"); \
	PKG_VERSION=$$1; PKG_RELEASE=$$2; \
	echo "Packaging pelican-ap-manager $$PKG_VERSION-$$PKG_RELEASE ($(PKG_ARCH))..."; \
	PKG_VERSION=$$PKG_VERSION PKG_RELEASE=$$PKG_RELEASE PKG_ARCH=$(PKG_ARCH) \
	PKG_MAINTAINER="$(PKG_MAINTAINER)" PKG_VENDOR="$(PKG_VENDOR)" \
		$(NFPM) package --config packaging/nfpm.yaml --packager rpm --target $(PKG_DIR)
	@ls -1 $(PKG_DIR)/*.rpm
