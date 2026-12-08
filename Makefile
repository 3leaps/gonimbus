.PHONY: all help bootstrap bootstrap-force hooks-ensure tools sync dependencies verify-dependencies version-bump lint test test-nocgo build build-all clean fmt version api-stability check-all precommit prepush verify-app-version run install test-cov
.PHONY: license-inventory license-save license-audit update-licenses
.PHONY: sync-embedded-identity verify-embedded-identity validate-roles contract-fixture-integrity lint-cross-os
.PHONY: test-cloud test-cloud-real test-reflow-throughput test-stalled-evidence moto-start moto-stop moto-status
.PHONY: release-clean release-download release-sign release-export-keys release-verify-keys release-verify-signatures release-checksums release-verify-checksums release-notes release-upload release-upload-provenance release-upload-all release-guard-tag-version release-guard-signing-tag
.PHONY: version-set version-bump-major version-bump-minor version-bump-patch release-check release-prepare release-build
.PHONY: release-provenance-check release-workflow-check release-anchors-check release-tooling-test pr-final
.PHONY: release-create-draft release-export-pin release-github-preflight release-guard-tag-name release-insert-anchors release-post-tag-selector release-preflight release-prepare-tag-message release-publish release-push-tag release-record-anchor release-stage-published release-tag release-tag-tests release-validate-pin release-verify-published-tag release-verify-registries release-verify-remote-tag
.PHONY: doctor content-check host-path-check surface-scan surface-scan-release

# Binary and version information
BINARY_NAME := gonimbus
VERSION := $(shell cat VERSION 2>/dev/null || echo "dev")
COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")
BUILD_DATE := $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
LDFLAGS := -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.buildDate=$(BUILD_DATE)
# Release builds omit the symbol table and DWARF debug data. The function and
# line table stays, so stack traces and profiles keep names and line numbers.
RELEASE_LDFLAGS := -s -w $(LDFLAGS)
# Release builds record module paths instead of build-host file paths.
RELEASE_GOFLAGS := -trimpath

# Go related variables
GOCMD := go
GOTEST := $(GOCMD) test
GOFMT := $(GOCMD) fmt
GOMOD := $(GOCMD) mod

# Tool installation (user-space bin dir; overridable with BINDIR=...)
#
# Defaults:
# - macOS/Linux: $HOME/.local/bin
# - Windows (Git Bash / MSYS / MINGW / Cygwin): %USERPROFILE%\\bin (or $HOME/bin)
BINDIR ?=
BINDIR_RESOLVE = \
	BINDIR="$(BINDIR)"; \
	if [ -z "$$BINDIR" ]; then \
		OS_RAW="$$(uname -s 2>/dev/null || echo unknown)"; \
		case "$$OS_RAW" in \
			MINGW*|MSYS*|CYGWIN*) \
				if [ -n "$$USERPROFILE" ]; then \
					if command -v cygpath >/dev/null 2>&1; then \
						BINDIR="$$(cygpath -u "$$USERPROFILE")/bin"; \
					else \
						BINDIR="$$USERPROFILE/bin"; \
					fi; \
				elif [ -n "$$HOME" ]; then \
					BINDIR="$$HOME/bin"; \
				else \
					BINDIR="./bin"; \
				fi ;; \
			*) \
				if [ -n "$$HOME" ]; then \
					BINDIR="$$HOME/.local/bin"; \
				else \
					BINDIR="./bin"; \
				fi ;; \
		esac; \
	fi

# Tooling - minimum versions (won't downgrade existing installs)
GONEAT_VERSION ?= v0.6.11

SFETCH_RESOLVE = \
	$(BINDIR_RESOLVE); \
	SFETCH=""; \
	if [ -x "$$BINDIR/sfetch" ]; then SFETCH="$$BINDIR/sfetch"; fi; \
	if [ -z "$$SFETCH" ]; then SFETCH="$$(command -v sfetch 2>/dev/null || true)"; fi

GONEAT_RESOLVE = \
	$(BINDIR_RESOLVE); \
	GONEAT=""; \
	if [ -x "$$BINDIR/goneat" ]; then GONEAT="$$BINDIR/goneat"; fi; \
	if [ -z "$$GONEAT" ]; then GONEAT="$$(command -v goneat 2>/dev/null || true)"; fi; \
	if [ -z "$$GONEAT" ]; then echo "❌ goneat not found. Run 'make bootstrap' first."; exit 1; fi

# Default target
all: fmt test

help:  ## Show this help message
	@printf '%s\n' '$(BINARY_NAME) - Available Make Targets' '' 'Required targets (Makefile Standard):' '  help            - Show this help message' '  bootstrap       - Install external tools (sfetch, goneat) and dependencies' '  bootstrap-force - Force reinstall external tools' '  tools           - Verify external tools are available' '  dependencies    - Generate SBOM for supply-chain security' '  lint            - Run lint/format/style checks' '  test            - Run all tests' '  test-nocgo      - Run tests with CGO disabled' '  build           - Build distributable artifacts' '  build-all       - Build multi-platform binaries' '  clean           - Remove build artifacts and caches' '  fmt             - Format code' '  version         - Print current version' '  api-stability   - Verify library API stability manifest and soft diff gate' '  validate-roles  - Meta-validate the role schema, then validate role prompts' '  version-set     - Set version to specific value' '  version-bump-major - Bump major version' '  version-bump-minor - Bump minor version' '  version-bump-patch - Bump patch version' '  release-check   - Run release checklist validation' '  release-prepare - Prepare for release' '  release-build   - Build release artifacts' '  check-all       - Run all quality checks (fmt, lint, api-stability, test)' '  precommit       - Run pre-commit hooks (check-all)' '  prepush         - Run scoped pre-push hooks' '' 'Additional targets:' '  run             - Run server in development mode' '  test-cov        - Run tests with coverage report' ''

bootstrap:  ## Install external tools (sfetch, goneat) and dependencies
	@echo "Installing external tools..."
	@$(SFETCH_RESOLVE); if [ -z "$$SFETCH" ]; then echo "❌ sfetch not found (required trust anchor)."; echo ""; echo "Install sfetch, verify it, then re-run bootstrap:"; echo "  curl -sSfL https://github.com/3leaps/sfetch/releases/latest/download/install-sfetch.sh | bash"; echo "  sfetch --self-verify"; echo ""; exit 1; fi
	@$(BINDIR_RESOLVE); mkdir -p "$$BINDIR"; echo "→ sfetch self-verify (trust anchor):"; $(SFETCH_RESOLVE); $$SFETCH --self-verify
	@$(BINDIR_RESOLVE); if [ "$(FORCE)" = "1" ] || [ "$(FORCE)" = "true" ]; then rm -f "$$BINDIR/goneat" "$$BINDIR/goneat.exe"; fi; if [ "$(FORCE)" = "1" ] || [ "$(FORCE)" = "true" ] || ! command -v goneat >/dev/null 2>&1; then echo "→ Installing goneat $(GONEAT_VERSION) to user bin dir..."; $(SFETCH_RESOLVE); $(BINDIR_RESOLVE); $$SFETCH --repo fulmenhq/goneat --tag $(GONEAT_VERSION) --dest-dir "$$BINDIR"; OS_RAW="$$(uname -s 2>/dev/null || echo unknown)"; case "$$OS_RAW" in MINGW*|MSYS*|CYGWIN*) if [ -f "$$BINDIR/goneat.exe" ] && [ ! -f "$$BINDIR/goneat" ]; then mv "$$BINDIR/goneat.exe" "$$BINDIR/goneat"; fi ;; esac; else echo "→ goneat already installed, skipping (use FORCE=1 to reinstall)"; fi; $(GONEAT_RESOLVE); echo "→ goneat: $$($$GONEAT --version 2>&1 | head -n1 || true)"; echo "→ Installing foundation tools via goneat doctor..."; $$GONEAT doctor tools --scope foundation --install --install-package-managers --yes --no-cooling
	@echo "→ Downloading Go module dependencies..."; go mod download; go mod tidy; $(MAKE) hooks-ensure; $(BINDIR_RESOLVE); echo "✅ Bootstrap completed. Ensure $$BINDIR is on PATH"

bootstrap-force:  ## Force reinstall external tools
	@$(MAKE) bootstrap FORCE=1

hooks-ensure:  ## Ensure git hooks are installed (idempotent)
	@$(BINDIR_RESOLVE); \
	GONEAT=""; \
	if [ -x "$$BINDIR/goneat" ]; then GONEAT="$$BINDIR/goneat"; fi; \
	if [ -z "$$GONEAT" ]; then GONEAT="$$(command -v goneat 2>/dev/null || true)"; fi; \
	if [ -d ".git" ] && [ -n "$$GONEAT" ] && [ ! -x ".git/hooks/pre-commit" ]; then \
		echo "🔗 Installing git hooks with goneat..."; \
		$$GONEAT hooks install 2>/dev/null || true; \
	fi

tools:  ## Verify external tools are available
	@echo "Verifying external tools..."
	@$(GONEAT_RESOLVE); echo "✅ goneat: $$($$GONEAT --version 2>&1 | head -n1)"
	@echo "✅ All tools verified"

DOCTOR_SCOPE ?= dev
doctor:  ## Verify required host tools and minimum versions (DOCTOR_SCOPE=dev|release)
	@./scripts/doctor.sh "$(DOCTOR_SCOPE)"

content-check:  ## Check committed files for local paths, keys, tokens, or commit markers
	@python3 -I -B ./scripts/content-check.py

host-path-check:  ## Run build-host path embedding checks
	@./scripts/host-path-check.test.sh

surface-scan: content-check  ## Run two-tier public-surface hygiene checks
	@./scripts/surface-scan.sh

surface-scan-release: content-check  ## Run release-mode public-surface hygiene checks (requires external limensafe catalog)
	@GONIMBUS_SURFACE_SCAN_REQUIRED=1 GONIMBUS_SURFACE_SCOPE=release ./scripts/surface-scan.sh

sync:  ## Sync assets from Crucible SSOT (placeholder)
	@echo "⚠️  Gonimbus does not consume SSOT assets directly"
	@echo "✅ Sync target satisfied (no-op)"

dependencies:  ## Generate SBOM and vulnerability report for supply-chain security
	@set -e; echo "Generating Software Bill of Materials (SBOM) and vulnerability report..."; mkdir -p sbom; rm -f sbom/$(BINARY_NAME)-dependencies.json sbom/$(BINARY_NAME)-vuln.json sbom/vuln-*.json sbom/vuln-*.grype.json; go version > sbom/go-version.txt; $(GONEAT_RESOLVE); $$GONEAT dependencies --sbom --vuln --format json --output sbom/$(BINARY_NAME)-dependencies.json --sbom-output sbom/$(BINARY_NAME).cdx.json; vuln_report=$$(ls -t sbom/vuln-*.json 2>/dev/null | grep -v '\.grype\.json$$' | head -n 1 || true); if [ -z "$$vuln_report" ]; then echo "❌ No goneat vulnerability report found" >&2; exit 1; fi; cp "$$vuln_report" sbom/$(BINARY_NAME)-vuln.json
	@echo "✅ SBOM generated at sbom/$(BINARY_NAME).cdx.json"
	@echo "✅ Vulnerability report generated at sbom/$(BINARY_NAME)-vuln.json"
	@echo "✅ Dependency wrapper report generated at sbom/$(BINARY_NAME)-dependencies.json"
	@echo "✅ Go toolchain recorded at sbom/go-version.txt"

verify-dependencies:  ## Alias for dependencies (compatibility)
	@$(MAKE) dependencies

install: build ## Install binary to user bin directory
	@$(BINDIR_RESOLVE); mkdir -p "$$BINDIR"; tmp="$$BINDIR/.${BINARY_NAME}.tmp.$$"; cp bin/$(BINARY_NAME) "$$tmp"; chmod 755 "$$tmp"; mv -f "$$tmp" "$$BINDIR/$(BINARY_NAME)"; echo "✅ Installed $(BINARY_NAME) to $$BINDIR/$(BINARY_NAME)"

run:  ## Run server in development mode
	@go run ./cmd/$(BINARY_NAME) serve --verbose

version-bump:  ## Bump version (usage: make version-bump TYPE=patch|minor|major|calver)
	@if [ -z "$(TYPE)" ]; then \
		echo "❌ TYPE not specified. Usage: make version-bump TYPE=patch|minor|major|calver"; \
		exit 1; \
	fi
	@echo "Bumping version ($(TYPE))..."; $(GONEAT_RESOLVE); $$GONEAT version bump $(TYPE)
	@$(MAKE) sync-app-version
	@$(MAKE) sync-embedded-identity
	@echo "✅ Version bumped to $$(cat VERSION)"

version-set:  ## Set version to specific value (usage: make version-set VERSION=x.y.z)
	@if [ -z "$(VERSION)" ]; then \
		echo "❌ VERSION not specified. Usage: make version-set VERSION=x.y.z"; \
		exit 1; \
	fi
	@echo "$(VERSION)" > VERSION
	@$(MAKE) sync-app-version
	@$(MAKE) sync-embedded-identity
	@echo "✅ Version set to $(VERSION)"

version-bump-major:  ## Bump major version
	@$(MAKE) version-bump TYPE=major

version-bump-minor:  ## Bump minor version
	@$(MAKE) version-bump TYPE=minor

version-bump-patch:  ## Bump patch version
	@$(MAKE) version-bump TYPE=patch

release-check:  ## Run release checklist validation
	@echo "Running release checklist..."
	@$(MAKE) check-all
	@echo "✅ Release check passed"

release-prepare:  ## Prepare for release (tests, version bump)
	@echo "Preparing release..."
	@$(MAKE) check-all
	@echo "✅ Release preparation complete"

# ─────────────────────────────────────────────────────────────────────────────
# Manual signing workflow helpers (minisign primary + optional PGP)
# - Stages artifacts in dist/release to avoid bin/ footguns
# - Generates SHA256SUMS and SHA512SUMS manifests
# - Signs manifests only (do not sign each artifact)
# - Env vars (all GONIMBUS_ prefixed):
#     GONIMBUS_RELEASE_TAG  - release tag being signed/uploaded, e.g. v0.2.2
#     GONIMBUS_DECERNOR_BIN - absolute path to decernor >= 0.1.9 (ceremony)
#     GONIMBUS_MINISIGN_KEY - path to minisign secret key
#     GONIMBUS_MINISIGN_PUB - path to minisign public key (one-time pin bootstrap only)
#     GONIMBUS_PGP_KEY_ID   - gpg subkey selector (<subkey>!) for PGP signing
#     GONIMBUS_GPG_HOMEDIR  - isolated gpg homedir (0700, outside repo, never ~/.gnupg)
# ─────────────────────────────────────────────────────────────────────────────

# The release tag comes only from GONIMBUS_RELEASE_TAG. It never defaults to
# v$(VERSION), and the generic RELEASE_TAG name is refused from any source
# (environment, command line or file) before any release recipe or
# prerequisite runs, including under make -n.
ifneq ($(origin RELEASE_TAG),undefined)
ifneq ($(filter release-%,$(MAKECMDGOALS)),)
$(error RELEASE_TAG is forbidden (origin: $(origin RELEASE_TAG)); unset it and set GONIMBUS_RELEASE_TAG=vX.Y.Z)
endif
endif
DIST_RELEASE ?= dist/release
DIST_PUBLISHED ?= dist/published

sync-app-version: ## Sync .fulmen/app.yaml + internal/buildinfo/VERSION from VERSION
	@VERSION_VALUE="$$(cat VERSION)"; \
	if [ -z "$$VERSION_VALUE" ]; then \
		echo "❌ VERSION file is empty" >&2; \
		exit 1; \
	fi; \
	if [ ! -f .fulmen/app.yaml ]; then \
		echo "❌ Missing .fulmen/app.yaml" >&2; \
		exit 1; \
	fi; \
	awk -v version="$$VERSION_VALUE" 'BEGIN{updated=0} /^[[:space:]]*version:/ {print "  version: " version; updated=1; next} {print} END{if(updated==0) exit 1}' .fulmen/app.yaml > .fulmen/app.yaml.tmp && mv .fulmen/app.yaml.tmp .fulmen/app.yaml; \
	echo "✅ App identity version set to $$VERSION_VALUE"
	@cp VERSION internal/buildinfo/VERSION
	@echo "✅ Embedded buildinfo VERSION synced to $$(cat internal/buildinfo/VERSION)"

sync-embedded-identity: ## Sync embedded identity mirror from .fulmen/app.yaml
	@./scripts/sync-embedded-identity.sh

verify-embedded-identity: ## Verify embedded identity mirror is in sync
	@./scripts/verify-embedded-identity.sh

release-clean: ## Reset dist/release and dist/published staging to avoid stale artifacts
	@rm -rf "$(DIST_RELEASE)" "$(DIST_RELEASE).anchor" "$(DIST_RELEASE).prepublish.json" "$(DIST_PUBLISHED)" "$(DIST_PUBLISHED).anchor"
	@mkdir -p "$(DIST_RELEASE)"
	@echo "✅ Cleaned $(DIST_RELEASE) and $(DIST_PUBLISHED)"

release-build: sync-embedded-identity release-clean ## Build release artifacts into dist/release
	@echo "→ Building release artifacts for $(BINARY_NAME) v$(VERSION)..."
	@mkdir -p "$(DIST_RELEASE)"
	@CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build $(RELEASE_GOFLAGS) -ldflags="$(RELEASE_LDFLAGS)" -o "$(DIST_RELEASE)/$(BINARY_NAME)-linux-amd64" ./cmd/$(BINARY_NAME)
	@CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build $(RELEASE_GOFLAGS) -ldflags="$(RELEASE_LDFLAGS)" -o "$(DIST_RELEASE)/$(BINARY_NAME)-linux-arm64" ./cmd/$(BINARY_NAME)
	@CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build $(RELEASE_GOFLAGS) -ldflags="$(RELEASE_LDFLAGS)" -o "$(DIST_RELEASE)/$(BINARY_NAME)-darwin-arm64" ./cmd/$(BINARY_NAME)
	@CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build $(RELEASE_GOFLAGS) -ldflags="$(RELEASE_LDFLAGS)" -o "$(DIST_RELEASE)/$(BINARY_NAME)-windows-amd64.exe" ./cmd/$(BINARY_NAME)
	@CGO_ENABLED=0 GOOS=windows GOARCH=arm64 go build $(RELEASE_GOFLAGS) -ldflags="$(RELEASE_LDFLAGS)" -o "$(DIST_RELEASE)/$(BINARY_NAME)-windows-arm64.exe" ./cmd/$(BINARY_NAME)
	@$(MAKE) release-checksums
	@echo "✅ Release build complete"

# Flow: signed tag -> read-only CI builds artifacts as a workflow artifact ->
# operator re-verifies the tag, downloads the artifacts, checksums, creates the
# DRAFT (release-create-draft), signs, verifies, uploads provenance ->
# release-publish promotes draft -> public.

release-github-preflight: ## Verify remote GitHub Tag Publish Protection ruleset and immutable releases
	@./scripts/release-github-preflight.sh

release-preflight: release-guard-tag-name ## Pre-tag gate: clean synced main, notes, pins, dates, and release surface scan
	@./scripts/release-verify-committed-anchors.sh
	@$(MAKE) surface-scan-release
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-preflight.sh

# Post-tag operations also bind to the checked-out VERSION: a stale
# GONIMBUS_RELEASE_TAG naming another real, signed tag must not drive signing or
# upload. After a version bump on main, run the ceremony from a checkout of the
# tagged commit.
release-guard-tag-name: ## Guard: GONIMBUS_RELEASE_TAG set and canonical vX.Y.Z (no VERSION check)
	@if [ -z "$(GONIMBUS_RELEASE_TAG)" ]; then \
		echo "❌ GONIMBUS_RELEASE_TAG not set (example: GONIMBUS_RELEASE_TAG=v$(VERSION))." >&2; \
		exit 1; \
	fi
	@printf '%s\n' "$(GONIMBUS_RELEASE_TAG)" | grep -Eq '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$$' || { \
		echo "❌ GONIMBUS_RELEASE_TAG must be canonical vX.Y.Z" >&2; exit 1; }
	@echo "[ok] release tag name $(GONIMBUS_RELEASE_TAG) is canonical"

release-guard-tag-version: ## Guard: GONIMBUS_RELEASE_TAG canonical, matches VERSION and app identity
	@if [ -z "$(GONIMBUS_RELEASE_TAG)" ]; then \
		echo "❌ GONIMBUS_RELEASE_TAG not set (example: GONIMBUS_RELEASE_TAG=v$(VERSION))." >&2; \
		exit 1; \
	fi
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-guard-tag-version.sh
	@APP_VERSION="$$(awk -F': ' '/^[[:space:]]*version:/ {print $$2; exit}' .fulmen/app.yaml)"; \
	if [ "$$APP_VERSION" != "$(VERSION)" ]; then \
		echo "❌ App version mismatch: $$APP_VERSION != $(VERSION) (VERSION file)" >&2; \
		exit 1; \
	fi

release-guard-signing-tag: release-guard-tag-version ## Guard: GONIMBUS_RELEASE_TAG matches VERSION and app identity
	@:

# Signed version tag (maintainer machine only; see RELEASE_CHECKLIST.md). Uses
# GONIMBUS_RELEASE_TAG, GONIMBUS_TAG_MESSAGE_DIR, GONIMBUS_TAGGER_NAME,
# GONIMBUS_TAGGER_EMAIL, GONIMBUS_GPG_SIGNING_FINGERPRINT,
# GONIMBUS_PGP_KEY_ID (<subkey>!), GONIMBUS_GPG_HOMEDIR.

release-prepare-tag-message: ## Maintainer-only: prepare and review the external per-cut tag message
	@./scripts/release-tag-operator.sh prepare-message

release-tag: ## Maintainer-only: create and verify a local signed version tag (no push)
	@./scripts/release-tag-operator.sh local-tag

release-push-tag: ## Maintainer-only: publish and verify the signed version tag
	@./scripts/release-tag-operator.sh remote-push

release-verify-tag: ## Verify the local tag using only the committed public pin
	@./scripts/release-verify-tag.sh

# Ceremony targets run the published-tag check as their first recipe line, not
# as a prerequisite, so it starts only after the VERSION guard passes, even
# under make -j. The check fetches the remote tag into the local ref. The command
# is written out in each recipe, not held in a variable, so the environment or
# make -e cannot replace it.
release-verify-published-tag: release-guard-tag-name ## Verify the published tag object and signature against its committed pin
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-verify-published-tag.sh

release-verify-remote-tag: ## Compare local and remote tag objects and GitHub verification
	@./scripts/release-verify-remote-tag.sh

release-export-pin: ## Maintainer-only: export the approved public key when no pin exists
	@./scripts/release-export-pin.sh

release-validate-pin: ## Maintainer-only: read-only validation of the existing public pin
	@./scripts/release-validate-pin.sh

release-insert-anchors: release-validate-pin ## Maintainer-only: validate pin, then generate absent public anchors
	@./scripts/release-insert-anchors.sh

release-tooling-test: ## Run all release and surface-hygiene tooling test suites
	@./scripts/release-tooling-test.sh

release-tag-tests: release-tooling-test ## Signed-tag tooling tests (throwaway keys only; needs gpg, git, python3, jq, minisign, make, decernor)
	@echo "✅ Signed-tag tooling tests passed"

release-checksums: ## Generate SHA256SUMS and SHA512SUMS in dist/release
	@./scripts/generate-checksums.sh "$(DIST_RELEASE)" "$(BINARY_NAME)"

# Deprecated alias (kept for one cycle).
checksums: release-checksums ## Deprecated: use release-checksums
	@:

release-verify-checksums: ## Verify SHA256SUMS / SHA512SUMS match actual artifacts
	@./scripts/verify-checksums.sh "$(DIST_RELEASE)"

release-find-run: release-guard-tag-name ## Print GONIMBUS_RELEASE_RUN_ID and GONIMBUS_RELEASE_RUN_ATTEMPT for GONIMBUS_RELEASE_TAG
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-find-run.sh

release-download: release-guard-tag-version ## Download CI-built artifacts for the verified tag (workflow artifact)
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-verify-published-tag.sh
	@./scripts/release-fetch-ci-artifacts.sh "$(GONIMBUS_RELEASE_TAG)" "$(DIST_RELEASE)"

release-create-draft: release-guard-tag-version release-verify-checksums ## Create the draft GitHub release from verified local artifacts (maintainer only)
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-verify-published-tag.sh
	@./scripts/release-create-draft.sh "$(GONIMBUS_RELEASE_TAG)" "$(DIST_RELEASE)"

release-sign: release-guard-tag-version ## Sign checksum manifests with minisign and PGP (both required by publish)
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-verify-published-tag.sh
	@./scripts/sign-release-manifests.sh "$(GONIMBUS_RELEASE_TAG)" "$(DIST_RELEASE)"

release-export-keys: release-guard-tag-version ## Stage public signing keys from the verified tagged commit into dist/release
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-verify-published-tag.sh
	@./scripts/release-stage-tagged-pubkeys.sh "$(GONIMBUS_RELEASE_TAG)" "$(DIST_RELEASE)"

release-verify-keys: ## Verify both exported public keys and fingerprint anchors are present and public-only
	@[ -f "$(DIST_RELEASE)/$(BINARY_NAME)-minisign.pub" ] || { echo "❌ missing $(DIST_RELEASE)/$(BINARY_NAME)-minisign.pub; run make release-export-keys" >&2; exit 1; }
	@[ -f "$(DIST_RELEASE)/$(BINARY_NAME)-release-signing-key.asc" ] || { echo "❌ missing $(DIST_RELEASE)/$(BINARY_NAME)-release-signing-key.asc; run make release-export-keys" >&2; exit 1; }
	@[ -f "$(DIST_RELEASE)/expected-fingerprints.txt" ] || { echo "❌ missing $(DIST_RELEASE)/expected-fingerprints.txt; run make release-export-keys" >&2; exit 1; }
	@[ -f "$(DIST_RELEASE)/expected-fingerprints.ndjson" ] || { echo "❌ missing $(DIST_RELEASE)/expected-fingerprints.ndjson; run make release-export-keys" >&2; exit 1; }
	@./scripts/verify-minisign-public-key.sh "$(DIST_RELEASE)/$(BINARY_NAME)-minisign.pub"
	@./scripts/verify-public-key.sh "$(DIST_RELEASE)/$(BINARY_NAME)-release-signing-key.asc"

release-verify-signatures: release-guard-tag-name ## Verify all four manifest signatures and both public keys (fail closed)
	@./scripts/release-verify-signatures.sh --tag "$(GONIMBUS_RELEASE_TAG)" "$(DIST_RELEASE)"

# Deprecated alias (kept for one cycle).
verify-release-keys: release-verify-keys ## Deprecated: use release-verify-keys
	@:

release-notes: release-guard-tag-version ## Stage docs/releases/<tag>.md into dist/release
	@notes_src="docs/releases/$(GONIMBUS_RELEASE_TAG).md"; notes_dst="$(DIST_RELEASE)/release-notes-$(GONIMBUS_RELEASE_TAG).md"; \
	if [ ! -f "$$notes_src" ]; then echo "❌ Missing $$notes_src"; exit 1; fi; \
	cp "$$notes_src" "$$notes_dst"; echo "✅ Copied $$notes_src → $$notes_dst"

# Deprecated alias (kept for one cycle).
verify-checksums: release-verify-checksums ## Deprecated: use release-verify-checksums
	@:

release-upload: release-upload-provenance ## Upload provenance assets to GitHub (GONIMBUS_RELEASE_TAG=vX.Y.Z)
	@:

release-upload-provenance: release-guard-tag-version release-verify-checksums release-verify-keys release-verify-signatures ## Upload manifests + sigs + keys + notes (no binaries)
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-verify-published-tag.sh
	@./scripts/release-upload-provenance.sh "$(GONIMBUS_RELEASE_TAG)" "$(DIST_RELEASE)"

release-upload-all: release-guard-tag-version release-verify-checksums release-verify-keys release-verify-signatures ## Upload binaries + provenance (manual override; release-create-draft already attaches binaries)
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-verify-published-tag.sh
	@./scripts/release-upload.sh "$(GONIMBUS_RELEASE_TAG)" "$(DIST_RELEASE)"

release-publish: release-guard-tag-version ## Promote the draft to published after byte-verifying it against the local signed set
	@./scripts/release-publish.sh "$(GONIMBUS_RELEASE_TAG)" "$(DIST_RELEASE)"
	@echo "   View: https://github.com/3leaps/$(BINARY_NAME)/releases/tag/$(GONIMBUS_RELEASE_TAG)"

DIST_PUBLISHED ?= dist/published
REGISTRY ?= all

release-post-tag-selector: ## Verify post-tag ceremony env vars (tag, primary, signing subkey!)
	@./scripts/release-post-tag-selector.sh

release-record-anchor: release-guard-tag-version ## Verify published tag and record external ceremony anchor
	@if [ -z "$(GONIMBUS_EXPECTED_TAG_OBJECT)" ] || [ -z "$(GONIMBUS_EXPECTED_COMMIT)" ]; then \
		echo "❌ GONIMBUS_EXPECTED_TAG_OBJECT and GONIMBUS_EXPECTED_COMMIT are required (no local git rev-parse default)" >&2; \
		exit 1; \
	fi
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" \
		GONIMBUS_EXPECTED_TAG_OBJECT="$(GONIMBUS_EXPECTED_TAG_OBJECT)" \
		GONIMBUS_EXPECTED_COMMIT="$(GONIMBUS_EXPECTED_COMMIT)" \
		./scripts/release-record-anchor.sh

release-stage-published: release-guard-tag-name ## Clean-room download and verify the published immutable GitHub release
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" \
		GONIMBUS_PREPUBLISH_RECORD="$${GONIMBUS_PREPUBLISH_RECORD:-$(DIST_RELEASE).prepublish.json}" \
		./scripts/release-stage-published.sh "$(DIST_PUBLISHED)"

release-verify-registries: release-guard-tag-name ## Verify Go proxy, Homebrew tap, and Scoop bucket against staged published release
	@GONIMBUS_RELEASE_TAG="$(GONIMBUS_RELEASE_TAG)" ./scripts/release-verify-registries.sh --directory "$(DIST_PUBLISHED)" --registry "$(REGISTRY)"

build: sync-embedded-identity ## Build binary for current platform
	@echo "→ Building $(BINARY_NAME) v$(VERSION)..."
	@go build -ldflags="$(LDFLAGS)" -o bin/$(BINARY_NAME) ./cmd/$(BINARY_NAME)
	@echo "✓ Binary built: bin/$(BINARY_NAME)"

build-all:  ## Build multi-platform binaries and generate checksums (dev convenience; prefer release-build for releases)
	@echo "→ Building for multiple platforms..."
	@mkdir -p bin
	@CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="$(LDFLAGS)" -o bin/$(BINARY_NAME)-linux-amd64 ./cmd/$(BINARY_NAME)
	@CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -ldflags="$(LDFLAGS)" -o bin/$(BINARY_NAME)-linux-arm64 ./cmd/$(BINARY_NAME)
	@CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -ldflags="$(LDFLAGS)" -o bin/$(BINARY_NAME)-darwin-arm64 ./cmd/$(BINARY_NAME)
	@CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -ldflags="$(LDFLAGS)" -o bin/$(BINARY_NAME)-windows-amd64.exe ./cmd/$(BINARY_NAME)
	@CGO_ENABLED=0 GOOS=windows GOARCH=arm64 go build -ldflags="$(LDFLAGS)" -o bin/$(BINARY_NAME)-windows-arm64.exe ./cmd/$(BINARY_NAME)
	@cd bin && (sha256sum * > SHA256SUMS.txt 2>/dev/null || shasum -a 256 * > SHA256SUMS.txt)
	@echo "✓ Multi-platform binaries built in bin/"

version:  ## Print current version
	@echo "$(VERSION)"

test: sync-embedded-identity ## Run all tests
	@echo "Running test suite..."
	$(GOTEST) ./... -v

test-nocgo: sync-embedded-identity ## Run tests with CGO disabled
	@echo "Running test suite with CGO disabled..."
	CGO_ENABLED=0 $(GOTEST) ./... -v

test-cov:  ## Run tests with coverage
	@echo "Running tests with coverage..."
	$(GOTEST) ./... -coverprofile=coverage.out
	go tool cover -html=coverage.out -o coverage.html
	@echo "✓ Coverage report: coverage.html"

# ─────────────────────────────────────────────────────────────────────────────
# Cloud Integration Tests (requires moto server)
# ─────────────────────────────────────────────────────────────────────────────

# Moto port 5555 avoids conflict with macOS AirTunes on 5000
MOTO_PORT ?= 5555
MOTO_ENDPOINT ?= http://localhost:$(MOTO_PORT)

# On-demand reflow throughput harness (non-CI). PROFILE defaults to smoke.
# Known: smoke, reflow-saturation, ceiling-lift, checkpoint, checkpoint-scale,
#   fullpipe-ab, probe-saturation.
# Optional: GOMEMLIMIT / CONSTRAINED_GOMEMLIMIT (operator-supplied constraining
#   envelope — a GOMEMLIMIT binds only when it is the lowest detected candidate),
#   MEMORY_BUDGET (the --memory-budget arm), KEEP=1, RUN_ROOT=<dir>.
#   ceiling-lift needs CONSTRAINED_GOMEMLIMIT and MEMORY_BUDGET; checkpoint and
#   checkpoint-scale need TMPFS_CHECKPOINT_ROOT. The harness never sets a memory
#   value itself.
# Corpus scale overrides (0/unset = profile default; fail closed on absurd values):
#   OBJECT_COUNT, SIZE_BYTES, PARTITIONS. checkpoint-scale is the intended target
#   for driving the single-writer wall — raise OBJECT_COUNT for a full measurement.
PROFILE ?= smoke
PROVIDER ?= file
# Go's test timeout must outlast RUN_BUDGET plus the harness's verified-cleanup
# allowance; it aborts the process and would otherwise strand minted prefixes.
TEST_TIMEOUT ?= 45m
# CHILD_BINARY pins the measured artifact to a prebuilt binary instead of
# rebuilding from this worktree. Required when the instrument and the measured
# product are deliberately at different commits: the harness provenance and the
# product provenance are separate fields and must not be conflated.
CHILD_BINARY ?=
test-reflow-throughput: sync-embedded-identity ## On-demand reflow throughput harness (PROFILE=smoke by default)
	@set -e; \
	echo "→ Reflow throughput harness profile=$(PROFILE) provider=$(PROVIDER)"; \
	mkdir -p bin; \
	if [ -n "$(CHILD_BINARY)" ]; then \
		BIN="$(CHILD_BINARY)"; \
		echo "→ using prebuilt child binary (measured artifact is NOT this worktree)"; \
	else \
		go build -ldflags "$(LDFLAGS)" -o bin/gonimbus-throughput ./cmd/gonimbus; \
		BIN="$$(cd bin && pwd)/gonimbus-throughput"; \
	fi; \
	SHA="$$(shasum -a 256 "$$BIN" | awk '{print $$1}')"; \
	echo "→ binary $$BIN sha256=$$SHA"; \
	RUN_ROOT="$(RUN_ROOT)"; \
	if [ -z "$$RUN_ROOT" ]; then RUN_ROOT="$$(mktemp -d "$${TMPDIR:-/tmp}/gonimbus-reflow-throughput.XXXXXX")"; fi; \
	echo "→ run root $$RUN_ROOT"; \
	export GONIMBUS_THROUGHPUT_BINARY="$$BIN"; \
	export GONIMBUS_THROUGHPUT_RUN_ROOT="$$RUN_ROOT"; \
	export GONIMBUS_THROUGHPUT_PROFILE="$(PROFILE)"; \
	export GONIMBUS_THROUGHPUT_GOMEMLIMIT="$(GOMEMLIMIT)"; \
	export GONIMBUS_THROUGHPUT_KEEP="$(KEEP)"; \
	export GONIMBUS_THROUGHPUT_PROVIDER="$(PROVIDER)"; \
	export GONIMBUS_THROUGHPUT_TMPFS_CHECKPOINT_ROOT="$(TMPFS_CHECKPOINT_ROOT)"; \
	export GONIMBUS_THROUGHPUT_CEILING_LIFT_GOMEMLIMIT="$(CEILING_LIFT_GOMEMLIMIT)"; \
	export GONIMBUS_THROUGHPUT_CONSTRAINED_GOMEMLIMIT="$(CONSTRAINED_GOMEMLIMIT)"; \
	export GONIMBUS_THROUGHPUT_MEMORY_BUDGET="$(MEMORY_BUDGET)"; \
	export GONIMBUS_THROUGHPUT_OBJECT_COUNT="$(OBJECT_COUNT)"; \
	export GONIMBUS_THROUGHPUT_SIZE_BYTES="$(SIZE_BYTES)"; \
	export GONIMBUS_THROUGHPUT_PARTITIONS="$(PARTITIONS)"; \
	export GONIMBUS_THROUGHPUT_RUN_BUDGET="$(RUN_BUDGET)"; \
	export GONIMBUS_THROUGHPUT_POINT_TIMEOUT="$(POINT_TIMEOUT)"; \
	export GONIMBUS_THROUGHPUT_UPLOAD_CONCURRENCY="$(UPLOAD_CONCURRENCY)"; \
	$(GOTEST) ./test/reflowthroughput -count=1 -timeout $(TEST_TIMEOUT) -run 'TestGenerate|TestTap|TestCheck|TestResolve|TestChild|TestReport|TestParse|TestEnsure|TestLoadBYO|TestCLIProvider' && \
	$(GOTEST) ./test/reflowthroughput -count=1 -timeout $(TEST_TIMEOUT) -run 'TestSmokeProfileEndToEnd|TestHarnessMakeEntry|TestProfile' -v

test-cloud: sync-embedded-identity ## Run tests including cloud integration (requires moto)
	@if ! curl -sf $(MOTO_ENDPOINT)/moto-api/ > /dev/null 2>&1; then \
		echo "❌ Moto server not available at $(MOTO_ENDPOINT)"; \
		echo "   Start with: make moto-start"; \
		echo "   Or run: docker-compose -f docker-compose.test.yml up -d"; \
		exit 1; \
	fi
	@echo "Running tests with cloud integration..."
	MOTO_ENDPOINT=$(MOTO_ENDPOINT) $(GOTEST) ./... -v -tags=cloudintegration

test-cloud-real: sync-embedded-identity ## Run opt-in real-cloud tests; skips when BYO env is unset
	@echo "Running opt-in real-cloud integration tests..."
	$(GOTEST) ./... -v -tags=cloudintegration -run 'RealCloud|RealGCS|RealS3'

test-stalled-evidence: sync-embedded-identity ## Opt-in stalled-recovery evidence (needs GONIMBUS_STALLED_EVIDENCE=1)
	@echo "Running opt-in stalled-recovery evidence harness..."
	@echo "  Opt-in: GONIMBUS_STALLED_EVIDENCE=1 (skips when unset, same contract as cloud BYO)"
	@echo "  Strict: GONIMBUS_STALLED_EVIDENCE_STRICT=1 fails if Bind unsupported"
	@echo "  Root:   GONIMBUS_STALLED_EVIDENCE_ROOT (optional external temp root)"
	GONIMBUS_STALLED_EVIDENCE=$${GONIMBUS_STALLED_EVIDENCE:-1} $(GOTEST) ./test/stalledrecovery/ ./pkg/jobregistry/ ./pkg/indexcoord/ -count=1 -timeout 30m -run 'Evidence|OptIn|Deadline|Concurrent|Successor|Fabricated|Authority|Platform'

test-cloud-real-s3-release-stress: sync-embedded-identity ## Run opt-in real S3 >5GiB release stress validation
	@echo "Running opt-in real S3 release stress validation..."
	$(GOTEST) ./internal/cmd -v -tags=cloudintegration -run '^TestReleaseStressS3LargeMultipart_CloudIntegration$$' -timeout 6h

moto-start:  ## Start moto server for cloud integration tests
	@if curl -sf $(MOTO_ENDPOINT)/moto-api/ > /dev/null 2>&1; then \
		echo "✅ Moto server already running at $(MOTO_ENDPOINT)"; \
	else \
		echo "→ Starting moto server on port $(MOTO_PORT)..."; \
		docker run --rm -d -p $(MOTO_PORT):5000 --name gonimbus-moto motoserver/moto:latest; \
		sleep 3; \
		echo "✅ Moto server started at $(MOTO_ENDPOINT)"; \
	fi

moto-stop:  ## Stop moto server
	@docker stop gonimbus-moto 2>/dev/null && echo "✅ Moto server stopped" || echo "ℹ️  Moto server not running"

moto-status:  ## Check moto server status
	@if curl -sf $(MOTO_ENDPOINT)/moto-api/ > /dev/null 2>&1; then \
		echo "✅ Moto server running at $(MOTO_ENDPOINT)"; \
	else \
		echo "❌ Moto server not available at $(MOTO_ENDPOINT)"; \
	fi

lint:  ## Run lint checks
	@echo "Running goneat assess (lint)..."; $(GONEAT_RESOLVE); $$GONEAT assess --categories lint
	@echo "✅ Lint checks passed"

# Build-tagged code is linted only for the host GOOS by default, so findings on
# other platforms (dead platform-only code, always-failing stubs) go unseen.
LINT_GOOS ?= linux darwin windows
lint-cross-os:  ## Run golangci-lint for every supported GOOS
	@set -e; for goos in $(LINT_GOOS); do \
		echo "Running golangci-lint (GOOS=$$goos)..."; \
		GOOS=$$goos golangci-lint run ./...; \
	done
	@echo "✅ Cross-OS lint passed"

fmt:  ## Format code with goneat
	@echo "Formatting with goneat..."; $(GONEAT_RESOLVE); $$GONEAT format
	@$(MAKE) sync-embedded-identity
	@echo "✅ Formatting completed"

validate-roles: ## Validate role prompts (schema meta-validation, then role conformance)
	@echo "🔍 Phase 1: meta-validating the vendored role-prompt schema..."
	@$(GONEAT_RESOLVE); $$GONEAT schema validate-schema schemas/agentic/v0/role-prompt.schema.json
	@echo "🔍 Phase 2: validating role prompts against it..."
	@go run ./internal/tools/rolevalidate

contract-fixture-integrity: ## Verify pinned durable-index/v0 contract closure and upstream controls
	@./scripts/check-contract-fixtures.sh

api-stability: ## Verify library API stability manifest and soft diff gate
	@echo "Running API stability checks..."
	@go run ./internal/tools/apistability --base-tag "$${GONIMBUS_API_BASE_TAG:-}"
	@echo "✅ API stability checks passed"

pr-final: verify-embedded-identity verify-app-version api-stability contract-fixture-integrity release-provenance-check surface-scan lint lint-cross-os validate-roles test test-nocgo license-audit build-all ## Final non-mutating gate (identity, API, contracts, provenance, surface-scan, lint, tests, licenses, multi-platform build)
	@echo "✅ pr-final gate passed"

release-provenance-check: release-workflow-check release-anchors-check release-assets-check ## Check workflow pins, read-only release workflow, committed release anchors, and asset declaration

release-assets-check: ## Validate config/release/release-assets.json declaration
	@python3 -I -B ./scripts/release-assets.py validate

release-workflow-check: ## Check workflow pins and the read-only release workflow
	@python3 -B -E ./scripts/release-workflow-pin.py check
	@./scripts/release-workflow-permissions.test.sh

release-anchors-check: ## Check the committed public keys against both fingerprint anchors (requires GONIMBUS_DECERNOR_BIN)
	@./scripts/release-verify-committed-anchors.sh
	@./scripts/validate-release-anchors.sh

check-all: fmt verify-embedded-identity api-stability contract-fixture-integrity release-provenance-check surface-scan lint validate-roles test test-nocgo  ## Run all quality checks (ensures fmt, API stability, contracts, provenance, surface-scan, lint, test)
	@echo "✅ All quality checks passed"

precommit:  ## Run pre-commit hooks
	@echo "Running pre-commit validation..."; $(GONEAT_RESOLVE); $$GONEAT format; $$GONEAT assess --check --categories format,lint --fail-on critical
	@echo "✅ Pre-commit checks passed"

prepush: verify-app-version ## Run pre-push hooks
	@.goneat/hooks/pre-push

verify-app-version: ## Guard: VERSION agrees with embedded buildinfo + app identity
	@REPO_V="$$(cat VERSION)"; BI_V="$$(cat internal/buildinfo/VERSION)"; APP_V="$$(awk '/^[[:space:]]*version:/{print $$2; exit}' .fulmen/app.yaml)"; if [ "$$REPO_V" = "$$BI_V" ] && [ "$$REPO_V" = "$$APP_V" ]; then echo "✅ version consistent ($$REPO_V)"; else echo "❌ version drift: VERSION=$$REPO_V buildinfo=$$BI_V app=$$APP_V — run 'make sync-app-version'" >&2; exit 1; fi

# License compliance
license-inventory: ## Generate CSV inventory of dependency licenses
	@echo "Generating license inventory (CSV)..."
	@mkdir -p docs/licenses dist/reports
	@if ! command -v go-licenses >/dev/null 2>&1; then \
		echo "Installing go-licenses..."; \
		go install github.com/google/go-licenses@latest; \
	fi
	go-licenses csv ./... > docs/licenses/inventory.csv
	@echo "✅ Wrote docs/licenses/inventory.csv"

license-save: ## Save third-party license texts
	@echo "Saving third-party license texts..."
	@rm -rf docs/licenses/third-party
	@if ! command -v go-licenses >/dev/null 2>&1; then \
		echo "Installing go-licenses..."; \
		go install github.com/google/go-licenses@latest; \
	fi
	go-licenses save ./... --save_path=docs/licenses/third-party
	@echo "✅ Saved third-party licenses to docs/licenses/third-party"

license-audit: ## Audit for forbidden licenses and cooling policy
	@set -e; \
	if [ -L sbom ]; then echo "❌ sbom must not be a symlink" >&2; exit 1; fi; \
	had_sbom=0; before_list=""; \
	if [ -d sbom ]; then \
		had_sbom=1; \
		before_list="$$(mktemp)"; \
		trap 'rm -f "$$before_list"' EXIT; \
		for f in sbom/vuln-*.json sbom/goneat-*.cdx.json; do \
			if [ -e "$$f" ] || [ -L "$$f" ]; then printf '%s\n' "$$f"; fi; \
		done > "$$before_list"; \
	fi; \
	echo "Auditing dependency licenses and cooling policy..."; \
	$(GONEAT_RESOLVE); \
	rc=0; $$GONEAT assess --categories dependencies --check --fail-on high || rc=$$?; \
	if [ -d sbom ] && [ ! -L sbom ]; then \
		if [ "$$had_sbom" = "0" ]; then \
			for f in sbom/vuln-*.json sbom/goneat-*.cdx.json; do \
				if [ -f "$$f" ] && [ ! -L "$$f" ]; then rm -f "$$f"; fi; \
			done; \
			rmdir sbom 2>/dev/null || true; \
		else \
			for f in sbom/vuln-*.json sbom/goneat-*.cdx.json; do \
				if [ -f "$$f" ] && [ ! -L "$$f" ] && ! grep -Fxq "$$f" "$$before_list"; then rm -f "$$f"; fi; \
			done; \
		fi; \
	fi; \
	exit $$rc
	@echo "✅ License audit passed"

update-licenses: license-inventory license-save ## Update license inventory and texts

clean:  ## Clean build artifacts and reports
	@echo "Cleaning artifacts..."
	rm -rf bin/ dist/ coverage.out coverage.html
	@echo "✅ Clean completed"
