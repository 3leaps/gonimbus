# Release Notes

This file contains release notes for up to the three most recent releases in reverse chronological order. For the complete release history, see the [CHANGELOG](CHANGELOG.md) or the [docs/releases/](docs/releases/) directory.

---

## [0.6.3] - 2026-12-23

**Create-only publication mode (`transfer reflow --require-create-only`), S3 HTTP `409` (`ConditionalRequestConflict`) handling and structured `409`/`412` classification, If-Absent probe cleanup isolation, and opt-out `index build` receipt phase timing and listing diagnostics**

v0.6.3 adds verified create-only (`If-Absent`) publication for `transfer reflow` (`--require-create-only` / `reflow.Config.RequireCreateOnly`) covering user objects and provenance sidecars with symmetric checkpoint binding; distinguishes S3 HTTP `409 ConditionalRequestConflict` with bounded retries and multipart restarts alongside structured `409`/`412` classification; isolates If-Absent write-probe outcomes from cleanup `DeleteObject` failures; and adds optional metadata-only `diagnostics` (default-on under `index build --json`, opt out via `--no-diagnostics`) to explain `index build` phase timing and listing behavior without altering execution or manifest output.

- **Create-only publication mode (`--require-create-only`).** Verifies declared/callable conditional-write support (including `ConditionalMultipartCompleter`) and runs the live If-Absent probe across every distinct destination and mirrored sidecar prefix before any user-key write, refusing fail-closed with typed `gonimbus.operation.error.v1` (`CREATE_ONLY_UNVERIFIED` or preserved credential/auth/transport codes) instead of falling back to HEAD-then-PUT. Writes provenance sidecars conditionally with frozen bytes and bounded byte-exact conflict comparison (`provenance.sidecar_conflict`, `provenance.sidecar_compare_failed`, and `provenance.sidecar_conditional_conflict` all fail closed even under `warn`), emits `create_only_requested` / `create_only_verified` on run and summary records, and enforces symmetric CLI checkpoint binding across both resume and non-resume invocations (library callers that set `reflow.Config.RequireCreateOnly` and supply their own `CheckpointStore` own checkpoint binding and resume identity).
- **S3 HTTP `409` handling & structured `409`/`412` classification.** Adds Stable `provider.ErrConditionalRequestConflict` / `IsConditionalRequestConflict` and closed `CONDITIONAL_REQUEST_CONFLICT`, retries bounded conditional single-PUTs and restarts conflicted multipart uploads after abort, and classifies S3 `409` and `412` strictly from structured API and HTTP status codes rather than error-message substrings.
- **If-Absent probe cleanup isolation.** `preflight.ProbeIfAbsentSemantics` preserves proven `honored` and `not_honored` outcomes independently of cleanup `DeleteObject` failures, letting write-only credentials take the conditional write path while emitting a separate `REFLOW_IFABSENT_PROBE_CLEANUP_FAILED` warning with relative key and closed classifier fields.
- **`index build` receipt phase timing & listing diagnostics.** `gonimbus.index.build_result.v1` (schema `1.0.0`, single stdout line) gains a metadata-only `diagnostics` object by default under `--json` (disable collection and omit via `--no-diagnostics`) reporting monotonic `elapsed_ms`, exclusive `phases`, crawler `list` metrics (calls, throttled calls, bounded-histogram `latency_ms` p50/p95/max, concurrency limit, peak in-flight, in-flight ms), and separate scope `discovery` stats, with opt-in Experimental library controls in `pkg/crawler` and `pkg/indexbuild`.

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.6.3
```

See [docs/releases/v0.6.3.md](docs/releases/v0.6.3.md) for the complete release notes.

---

## [0.6.2] - 2026-12-18

**Within-segment key-prefix pruning and direct row validation for durable `index query`, `QueryStats` pruning/fallback counters, state-aware `make release-clean`, and Go 1.26.12 / cooled dependency updates**

v0.6.2 accelerates prefix-filtered `index query` over durable Parquet segments by ~50–80× and unfiltered full scans by ~10× on existing `v0.6.1` index layouts with no index rebuild required; adds `RowsPrefixPruned` and `RowsPrefixFallback` to Go `indexstore.QueryStats` while keeping CLI object output and receipt schemas unchanged; documents two caller-visible validation semantics updates; hardens row-contract conformance tests; makes `make release-clean` state-aware for `dist/release.prepublish.lock`; and updates the Go toolchain to `1.26.12`, `goneat` to `v0.6.12`, the CI runner to `v0.5.20`, and cooled Go modules.

- **Within-segment prefix pruning & direct row validation.** Durable segment prefix queries decode only the `key` column of each row group first and seek directly to the matching row range before full-row decode (falling back to a single linear sequential scan on disordered row groups with fragmented matching runs, without relying on Parquet footer/page min/max statistics). Direct Go contract validation replaces per-row JSON-marshal + JSON-schema validation. On Apple M2 Max (`go1.26.12`), 1% prefix matches drop from ~3.85s to ~46–76ms on an 81k-row single-segment index (~87–94ms on a 500k-row index split across 4 segments walking one 134,217-row segment), and unfiltered full scans drop from ~3.67s to ~320–348ms. Existing durable index sets need no rebuild; whole-file SHA-256 digest verification remains unchanged (<10ms on an 81k-row segment).
- **Caller-visible validation notes.** Rows skipped by prefix pruning remain whole-file SHA-256 digest verified and Parquet-physically validated, but no longer undergo per-row logical contract validation (only rows matching the queried prefix are logically validated). Malformed instant text in `last_modified` or a lineage stamp now reports refusal reason `invalid_instant` directly where `v0.6.1` reported `invalid_shape`.
- **Additive `QueryStats` counters & conformance tests.** Go `indexstore.QueryStats` adds `RowsPrefixPruned` and `RowsPrefixFallback` (do not sum); CLI object output and receipt schemas (`index-query-receipt.{v1,v2}`) are unchanged, while receipt `results.examined` reflects the reduced examined row count after prefix pruning. Added fail-closed upstream `rejects/schema/reject-index-row--*.json` coverage and a 2,000-case deterministic mutated-row differential test against the `durable-index/v0` JSON Schema oracle on every test run.
- **Toolchain, dependencies & release tooling.** Updated Go to `1.26.12`, `goneat` to `v0.6.12`, CI runner to digest-pinned `v0.5.20`, and cooled Go modules (`golang.org/x/net v0.65.0`, `x/sys v0.51.0`, `x/crypto v0.61.0`, `x/text v0.45.0`, `modernc.org/sqlite v1.64.0`, clearing `GO-2026-7051` and `GO-2026-7052`). Made `make release-clean` state-aware for `dist/release.prepublish.lock`: protects the active tag's lock and requires `GONIMBUS_RELEASE_CLEAN_LOCK=1` with `GONIMBUS_RELEASE_TAG=<new-tag>` to clear a prior release's lock (archiving prior-release records).

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.6.2
```

See [docs/releases/v0.6.2.md](docs/releases/v0.6.2.md) for the complete release notes.

---

## [0.6.1] - 2026-12-10

**`content probe --include-hidden` for dot-prefixed glob matches, zero-byte object read fix in `content probe`, and release-script and test stability fixes**

v0.6.1 adds `--include-hidden` on `content probe` for pattern inputs (with documented `{,/}` trailing-slash marker matching), fixes `content probe` reads on zero-byte objects in both `fixed_window` and `until_resolved` modes so S3 and S3-compatible stores no longer fail with HTTP 416 `InvalidRange`, and includes release-script fixes and CI test timing hardening.

- **`content probe --include-hidden`.** Pattern inputs skip dot-prefixed path segments by default; pass `--include-hidden` to include them command-wide across positional arguments and `--stdin` (no-op for prefix and exact-key inputs). Pattern matching also documents and pins `{,/}` brace alternatives for trailing-slash directory-marker keys alongside sibling objects.
- **Zero-byte object reads in `content probe`.** Objects whose metadata reports `size == 0` are now read via a single unranged, length-limited `GetObject` instead of an unsatisfiable `bytes=0-...` range request in both `fixed_window` and `until_resolved` modes, avoiding HTTP 416 `InvalidRange` errors on S3 and S3-compatible stores while still reading bounded bytes if an object's length was absent from `Head`.
- **Release-script and test stability fixes.** Release scripts bind drafts to `--target "$anchor_commit"`, accept string or integer `predicate.databaseId` values, and prioritize `GONIMBUS_RELEASE_RUN_*`; `test/integration/metrics_test.go` and `test/indexlanethroughput/sweep_test.go` are hardened against scheduling jitter.

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.6.1
```

See [docs/releases/v0.6.1.md](docs/releases/v0.6.1.md) for the complete release notes.
