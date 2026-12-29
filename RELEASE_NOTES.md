# Release Notes

This file contains release notes for up to the three most recent releases in reverse chronological order. For the complete release history, see the [CHANGELOG](CHANGELOG.md) or the [docs/releases/](docs/releases/) directory.

---

## [0.6.4] - 2026-12-29

**Pre-copy destination `HEAD` precheck and S3 ETag qualification (`transfer reflow --dest-precheck head`, `--s3-etag-semantics auto|md5`), per-object idle read timeout (`content probe --read-timeout`), S3 HTTP `429` (`THROTTLED`) and account/token error classification, concurrent stalled-job recovery convergence, and `gofulmen v0.4.0`**

v0.6.4 adds opt-in pre-copy destination `HEAD` prechecking and explicit S3 single-part ETag qualification to `transfer reflow` (`--dest-precheck head`, `--s3-etag-semantics auto|md5`) to skip verified single-part duplicates with zero source reads and zero destination `PUT`s while keeping `If-Absent` and `--require-create-only` safety intact; hardens metadata-only duplicate checks and equal-timestamp `overwrite-if-source-newer` ties against unproven ETags and omitted `Content-Length`; adds an opt-in per-object idle read timeout to `content probe` (`--read-timeout`); classifies structured and bare S3 HTTP `429` responses as `THROTTLED` across all S3 commands; converges concurrent stalled-job recovery under parallel read-only lease probes; and upgrades `gofulmen` to `v0.4.0`.

- **Destination `HEAD` precheck & S3 ETag qualification (`--dest-precheck head`, `--s3-etag-semantics auto|md5`).** Pair `--dest-precheck head` with `--s3-etag-semantics md5` on eligible plaintext/SSE-S3 (`AES256`) S3 `LIST`, JSONL, and S3-compatible pipelines to resolve existing single-part duplicates via destination `HEAD` (`decision_path: "head_precheck"`, `source_basis: "listed_metadata"`, `etag_basis: "asserted_s3_md5"` or `"proven_s3_md5"`) with zero source reads and zero destination `PUT`s. Under default `--s3-etag-semantics auto`, unqualified 32-hex candidate ETags emit one `REFLOW_DEST_PRECHECK_UNQUALIFIED_ETAG` warning per run and fall back to `If-Absent` + SHA-256 stream comparison; any live `HEAD` reporting SSE-KMS, SSE-C, or `*--x-s3`/`*--table-s3` buckets always overrides `md5` fail-closed.
- **Upgrade & compatibility notes (`transfer reflow`).** Update closed (`additionalProperties: false`) copies of `schemas/gonimbus/v1.0.0/reflow.v1.schema.json` and `schemas/gonimbus/v1.0.0/provenance.v1.schema.json` **before upgrading** (`collision.etag_basis: "proven_s3_md5"` can appear on post-PUT native-S3 duplicates when a source `HEAD` ran even without the new flags; custom closed validators for `run`/`summary` records should add the new precheck fields before opting in). Without `--s3-etag-semantics md5`, post-PUT duplicate resolution on S3 `LIST` and JSONL inputs now streams and compares both object bodies (`2` source + `1` destination reads vs. `1` source + `0` destination in `v0.6.3`); passing `--s3-etag-semantics md5` alone restores the `1`-source / `0`-destination post-PUT cost on plaintext-MD5 S3 stores. Equal-timestamp `overwrite-if-source-newer` conflicts with omitted destination `Content-Length` now fail closed with `collision.dest_size_unavailable`.
- **`content probe --read-timeout` & S3 HTTP `429` classification.** `--read-timeout <duration>` bounds zero-byte-progress waits across `HEAD`, initial `GET` / ranged `GET` headers through first payload byte, and mid-body stalls without interrupting progressing streams (emitting `TIMEOUT` and exiting `32`; size `--read-timeout` with headroom for provider SDK HTTP retries so throttled objects surface `THROTTLED` rather than `TIMEOUT`). Across all S3 commands, structured `TooManyRequests` / `TooManyRequestsException` / `ThrottlingException` / `RateLimitExceeded` and bare HTTP `429` responses now classify as `THROTTLED` (previously `INTERNAL`), unretried `503` `UnknownError`/empty-code responses classify as `PROVIDER_UNAVAILABLE`, `AllAccessDisabled`/`AccountProblem` map to `ACCESS_DENIED`, and `InvalidToken` maps to invalid-credentials.
- **Concurrent stalled-job recovery, Stable `pkg/provider` additions & `gofulmen v0.4.0`.** Read-only set-authority lease probes now use shared non-blocking OS file locks with stepped drain/revalidation retries and active sibling recovery signal checks (`pkg/indexcoord`, `internal/indexsubstrate`). Added non-breaking Stable `pkg/provider` size-presence and S3 MD5 digest-qualification exports, and upgraded `github.com/fulmenhq/gofulmen` to `v0.4.0`.

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.6.4
```

See [docs/releases/v0.6.4.md](docs/releases/v0.6.4.md) for the complete release notes.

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
