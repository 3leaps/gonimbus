# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Library API Section Convention

Use a `### Library API` subsection under `## [Unreleased]` only when a release
changes the Stable embedded library API listed in `docs/api-stability.md`.
For a Stable break, include the break, the migration path, and the
advance-notice status. Omit the subsection when there are no Stable API
changes.

## [Unreleased]

## [0.6.4] - 2026-12-29

**Pre-copy destination `HEAD` precheck and S3 ETag qualification (`transfer reflow --dest-precheck head`, `--s3-etag-semantics auto|md5`), per-object idle read timeout (`content probe --read-timeout`), S3 HTTP `429` (`THROTTLED`) and account/token error classification, concurrent stalled-job recovery convergence, and `gofulmen v0.4.0`.**

Adds opt-in pre-copy destination `HEAD` prechecking and explicit S3 single-part ETag qualification to `transfer reflow` to skip verified single-part duplicates with zero source reads and zero destination `PUT`s while preserving `If-Absent` and `--require-create-only` safety; tightens metadata-only duplicate checks and equal-timestamp `overwrite-if-source-newer` ties against unproven ETags and omitted `Content-Length`; adds an opt-in per-object idle read timeout to `content probe`; classifies structured and bare S3 HTTP `429` responses as `THROTTLED` across all S3 commands; converges concurrent dead-target stalled-job recovery under parallel read-only lease probes; and upgrades `gofulmen` to `v0.4.0`.

See [`docs/releases/v0.6.4.md`](docs/releases/v0.6.4.md) for the release notes.

### Library API

- Additive Stable exports in `pkg/provider`: added `ObjectSummary.SizeKnown`, `ObjectSummary.ETagContentDigest`, `ObjectMeta.ETagDigestDisqualified`, `ObjectMeta.ServerSideEncryption`, `ETagDigestS3MD5`, and `IsS3SinglePartHex32ETag` so provider adapters carry explicit size-presence evidence, positive adapter-proven plaintext MD5 evidence strictly on native non-directory AWS S3 `HEAD`/`GET` responses without KMS or SSE-C encryption, and positive digest disqualification on encrypted, directory-bucket, GCS, and local-file objects (non-breaking).

### Added

- **Pre-copy destination `HEAD` precheck and S3 ETag qualification for `transfer reflow` (`--dest-precheck head`, `--s3-etag-semantics auto|md5`, `reflow.Config.DestPrecheck`, `reflow.Config.S3ETagSemantics`):** opt-in metadata precheck (`--dest-precheck` default `none`, `--s3-etag-semantics` default `auto`) that `HEAD`s destination keys before opening source bodies on high-duplicate backfills and reruns, resolving matching single-part S3 objects (`known size >= 0` with `0` matching only `0`, plus equal qualified single-part 32-hex S3 ETags) with zero source body reads and zero destination `PUT`s while preserving `If-Absent` and `--require-create-only` safety on cache misses and fallbacks.
  - **Explicit S3 ETag qualification (`auto` vs `md5`):** because S3 `ListObjectsV2`, JSONL inputs (`gonimbus.reflow.input.v1`, `gonimbus.index.object.v1`), and custom S3-compatible endpoints (`--src-endpoint` / `--dest-endpoint`) do not prove encryption or MD5 ETag semantics from syntax alone, pair `--dest-precheck head` with `--s3-etag-semantics md5` only on eligible plaintext-MD5 S3 sources and endpoints (always overridden fail-closed if a live `HEAD` reports SSE-KMS, SSE-C, or a `*--x-s3`/`*--table-s3` directory/table bucket). Under default `--s3-etag-semantics auto`, unqualified 32-hex candidate ETags emit one `REFLOW_DEST_PRECHECK_UNQUALIFIED_ETAG` `gonimbus.warning.v1` per run and fall back to `If-Absent` plus SHA-256 stream comparison.
  - **Additive receipt fields, checkpoint binding, and `pre-v0.6.4` schema note:** emits `collision.decision_path: "head_precheck"` with `src_etag_compared`, `src_size_compared`, `source_basis: "listed_metadata"`, and `etag_basis` (`"proven_s3_md5"` or `"asserted_s3_md5"`); adds `dest_precheck: "head"`, optional `s3_etag_semantics: "md5"`, and `prechecks` / `precheck_skips` / `precheck_bytes_avoided` on run/summary records; and binds both flags into checkpoint fingerprints. With both flags omitted the output is unchanged, except that `collision.etag_basis` (`"proven_s3_md5"`) can appear on a duplicate when a source `HEAD` also ran, so downstream consumers enforcing closed `pre-v0.6.4` `gonimbus.reflow.v1` (`schemas/gonimbus/v1.0.0/reflow.v1.schema.json`) or `gonimbus.provenance.v1` (`schemas/gonimbus/v1.0.0/provenance.v1.schema.json`) schemas should update their schema copies before upgrading (and update any custom closed validators for `gonimbus.reflow.run.v1` or `gonimbus.reflow.summary.v1`, which have no published schema, before opting in to `--dest-precheck head` or `--s3-etag-semantics md5`).
- **Per-object idle read timeout for `content probe` (`--read-timeout`):** opt-in duration flag (default `0`, disabled) that bounds per-object waits with zero byte progress across `HEAD`, initial `GET` / `GetRange` response and first payload byte, and mid-body stalls without timing out slow reads that keep delivering bytes. Timed-out objects emit a per-object `gonimbus.error.v1` record with `"code": "TIMEOUT"` while probing continues across remaining inputs (exiting `32` at completion). Because the initial idle window spans the provider SDK's own HTTP retries and inter-retry waits, a short timeout can report a throttled object as `"TIMEOUT"` rather than `"THROTTLED"`.

### Changed

- **Duplicate checks no longer trust an unproven S3 ETag (`transfer reflow`, applies without any new flag):** after a refused conditional write, matching ETags settle a duplicate without reading object bodies only when both sides are proven plaintext MD5 or `--s3-etag-semantics md5` is set (alongside explicitly reported equal byte sizes on both sides, with `0` matching only `0`). Otherwise both object bodies are read and compared. For S3 `LIST` and JSONL inputs this adds one source read and one destination read per duplicate compared with `v0.6.3`. Passing `--s3-etag-semantics md5`, even without `--dest-precheck head`, restores the `v0.6.3` cost; use it only where single-part ETags are plaintext MD5.
- **Fail-closed destination size requirement on equal-timestamp `overwrite-if-source-newer` ties (`transfer reflow`):** equal-`LastModified` conflicts under `--on-collision=overwrite-if-source-newer` now require explicit destination `Content-Length` (`SizeKnown`) and fail closed with `collision.dest_size_unavailable` when destination size metadata is omitted rather than treating an unknown length as `0`.

### Fixed

- **S3 HTTP `429`, `503`, and account/token error classification (`pkg/provider/s3`):** classifies structured `TooManyRequests` / `TooManyRequestsException` / `ThrottlingException` / `RateLimitExceeded` S3 API errors and HTTP `429` status responses with no S3 error code (including empty-body `HEAD` and `GET` responses) as `provider.ErrThrottled` (`THROTTLED`) instead of `INTERNAL`; classifies unretried HTTP `503` API errors with `UnknownError`/empty code directly from status `503` as `provider.ErrProviderUnavailable` (`PROVIDER_UNAVAILABLE`) while preserving `503 SlowDown` as `THROTTLED`; and maps S3 `AllAccessDisabled` and `AccountProblem` to `provider.ErrAccessDenied` (`ACCESS_DENIED`) and `InvalidToken` to `provider.ErrInvalidCredentials` (`ACCESS_DENIED` with `reason: "invalid_credentials"` in `transfer reflow`, and run-fatal `auth_denied` in `crawl` / `index build`).
- **Concurrent stalled-job recovery convergence under parallel lease probes (`pkg/indexcoord`, `internal/indexsubstrate`):** switches read-only set-authority lease probes (`ProbeSetAuthorityLease`) from exclusive to shared non-blocking OS file locks on Unix and Windows, adds stepped shared-probe drain and post-lock pathname-binding revalidation retries in `AcquireSetAuthority` and `ReclaimUnheldSetAuthorityLease`, and verifies active sibling recovery signal ownership (`RecoveryOwner`, `RecoverySignalOwner`, and live claimer PID) before attributing a held lease to sibling recovery contention—eliminating intermittent false `lease-still-held` and `refused` outcomes under concurrent dead-target recovery without masking live lease holders.

### Dependencies

- Updated `github.com/fulmenhq/gofulmen` from `v0.3.6` to `v0.4.0`, migrating `serve` signal lifecycle and `/admin/signal` HTTP endpoint wiring to `signals.Manager` and `signals.NewAdminSignalEndpoint` with constant-time bearer-token authentication and separate authenticated/unauthenticated rate limiters.

## [0.6.3] - 2026-12-23

**Create-only publication mode (`transfer reflow --require-create-only`), S3 HTTP `409` (`ConditionalRequestConflict`) handling and structured `409`/`412` classification, If-Absent probe cleanup isolation, and opt-out `index build` receipt phase timing and listing diagnostics.**

Adds verified create-only (`If-Absent`) publication across user objects and provenance sidecars with symmetric checkpoint binding and typed fail-closed refusal; distinguishes S3 HTTP `409 ConditionalRequestConflict` with bounded single-PUT retries and multipart restarts while classifying `409`/`412` strictly from structured S3 API and HTTP status codes; preserves proven If-Absent probe outcomes independently of cleanup `DeleteObject` failures; and adds default-on metadata-only `diagnostics` (opt out via `--no-diagnostics`) to `gonimbus.index.build_result.v1` receipts without changing listing, concurrency, retry, manifest, or exit behavior.

See [`docs/releases/v0.6.3.md`](docs/releases/v0.6.3.md) for the release notes.

### Library API

- Additive Stable export in `pkg/provider`: added `ErrConditionalRequestConflict` sentinel and `IsConditionalRequestConflict(error) bool` helper to distinguish S3 HTTP `409 ConditionalRequestConflict` from `ErrAlreadyExists` and `ErrPreconditionFailed` (non-breaking).

### Added

- **Index build receipt timing and listing diagnostics (`index build --json`, `--no-diagnostics`):** `gonimbus.index.build_result.v1` now includes an optional metadata-only `diagnostics` object by default under `--json` (opt out and disable collection via `--no-diagnostics`) reporting monotonic `elapsed_ms`, exclusive `phases`, run-global crawler `list` metrics (`calls`, `throttled_calls`, bounded-histogram `latency_ms` p50/p95/max, `concurrency_limit`, `peak_in_flight`, `in_flight_ms`), and separate scope `discovery` `ListCommonPrefixes` metrics, with opt-in Experimental library support (`crawler.Crawler.WithListStats`, `crawler.Summary.ListStats`, `indexbuild.Config.CollectDiagnostics` / `RetryConfig.CollectDiagnostics`, `indexbuild.Summary.Diagnostics`, and `MonotonicClock`), without altering listing, concurrency, retry, manifest, or exit behavior.
- **Create-only publication mode (`transfer reflow --require-create-only`, `reflow.Config.RequireCreateOnly`):** opt-in mode that verifies declared/callable conditional-write support (including conditional multipart completion on multipart-capable providers) and live `If-Absent` semantics across every enabled destination and mirrored sidecar prefix before any user-key write, refusing fail-closed with typed `gonimbus.operation.error.v1` (`CREATE_ONLY_UNVERIFIED` or preserved credential/auth/transport codes) instead of falling back to HEAD-then-PUT. Accepts `skip-if-duplicate` and `fail`, rejects `--overwrite`, `overwrite`, `overwrite-if-source-newer`, and `quarantine`, writes provenance sidecars conditionally with frozen bytes and bounded byte-exact conflict comparison (`provenance.sidecar_conflict`, `provenance.sidecar_compare_failed`, and `provenance.sidecar_conditional_conflict` all fail closed under both `warn` and `fail`), emits `create_only_requested` / `create_only_verified` on run and summary records, and binds the policy into checkpoint state and `--resume` / `--resume-run` restoration (refusing both using a bound checkpoint without `--require-create-only` and using an unbound checkpoint that already has completed or skipped items with `--require-create-only`, with or without `--resume`, while allowing opt-in when zero items are done). Without the opt-in, existing behavior, records, and goldens are unchanged (aside from the shared HTTP `409` retry behavior noted below).
- **S3 HTTP `409` (`ConditionalRequestConflict`) handling:** distinguishes HTTP `409` from `412` / `ALREADY_EXISTS` with closed code `CONDITIONAL_REQUEST_CONFLICT` (`conditional_request_conflict`), plus bounded conditional single-PUT retries and full multipart upload restarts after abort across all preconditioned copies (both with and without `--require-create-only`).

### Changed

- **Structured S3 conditional-write error classification:** `pkg/provider/s3` now classifies `409 ConditionalRequestConflict` and `412 PreconditionFailed` strictly from structured S3 API error codes and HTTP status codes rather than free-form error-message text (applies both with and without `--require-create-only`, preventing transport or 403 error text containing `PreconditionFailed` or `409` from upgrading to `AlreadyExists` or `ConditionalRequestConflict`).
- **If-Absent probe cleanup isolation (`transfer reflow`):** `preflight.ProbeIfAbsentSemantics` now preserves proven `honored` and `not_honored` outcomes independently of cleanup `DeleteObject` failures, and reports cleanup status separately (`CleanupStatus`, relative `CleanupKey`, `CleanupErr`). Credentials that cannot delete now take the conditional write path on stores that honor `If-None-Match: *` instead of degrading to HEAD-then-PUT fallback with `REFLOW_IFABSENT_FALLBACK_ACTIVE`, and emit a separate `REFLOW_IFABSENT_PROBE_CLEANUP_FAILED` warning carrying the leftover key relative to `<dest>/.gonimbus-preflight/` plus closed classifier fields (`probe_cleanup_error_code`, `probe_cleanup_error_reason`). Runs whose probe cleanup succeeds remain byte-identical; providers without `ObjectDeleter` remain distinct (`inconclusive` with `CleanupStatus: "unsupported"` before creating any probe object).

## [0.6.2] - 2026-12-18

**Within-segment key-prefix pruning and direct row validation for durable `index query`, `QueryStats` pruning/fallback counters, fail-closed row-contract conformance tests, state-aware `make release-clean`, and Go 1.26.12 / cooled dependency updates.**

Accelerates prefix-filtered `index query` over durable Parquet segments by ~50–80× and unfiltered full scans by ~10× on existing `v0.6.1` index layouts with no index rebuild required; adds `RowsPrefixPruned` and `RowsPrefixFallback` to Go `indexstore.QueryStats` while keeping CLI object output and receipt schemas unchanged; documents two caller-visible validation semantics updates; hardens row-contract conformance tests against upstream `durable-index/v0` schema rejects and deterministic mutations; makes `make release-clean` state-aware for `dist/release.prepublish.lock`; and updates the Go toolchain to `1.26.12`, `goneat` to `v0.6.12`, the CI runner to `v0.5.20`, and cooled Go modules.

See [`docs/releases/v0.6.2.md`](docs/releases/v0.6.2.md) for the release notes.

### Added

- Durable segment prefix queries now decode only the `key` column of each row group first and seek directly to the matching row range before full-row decode, falling back to a single linear sequential filtered scan if a disordered row group has fragmented matching runs (without relying on Parquet footer/page min/max statistics or assuming global key order). Existing durable index sets benefit immediately with no rebuild required.
- `indexstore.QueryStats` (Go API) adds `RowsPrefixPruned` (rows skipped before validation and evaluation) and `RowsPrefixFallback` (rows decoded via full row-group fallback scans when range seeking cannot be used; do not sum with `RowsPrefixPruned`). CLI object output and receipt schemas (`index-query-receipt.{v1,v2}`) remain unchanged; receipt `results.examined` reflects the reduced examined row count when rows are prefix-pruned.
- Added fail-closed differential tests covering upstream `durable-index/v0` `rejects/schema/reject-index-row--*.json` (`empty-revision`, `negative-size`, with an explicit allowlist only for Parquet-unrepresentable JSON-only fixtures), `rejects/semantic/`, 2,000 fixed-seed mutated rows per test run, multi-page `SeekToRow` parity, and fuzzing against the JSON Schema oracle.
- Made `make release-clean` state-aware via `scripts/release-clean.sh` and `scripts/release-clean.test.sh`: protects the active tag's `dist/release.prepublish.lock` and requires `GONIMBUS_RELEASE_CLEAN_LOCK=1` with `GONIMBUS_RELEASE_TAG=<new-tag>` to clear a prior release's lock (archiving prior-release records), with SOP documentation in `RELEASE_CHECKLIST.md`.

### Changed

- Replaced per-row JSON-marshal + JSON-schema validation in the durable segment reader with direct Go `durable-index/v0` contract validation, speeding up unfiltered full scans by ~10× (whole-file SHA-256 digest verification remains unchanged before any row is exposed, <10ms on an 81k-row segment).
- **Caller-visible validation semantics:** Rows skipped by key-column prefix pruning remain covered by whole-file SHA-256 digest verification and Parquet physical validation, but no longer undergo per-row logical contract validation (only rows matching the queried prefix are logically validated). A segment with a malformed row outside the queried prefix now returns results for that prefix where `v0.6.1` refused the entire query.
- **Caller-visible refusal reason:** Malformed instant text in `last_modified` or a lineage stamp now reports refusal reason `invalid_instant` directly where `v0.6.1` reported `invalid_shape`.

### Dependencies

- Updated Go toolchain minimum to `1.26.12`, `goneat` to `v0.6.12` (aligning `.goneat/tools.yaml` to the `v0.6.12` schema without remote installers or cooling bypasses), and CI runner image to digest-pinned `ghcr.io/fulmenhq/goneat-tools-runner-glibc:v0.5.20`.
- Refreshed cooled Go module dependencies (`golang.org/x/net v0.65.0`, `golang.org/x/sys v0.51.0`, `golang.org/x/crypto v0.61.0`, `golang.org/x/text v0.45.0`, `modernc.org/sqlite v1.64.0`, clearing `GO-2026-7051` and `GO-2026-7052`).

## [0.6.1] - 2026-12-10

**`content probe --include-hidden` for dot-prefixed glob matches, zero-byte object read fix in `content probe`, and release-script and test stability fixes.**

Adds `--include-hidden` on `content probe` for pattern inputs and pins trailing-slash `{,/}` brace matching; fixes `content probe` reads on zero-byte objects in both `fixed_window` and `until_resolved` modes so S3 and S3-compatible stores no longer fail with HTTP 416 `InvalidRange`; and includes release-script target/attestation fixes and CI test timing hardening.

See [`docs/releases/v0.6.1.md`](docs/releases/v0.6.1.md) for the release notes.

### Added

- `content probe` adds `--include-hidden` to include keys with dot-prefixed path segments when matching pattern inputs (command-wide across arguments and `--stdin`, no-op for prefix and exact inputs), alongside documented and tested `{,/}` pattern matching for trailing-slash marker keys.

### Fixed

- `content probe` no longer fails range reads on zero-byte objects (reading zero-size objects via an unranged, length-limited GET in both `fixed_window` and `until_resolved` modes).
- Release scripts bind draft releases to the verified tag commit (`--target "$anchor_commit"`), accept canonical decimal string or integer `predicate.databaseId` values from `gh release verify`, and prioritize `GONIMBUS_RELEASE_RUN_ID` / `GONIMBUS_RELEASE_RUN_ATTEMPT` over legacy `RELEASE_RUN_*` environment variables.
- Hardened `test/integration/metrics_test.go` and `test/indexlanethroughput/sweep_test.go` against scheduling jitter on loaded runners.

## [0.6.0] - 2026-12-08

**Streaming `json_path` and `delimited` (CSV/TSV) extractors for `content probe`, closed If-Absent probe cause codes in `transfer reflow`, and PDR-0008/PDR-0010 release tooling conformance.**

Expands `content probe` under `read_strategy.mode: until_resolved` with single-pass streaming `json_path` extraction and a new `type: delimited` extractor for CSV, TSV, and custom single-rune delimited files; adds closed machine-readable cause codes (`probe_error_code`, `probe_error_reason`) for `transfer reflow --if-absent` destination probe errors with hardened CLI redaction; and conforms the release signing and publication toolchain to PDR-0008 and PDR-0010 while archiving the retired `v0.2.0`–`v0.4.2` minisign public key.

See [`docs/releases/v0.6.0.md`](docs/releases/v0.6.0.md) for the release notes.

### Added

- `content probe` now supports `json_path` extractors under `read_strategy.mode: until_resolved` via a shared single-pass linear-time JSON token stream, with `termination_reason: "all_required_settled"` when all required extractors have settled on their first occurrence.
- `content probe` adds `type: delimited` for CSV, TSV (`delimiter: "tab"` or `"\t"`), and custom single-rune delimited files in both `fixed_window` and `until_resolved` modes, built on stdlib `encoding/csv` with strict RFC 4180 quoting, optional headers (`has_header`), preamble skipping (`skip_lines` or RE2 `header_match`), named (`column`, optional `case_insensitive`) or indexed (`column_index`) lookup, `data_row` selection, UTF-8 BOM stripping, UTF-16 BOM rejection, duplicate requested-header ambiguity reporting (`unresolved_reason`), and shared single-pass streaming readers for extractors with identical table framing.
- `transfer reflow` emits additive `probe_error_code` and `probe_error_reason` fields on `gonimbus.reflow.summary.v1` and `gonimbus.warning.v1` when `--if-absent` encounters destination existence probe errors, using the closed `gonimbus.operation.error.v1` error code vocabulary.
- Release tooling conformance to PDR-0008 and PDR-0010: single-source release asset catalog (`config/release/release-assets.json`, `scripts/release-assets.py`), `decernor >= 0.1.9` enforcement without `PATH` fallback, atomic pre-publication verification lock/record (`GONIMBUS_PREPUBLISH_RECORD`), `prerelease`/`latest` conflict guards, `make release-find-run`, release-notes summary seeding in `make release-prepare-tag-message`, decision record `docs/security/decisions/PDR-0008-PDR-0010-release-conformance.md`, and archived retired `v0.2.0`–`v0.4.2` minisign public key `docs/security/gonimbus-minisign-retired-1.pub` (`DE44B5D37442A1C0`).

### Changed

- `content probe` `json_path` now treats JSON `null` as unresolved (missing) in both `fixed_window` and `until_resolved`, routing through `required` and `on_missing` (`fail` or `quarantine`) instead of emitting the literal string `"null"`.
- Hardened CLI redaction for sensitive URL query parameters, authorization headers, and local credential paths in `transfer reflow` warnings and errors.

### Fixed

- `content probe` `json_path` now preserves exact integer digits for integer literals without a fraction or exponent (avoiding `float64` precision loss above 2^53) in both `fixed_window` and `until_resolved`, while fractional and exponential numbers continue normalizing via `float64`.
- Hardened `pkg/reflow/source_match_test.go` against scheduling jitter under `-race`.

## [0.5.4] - 2026-12-07

**Two-request bounded transport for `content probe` `until_resolved` (output-neutral) and throughput test stability fix.**

Decouples `content probe` `until_resolved` transport requests from logical `chunk_bytes` resolution steps (at most two range requests per object, excluding bounded retries on transient mid-stream read errors) with no output change, and hardens `TestLaneCapDoesNotReduceListBudgetUtilization` against scheduling jitter on loaded runners.

See [`docs/releases/v0.5.4.md`](docs/releases/v0.5.4.md) for the release notes.

### Changed

- `content probe` `until_resolved` keeps Request 1 at `[0, min(chunk_bytes, read_limit)-1]` drained to EOF for HTTP keep-alive reuse, and when required extractors remain unresolved opens at most one bounded Request 2 `[bytes_read, read_limit-1]` wrapped in `io.LimitReader`, stepped in exact `chunk_bytes` logical chunks with bounded offset-preserving retries on transient mid-stream read errors (no output change). Objects resolving during the second read close their body early (giving up the connection and transferring additional buffered bytes past `bytes_read`, bounded by `max_bytes`): chunk-2 resolutions can be slower on high-latency TLS paths, chunk-3 resolutions are roughly break-even, and chunk-4 onward through unresolved objects are faster. Choose `chunk_bytes` so typical objects resolve in the first chunk.

### Fixed

- Raised `PageLatency` from `5ms` to `25ms` in `TestLaneCapDoesNotReduceListBudgetUtilization` (`test/indexlanethroughput/sweep_test.go`) to avoid scheduling-jitter flakes on loaded runners.

## [0.5.3] - 2026-12-07

**Linear-time `content probe` `until_resolved` parsing, split multi-byte UTF-8 XML chunk fix, and cooled dependency and tooling pin updates.**

Replaces full-buffer re-parsing on every chunk in `content probe` `until_resolved` with incremental parsing for `xml_xpath` (including `xpath_priority`) and fixed-width unanchored `regex` patterns up to 64 KiB (preserving output for valid inputs except where a multi-byte UTF-8 character in XML element text spans a chunk boundary, which no longer triggers a false `parse_error`), clarifies `content probe` extractor limits and `chunk_bytes` sizing in CLI help and user guides, and refreshes cooled Go dependencies and tooling pins.

See [`docs/releases/v0.5.3.md`](docs/releases/v0.5.3.md) for the release notes.

### Fixed

- `content probe` `until_resolved` now parses incrementally in time linear in bytes read for `xml_xpath` (including `xpath_priority`) and unanchored `regex` patterns with a positive maximum match width up to 64 KiB and no word boundaries (other `regex` patterns defer full-buffer scans until a usable leading literal prefix appears when one exists, and patterns without a usable leading literal prefix scan the accumulated buffer on each chunk), with no output change for valid inputs outside the split-UTF-8 XML fix below.
- `content probe` `until_resolved` no longer emits a false `parse_error` when a multi-byte UTF-8 character in XML element text spans a chunk boundary.

### Dependencies

- Refreshed cooled Go module dependencies (`cloud.google.com/go/auth` v0.24.5, `cloud.google.com/go/storage` v1.71.1, `github.com/parquet-go/parquet-go` v0.33.0, `google.golang.org/api` v0.317.0, and cooled transitive updates).
- Updated `goneat` pin to `v0.6.11` and CI runner image pin to digest-pinned `ghcr.io/fulmenhq/goneat-tools-runner-glibc:v0.5.18`.

## [0.5.2] - 2026-12-02

**Terminal `gonimbus.operation.error.v1` record for failed `transfer reflow` and `content probe` runs, distinct `CREDENTIALS_*` failure codes, opt-in `--no-credential-refresh` for AWS SSO, `--readonly` enforcement on every reflow path, a process exit status that matches the reported code, and smaller stripped release binaries.**

Adds one terminal `gonimbus.operation.error.v1` record, with a JSON Schema, when a started `transfer reflow` run (on both execution paths, including provider setup failures) or a running `content probe` exits non-zero; distinguishes expired, failed and disabled credential refreshes with stable codes on S3 and GCS; adds `--no-credential-refresh` / `GONIMBUS_NO_CREDENTIAL_REFRESH` so an expired cached AWS SSO token is never refreshed; makes `transfer reflow` honor `--readonly` on every execution path; aborts the `pkg/reflow` engine on run-fatal copy failures; refreshes cooled Go dependencies; and ships release binaries about 30% smaller.

See [`docs/releases/v0.5.2.md`](docs/releases/v0.5.2.md) for the narrative walkthrough.

### Added

- `transfer reflow` emits exactly one terminal `gonimbus.operation.error.v1` record, as the last stdout line, on every handled failure after the run header (`gonimbus.reflow.run.v1`) is written, while stdout is writable, on both the `engine` and `cli-pool` execution paths, and when connecting to the source or destination provider fails during setup. That includes `--stdin` runs, runs whose checkpoint write fails, non-resumable classes, setup failures after the header, and runs that complete with per-object errors or invalid inputs. Successful runs and `--dry-run` emit no record.
- `content probe` emits exactly one terminal `gonimbus.operation.error.v1` record (operation `content-probe`, `run_id` equal to the job ID) immediately before its summary on every handled failure once the probe is running, while stdout is writable (flag and argument rejection write no record; a failed stdout write, hard termination or a crash may leave no complete record or summary), with the run-level `error_class` and a stable `cause.code`. A `transfer reflow --stdin` consumer counts the record as an invalid input, as it does upstream `gonimbus.error.v1` records; pipelines that filter upstream error records before a mover must also filter `gonimbus.operation.error.v1`. Older gonimbus builds that consume newer output reject the new credential codes as unknown upstream codes; upgrade producer and consumer together.
- `cause.disposition` values `aborted_no_checkpoint` and `completed_with_errors`. For runs that complete with errors, `error_class` is the most severe class derived from per-object error codes, in a fixed order (`auth_denied`, `credentials_refresh_failed`, `runtime_failure`).
- JSON Schema `schemas/gonimbus/v1.0.0/operation-error.v1.schema.json` for the record, and a reference section in the reflow user guide.
- `opcheckpoint.NewErrorRecordWithoutResume` for records without a `resume_command`.
- `reflow.FailureDetectedAt` reports when a run-terminating failure returned by `Runner.Run` was first detected. `pkg/reflow` error codes gain `ErrCodeCredentialsExpired`, `ErrCodeCredentialsRefreshFailed` and `ErrCodeCredentialsRefreshDisabled`.
- Distinct, stable credential failure codes `CREDENTIALS_EXPIRED`, `CREDENTIALS_REFRESH_FAILED` and `CREDENTIALS_REFRESH_DISABLED` (error class `credentials_refresh_failed`) in `gonimbus.error.v1` records, `cause.code` of `gonimbus.operation.error.v1`, and the content probe summary `errors_by_code`. Provider sentinels `provider.ErrCredentialsExpired` and `provider.ErrCredentialsRefreshDisabled` (both match `provider.ErrCredentialsRefreshFailed` under `errors.Is`). The S3 provider maps server-side `ExpiredToken`, `ExpiredTokenException` and `TokenRefreshRequired` responses to `ErrCredentialsExpired`. The GCS provider maps token errors from the Google auth libraries (an expired token without a refresh token, and token endpoint rejections such as `invalid_grant`) to these codes instead of `INTERNAL`; a network failure, or a 408, 429 or 5xx answer, while fetching a token is not a credential failure: a 429 answer is throttled, and a 408 or 5xx answer is provider unavailable, judged from the HTTP status.
- `content-probe-summary.v1` schema: `errors_by_code` accepts the three credential codes, which are run-fatal (never counted under `completed_with_errors`). Keys are only present when non-zero, so runs without credential failures still validate against older copies of the schema.
- `--no-credential-refresh` global flag and `GONIMBUS_NO_CREDENTIAL_REFRESH` environment variable: S3 providers never refresh an expired cached AWS SSO token. An unexpired token works as before; once it expires, requests fail without contacting the token endpoint or rewriting the token cache, with `CREDENTIALS_REFRESH_DISABLED` when the mode refused a possible refresh, or `CREDENTIALS_EXPIRED` when the cache holds no refresh token. Off by default. The variable accepts `1`/`true`/`0`/`false`/empty and rejects any other value with exit code `40`; the flag overrides it. Applies to SSO sessions only (not `aws login` `login_session` profiles). `gonimbus doctor` honors it, and a background `index build --background` job runs with the setting of the command that started it.

### Changed

- A failed CLI command exits with the code its error reports (for example `40` for a rejected argument, environment value or `--readonly` refusal, `32` for a provider failure, `51` for a missing file, `130` for a cancelled `transfer reflow`) instead of `1`. Before, the code appeared only in the error message and the process exited `1`. Errors without a specific code, including flag parsing errors, still exit `1`; `content probe` is unchanged. A script that tests for exactly `1` sees the specific code instead; with `pipefail` a failure is still a failure, but a caller that reads the numeric pipeline status sees the new code.
- Release binaries are built with `-s -w` and `-trimpath`: they omit the symbol table and DWARF debug data and record module paths instead of build-host file paths. Each binary is about 30% smaller. Stack traces keep function names and line numbers. Development builds are unchanged.
- The `ts` of `gonimbus.operation.error.v1` from `transfer reflow` is now the instant the failure was detected rather than the time the record was written. Other fields of the existing checkpointed record are unchanged.
- `cause.resumable` on reflow records is `true` only when a resumable checkpoint was written, and `resume_command` is present only then.
- Credential refresh failures in `transfer reflow` and `content probe` are coded `CREDENTIALS_*` instead of `INTERNAL`, and invalid credentials are coded `ACCESS_DENIED` (reason `invalid_credentials`) instead of `INTERNAL`.
- Cause messages redact local credential and token-cache file paths.
- The `pkg/reflow` engine aborts the run on a run-fatal failure during an object copy (for example a credential refresh failure), as it already did when reading source metadata and as the CLI worker pool does, instead of recording the failure against every remaining object.

### Fixed

- `transfer reflow` now honors `--readonly` / `GONIMBUS_READONLY=1` on every execution path: a non-dry-run reflow, and any `--resume-run`, exits `40` before the run starts instead of writing to the destination. `--dry-run` is unaffected.

### Dependencies

- Refreshed Go module dependencies to cooled releases, and pinned `modernc.org/libc` to `v1.80.1` to match `modernc.org/sqlite`.

### Library API

- Additive, Stable: `s3.Config.NoCredentialRefresh` and `s3.NoCredentialRefreshLoadOption` (refuse to refresh an expired cached SSO token; the refusal matches `provider.ErrCredentialsRefreshDisabled`). `provider.ErrCredentialsExpired` and `provider.ErrCredentialsRefreshDisabled` (both match `provider.ErrCredentialsRefreshFailed` under `errors.Is`), with `provider.IsCredentialsExpired` and `provider.IsCredentialsRefreshDisabled`. `pkg/provider/s3` returns errors matching `provider.ErrCredentialsExpired` for expired credentials and server-side `ExpiredToken`, `ExpiredTokenException` and `TokenRefreshRequired` responses. No breaking changes to the Stable embedded library API.
- Additive, Experimental: `opcheckpoint.NewErrorRecordWithoutResume`; `output.ErrCodeCredentialsExpired`, `output.ErrCodeCredentialsRefreshFailed` and `output.ErrCodeCredentialsRefreshDisabled`; `reflow.FailureDetectedAt` and `reflow.ErrCodeCredentialsExpired`, `reflow.ErrCodeCredentialsRefreshFailed` and `reflow.ErrCodeCredentialsRefreshDisabled`.

## [0.5.1] - 2026-11-20

**Opt-in `--require-source-match` source-read binding and input `source_version_id` native version pinning for `transfer reflow`, additive `provider.RevisionHeader` (`HeadRevision`) interface, Go `1.26.11` toolchain and dependency security updates, and retirement of opt-in `-tags gonimbus_libsql`.**

Adds strict source-read binding (`--require-source-match` / `reflow.Config.RequireSourceMatch`) and input-side native version pinning (`source_version_id` on `gonimbus.reflow.input.v1`) across both the `pkg/reflow` library engine and CLI worker pool so copied bytes are bound to the admitted source revision before destination writes; introduces the additive `provider.RevisionHeader` optional interface (`HeadRevision`) on S3 and GCS providers for revision-pinned metadata and timestamp resolution; updates the Go toolchain pin to `go1.26.11` (`GO-2026-6859`) along with cooled Go module dependencies; and retires the opt-in `-tags gonimbus_libsql` build tag and `github.com/tursodatabase/go-libsql` dependency.

See [`docs/releases/v0.5.1.md`](docs/releases/v0.5.1.md) for the narrative walkthrough.

### Added

- Opt-in `--require-source-match` CLI flag and `reflow.Config.RequireSourceMatch` across both the `pkg/reflow` engine and CLI worker pool to bind source reads to the admitted revision via `provider.RevisionGetter` (`GetObjectRevision`) across copy, conditional copy, quarantine copy, and duplicate body comparisons. Refuses non-`RevisionGetter` sources at preflight (`foundry.ExitInvalidArgument`, exit code `40`, `reason: "replay_unverifiable"`) with a bounded 1 MiB sniff before destination probing, fails closed on missing source tokens (`reason: "source_token_missing"`), and distinguishes `source_changed` from `not_found` without misclassifying source `412` responses as destination collisions.
- Optional `source_version_id` field (`minLength: 1`, `pattern: "\\S"`) on `gonimbus.reflow.input.v1` (`schemas/gonimbus/v1.0.0/reflow-input.v1.schema.json`) honored via native version-pinned reads (`RevisionNative`: S3 `VersionId`, GCS generation number) whenever present, with dual-token ETag verification before writing destination bytes and fail-closed rejection (`reason: "replay_unverifiable"`) on blank/whitespace values, JSON `null`, S3 `"null"` sentinel version IDs, non-positive GCS generations, and non-versioned providers (`file://`).
  - **Compatibility guard:** If you rely on source binding, including `source_version_id`, pass `--require-source-match`. gonimbus 0.5.0 and earlier reject the flag, so the run fails closed. Without the flag, 0.5.0 ignores `source_version_id` and copies the current object.
- Read-bound `source_etag`, optional `source_version_id`, and `source_match` (`expected_etag`, `expected_version_id`, `observed_etag`, `observed_version_id`) on pinned `gonimbus.reflow.v1` terminal records (`schemas/gonimbus/v1.0.0/reflow.v1.schema.json`), while preserving byte-identical unpinned output when neither `--require-source-match` nor `source_version_id` is set.
- `SourceSizeKnown` tracking on CLI reflow tasks so equal-timestamp `overwrite-if-source-newer` tie-breakers refuse unknown source size (`collision.source_size_unavailable`) with full parity between the CLI pool and `pkg/reflow`.

### Changed

- Pin Go toolchain to `go1.26.11` (keeping `go 1.26.0` module directive) across `go.mod`, CI/security/release workflows, release workflow pin checks, and source-install documentation (addresses `GO-2026-6859`).
- Refresh cooled Go module dependencies (`aws-sdk-go-v2` family, `smithy-go`, `cloud.google.com/go/storage v1.70.0`, `google.golang.org/api v0.313.0`, `modernc.org/libc v1.81.0`, `modernc.org/sqlite v1.62.0`, `github.com/bmatcuk/doublestar/v4 v4.10.4`, `github.com/go-chi/chi/v5 v5.5.0`, `github.com/spf13/pflag v1.1.0`, `golang.org/x/crypto v0.59.0`, `golang.org/x/oauth2 v0.38.0`, `golang.org/x/sync v0.25.0`, `golang.org/x/sys v0.50.0`, `golang.org/x/text v0.44.0`, `google.golang.org/grpc v1.85.0`).
- Harden provider revision reads and receipt-handle sanitization: quote S3 `If-Match` headers per RFC 9110, populate S3 `Head` `VersionId`, split missing-version `404`/`NoSuchVersion` into `source_changed` vs `not_found`, refuse transparently decompressed GCS responses, verify GCS stream length and Castagnoli CRC32C (including valid zero checksums and SDK CRC read errors), and sanitize receipt handles in linear time across JSONL records, SQLite checkpoints, collision observations, and provenance sidecars.
- Align `.goneat/tools.yaml` `goneat` tag to `v0.6.8`, bump CI `golangci-lint` to `v2.15.0`, harden `Makefile` `license-audit` ephemeral `sbom` cleanup against symlinks, and resolve local non-CI `decernor` via `GONIMBUS_DECERNOR_BIN`, `DECERNOR_BIN`, then `PATH` in `make release-anchors-check`.

### Removed

- **Opt-in `-tags gonimbus_libsql` build tag and `github.com/tursodatabase/go-libsql` dependency:** retired because Go `1.26.11` rejects precompiled LTO bitcode sections in `#cgo LDFLAGS` static archives. All builds use pure-Go `modernc.org/sqlite` for local index stores; remote `libsql://` and `https://` index URLs fail closed with `"remote libsql is not supported in this release"`.

### Library API

- Additive: `provider.RevisionHeader` optional interface (`HeadRevision(ctx, key, revision)`) implemented by `pkg/provider/s3` (`(*Provider).HeadRevision`) and `pkg/provider/gcs` (`(*Provider).HeadRevision`) for revision-pinned source metadata lookups without falling back to unversioned `Head`. No breaking changes to the Stable embedded library API.

## [0.5.0] - 2026-11-11

**`durable-index/v0` contract adoption and plan safeguards, `parquet-inventory/v0` ZSTD segments with legacy dual-read and portable relative markers, truthful dot-segment policy and per-run engine provenance, discovered `segments` build scopes and offline `migrate-match-scope`, and Gen-2.1 release ceremony refinements.**

Adopts the `durable-index/v0` contract (`ADR-0017`, `DDR-0004`) across durable
index planning, segment emission, and verification; enforces fail-closed
`scope_loss` refusal on successor durable builds unless an explicit pinned
acknowledgment is supplied; switches durable segment writes to
`parquet-inventory/v0` with `ZSTD` compression (~3.2× smaller segments) while
preserving full dual-read compatibility with existing `0.4.x` (`durable-v2`)
indexes and adding portable relative marker paths; records truthful
`include_hidden: true` durable set identity, `dot_segment_policy`,
`dot_segment_rows`, and per-run `gonimbus_version` / `gonimbus_commit` /
`gonimbus_vcs_modified` provenance; introduces `build.scope.type: segments`
(`ADR-0009`) and offline discovered-scope proposals in
`index migrate-match-scope`; and refines the release ceremony to Gen-2.1.

See [`docs/releases/v0.5.0.md`](docs/releases/v0.5.0.md) for the narrative
walkthrough.

### Added

- Vendor and pin the `durable-index/v0` upstream contract closure
  (`segmented-snapshot/v0`, `coverage-attestation/v0`, `data-artifact/v0`, and
  `durable-index/v0` from `3leaps/crucible` `v0.2.9`) under
  `internal/contracts/durableindex/v0/upstream/` with `pin.json`, offline JSON
  Schema compilation, embedded/filesystem SHA-256 inventory verification, and
  `make contract-fixture-integrity`.
- `pkg/durableindex` package (Experimental) implementing `durable-index/v0`
  `unicode-prefix/v0` plan canonicalization, length-framed
  `durable-index/v0/plan\0` SHA-256 `plan_digest`, parent semantic-containment
  comparison (`baseline_not_compared`, `no_loss`, `loss_acknowledged`,
  `scope_loss`), `index_cutover` receipt verification, `parquet-inventory/v0`
  member writer/reader, physical twin generator, and `R2`/`W1`/`W2`/`W3`
  physical graph verifier.
- `index build` scope-loss safeguards (`--acknowledge-scope-loss-parent`,
  `--acknowledge-scope-loss-plan`, `--acknowledge-scope-loss-by`,
  `--acknowledge-scope-loss-at`) enforcing fail-closed `scope_loss` refusal on
  `--format durable` and `--format both` when a successor plan loses effective
  prefix coverage relative to its verified parent publication (with a structured
  stderr `scope_loss` warning on standalone `--format sqlite`), and recording
  `counts.retained_unobserved_rows` in `gonimbus.index.manifest.v1`.
- `parquet-inventory/v0` ZSTD-compressed segment emission in
  `internal/indexsubstrate` (`DDR-0004` nested `revision`,
  `first_seen`/`last_seen`/`last_changed`, optional `deleted`, 3-level
  revision-bound `enrichments` LIST, and fixed 9-digit `.000000000Z` UTC
  timestamps) alongside same-FD dual-read compatibility with legacy `0.4.x`
  (`durable-v2`) flat Snappy segments.
- Additive slash-normalized relative marker fields (`manifest_rel_path` and
  `segment_rel_dir` in `complete.json`, where `segment_rel_dir` is `"."` in the
  CLI run layout or a layout-dependent relative directory; `complete_rel_path`
  in `latest.json`) alongside primary paths (`manifest_path`, `segment_dir`,
  `complete_path`) so `v0.5.0+` readers prefer local relative resolution for
  copied or relocated index directories while `<= v0.4.7` readers continue
  reading via the primary paths.
- `dot_segment_policy` (`"include"` | `"exclude"`) and `dot_segment_rows`
  (active non-tombstone rows whose `rel_key` has at least one `/`-separated
  segment starting with `.`) in `gonimbus.index.manifest.v1`
  (`counts.dot_segment_rows`) and `gonimbus.index.build_result.v1`.
- Per-run `gonimbus_version`, `gonimbus_commit`, and `gonimbus_vcs_modified`
  build provenance in `gonimbus.index.manifest.v1`, `gonimbus.index.complete.v2`
  (`index-complete.v2.schema.json`), and `gonimbus.index.build_result.v1` via
  `internal/buildinfo.ResolveProvenance`.
- `build.scope.type: segments` compiler (`pkg/scope`, `ADR-0009`) supporting
  `discover.segments` templates and explicit `constraints` segment lists with
  bounded discovery depth (`MaxSegmentsTemplateDepth = 16`), per-level prefix
  (`MaxDiscoveredPrefixesPerLevel = 10,000`), and total compiled prefix
  (`MaxCompiledScopePrefixes = 65,536`) budgets.
- Offline `discovered_scope_proposal` audit field and
  `--propose-discovered-scope` flag on `gonimbus index migrate-match-scope`
  (`classification` values `convertible`, `already_compatible`,
  `already_migrated`, and `refused`) for single mid-path wildcard `include`
  patterns with date-partition or literal segment tails.
- Gen-2.1 release ceremony refinements (`scripts/release-publish.sh` 1+1
  verified download pattern, `--staged-prefix` in `verify-pinned-tag.sh` and
  `release-verify-published-tag.sh`, `set -C` + expected tag-object/commit
  binding in `release-record-anchor.sh`, `<tag>.txt` + 3-line attribution footer
  validation in `release-prepare-tag-message.py`, worktree-aware
  `GONIMBUS_GPG_HOMEDIR` containment, and offline `jq-portability.sh`,
  `release-write-guards.test.sh`, and `release-promotion-recovery.test.sh` test
  suites).

### Changed

- Confirmed-complete durable index builds (`--format durable` and
  `--format both`) now ingest all enumerated keys in scope, including keys with
  `.`-prefixed path segments (`dot_segment_policy: "include"`), and record
  `"include_hidden": true` in `identity.json`, producing a distinct `v0.5.0`
  `index_set_id` (`idx_...`) without implicit cross-version carry-forward from
  `0.4.x` sets that excluded hidden segments.
- Pin `goneat` `v0.6.8` and
  `ghcr.io/fulmenhq/goneat-tools-runner-glibc:v0.5.15@sha256:8c6324556e0e8c951b0ad2225f1cb87fad13445b6dcbc83717ace41c6959608e`,
  and use direct SHA-256-verified `minisign 0.12` archive installation in CI.

### Fixed

- Apply `durableindex.DefaultMaxParquetDecompressedBytes` (`128 MiB` whole-member
  uncompressed byte ceiling) strictly to `parquet-inventory/v0` segments and
  allow `LegacyMaxParquetDecompressedBytes` (`1 GiB` whole-segment uncompressed
  byte ceiling) for legacy `durable-v2` Snappy segments so existing `0.4.x`
  250k-row segments (~164 MiB uncompressed total) read without hitting the
  `parquet-inventory/v0` decompression ceiling.
- Bind `latest.json` discovery to the finally opened snapshot's `set_id` in
  `pkg/indexreader`, and fail closed in `captureVerifiedParent` when
  `latest.json` references a missing `complete.json`.
- Preserve exact discovered prefix and relative-key bytes across durable build
  and compaction, and preserve adopted `complete.v2` marker paths during
  interrupted-publish retry.

### Documentation

- Promote `ADR-0008` (_Storage Strata and Durable-First Bulk State_), `ADR-0009`
  (_Discovered-Segments Build Scope_), and `DDR-0001` (_Index Semantics and
  Representation Parity_) to `Accepted`.
- Update `docs/user-guide/durable-index.md`, `docs/user-guide/index.md`, and
  `README.md` for `durable-index/v0`, `parquet-inventory/v0`, `segments` scopes,
  `migrate-match-scope`, `dot_segment_policy` / `dot_segment_rows`, per-run
  engine provenance, and pinned `gonimbus@0.4` / `gonimbus-0.4` minor-line
  packages.

## [0.4.7] - 2026-11-09

**Machine-readable `version --json`, throttled probe retries, Gen-2 release provenance and registry verification, durable storage architecture ratification, and digest-pinned runner contracts.**

`gonimbus version --json [--extended]` emits single-line machine-readable build
and module provenance (and succeeds in scrubbed `env -i` environments without
`HOME`). Standalone provider `HEAD` and body-compare `GET` probes during
`transfer reflow` retry `provider.ErrThrottled` up to `RetryMax` while releasing
the adaptive concurrency limiter slot before backoff sleeps and reporting each
attempt to `ObserveProviderResult`. Release provenance upgrades to Gen-2 with
pinned signing-subkey verification (`config/release/signing-subkey.txt`),
workflow SHA-256 pinning (`config/release/release-workflow.sha256`), attached
`expected-fingerprints.{txt,ndjson}` release assets, clean-room published
release staging (`make release-stage-published`), post-publication Go proxy /
Homebrew / Scoop registry verification (`make release-verify-registries`), and
public-surface hygiene scanning (`make surface-scan`). Durable storage
architecture docs (`ADR-0007`, `ADR-0008`, `DDR-0001`) and the raw-asset
packaging and `receipt-jsonl-v1` segment-pruning contracts are ratified and
documented.

See [`docs/releases/v0.4.7.md`](docs/releases/v0.4.7.md) for the narrative
walkthrough.

### Added

- `gonimbus version --json` emits a single-line JSON object (`name`, `version`,
  `commit`, `built_at`, `go`, `platform`), and `gonimbus version --json
--extended` (`-e`) adds `os`, `arch`, `gofulmen`, `crucible`, and Go
  `runtime/debug.ReadBuildInfo` provenance (`module_path`, `vcs_revision`,
  `vcs_time`, `vcs_modified`) when present in the binary. `version` now enforces
  `cobra.NoArgs`.
- Gen-2 release provenance and public-surface hygiene tooling (`Makefile` and
  `scripts/`):
  - `scripts/release-workflow-pin.py` (`config/release/release-workflow.sha256`)
    and `scripts/release-workflow-permissions.py` (`check` and `mutations`).
  - `scripts/release-github-preflight.sh` (`make release-github-preflight`)
    verifying the remote GitHub `Tag Publish Protection` ruleset and
    `immutable_releases.enabled == true`.
  - `scripts/release-post-tag-selector.sh` (`make release-post-tag-selector`)
    and `scripts/release-record-anchor.sh` (`make release-record-anchor`)
    binding post-tag ceremony steps to `config/release/signing-subkey.txt` and
    `GONIMBUS_RELEASE_ANCHOR_FILE`.
  - `scripts/release-stage-published.sh` (`make release-stage-published`) for
    clean-room download and full verification of the published immutable GitHub
    Release (16-asset set including `expected-fingerprints.txt` and
    `expected-fingerprints.ndjson`).
  - `scripts/release-verify-registries.py` and
    `scripts/release-verify-registries.sh` (`make release-verify-registries`)
    verifying Go module proxy (`proxy.golang.org`, `sum.golang.org`,
    `pkg.go.dev`), `3leaps/homebrew-tap` `Formula/gonimbus.rb`, and
    `3leaps/scoop-bucket` `bucket/gonimbus.json` (including raw-asset structural
    invariants).
  - `scripts/surface-scan.sh` (`make surface-scan` and `make
surface-scan-release`), `scripts/content-check.py`,
    `scripts/host-path-check.py`, `scripts/surface-canary.py`,
    `scripts/committed_tree.py`, and `scripts/doctor.py`
    (`config/doctor-versions.txt`).

### Changed

- Release tag, manifest signature, and post-tag verification require the exact
  OpenPGP signing subkey pinned in `config/release/signing-subkey.txt` and route
  GitHub CLI calls through `scripts/release-gh.sh` (`GH_HOST=github.com`).

### Fixed

- Standalone provider `HEAD` and body-compare `GET` probe operations in
  `pkg/reflow` (`Execute`, `ProbeHeadWithRetry`) and CLI reflow (`transfer
reflow` collision checks and destination inspection) now retry
  `provider.ErrThrottled` up to `RetryMax` (default 3 retries / 4 total
  attempts) with exponential backoff (`RetryBaseDelay`, default 200ms, capped at
  30s), releasing the adaptive concurrency limiter slot before sleeping between
  attempts and reporting each attempt to `ObserveProviderResult`. Optional
  pre-transfer source `HEAD` in CLI reflow also routes non-404 errors (such as
  exhausted `ErrThrottled`) through `RecordFatalError`.
- CLI startup (`initConfig` in `internal/cmd/root.go`) no longer exits with code
  51 (`Could not find home directory`) when `--config` is not set and neither
  `os.UserConfigDir()` nor `os.UserHomeDir()` resolves (for example under
  `env -i`); explicit `--config <missing-file>` remains fail-closed.

### Documentation

- Ratify `ADR-0007` (`Accepted`, `2026-09-30`), add `ADR-0008` (storage strata
  and durable-first bulk state) and `DDR-0001` (index semantics and
  representation parity), and add `docs/architecture/durable-storage.md` and
  `docs/architecture/canonical-state-conformance.md`.
- Overhaul `README.md` (`### Install`), `docs/user-guide/durable-index.md`,
  `docs/user-guide/index.md`, `docs/security/README.md`, and
  `RELEASE_CHECKLIST.md` to document Homebrew/Scoop/`sfetch` onboarding, the
  raw-asset byte-for-byte packaging invariant, the Windows Scoop `shims\gonimbus.exe`
  vs `scoop which gonimbus` SHA-256 verification distinction, the minor-line
  `gonimbus@0.4` retention rule for `v0.5.0`, the four `receipt-jsonl-v1`
  segment-pruning accounting invariants, and the Gen-2 release ceremony steps.

## [0.4.6] - 2026-11-08

**Forward-compatible advisory control records, faster durable prefix queries, look-alike flag hints, and release provenance hardening.**

`transfer reflow` now skips unknown future control records that carry a
top-level `"advisory": true` marker (outside recognized work, integrity, and
error record families) without incrementing `invalid_inputs`, emitting at most
one `gonimbus.warning.v1` (`REFLOW_ADVISORY_RECORD_SKIPPED`) per distinct type
(up to 16 types, with a single `REFLOW_ADVISORY_WARNING_CAP_REACHED` warning
record if exceeded), and continues without aborting the batch; `content probe`
stamps `"advisory": true` on `gonimbus.content.probe.summary.v1`. Durable
`index query --pattern` stops opening and hashing segments after passing a
literal pattern prefix. The CLI appends actionable hints when
`--profile`/`-p`, `--json` or `--count` is passed to a look-alike subcommand,
and release tooling hardens anchor verification and immutable publication.

See [`docs/releases/v0.4.6.md`](docs/releases/v0.4.6.md) for the narrative
walkthrough.

### Added

- `transfer reflow` skips unrecognized future control records marked with
  top-level `"advisory": true` (outside recognized work, integrity, and error
  record families such as `gonimbus.index.*`, `gonimbus.reflow.*`,
  `gonimbus.error.*`, `gonimbus.operation.*`, `gonimbus.selection.*`,
  `gonimbus.crawl.*`, `gonimbus.content.probe.v*`, and
  `gonimbus.content.head.*`) without incrementing `invalid_inputs`, emits at
  most one `gonimbus.warning.v1` record (`REFLOW_ADVISORY_RECORD_SKIPPED`) per
  distinct skipped type (capped at 16 distinct types per run, followed by one
  `REFLOW_ADVISORY_WARNING_CAP_REACHED` warning record when the scan ends if
  exceeded), and continues processing object work. Known record types
  (`gonimbus.content.probe.summary.v1`, `gonimbus.reflow.input.v1`, and
  `gonimbus.index.object.v1`) are dispatched before the advisory fallback
  regardless of `"advisory"`, and recognized families at an unknown version stay
  refused when `"advisory": true` is set. `content probe` stamps `"advisory":
true` on emitted `gonimbus.content.probe.summary.v1` summary records.
- Unknown `--profile`/`-p`, `--json` and `--count` flags on subcommands with
  different flag names or output contracts (`index build`, `crawl`,
  `transfer reflow`, `index query`, `content head`, `content probe`,
  `stream head`, `stream get`, `stream put`, `inspect-pair` and `inspect`)
  append a one-line hint before printing the usage block.

### Changed

- Release provenance and publication (`Makefile` `release-*` targets,
  `scripts/verify-pinned-tag.sh`, `scripts/release-verify-committed-anchors.sh`,
  and `.github/workflows/release.yml`) now stage tagged
  `gonimbus-minisign.pub` and `release-signing-keys.asc` as release assets,
  verify Decernor against `DECERNOR_EXPECTED_SHA256`, run GPG tag and anchor
  checks inside an isolated temporary `GNUPGHOME` with
  `GIT_NO_REPLACE_OBJECTS=1`, separate `release-upload` from `release-publish`
  (verifying GitHub `immutable: true` after publish), and add `make
release-verify` plus the `release-anchors` CI job.
- Top-level `LICENSE` is now the verbatim canonical Apache License 2.0 text,
  with project copyright and attribution in a standalone `NOTICE` file.
- CI container jobs use digest-pinned `goneat-tools-runner-glibc:v0.5.14`
  (`goneat v0.6.7`, Go `1.26.10`).
- Refresh dependencies: `github.com/go-chi/chi/v5` v5.3.2 to v5.4.0,
  `github.com/go-jose/go-jose/v4` v4.1.4 to v4.1.6, `golang.org/x/net` v0.60.0
  to v0.62.0, `golang.org/x/crypto` v0.57.0 to
  `v0.58.1-0.20261009181718-2f1f834330b2` (pinned to the cooled 2026-10-09
  commit providing the advisory fix while the next tagged release remained
  inside the 7-day cooling window), `golang.org/x/sys` v0.48.0 to v0.49.0,
  `golang.org/x/sync` v0.23.0 to v0.24.0, and `golang.org/x/text` v0.42.0 to
  v0.43.0.

### Fixed

- Durable `index query --pattern <glob>` skips segments whose `MinRelKey` sorts
  strictly after the pattern's literal prefix (without starting with that
  prefix), while still reading segments with inverted bounds
  (`MinRelKey > MaxRelKey`), so narrow prefix queries against multi-segment
  durable snapshots no longer open or hash trailing segments past the matching
  key range.
- `TestEngineProvenanceSidecarLimiterRecovery` gates regular reflow inputs
  behind the initial throttled sidecar call so multi-worker test runs
  deterministically exercise limiter recovery.

### Security

- Update `github.com/andybalholm/brotli` from v1.1.1 to v1.2.7 (`GO-2026-6888`)
  and `github.com/klauspost/compress` from v1.20.1 to v1.20.2 (`GO-2026-6865`).

### Documentation

- Document the `"advisory": true` control-record envelope contract and
  producer/consumer version-skew table in `docs/user-guide/streaming.md`.
- Clarify `inspect`'s default 100-object `--limit` cap (`--limit 0` for
  unlimited listing; `index query --count` for local-index counts) and job
  manifest / `--src-profile` / `--dest-profile` credential selection across
  command help and user guides.

## [0.4.5] - 2026-10-21

**Require Go 1.26.10, and keep stderr for real problems.**

The minimum supported Go toolchain is now `go1.26.10`, to ensure secure
operation. The CLI no longer writes SDK checksum debug lines or usage blocks to
stderr for runtime outcomes. Release tooling takes the release tag only from
`GONIMBUS_RELEASE_TAG`.

See [`docs/releases/v0.4.5.md`](docs/releases/v0.4.5.md) for the narrative
walkthrough.

### Changed

- Build with Go toolchain `go1.26.10`, the minimum supported patch for this
  line, to ensure secure operation. The module selects it by default, and CI
  and release workflows pin `actions/setup-go` to `1.26.10`. The module `go`
  directive stays `1.26.0`; builds below `go1.26.10` are not supported.
- CI runs golangci-lint v2.14.0.
- Release `make` targets read the tag only from `GONIMBUS_RELEASE_TAG`. Every
  `release-*` goal refuses to start while the generic `RELEASE_TAG` is set
  from any source, including an empty value. Targets that download, draft,
  sign, upload or publish require the tag to match `VERSION`, and verify the
  published tag only after that check.

### Fixed

- `content probe` and other commands against AWS S3 no longer print the SDK's
  "Response has no supported checksum" debug line to stderr. gonimbus verifies
  payloads with its own hashing; response validation is unchanged.
- Usage text prints only for invocation errors (unknown flags, invalid values,
  wrong argument counts, missing required flags). Runtime failures, such as a
  probe that completes with errors, return their error and exit code without
  the usage block.

### Documentation

- Reflow terminal receipts describe what `dest_etag` holds for S3, GCS and
  `file://` destinations. On `file://` it is a size, mtime and mode version
  token, not a content digest; use `dest_sha256` for content.
- `index build --json`: the `gonimbus.index.build_result.v1` receipt is a
  standalone document with top-level `type`, `schema_version` and `status`,
  not a `{type, data}` stream record.

## [0.4.4] - 2026-10-20

**Record what each copy wrote, and refuse a listing that ended early.**

Terminal reflow records can now carry what the destination acknowledged for
each write, and `content probe` ends with a summary record and a distinct exit
code for completed runs with object data errors. An index build refuses a
listing page that claims more results without a usable continuation token,
and fails before sealing instead of attesting a partial listing. Durable
builds name the alternatives when they refuse a non-default include, and the
known limits of discovered scope plans are stated. Releases are now built by a
read-only workflow and published through a signed maintainer ceremony.

**Upgrade note:** completed probe runs with object data errors exit **60**,
previously **32**. Scripts that match 32 for that case must change.

See [`docs/releases/v0.4.4.md`](docs/releases/v0.4.4.md) for the narrative
walkthrough.

### Added

- Terminal reflow v1 records optionally carry acknowledged-write SHA-256,
  destination ETag/revision, and known source last-modified. Skips, failures,
  dry runs, and in-progress records do not claim a new destination write.
  `inspect-pair` preserves these upstream claims without changing its scope
  admission or HEAD-based verdict. Unknown and unsafe identifiers are omitted.
  These fields do not establish independent read-back verification.
- `content probe` emits a terminal `gonimbus.content.probe.summary.v1` record
  with task, output, routing, error and byte accounting on handled exits when
  output remains writable. Updated reflow consumers validate this exact control
  type without turning it into object work.

### Changed

- Completed probe runs with object-local data/extraction errors now exit **60**
  (`EXIT_DATA_INVALID`), previously **32**. Provider/infrastructure failures
  remain 32; invalid input remains 40. Typed probe outcomes reach actual process
  dispatch, including cancellation and output failure. Scripts matching 32 for
  mixed data outcomes must migrate. Upgrade producer and consumer together or
  explicitly filter control records for older consumers; use `pipefail` and
  inspect the producer summary, not only the mover's exit status.
- Build with Go toolchain `go1.26.9` (minimum supported patch for this line);
  CI and release workflows pin `actions/setup-go` to `1.26.9`. The module `go`
  directive stays `1.26.0`.
- Refresh dependencies: AWS SDK v2 (S3 v1.114.0), Cloud Storage v1.69.0,
  `google.golang.org/api` v0.300.0, `modernc.org/sqlite` v1.60.1 with
  `modernc.org/libc` v1.77.1, parquet-go v0.32.0, and routine updates.
- CI container jobs use the digest-pinned goneat-tools-runner-glibc v0.5.10
  image (goneat v0.6.4); the local `GONEAT_VERSION` pin is v0.6.4.
- `make lint-cross-os` runs golangci-lint for linux, darwin and windows, and
  CI runs it. Removes platform-only dead code it found, including the unused
  Linux non-pidfd signalling fallback.
- The release notes template carries Release provenance and Install sections,
  because the per-version notes are the GitHub release body. Release preflight
  refuses notes whose Install section lacks the Homebrew, Scoop and
  `go install` commands for the release tag.

### Fixed

- A listing page that reports more results without a usable continuation
  token now fails the listing with `provider.ErrIncompleteListing` instead of
  ending it early. The S3 provider refuses a truncated page with no next token
  or a token that does not advance, and scope and shard prefix discovery
  refuse a missing or repeated token. The crawler also refuses a truncated
  page without a token and a token that repeats within one prefix's listing,
  for any provider, so an index build fails before sealing instead of
  attesting a partial listing or looping on a token cycle.
- The durable and `both` refusal for non-default `build.match.includes` names
  the alternatives: `index migrate-match-scope` for prefix-shaped includes,
  `build.scope` for a wildcard in a middle path segment, and `--format sqlite`
  otherwise.
- A crawler or index build sharing one request budget no longer admits
  requests above the configured `rate_limit` when many workers wait at once.
  A wait that cannot start before the caller's deadline is refused and its
  reservation returned.
- The job registry retries Windows sharing and lock violations reported as
  NTSTATUS codes, as it already did for the equivalent Win32 errors.

### Known limits (stated, not claimed)

- Durable builds accept only the default match include. A wildcard in a middle
  path segment followed by a date-shaped tail can be expressed as a
  `date_partitions` scope; see the durable index guide. Other non-prefix
  patterns, excludes and filters require `--format sqlite`.
- A discovered scope plan is compiled at build time and not compared with the
  parent run. If discovery stops returning a partition, rows under it are
  retained, not tombstoned, but they stay active without a fresh observation
  and the published coverage no longer lists their prefix. The receipt does
  not yet record the compiled plan.

### Security

- The tag-triggered release workflow is read-only. It verifies the signed tag
  against the public pin committed in the tagged commit, builds, and uploads
  the artifacts as a workflow artifact. It no longer creates the GitHub
  Release. All workflows are `contents: read`, pin actions by full commit SHA,
  pin container images by digest, and use explicit runner images. The public
  release identity (tagger, OpenPGP export, minisign public key, fingerprint
  anchors) is committed under `config/release/`, `docs/security/` and `keys/`.
- Release publication is a maintainer ceremony: signed tag creation and push,
  download of the CI workflow artifact for the verified tag, draft release
  from the curated `docs/releases` notes, minisign and PGP manifest signing
  (both required), and promotion only after the draft is byte-verified
  against the local signed set. Remote tag lookups use the GitHub API.
- Update `golang.org/x/net` to v0.60.0 (GO-2026-6603, GO-2026-6610,
  GO-2026-6611, GO-2026-6612, GO-2026-6617) and `go.opentelemetry.io/otel/sdk`
  to v1.45.0 (GO-2026-6505). The temporary dependency-cooling exception for
  x/net (SDR-002) expired before this release and has been removed; the
  dependency gate passes without it.

### Library API

- Add the `provider.ErrIncompleteListing` sentinel for a listing page that
  reports more results without a usable continuation token.
- Add optional `provider.ResultPutter` and `MetadataAwareResultPutter`
  capabilities, with S3 result-bearing unconditional PUT methods. Existing
  error-only interfaces remain callable; providers without the new capabilities
  retain their existing fallback behavior.
- Experimental transfer uploads expose full logical-payload SHA-256 and actual
  payload length after an acknowledged write. `CopyObjectWithReceipt` preserves
  source revision and phase-budget admission while returning write handles and
  source-read timestamps when available. These are transfer receipts, not
  independent destination read-back verification.

## [0.4.3] - 2026-09-11

**Reuse a finished durable inventory instead of listing the bucket again.**

When a durable snapshot is already complete, listing a very large bucket
again is optional — not the path to current custody. v0.4.3 takes exact
custody of that already-complete run and lets you query it under current
acquire and receipt contracts without walking the live object store.
Recrawl remains available; it is not required. Automation can prove which
inventory it used, and snapshot completion time is when that snapshot
finished — distinct from a later hub commit.

See [`docs/releases/v0.4.3.md`](docs/releases/v0.4.3.md) for the narrative
walkthrough.

### Added

- **Custody of an already-complete durable run.**
  `index hub bridge-durable` copies one exact complete durable run into
  current hub custody. No source LIST, no `latest.json`, no overwrite.
  Bridge validation accepts a safe relative coverage prefix with one
  terminal `/` without rewriting historical manifest bytes.
- **Exact durable acquisition.** `index acquire` materializes one named
  index-set and run from a read-only hub handle into a local acquired bundle.
  It does not list the hub or follow `latest.json`.
- **Verified query receipts.** `index query` can emit a typed terminal
  receipt (`receipt-jsonl-v1`) so count/find automation can prove which
  inventory it used and the outcome.
- **Doctor on a named acquired dest.** `index doctor --snapshot-dir`
  inspects that acquired bundle in place and does not fall through to an
  ambient canonical cache of the same set.
- **Pinned durable deltas.** Exact `--index-set`, `--run-id`, and
  `--since-run` / `--proof-through-run` pins for forward deltas without a
  live bucket walk.

### Fixed

- **Truthful snapshot completion time.** Durable completion time is the
  snapshot's completion, not a later hub commit clock.

### Changed

- **CI and contributor goneat pin.** Workflows use
  `goneat-tools-runner-glibc:v0.5.6`. Local bootstrap is goneat `v0.6.0`,
  matching the runner.
- **gRPC v1.83.2.** Indirect `google.golang.org/grpc` for
  GHSA-2v4p-qf9q-27wj (#200). Supersedes the v1.83.1 pin. Hygiene only.
- **x/crypto v0.56.0.** Indirect `golang.org/x/crypto` for GO-2026-6354
  and GO-2026-6355; the temporary `accepted_risk` entries are removed.
  Hygiene only.

### Documentation

- User-guide reuse, acquire, receipt, and downstream-inventory contract on
  `docs/user-guide/durable-index.md`.
- Operator framing: reuse a finished durable inventory first; recrawl is
  optional.

## [0.4.2] - 2026-08-13

**Library reflow is the data plane, and object-store copies admit source and dest independently.**

v0.4.2 makes the library record-stream engine (`pkg/reflow`) the execution home
for live copies: concurrent workers, memory admission, collision and durability
handling, provenance sidecars, S3-compatible positional sources, and budgeted
partitioned work live in the engine. The CLI is an adapter (ADR-0006). A
standing dual-path parity gate holds engine and CLI-pool behavior together.

Object-store and heterogeneous copies now admit the source-read and dest-write
phases independently. Dest work can run above source under a recorded,
pool-realizable ceiling (default 2× effective) without raising the operator
`--parallel` request. Memory, file-descriptor, IfAbsent, and throttle clamps
still bind. Connection pools follow the already-admitted N across parallel
verbs.

As in v0.4.0 and v0.4.1, the durable-v2 format is a full-fidelity **internal
render** for trusted operator and pipeline use — **not** a reduced-trust,
de-identified, or third-party publication format. Content digests carried by
durable manifests and segments are **content-integrity / tamper-evidence**
checksums, not statements of author authenticity or provenance. SQLite remains
a first-class compatibility path (`--format sqlite` / `--format both`).

See [`docs/releases/v0.4.2.md`](docs/releases/v0.4.2.md) for the narrative
walkthrough.

### Library API

- **Additive (Stable `pkg/provider`):** `ConnectionPoolPolicy` and
  `ResolveConnectionPool(admittedN int)` map already-authorized concurrent
  provider work to HTTP idle-retention and per-host connection caps
  (`MaxIdleConnsPerHost` / `MaxConnsPerHost`). Numbers-only: no shared client,
  no process-global transport mutation. `admittedN < 0` is rejected; `0` and
  `1` leave SDK defaults; `admittedN >= 2` sets both fields to `admittedN`
  (including large pass-through values). Library and CLI adapters must resolve
  engine defaults before calling. Does not claim field throughput.
- **Added (compatible): provider conditional-write capability declaration.** New
  `provider.ConditionalWriteCapabilities` descriptor and
  `provider.ConditionalCapabilityReporter` interface let a destination provider
  declare which conditional-write predicates it honors atomically — `IfAbsent`,
  `IfMatchETag`, and `ConditionalMultipartCompletion`. The built-in S3 and file
  providers declare If-Match support (S3 also conditional multipart completion);
  GCS declares IfAbsent only. The reflow engine now validates source-newer
  overwrite support against this declaration instead of inferring it from
  `ConditionalPutter` presence, so an IfAbsent-only conditional provider is
  refused before any read or destination mutation. Additive: existing embedders
  that do not implement the reporter are treated as unable to prove If-Match and
  are refused fail-closed by `overwrite-if-source-newer`, matching the prior GCS
  refusal.
- **Added (compatible): source-revision reads.** `provider.ObjectSummary` now
  carries an optional opaque provider-native `Revision`, and the new
  `provider.SourceRevision` and `provider.RevisionGetter` contracts let callers
  request exactly an admitted version or generation. Providers that cannot
  enforce a replay validator need not implement the optional interface.

### Added

- **Concurrent execution in the library reflow engine.** The `pkg/reflow`
  record-stream runner now executes objects on a bounded worker pool honoring
  the resolved concurrency ceiling, with per-destination-key arbitration moved
  into the engine (concurrent same-key workers serialize; each established
  destination key gets exactly one durable observed-mark and one conditional
  create). Live stdin `gonimbus.reflow.input.v1` copies with `s3://` sources and
  an object-store destination dispatch to the engine again — the v0.4.1
  dispatch narrowing (#159) is removed — behind a standing behavioral parity
  gate: a same-input dual-path harness (copy-heavy and skip-heavy),
  interruption/resume evidence measuring exactly-one-land per object against a
  real checkpoint store, and a flag-coverage matrix proving every flag's
  disposition on each execution path. File destinations, file-tree sources,
  GCS positional sources, `index.object.v1` stdin, quarantine collision
  mode, `--preserve-mode`, and non-default `--on-source-failure` still
  report `execution_path: cli-pool`.
- **Dispatch transparency.** Run and summary records carry `execution_path`
  (`engine` | `cli-pool`) on both paths; requested (`parallel`), resolved
  (`concurrency_ceiling_effective`), and observed (`concurrency_max_active`)
  concurrency remain separate fields. Requested is reported as operator
  intent; both paths execute under, and truthfully report, the normalized
  effective ceiling and the observed maximum.
- **`--memory-budget` for transfer reflow** (config key `memory_budget`,
  declared in the config schema). States the memory governing transfer retry
  buffering and concurrency sizing — not total process memory — as a size
  string (e.g. `8GiB`). Bounded to 64 MiB–4 TiB with invalid values refused
  before any provider construction or destination mutation; budgets above the
  detected memory limit are clamped to it and recorded as
  `operator_clamped_to_limit`; when detection is unavailable the operator value
  is authoritative. The resolved budget persists across `--resume` and
  `--resume-run`.
- **Memory admission ledger.** Copy buffer bytes are reserved from the
  effective budget before the concurrency token and before any provider action,
  using the allocator's arithmetic (known size reserves
  `min(size, retry_buffer_cap)`; unknown size reserves the cap). Admission is
  FIFO with no head-of-line starvation, cancellable, and released exactly once
  on every terminal path. New pressure fields `memory_reserved_peak_bytes`,
  `memory_reservation_waits`, and `memory_reservation_wait_ms` report where a
  run waited on admission; the effective ceiling remains the conservative
  startup arithmetic (`budget ÷ retry_buffer_cap`) and is not raised by
  observed pressure.
- **Memory resolution fields in run and summary records.**
  `memory_limit_bytes`, `memory_limit_source`, `memory_budget_requested_bytes`,
  `memory_budget_effective_bytes`, `memory_budget_source`, and
  `retry_buffer_cap_bytes` record the arithmetic behind a memory-derived
  ceiling. Fields are omitted when the ceiling was not memory-resolved.
- **Time-averaged occupancy.** `concurrency_time_avg_active` reports
  limiter-active provider-operation-seconds over the run's execution window.
  Both execution paths reset the window immediately before emitting the run
  record, so setup and preflight are excluded identically; the run record's
  startup sample is `0` and the summary value is the completed-run diagnostic.
- **Provenance sidecar emission in the library reflow engine.** Per-object
  `gonimbus.provenance.v1` sidecars are now written by the `pkg/reflow`
  record-stream runner (previously the command worker pool only). An enabled
  `--provenance sidecar` run dispatches to the engine, which is the sole
  provenance authority: it validates the plan before any read or mutation,
  writes the sidecar inside the same per-destination-key section as the land —
  so a successfully written sidecar describes the same operation as the final
  object under same-key fan-in (a failed replacement write leaves the prior,
  now-stale, sidecar; it is corrected only when a later re-drive lands in a
  repairing recovery-matrix row, and under warn or the non-repairing rows it
  requires operator action) — routes the sidecar PUT through the concurrency/AIMD
  limiter, and authors the run-record provenance echo. A sidecar is written only
  for a landed object (including overwrite and source-newer re-land) and a
  duplicate skip. Under `--provenance-on-write-error fail` a sidecar write
  failure reports `failed`/`provenance.write_failed` and is never acknowledged
  complete; an enabled live run requires a callable sidecar object-putter before
  any effect. Byte-identical sidecar content across the engine and command paths
  is held by a standing dual-path parity gate.
- **S3-compatible positional sources on the engine.** Positional S3 source
  shapes that previously stayed on the command path now execute on the
  record-stream runner with the same concurrency, admission, and durability
  contracts as engine stdin live copies. GCS positional sources remain on the
  CLI-pool path in this cut.
- **Independent source and dest copy admission** (#191). Source-read and
  dest-write no longer share one global permit for the whole Get→Put. A
  phase-split `CopyGate` issues per-domain permits on both execution paths;
  dest work can proceed while source reads are still in flight. Dest occupancy
  may exceed the `--parallel` request up to the recorded dest ceiling (#192).
  Memory, FD, IfAbsent, and throttle clamps still bind. Optional
  `gonimbus.reflow.object_path_stage_stats.v1` records per-domain occupancy as
  a diagnostic, not a throughput claim.
- **Dest-biased dest cap** (#192). Dest-domain admission tracks twice the
  adaptive `current` (source stays at `current`), hard-clamped to a recorded,
  pool-realizable dest ceiling of twice the effective ceiling (default
  `dest_domain_multiplier` 2). The dest phase can admit more work without
  raising the source-read permit or the operator `--parallel` request. Run
  records carry the dest multiplier and dest-domain ceiling so connection
  pools size to the same bound. Honesty checks assert that recorded dest
  policy, not a hard-coded factor.
- **Index-family provider connection pools follow admitted concurrency.** Index
  build (engine + SQLite crawl path), standalone crawl, and index enrich-with-head
  construct S3/GCS sources through `provider.ResolveConnectionPool` using resolved
  crawl concurrency or enrich `--parallel` (default 32). Scope-preview and hydrate
  remain intentional SDK-default constructions. No field-throughput claim.
- **Remaining parallel cmd construction pools follow admitted concurrency.**
  Non-reflow transfer source/dest (composite `C+L` / `C+2L` on source; dest `C`),
  content head/probe (`N` or `N+1` when a prefix/glob enumerator can LIST on the
  same client), and tree traversal (`treeParallel` when `--depth > 0`; depth 0
  stays SDK-default) exact-assign pool knobs through `provider.ResolveConnectionPool`.
  Overflow on composite formulas refuses construction. No field-throughput claim.
- **Stale index set-authority lease detect and reclaim.** Index jobs detect a
  stale set-authority lease and reclaim it so a later holder can proceed
  instead of blocking behind a dead lease.
- **Durable index crawl across parallel journal lanes** (#182). Durable
  `index build` crawl can write independent journal lanes in parallel on
  multi-entry crawl plans and still publish a single consistent durable
  snapshot. Matcher-derived single-entry plans stay single-lane.
- **`index jobs plan-stalled` / `recover-stalled`** (#185). Managed index
  jobs can plan and recover a stalled holder: `plan-stalled <job_id>` reports
  the recovery action without mutating authority; `recover-stalled <job_id>`
  is dry-run by default and mutates only with `--confirm`.

### Changed

- **Concurrency configurations normalize to one invariant**
  (`1 ≤ floor ≤ initial ≤ effective ≤ requested`) across the CLI, the library
  runner (including the documented zero-value config), and direct limiter
  construction: pool size, limiter behavior, and records derive from the same
  normalized config; throttle recovery can never exceed the reported effective
  ceiling; fixed (non-adaptive) partial configs run at the ceiling they report.
- **Strict terminal checkpoint acknowledgement on both execution paths.** A
  completed copy or collision-skip decision is never acknowledged with its
  success status when the checkpoint store cannot durably record it: the
  object reports `failed` (reason `checkpoint.write_failed`) and the run exits
  non-zero; resume against a healthy store converges without double-landing.
  Auxiliary arbitration-state write failures warn (typed
  `REFLOW_ARBITRATION_STATE_WRITE_FAILED`) and continue on both paths.
  `--on-collision overwrite-if-source-newer` now executes on the engine for
  object-store destinations; quarantine remains CLI-pool-routed. Both paths
  use this same strict terminal acknowledgement.
- **Keyed durability for partitioned reflow.** Live partitioned-prefix runs now
  persist source-revision-bound admissions before selection, persist an outcome
  for every admitted object and a deterministic work-unit key before handoff,
  and mark lane EOF only after clean enumeration. Reflow checkpoints and
  work-unit terminal acknowledgement commit atomically; resume reconciles by
  work-unit key before mutation. On resume, a changed source is refused as
  `source_changed`; a fresh non-resume run supersedes that source slot instead.
  Replay without an enforceable provider revision is refused as
  `replay_unverifiable`.
- **The memory limit binds to the lowest detected candidate.** Container/cgroup
  limit, explicit runtime limit (`GOMEMLIMIT`), and detected physical RAM are
  all probed and the lowest positive value binds, with its source recorded — an
  explicit runtime limit may tighten the bound but never authorizes exceeding a
  lower known one. Physical-RAM detection is new (macOS `sysctl`, Linux
  `meminfo`, Windows `GlobalMemoryStatusEx`); previously an undetected
  container limit fell through to a runtime-or-default resolution that could
  not see host memory at all. The fallback source label is now
  `detection_unavailable` (was `conservative_default`), and it still resolves
  to the conservative default rather than assuming host capacity.
- **The per-copy retry-buffer cap shrinks to the memory budget** instead of the
  budget being raised to the 16 MiB retry-buffer floor. On hosts whose detected
  limit is below that floor, the run no longer admits buffering above the
  limit; objects larger than the resolved cap spool rather than buffer. The
  resolved cap is reported as `retry_buffer_cap_bytes` and shared by the
  records and the copy-path allocator.
- **Object-store provenance sidecar roots are constrained to the destination
  bucket for GCS as well as S3.** A cross-bucket object-store mirrored root is
  refused before any I/O: the sidecar is written through the destination's
  bucket-bound handle, so a cross-bucket root could otherwise render a
  `provenance.uri` naming a bucket the object was never written to. A same-bucket
  GCS mirrored root now honors the sidecar-root prefix — previously a GCS
  mirrored root fell back to adjacent placement and silently ignored the root.
- **Set-authority lease is dropped when its holder completes**, so a finished
  index job does not leave a live lease that blocks the next writer.
- **Concurrency guide: pool follows admitted concurrency on parallel verbs.**
  `docs/user-guide/concurrency-and-throughput.md` no longer describes transport
  pool sizing as reflow-only. It documents construction from admitted N across
  index/crawl/enrich, transfer, content, tree, and reflow; intentional
  SDK-default single-shot paths; the Stable `ResolveConnectionPool` library
  entry; and that pool policy is not a field-throughput claim.

### Fixed

- **Failed-copy checkpoints record the specific failure reason.** On the
  record-stream engine path, a failed collision now persists the same specific
  reason on the durable checkpoint, the error event, and the emitted record
  (e.g. `collision.exists.duplicate` or `collision.exists.conflict`) rather
  than the coarse error class on the checkpoint. `error_code` still carries the
  class and the sanitized cause is retained, so a resume reading the checkpoint
  sees the reason a consumer saw on the record.
- **File destinations publish IfAbsent landings atomically** (#190). The file
  provider stages the object and publishes with a no-replace link, so a hard
  interrupt mid-write does not leave a visible truncated final at the
  destination key. Experimental savepoint elision
  (`GONIMBUS_REFLOW_ELIDE_RAW_EXEC_SAVEPOINTS`) stays default off and is not a
  recommended production control.
- **Generated run and event identifiers stay unique under a coarse clock.**
- **An exited managed process reads as finished**, and lease acquisitions are
  identified by entropy rather than colliding on a reused pid.

### Known limits (stated, not claimed)

- Reflow interruption guarantees cover in-process cancellation with in-flight
  work; hard process-kill crash windows and concurrent multi-process runs
  sharing one checkpoint root are not claimed (run one transfer per checkpoint
  at a time).
- On Windows the file-descriptor probe leaves no usable headroom, so the FD cap
  binds at 1 and serializes copies regardless of `--parallel` or the memory
  budget. The clamp is reported truthfully (`resource_capped:fd`); a
  Windows-representative descriptor probe is tracked for a later
  transfer-concurrency slice.
- Experimental `GONIMBUS_REFLOW_ELIDE_RAW_EXEC_SAVEPOINTS` remains default off.

### Documentation

- Added this v0.4.2 release page and refreshed rolling release notes.
- Bumped version to `0.4.2` (`VERSION`, `.fulmen/app.yaml`, embedded identity,
  `internal/buildinfo/VERSION`).
- Updated the current-release README pointer.
- Concurrency guide documents pool construction from admitted N across parallel
  verbs and dest-biased source/dest admission
  (`docs/user-guide/concurrency-and-throughput.md`).
- User guide documents `index jobs plan-stalled` / `recover-stalled`.
- Library-consumer notes name the Stable `pkg/provider` additive surfaces and
  Experimental `pkg/reflow` growth.

### Development

- Checkpoint-scale throughput profiles, producer-path report control, and
  object-store harness hardening remain measurement-only (non-CI). They are
  not product throughput claims.
- Role checklists gained gate-integrity and public-surface items; role prompts
  validate against the vendored schema.
- Dropped scheduling-dependent ledger pressure from the reflow parity gate so
  the dual-path harness does not fail on scheduler jitter.

## [0.4.1] - 2026-07-18

**SQLite independence for the durable index, and memory-bounded streaming
publication.**

v0.4.0 made the durable index the default build format. v0.4.1 completes the
operator story around it: the durable-only default no longer needs an
`index.db` for everyday local work, and `index build` publishes durable
snapshots through a streaming path that never materializes the full row set in
memory. SQLite remains a first-class compatibility path (`--format sqlite` /
`--format both`) for the surfaces that still require it.

As in v0.4.0, the durable-v2 format is a full-fidelity **internal render** for
trusted operator and pipeline use — **not** a reduced-trust, de-identified, or
third-party publication format. Content digests carried by durable manifests
and segments are **content-integrity / tamper-evidence** checksums, not
statements of author authenticity or provenance.

### Added

- **Durable-native `index query`** — format-aware library reader seam
  (`pkg/indexreader`, Experimental) scans durable segments natively with no
  ephemeral SQLite bridge; plain query streams verified JSONL as rows arrive.
  Marker-authoritative `sqlite-v1` / `durable-v2` dispatch with same-open /
  same-bytes digest verification. `query --since-run` fails closed on
  `durable-v2` (use `--format sqlite` or `both`).
- **Machine-stable build receipt and pinned-run handoff** — `index build --json`
  emits a terminal `gonimbus.index.build_result.v1` receipt (status, requested
  and committed formats, full set/run/scope identity, counts, durable
  `manifest_sha256`) so automation hands off the exact committed snapshot
  without list heuristics. Pinned durable query via `--index-set` + `--run-id`
  opens the run complete marker and never consults `latest.json`.
- **Format-aware `index list`, `stats`, and `doctor`** — local inventory and
  diagnostics work for durable-only sets with no `index.db`. `doctor` inspects
  the SQLite and durable substrates independently so a broken durable marker
  stays discoverable and reports unhealthy.
- **Durable `index enrich-with-head`** — HEAD enrichment for durable-only sets
  under an OS-level exclusive write lease; prior segments stay immutable and
  unobserved keys are never tombstoned.
- **Managed durable build execution** — `index build --background` runs a
  managed durable build via canonical effective invocation and exact
  child-process replay, with deduplication, leases, recovery, terminal
  receipts, and job log/API surfaces. Credential-bearing, signed, and metadata
  invocation material is rejected before persistence.
- **Whole-set garbage collection** — `index gc --dry-run` (`--max-age`,
  `--keep-last`, optional `--json`) produces a deterministic, format-aware plan
  that groups SQLite and durable artifacts by full index-set identity and
  retains conservatively when safety cannot be proven. Leased execution and a
  canonical SQLite authority binding land alongside the planner (ADR-0007).
- **`index migrate-match-scope`** — fail-closed migration of prefix-shaped
  `build.match.includes` (literal prefix + terminal `/**`) into explicit
  `build.scope` `prefix_list`, with LIST-plan equality and an independent
  LIST-reachable projection proof. Exclusive emit publishes via hard-link-only
  (no in-place replacement); `--force` uses atomic rename.
- **Streaming durable publication** — `index build` publishes durable snapshots
  by compacting sealed journals against the verified parent through a
  spill/merge current-state source and a streaming segment-set writer, so the
  full row set is never materialized in memory. The row / artifact / digest
  contract is identical to the prior materialized path. Merge-workspace and
  single-record ceilings are finite, operator-tunable budgets (CLI flag > env >
  app config > built-in default; 16 GiB workspace / 16 MiB record defaults);
  invalid budgets refuse with typed errors before any crawl or side effect, and
  exhaustion refuses fail-closed with no authority advance. `--format both`
  publishes durable as canonical with a per-run SQLite parity-verification
  projection. Sealed journals carry a tamper-evident content digest and the
  canonical crawl-prefix plan; `latest` advance is CAS-guarded. Streaming
  segment progress and workspace peak/ceiling diagnostics render on stderr
  (counts and sources only; best-effort, never fails a build).

### Changed

- `index build` on the durable path now executes through the streaming
  publication engine instead of materializing the compacted row set. Emitted
  rows, segment artifacts, manifests, and digests are unchanged; the difference
  is bounded memory during publication.

### Fixed

- **`transfer reflow` stdin live copies honor `--parallel` again:** for stdin
  `gonimbus.reflow.input.v1` streams with a cloud destination and default
  collision handling, live (non-dry-run) execution routes through the CLI
  worker pool so object copies run concurrently. From v0.3.5 through v0.4.0
  that shape used the library record-stream engine, which executed objects
  serially while the run record still reported the requested `--parallel`
  value (materially slower multi-object runs). Dry-run continues on the
  library engine. Library engine concurrency is a follow-on.

### Development

- Documented a finding-driven gosec G101 triage and inline `#nosec` convention
  in `docs/development/ci.md` (no Go-source suppressions, no scanner-config
  allowlists).
- Added an on-demand, measurement-only reflow throughput/concurrency harness
  (`make test-reflow-throughput`, non-CI) with supervised smoke, saturation,
  checkpoint, and full-pipe profiles, strict telemetry/parity/sterility
  assertions, and a small-scale relative gate (absolute-envelope validation
  remains a deferred BYO-cloud follow-on).

## [0.4.0] - 2026-07-09

**Durable index format is now the default.**

v0.4.0 is the index-substrate epoch: segmented immutable durable indexes
(journals → Snappy-Parquet segments → internal manifests → hub markers) become
the default `index build` artifact, with SQLite retained as an explicit
compatibility path. The release closes the multi-release durable substrate and
operator-usability arc, including dual-format parity, hub export/hydrate for
`durable-v2`, hub visibility, scoped dual-format builds with faithful coverage,
and stderr progress for multi-minute durable builds. See
[`docs/releases/v0.4.0.md`](docs/releases/v0.4.0.md) for the narrative
walkthrough.

### Added

- **Durable index substrate:** crawl journals, compaction, immutable segment
  writer, publication gate (sealed journal → coverage → segments → manifest →
  complete → latest), durable build engine (`pkg/indexbuild`), boundary render
  guard, and parent-chain reachability for internal manifests.
- **Dual-format index builds:** `index build --format durable|sqlite|both` with
  shared observation for dual-format parity comparison.
- **Parity and delta comparators:** old-vs-new projection-v1 compare (LIST
  fidelity) and durable snapshot-to-snapshot temporal delta; compare results
  carry an explicit `projection_semantics` block stating what green parity
  certifies and does not certify.
- **Format-aware hub export and hydrate:** hub commit markers distinguish
  `sqlite-v1` and `durable-v2`; unknown formats reject; durable paths verify
  manifest and per-segment digests before trust.
- **Hub run format visibility:** `index hub` surfaces per-run formats; latest
  pointer reads are bounded and semantically validated for delete authority.
- **Scoped durable / both builds:** `build.scope` (explicit LIST prefix plan)
  is allowed under durable and `--format both`, with fail-closed set-equality
  between crawl-plan prefixes and coverage attestations (no silent roll-up).
- **Durable build progress:** multi-minute durable builds emit crawl `progress:`
  lines and a segmenting-tail `phase=segmenting segment=k/N rows=…` on stderr
  without changing artifact bytes.

### Changed

- **Default build format is durable:** `index build` defaults to durable-v2
  snapshots under the segment cache. SQLite remains available via
  `--format sqlite` or dual-format `--format both`.
- **Export default is auto:** `index export --format auto` prefers a local
  durable snapshot when present, otherwise sqlite-v1, without requiring
  `index.db` for durable export.
- **Default segment packing:** target rows per segment is 500k (packing lever;
  not operator-facing configuration in this cut).
- **Resume remains SQLite lifecycle:** printed `index build --resume-run <id>`
  still reaches the checkpoint resume path under the durable default when
  `--format` is omitted.

### Compatibility

- Existing SQLite `index.db` files are not rewritten, migrated, or invalidated.
- Local SQLite-bound consumers and inventory: `index query`, `enrich-head`,
  `stats`, most `doctor` paths, **`index list`**, and **`index gc`** still
  require an `index.db`. Under the durable default a plain build produces no
  `index.db`, so durable-only index sets are not yet visible to `list` / `gc`
  ("No indexes found"). Build with `--format sqlite` or `both` during the
  transition if you need those local workflows or local enumeration. Durable
  hydrate restores manifest + segments, not `index.db`.
- Durable-v2 artifacts in this release are a full-fidelity **internal render**
  for trusted operator workflows. They are not a reduced-trust / de-identified
  publication format, and a durable hub export is not a disclosure-controlled
  share format.

### Documentation

- Added this v0.4.0 release page and refreshed rolling release notes.
- Updated the current-release README pointer for the durable default.
- Added operator guide [`docs/user-guide/durable-index.md`](docs/user-guide/durable-index.md)
  covering durable-default workflow, dual-format parity semantics, durable-delta
  compare, hub round-trip, SQLite-bound `list`/`gc`, segment packing defaults,
  and internal-render boundary framing.
- Expanded Local Index user guide (list/gc caveats, compare commands, hub export
  dual-format scale story) and index-build mental model for multi-format output.
- Expanded library-consumer guidance for `pkg/indexbuild`, hub markers, and
  consumers that assumed every build produces `index.db`.
- Refreshed architecture notes for durable-default (no longer experimental-only)
  and compare projection semantics.

## [0.3.7] - 2026-07-05

**Operational data root overrides and repository-local state guardrails.**

v0.3.7 gives operators a single supported way to relocate Gonimbus operational
state away from the platform default app-data directory. `GONIMBUS_DATA_DIR`
sets a one-process data root, `data_root` sets the same root in config, and the
existing operational-state surfaces now resolve through that shared root instead
of each choosing their own local path. The release also fails closed when a
resolved data root would live inside a git working tree, regardless of source.
See [`docs/releases/v0.3.7.md`](docs/releases/v0.3.7.md) for the narrative
walkthrough.

### Added

- **App-wide data root override:** `GONIMBUS_DATA_DIR` controls the operational
  data root for index databases, index-build job records, server job defaults,
  and operation checkpoints. `GONIMBUS_DATA_ROOT` remains accepted as an
  environment alias.
- **Persistent config key:** `data_root` can be set in Gonimbus config for a
  durable relocation. `data_dir` remains accepted as a compatibility alias.
- **Doctor visibility:** `gonimbus doctor` reports the resolved data root,
  source, and writability/creatability status so operators can verify a runtime
  environment before a crawl, index build, or transfer.

### Changed

- **Single resolver for operational state:** indexes, index-build jobs, server
  job defaults, and operation checkpoints now use the same data-root resolver.
- **Platform defaults remain automatic:** when no override is set, Gonimbus uses
  the platform app-data location, honoring `XDG_DATA_HOME` where the platform
  config layer does.
- **Local-state permissions tightened:** app-data directories and runtime state
  files are created with owner-only permissions where Gonimbus controls the
  path.

### Fixed

- **Repository-local state rejection:** resolved data roots inside a git working
  tree are rejected before state is created, regardless of source, including
  paths that enter the repository through symlinks.

### Documentation

- Added this v0.3.7 release page and refreshed rolling release notes.
- Documented data-root precedence, no-auto-migration behavior, off-host storage
  caution, and repository-local path rejection in the index user guide.
- Updated README environment-variable examples and the current-release pointer.

## [0.3.6] - 2026-07-04

**Incremental index top-ups and query-time forward deltas.**

v0.3.6 focuses on steady-state indexing for large object stores. `index build
--since <timestamp>|auto` lets recurring builds narrow provider enumeration
when the manifest has a date-partitioned scope, and `index query --since-run
<run_id>` lets downstream consumers read the current objects first seen or
changed after a completed run. The release also hardens index timestamp storage
and schema-v8 migration behavior so the new delta surface fails closed instead
of guessing across older run history. See
[`docs/releases/v0.3.6.md`](docs/releases/v0.3.6.md) for the narrative walkthrough.

### Added

- **Incremental index builds:** `index build --since <timestamp>|auto` narrows
  date-partition scope before provider LIST when possible, then applies a
  last-modified ingest filter. `--since auto` derives its watermark from the
  latest successful run in the same IndexSet and falls back to full enumeration
  with a warning when the watermark cannot be resolved safely.
- **Since-plan telemetry:** since builds emit structured planning output that
  tells operators whether enumeration reduction was applied, partially applied,
  or unavailable, plus per-prefix `added` / `changed` / `unchanged` counts.
- **Query-time forward deltas:** `index query --since-run <run_id>` emits the
  current active rows first seen or meaningfully changed after a successful run
  in the same IndexSet. The output keeps the existing
  `gonimbus.index.object.v1` record shape and adds optional delta fields such
  as `change_kind`, `first_seen_run_id`, and `last_changed_run_id`.
- **Index schema v8:** object rows now persist `first_seen_run_id` and
  `last_changed_run_id` alongside the existing run and timestamp metadata.

### Changed

- **Scoped since builds remain not-full-coverage:** since builds skip
  soft-delete because they do not prove absence outside the narrowed listing
  plan. Periodic full-coverage audit builds remain the deletion-detection path.
- **Timestamp storage compatibility:** index database timestamp storage is now
  normalized to a fixed-width UTC text form that is preserved by both the
  default SQLite driver and the optional `gonimbus_libsql` build. CLI and JSON
  output timestamps remain unchanged, but users who query `index.db` directly
  may see internal timestamp fields stored with a `+0000 UTC` suffix instead of
  `Z`. Existing RFC3339/RFC3339Nano stored values remain readable and are
  migrated automatically.

### Fixed

- **Since-run guardrails:** `--since-run` validates that the boundary run is
  known, successful, in the same IndexSet, and comparable by stored run
  ordering rather than by lexicographic run ID sorting.
- **Migration honesty:** indexes migrated from earlier schemas reject
  pre-baseline `--since-run` boundaries instead of returning a confident delta
  that cannot distinguish added from changed rows.
- **Change-predicate parity:** SQL persistence of `last_changed_*` is guarded
  against drift from the Go object-row change predicate, including timestamp
  equivalence cases.
- **libsql parity:** optional `gonimbus_libsql` builds preserve the same
  timestamp storage and migration behavior as the default pure-Go SQLite path.

### Documentation

- Added this v0.3.6 release page and refreshed rolling release notes.
- Updated steady-state index guidance for `--since`, `--since auto`,
  enumeration-reduction signals, scoped-build deletion limits, steady-state
  cadence, `--since-run` downstream delta flows, and the deliberate absence of
  `--at-run` point-in-time queries.
- Updated the current-release README pointer for incremental index operations.

## [0.3.5] - 2026-07-02

**Multipart export and reflow for large objects, the migrated Experimental
reflow engine, and hardened probe/error paths.**

v0.3.5 makes the large-object path practical across the workflows operators use
for reorganization: `index export` and `transfer reflow` now share the same
multipart upload primitive and can cross the >5 GiB single-PUT boundary. The
release also completes the v0.3.4 `pkg/reflow` migration for the stdin reflow
subset, so that CLI path now runs through the Experimental embeddable engine
instead of a CLI-only implementation. Error handling is tightened around
content-probe terminal records and throttled provider probes. See
[`docs/releases/v0.3.5.md`](docs/releases/v0.3.5.md) for the narrative walkthrough.

### Library API

- **Changed (Experimental):** `pkg/reflow` now owns the migrated stdin reflow
  execution subset, including metadata planning, dry-run planning, record-stream
  copy execution, collision decisions, adaptive concurrency, and typed run /
  summary records. The package remains **Experimental** per
  [`docs/api-stability.md`](docs/api-stability.md); there are no Stable library
  API breaks in this release.

### Added

- **Multipart upload primitive shared by reflow and index export:** large
  provider writes now use multipart upload after the default threshold, with
  bounded part sizing, abort-on-failure cleanup, and conditional completion for
  IfAbsent-capable destinations.
- **`index export` large-artifact support:** exported hub artifacts, including a
  large `index.db`, can be written to S3-compatible hubs through multipart upload
  instead of failing at the provider's single-PUT limit.
- **`transfer reflow` large-object support:** reflowed objects can use multipart
  upload through the shared transfer primitive, while retaining collision policy,
  metadata, storage-class, and provenance behavior.
- **GCS capability-matrix coverage:** the reflow engine now has GCS-shaped
  capability fixtures proving that provider-agnostic gating handles GCS
  destination semantics.

### Changed

- **CLI-as-adapter reflow path:** stdin `transfer reflow` records for the
  migrated subset now route through `pkg/reflow`, while unsupported forms stay on
  the legacy path until later migration work.
- **Multipart dedup posture:** multipart-form ETags are never treated as blind
  byte equality for collision decisions; size/ETag verification records keep the
  comparison explicit.

### Fixed

- **Content-probe terminal error preservation:** `content probe` now recognizes
  `gonimbus.error.v1` input records as already-terminal records, re-emits them
  without minting an `INTERNAL` wrapper, and preserves retryable `TRANSIENT`
  codes.
- **Content-probe error sanitization:** content-probe error messages now use the
  same provider-error sanitizer as reflow, and parser diagnostics no longer
  carry raw input JSONL lines forward in `details.input`.
- **Throttled probe retry:** standalone reflow probe operations now retry
  throttled HEAD/body-compare attempts through the adaptive limiter before
  falling back to the existing per-object failure behavior when the bounded retry
  budget is exhausted. The checkpoint/resume classifier boundary is unchanged.

### Documentation

- Added this v0.3.5 release page and refreshed rolling release notes.
- Added operator guidance for large `index export` and `transfer reflow`
  multipart writes, including scratch/local-disk planning, multipart ETag
  posture, and provider lifecycle cleanup for incomplete multipart uploads.
- Updated the current-release README pointer for multipart and embeddable-engine
  operator notes.
- Clarified that manifest `path_template` supports a full-source-key
  placeholder, distinct from `transfer reflow` rewrite templates.

## [0.3.4] - 2026-06-27

**Google Cloud Storage as a first-class source and reflow destination, plus the
library-exposure foundation for the embeddable reflow engine.**

v0.3.4 widens the provider matrix beyond S3 and `file://` for the first time: GCS
(`gs://`) is now a first-class crawl/inspect source and `transfer reflow`
destination, riding the existing provider-dispatch seam and the same adaptive-
concurrency and IfAbsent-capability model documented for S3. This release also
lands the structural groundwork for exposing the reflow engine as an embeddable
library, with the CLI behavior unchanged. See
[`docs/releases/v0.3.4.md`](docs/releases/v0.3.4.md) for the narrative walkthrough.

### Library API

- **Added (Experimental):** `pkg/reflow` now exposes the reflow engine's
  lower-level building blocks — typed JSONL records (`Record`, `RunRecord`,
  `SummaryRecord`, `SourceRunRecord`, `Warning`, `CollisionInfo`, `ProvenanceRef`,
  and the run-config types), the adaptive-concurrency substrate
  (`ConcurrencyLimiter`, `ConcurrencyConfig`, `ResolveConcurrency`,
  `DefaultResourceProbe`), and provider-error redaction helpers
  (`SanitizeOperationCauseMessage`, `FormatErrorMessage`, `NewPathError`). These
  are **Experimental** per [`docs/api-stability.md`](docs/api-stability.md): the
  `transfer reflow` CLI is unchanged and continues to drive the internal path;
  the data/decision-plane migration onto `pkg/reflow` completes in a later release.
- **Added (Experimental):** `pkg/provider/gcs` — a Google Cloud Storage provider
  implementing the read (List/Head/Get/range) and reflow-destination
  (Put + conditional IfAbsent) contracts, mapping `429` and
  `403`+`RESOURCE_EXHAUSTED` to `provider.ErrThrottled` and `5xx` (incl. `503`)
  to `provider.ErrProviderUnavailable`.

### Added

- **Google Cloud Storage provider:** `gs://` sources and reflow destinations
  across inspect/index/tree/stream/content/doctor and `transfer reflow`. GCS
  reports the same IfAbsent honored/probe-status summary fields as S3 and plugs
  into the existing adaptive-concurrency model. Authentication follows Application
  Default Credentials and service-account keys under the established
  credential-source discipline (no URI- or manifest-sourced credential
  filepaths); `STORAGE_EMULATOR_HOST` is honored for hermetic testing only. GCS
  conditional writes support IfAbsent (skip-if-duplicate); ETag-based `If-Match`
  preconditions are not supported (GCS uses generation preconditions), so
  `--on-collision overwrite-if-source-newer` is unavailable on GCS destinations
  and fails closed.
- **Opt-in real-GCS test lane:** an opt-in integration lane validates the provider
  against a real GCS bucket (bring-your-own; see
  [`docs/development/testing.md`](docs/development/testing.md)), alongside the
  hermetic `fake-gcs-server` lane that runs on every PR.

### Changed

- **Reflow probe operations are now bounded by adaptive concurrency.** Standalone
  provider probes (source/destination HEADs and body-compare reads) acquire the
  same adaptive-concurrency slots as copies, so backoff under provider throttling
  reduces probe pressure as well as copy pressure. Acquisitions are sequential and
  never nested (deadlock-free even at the concurrency floor).
- **Dependencies:** `golang.org/x/net` upgraded to v0.56.0.

### Fixed

- **Checkpoint resume across versions:** the op-checkpoint `no_adaptive` config
  field is now omitted when unset, restoring `--resume-run` for resumable
  checkpoints written by pre-v0.3.3 builds (previously failed closed with an
  identity mismatch). A cross-version fingerprint compatibility test guards the
  boundary.

### Documentation

- New GCS quick-start in the README and release notes; README provider matrix
  updated to show GCS as supported.
- Corrected broken `transfer reflow` rewrite examples (`--rewrite-from '{key}'`)
  in the shipped v0.2.1 / v0.2.3 release notes.

## [0.3.3] - 2026-06-17

**Adaptive transfer reflow concurrency, safer reflow error surfaces, priority
probe fallbacks, and release-package docs.**

v0.3.3 makes large `transfer reflow` runs faster to right-size and safer to
trust, while tightening reflow collision, probe fallback, and error-output
surfaces. See [`docs/releases/v0.3.3.md`](docs/releases/v0.3.3.md) for the
narrative walkthrough.

### Library API

- **Added:** `pkg/provider/s3.Config` now exposes optional
  `MaxIdleConnsPerHost` and `MaxConnsPerHost` HTTP transport sizing fields.
  Zero values preserve the AWS SDK defaults; transfer reflow uses the fields to
  opt into resource-capped S3 client tuning without changing unrelated
  provider construction paths.

### Added

- **Priority XML XPath probe extraction:** `xml_xpath` extractors now support
  `xpath_priority` for ordered fallback tags, with audit fields for
  `resolved_priority`, `resolved_xpath`, `truncated_fallback`, and
  `truncated_fallback_count`.
- **Adaptive transfer reflow concurrency:** `transfer reflow --parallel` now
  acts as a requested ceiling by default. The effective ceiling is bounded by
  resource caps, adaptive mode backs off on throttling and freezes ramp-up
  during connection-error streaks, and run/summary output includes additive
  `concurrency_*` fields for operator audit.
- **Capability-aware reflow collision fallback:** non-overwrite collision modes
  on S3-compatible destinations that do not honor `If-None-Match: *`, or whose
  semantic IfAbsent probe is inconclusive, now fail closed to a HEAD/compare
  fallback before writing. Reflow emits a structured warning and terminal
  `gonimbus.reflow.summary.v1` fields for the IfAbsent probe status, fallback
  activation, and degraded-path object count.

### Fixed

- **Truncated priority fallbacks fail closed:** lower-priority XPath values
  observed before `max_bytes` or a fixed-window boundary now route to
  quarantine by default instead of being treated as final normal-routing
  matches.
- **Reflow abort and per-object errors are classified and sanitized:** resumable
  transfer-reflow aborts now emit a compact classified cause on the operation
  error record, and published reflow error/warning messages redact provider URL
  credential material.
- **S3 signing coverage:** profile-based and SDK default-chain environment
  credential paths now have hermetic SigV4 signing regressions alongside the
  existing static-key coverage.

## [0.3.2] - 2026-06-15

**Package-manager distribution plumbing and release build matrix updates.**

v0.3.2 prepares the release pipeline for Homebrew and Scoop publishing and
updates the release build matrix to match those distribution targets. See
[`docs/releases/v0.3.2.md`](docs/releases/v0.3.2.md) for the narrative
walkthrough.

### Added

- **Package-manager release evidence:** the release upload ceremony now prints
  the GitHub download URL and SHA256 for the Homebrew and Scoop assets consumed
  by downstream package-manager manifests.

### Changed

- **Release build matrix narrowed to package-manager targets:** release builds
  publish Linux AMD64, Linux ARM64, macOS ARM64, Windows AMD64, and Windows
  ARM64 artifacts. The native Intel Mac artifact,
  `gonimbus-darwin-amd64`, is no longer published.

## [0.3.1] - 2026-06-14

**Embedded S3 auth controls, toolchain pinning, and dependency refresh.**

v0.3.1 adds explicit embedded S3 credential modes for unsigned public reads and
caller-managed AWS credential providers, pins the module toolchain directive to
the release-lane Go patch version, and refreshes the past-cooling AWS SDK,
smithy, routing, and platform dependencies. See
[`docs/releases/v0.3.1.md`](docs/releases/v0.3.1.md) for the narrative
walkthrough.

### Library API

- **Added:** `pkg/provider/s3.Config` now supports `Anonymous` unsigned
  read-only construction and caller-injected `CredentialsProvider` values.
  Anonymous reads send no `Authorization` header and never fall back to ambient
  credentials; S3 write methods fail closed with `provider.ErrAnonymousReadOnly`
  joined with `provider.ErrAccessDenied`. `pkg/provider` also adds the stable
  `ErrAnonymousReadOnly` sentinel and `IsAnonymousReadOnly` helper. Credential
  precedence is now explicit: injected provider, static keys, profile, then the
  AWS SDK default chain. `Profile` is ignored when a higher-priority credential
  source is configured; pass region and endpoint fields directly in that shape.

### Changed

- **Go toolchain directive pinned:** `go.mod` now declares `toolchain go1.26.4`
  to match the CI, dependency-security, and release workflow Go pins used for
  v0.3.1 dependency evidence.
- **AWS SDK family updated:** AWS SDK for Go v2 packages now track the latest
  past-cooling v1.41.12 root SDK, S3 service v1.102.2, and smithy-go v1.27.2
  family for the v0.3.1 dependency refresh.
- **Routing and platform packages updated:** `github.com/go-chi/chi/v5` and
  `golang.org/x/sys` now track past-cooling dependency versions for the v0.3.1
  package refresh.

### Fixed

- **Probe quarantine routing preserved for derived fields with missing
  required sources:** when a required `derived` field depends on an extractor
  configured with `on_missing: quarantine` and that source is missing, the
  record now routes to quarantine instead of rendering with an unresolved
  field. Adds prober and until-resolved regressions for date-derived partition
  fields.

### Security

- **Spoofable forwarded-IP trust removed from the default server stack:**
  the server no longer installs `chi/middleware.RealIP`, so the default
  request path does not rewrite `RemoteAddr` from caller-supplied
  `X-Forwarded-For` or `X-Real-IP` headers.
- **Anonymous S3 mode fails closed for writes:** S3 write methods return
  `provider.ErrAnonymousReadOnly` joined with `provider.ErrAccessDenied`
  before issuing provider requests when a provider is configured for unsigned
  public reads.

## [0.3.0] - 2026-06-12

**Pure-Go index defaults, resumable long-running operations, provider-dispatch
reflow, and release-gate hardening.**

v0.3.0 moves the default local index store to pure-Go SQLite, adds resumable
failure handling for long-running index and reflow operations, expands
provider-dispatched transfer reflow so local file trees can be copied into cloud
object stores, and tightens release security gates. See
[`docs/releases/v0.3.0.md`](docs/releases/v0.3.0.md) for the narrative
walkthrough.

### Library API

- **Added:** `pkg/provider` now exposes `ErrCredentialsRefreshFailed` and
  `IsCredentialsRefreshFailed` so provider adapters can mark credential-cache
  refresh failures with a stable sentinel instead of requiring command-layer
  string matching. This is additive; existing provider implementations do not
  need changes unless they want to surface refresh failures through the new
  helper.
- **Added:** `pkg/output` now exposes `ErrCodeTransient` for temporary network
  and transport failures such as DNS errors, connection resets, mid-transfer
  EOFs, I/O timeouts, and TLS handshake timeouts. Transfer and reflow JSONL
  errors use this class so callers can distinguish retryable transport failures
  from fatal or internal errors.
- **No Stable break from provider dispatch:** the provider-dispatch work lives
  under `internal/providerdispatch`. The Stable `pkg/uri` and
  `pkg/provider/s3` surfaces are unchanged in v0.3.0.

### Added

- **Pure-Go index-store default:** default builds now use the pure-Go
  `modernc.org/sqlite` index-store driver, which simplifies static,
  cross-compiled, and container builds (no C toolchain required). The
  libsql/Turso driver remains available behind the explicit `gonimbus_libsql`
  build tag.
- **Sensitive local operation checkpoints:** `pkg/opcheckpoint` adds the
  operation-checkpoint substrate for failed-resumable runs, including
  credential-material scanning, lease files, and identity validation before
  resume.
- **Failed-resumable index discovery:** `index list` and `index stats --runs`
  now expose the latest run ID and a safe `--resume-run` command for
  failed-resumable index runs; `index stats` also reports a separate
  failed-resumable run count, and `index query` warns when the latest run is a
  partial failed-resumable checkpoint.
- **Resumable runtime failure summaries:** `index build`,
  `index enrich-with-head`, and `transfer reflow` now print short redacted
  stderr summaries for failed-resumable runtime interruptions, including
  `run_id`, `status`, `error_class`, progress counters, and the safe
  `--resume-run` command. Runtime failures no longer need command-help dumps
  for operator classification; argument errors still show usage.
- **Resume lease heartbeat:** `--resume-run` operations now renew their
  operation-checkpoint lease while they are running, so long index build,
  enrich-with-head, and transfer reflow resumes do not outlive the fixed lease
  claimed at startup.
- **Provider-dispatched reflow:** command code now routes source and destination
  construction through provider dispatch, allowing `transfer reflow` to copy
  from `file://` local directory sources to S3 or S3-compatible destinations
  with the same rewrite, metadata, collision, dry-run, checkpoint, and audit
  machinery used for object-store sources.
- **Transfer/reflow failure taxonomy:** transfer and reflow error records now
  classify temporary network and transport failures as `TRANSIENT` and emit the
  reflow reason `transient.network`.
- **Dependency security workflow:** high-and-critical dependency enforcement
  now runs in CI on pull requests, `main` pushes, a daily schedule, and manual
  dispatch.

### Changed

- **Version bumped to `0.3.0`:** version stamping continues through `VERSION`,
  `.fulmen/app.yaml`, the embedded app identity mirror, and
  `internal/buildinfo/VERSION`.
- **Local pre-push stays scoped:** `make prepush` and the installed pre-push hook
  now run changed-file scoped format, lint, and security checks without the
  unscopable dependency category. Dependency enforcement is centralized in the
  CI workflow where clean-room scans are authoritative.
- **CI and release toolchains use Go `1.26.4`:** release-lane workflows now use
  the patched Go toolchain for the v0.3.0 build and dependency gates.

### Fixed

- **Resume collision false-conflicts:** transfer reflow no longer treats an
  in-flight-at-interruption duplicate collision as a fatal conflict when the
  duplicate source content is byte-identical to already completed destination
  data.
- **No more `[unknown]` for transient transport failures:** failed transfer and
  reflow chunks now carry the machine-actionable `TRANSIENT` class for known
  temporary network conditions instead of falling through to internal or unknown
  surfaces.

### Security

- **Provider read confinement:** local file provider reads stay confined to the
  resolved source root, and symlinks remain skipped by default unless
  `--symlinks=follow` is explicitly selected for reflow.
- **No high-or-critical dependency violations at the release gate:** the direct
  `golang.org/x/net` dependency is updated to `v0.55.0`, CI/release builds use
  Go `1.26.4`, and the dependency policy records no new suppressions.

## [0.2.3] - 2026-05-31

**Stream put completion, reflow freshness arbitration, and release-surface guardrails.**

v0.2.3 completes the stream write path, adds destination verification for
reflow outputs, adds a newest-wins collision mode for mirror-style reflow, and
formalizes Stable API and public-repository hygiene guardrails. See
[`docs/releases/v0.2.3.md`](docs/releases/v0.2.3.md) for the narrative
walkthrough.

### Library API

- **Breaking:** `provider.MultipartUploader` now requires implementers to add
  `UploadPart` and `CompleteMultipartUpload`, and the package adds `PartETag`
  plus optional conditional multipart completion for streaming writes.
  Migration path: provider implementations that advertise multipart capability
  must implement the full create/upload-part/complete/abort lifecycle, or stop
  advertising `MultipartUploader` until they can support it. The bundled S3
  provider implements the expanded interface and conditional completion used to
  preserve no-overwrite semantics. Advance-notice status: documented for
  v0.2.3; known embedders must be notified before release per
  `docs/api-stability.md`.

### Added

#### Stream writes

- **`stream put` upload path** — `gonimbus stream put` now uploads stdin to a
  destination object, including both raw single-object mode and framed JSONL
  batches produced by `stream get`.
- **Destination authority for framed uploads** — the CLI destination remains
  authoritative. Exact destinations write one framed object; trailing-slash
  destinations act as roots for multi-object batches. Frame `dest_key` values
  are ignored unless `--dest-from-frame` is explicitly enabled.
- **Multipart streaming writes** — S3 uploads switch to multipart at the
  configured threshold, emit `gonimbus.stream.progress.v1` progress records,
  and avoid full-object buffering once multipart upload begins.

#### Reflow and verification

- **Freshness-based collision mode** —
  `transfer reflow --on-collision overwrite-if-source-newer` overwrites an
  existing destination only when the observed source `LastModified` is newer, or
  when timestamps are equal but sizes differ. Destination overwrite is guarded
  with the observed destination ETag so concurrent mutation yields a
  deterministic skipped record.
- **Pair verification command** — `gonimbus inspect-pair` reads reflow JSONL and
  verifies terminal write claims against destination HEAD results, emitting
  per-object `gonimbus.inspect.pair.v1` records plus a summary record.

#### API and repository guardrails

- **Stable API manifest and soft diff gate** — `docs/api-stability.md`,
  `docs/development/api-stability.md`, and `make api-stability` now define and
  check the Stable embedded library surface before release.
- **Public-surface policy conformance** — repository-facing agent and
  contributor guidance now points to the canonical 3leaps OSS policy and keeps
  sensitive local data structurally outside the repository working tree.

### Changed

- **Bumped version to `0.2.3`** for this release. Version stamping continues
  through `VERSION`, `.fulmen/app.yaml`, the embedded app identity mirror, and
  `internal/buildinfo/VERSION`.

### Security

- **Framed destination keys are constrained under the CLI destination root.**
  `stream put --dest-from-frame` rejects absolute paths, URI-like prefixes,
  root-anchored paths, and `..` traversal before writing destination objects.
- **Conditional multipart completion preserves no-overwrite semantics** for S3
  destinations that support the expanded multipart interface.
- **Sensitive local data policy is explicit.** Public docs state the principle
  that sensitive or proprietary data belongs outside repository working trees,
  rather than relying on `.gitignore` as a security boundary.

## [0.2.2] - 2026-05-26

**Index archive operations and local-tree reflow — richer indexed state with safer local-source defaults.**

v0.2.2 improves the operator path for two common workflows: migrating local
trees through `transfer reflow`, and using indexes to plan work around object
storage class, archive, restore, and content-type state. It also moves CI and
release builds to Go `1.26.3` so release evidence uses the current patched
toolchain. See [`docs/releases/v0.2.2.md`](docs/releases/v0.2.2.md) for the
narrative walkthrough.

### Added

#### Local-tree reflow

- **File source provider parity** — `transfer reflow` now accepts
  `file:///absolute/source-root/` sources and routes them through the same
  rewrite, collision, metadata, checkpoint, dry-run, and audit machinery used
  for object-store sources.
- **Safe hidden-path default** — local-tree reflow skips hidden files and
  dot-directories by default. Use `--hidden=include` only after reviewing
  `--dry-run` output and adding explicit excludes for non-hidden generated
  paths that should not be copied.
- **Local-source disclosure controls** — per-object output uses
  `file://local/<relative-path>` rather than absolute source roots; checkpoint
  files and run metadata remain local operational artifacts and should be
  treated accordingly.

#### Index metadata

- **LIST-derived storage class** — index builds now persist provider storage
  class values returned during listing and emit `storage_class` in query JSONL
  when present.
- **Storage-class query filter** — `index query --storage-class` filters exact,
  case-sensitive storage class values. The flag is repeatable and accepts
  comma-separated values, including canonical-by-ETag mode.
- **HEAD enrichment command** — `index enrich-with-head <index-set-id>` caches
  HEAD-derived archive status, restore state, restore expiry, content type, and
  `head_enriched_at` for filtered candidate rows in an existing index.
- **Enrichment-aware query output** — `index query` can emit the enriched
  archive/restore/content-type fields and filter by `--enriched-after`.

### Changed

- **Bumped version to `0.2.2`** for this release. Version stamping continues
  through `VERSION`, `.fulmen/app.yaml`, the embedded app identity mirror, and
  `internal/buildinfo/VERSION`.
- **CI and release workflows pin Go `1.26.3`** and use
  `golangci-lint-action` v2.11.2 so builds, scans, and release artifacts run
  on a patched Go 1.26 lane (PR #53).
- **Provider dispatch docs expanded** to document file source URI handling and
  future provider extension points for reflow.

### Security

- **Local hidden paths are excluded unless requested.** This reduces accidental
  publication of dotfiles such as `.env`, `.git/*`, `.DS_Store`, and cache
  directories when using a local directory as a reflow source. The hidden
  filter is intentionally not gitignore-aware; use explicit `--exclude` rules
  for generated non-hidden paths.
- **HEAD enrichment stores only selected metadata.** Credentials are never
  stored in the index; provider access is reconstructed from index identity and
  runtime flags or the normal SDK credential chain. Enrichment mutates only
  HEAD-derived fields and does not overwrite LIST-derived object identity.

## [0.2.1] - 2026-05-22

**Reflow destination metadata — explicit operator control with explicit disclosure discipline.**

v0.2.1 is a focused release for reflow operators who need destination objects to carry durable, queryable metadata while preserving gonimbus's safety posture: metadata writes are opt-in, per-object derivation is allow-listed, failure paths redact source values, and destination system metadata remains owned by the object store. See [`docs/releases/v0.2.1.md`](docs/releases/v0.2.1.md) for the narrative walkthrough.

### Added

#### Reflow destination metadata

- **Caller-controlled destination user metadata** — `transfer reflow` can write explicit destination user metadata with repeatable `--metadata-set key=value`. Keys are normalized to lower case and repeated keys use last-value-wins semantics.
- **Source metadata policies** — `--metadata-policy clear|preserve|merge` controls whether source user metadata is omitted, copied, or copied then overridden by `--metadata-set`. Preserve/merge reject source metadata key collisions after lower-case normalization instead of guessing.
- **Content-Type and storage-class controls** — `--preserve-content-type` copies the source content type, and `--destination-storage-class <class>|propagate` writes an explicit destination storage class or propagates the source class when it is a valid PUT target.
- **Metadata-aware provider writes** — S3 and file providers implement metadata-aware PUT paths, including conditional PUT variants, so destination metadata composes with the default `skip-if-duplicate` reflow path. Local file destinations store metadata in cleartext `.gnb-meta.json` sidecars.

#### Per-object metadata derivation

- **Per-object source-key projection** — `--metadata-set-from-source-key dest=src` copies one named source user-metadata key into one named destination user-metadata key per object.
- **Per-object expression derivation** — `--metadata-set-from-source-derived dest=expr` supports the v1 expression set: `meta.<key>.<subfield>`, `urldecode(meta.<key>).<subfield>`, `system.etag`, `system.last_modified`, `system.content_length`, `system.content_type`, `system.storage_class`, and one string-literal concatenation such as `system.etag + "-src"`.
- **Missing-source routing** — `--metadata-on-missing-source skip|fail|empty` controls missing source keys, invalid JSON, URL-decode failures, null values, and unsupported non-scalar JSON results. `fail` emits a redacted `gonimbus.error.v1`; with `--on-collision=quarantine`, failed derivations route to the quarantine prefix.

### Changed

- **Bumped version to `0.2.1`** for this release. Version stamping continues through `VERSION`, `.fulmen/app.yaml`, the embedded app identity mirror, and `internal/buildinfo/VERSION`.
- **CI and release workflows pin Go `1.25.10`** so vulnerability scans, SBOMs, and release artifacts are attributable to an exact patched toolchain (PR #46).

### Fixed

- **SQLite open-ordering WAL flake reduced** — index-store setup now applies `busy_timeout` before switching WAL mode, reducing intermittent lock failures when opening root index databases under test and local operations (PR #46).
- **YAML formatting drift pinned** — `.yamlfmt` now pins indentation/line endings and `.yamllint` disables mandatory document starts so local `make fmt` and CI format checks agree (PR #46).

### Security

- **Destination metadata disclosure is explicit operator surface.** Values supplied by `--metadata-set`, copied or derived from source metadata, preserved content type, propagated storage class, and file-provider metadata sidecars are durable destination metadata. They are visible to callers with destination HEAD/GET or filesystem access and are not redacted at destination. Use `--metadata-policy clear` plus explicit `--metadata-set*` allow-lists when source metadata might contain credential URIs, tokens, or other sensitive values.
- **Per-object derivation is an allow-list, not projection.** Gonimbus rejects wildcard destination keys and wildcard subfield projection. v1 derivation accepts only scalar JSON outputs (string, number, bool); null, arrays, and objects route through `--metadata-on-missing-source` so a nested object cannot be serialized wholesale by accident.
- **Destination system metadata remains a non-goal.** `system.<field>` expressions read source-side system fields as derivation inputs, but the new flags write only destination user metadata (`x-amz-meta-*` for S3-compatible stores). Gonimbus does not set destination ETag, destination LastModified, destination ContentLength, or other object-store-generated system fields. Content-Type and StorageClass are writable only through their explicit metadata flags.
- **Derivation failures redact source values.** Invalid JSON, invalid URL escapes, decoded-invalid JSON, non-scalar fail mode, and source canonical-collision failures name the destination key, expression, and reason kind without echoing raw source metadata values in error JSONL, checkpoints, or default stderr.

### Internal

- **Stable dependency evidence artifacts** — `make dependencies` now writes stable SBOM and vulnerability report outputs under `sbom/`, with an explicit goneat vulnerability policy for release-lane scans (PR #46).
- **CI hardening lane documented** — `docs/development/ci.md` records the exact Go pin, glibc runner rationale, workspace-relative GOPATH, bash-shell requirement, and SBOM/vulnerability report behavior.

## [0.2.0] - 2026-05-20

**Library-enabling and scaling — far more complex reflow patterns, the same predictable engine.**

v0.2.0 grows gonimbus along three axes simultaneously: stable library surface for Go consumers, deeper content-aware reflow patterns (derived vars, mixed segments, lookups, mirrored sidecars, Hive partitions, canonical-by-ETag dedup), and correctness primitives that keep behavior right at scale (atlas, conditional CAS, parallel-race arbitration). See [`docs/releases/v0.2.0.md`](docs/releases/v0.2.0.md) for the narrative walkthrough.

### Added

#### Library enablement

- **Public URI parser package** ([`pkg/uri`](pkg/uri)) — Go library consumers can use the CLI's existing S3 URI parsing behavior without importing internal command code. Promoted from `internal/uri` per the library-consumer roadmap.
- **Library-consumer config contract documentation** ([`docs/library-consumers.md`](docs/library-consumers.md)) — credential resolution, env-var precedence, hermetic-embedder posture, dep-tree boundary, and provider-construction patterns for downstream Go modules.
- **`internal/buildinfo` package** — version resolution chain that gives downstream `go install`-built binaries a reliable version string (see Fixed: #6 below).

#### Reflow + probe sophistication

- **Probe derived variables** — `content probe` computes declared `derived` vars from extracted values via `substring`, `regex_capture`, `format`, `pad`, `lowercase`, `uppercase` transforms. Pair with `transfer reflow`'s mixed-segment rendering (below) to build destination keys without a separate transform step.
- **Mixed rewrite segments** — `transfer reflow` renders one placeholder with literal prefix/suffix inside a single path segment, e.g. `year={year}` or `events/{tenant}-{date}/`. Earlier releases required a whole segment per placeholder.
- **Probe lookup derived variables** — new `lookup` transform with `regex`, `prefix`, and `exact` match modes for table-driven derivations. Pairs with `content probe --rewrite-from` so probe recipes can derive values from source-key captures before `transfer reflow` renders destination keys.
- **Reflow provenance sidecars** — `transfer reflow` writes a `.gnb.json` sidecar next to each destination object recording source URI, derived fields, and rewrite path. Sibling default; sidecar-suppression flag also available.
- **Mirrored provenance sidecar placement** — `--provenance-sidecar-root` for `transfer reflow` allows sidecars to be written under a separate same-bucket root while preserving the sibling default and the provider-relative `provenance.key` contract.
- **Reflow collision modes refined** — `--on-collision skip-if-duplicate` is the clearer default name; new `--on-collision quarantine` with `--collision-quarantine-prefix` for explicit isolation of collisions; nested `collision` metadata on collision records.
- **Hive-style partition emission pattern** — `docs/user-guide/examples/` documents the recommended pattern for emitting Hive-style partitions (`category={x}/date={y}/`) by composing `extract` + `derived` + mixed-segment rewrites without per-pattern engine changes.
- **Index query canonical-by-ETag mode** — `gonimbus index query --canonical-by-etag` emits one canonical object per non-empty ETag group, with deterministic tie-breaks, mixed empty-ETag passthrough records, output-record-count `--count` / `--limit` semantics, and optional `--include-alternates` for audit detail. Solves content-fingerprint deduplication at query time.

#### Scaling correctness

- **Local atlas phase A** — `gonimbus atlas build` produces a derived view across completed indexes for cross-run analytics. Phase A scope: local-only build, single-index input; cross-index aggregation tracked for later.
- **Conditional `latest.json` CAS** — `gonimbus index export` uses If-Match / If-None-Match on `latest.json` writes for fail-closed publish semantics on substrates that support it. Best-effort fallback preserved for v0.1.x-compatible hubs.
- **Atomic conditional puts** — provider-level `If-None-Match: *` for objects requiring race-safe creation; opt-in via provider capability detection.
- **Opt-in build summary** — `gonimbus index build --summary` emits a per-run JSONL summary (object counts, byte totals, prefix breakdown) without changing default streaming behavior.
- **Until-resolved probe reads** — `content probe` reads until a configurable resolution condition is met (rather than fixed byte ranges), reducing wasted reads on variable-length headers.
- **`doctor` S3 endpoint + region flags** — `gonimbus doctor --endpoint URL --region NAME` for explicit probe target overrides during cross-account / cross-endpoint validation.

#### Server + stream

- **Stream put** — `gonimbus stream put` accepts raw stdin (`feat(stream): add raw stdin put command`) and framed input (`feat(stream): accept framed stream put input`) for bulk-load patterns.
- **Local job control API** — `gonimbus serve` exposes a local job control API (start/list/cancel) for scripted orchestration against a single runner (phase A of the control-plane work).

### Changed

- **(Breaking) Reflow collision Phase B — flat fields removed**. The legacy flat collision JSONL fields (`collision_kind`, `collision_etag`, `collision_size_bytes`) are removed from `gonimbus.reflow.v1` records after the Phase A warning window. Audit tooling must read the nested `collision` object as the sole current collision representation.
- **`--on-collision log` is deprecated** as an alias for `skip-if-duplicate`; the new name is the default. Will be removed in a later release.
- **Bumped version to `0.2.0`** for this release. Version stamping respects the `internal/buildinfo` chain so `go install ...@v0.2.0` reports the correct version (see Fixed: #6 below).
- **Bumped bounded dependency set** ([PR #42](https://github.com/3leaps/gonimbus/pull/42)) — gofulmen v0.3.2 → v0.3.5 (pulls crucible v0.4.9 → v0.4.12, doublestar v4.9.1 → v4.10.0, zap v1.27 → v1.28); AWS SDK family coherent settle (`aws-sdk-go-v2` v1.41.0 → v1.41.7, `s3` v1.95.0 → v1.101.0, plus credentials, config, IMDS, smithy, service-internal modules); `chi/v5` v5.2.3 → v5.2.5; `mapstructure/v2` v2.4.0 → v2.5.0; `cobra` v1.10.1 → v1.10.2; `golang.org/x/net` v0.48.0 → v0.54.0; `golang.org/x/time` v0.14.0 → v0.15.0. `modernc.org/sqlite` + libsql substrate updates deferred to a later delivery PR.
- **Steady-state index operations docs clarified** — `docs/user-guide/steady-state-index-operations.md` documents the operator-side lifecycle for index sets after the initial build (refresh, snapshot, gc cadence).
- **Index build mental model docs** ([PR #39](https://github.com/3leaps/gonimbus/pull/39)) — `docs/user-guide/index-build-mental-model.md` walks through the prefix-first listing approach and where index-build cost sits in the larger pipeline.

### Fixed

- **Parallel content-aware reflow now preserves the default `skip-if-duplicate` contract**. When `transfer reflow --parallel N>1` routes multiple source objects to the same destination key, a single gonimbus process now arbitrates per destination key before conditional writes. The first object lands; byte-identical race losers emit `status=skipped reason=collision.duplicate` instead of redundant `complete collision=no` records. This protects the single-run operator path even on S3-compatible substrates that accept but do not enforce `If-None-Match: *`; cross-process and cross-operator races still depend on substrate-level conditional-write support. Active in-memory gates are bounded to in-flight destination keys; per-run observed destination keys are tracked in the checkpoint database. For local file destinations, same-size collision losers fall back to a byte comparison because file version tokens are not source-provider ETags.
- **`go install`-built binaries now report the correct version** ([#6](https://github.com/3leaps/gonimbus/issues/6)). The Makefile's `-ldflags -X main.version=…` injection is no longer the only source of the version string — a new `internal/buildinfo` package resolves the version from a three-tier chain: ldflags overrides → `runtime/debug.ReadBuildInfo` (covers `go install module@vX.Y.Z`) → embedded `VERSION` file (covers `go install ./cmd/...` from a working tree). The repo-root `VERSION` is mirrored into `internal/buildinfo/VERSION` by `make sync-app-version`. Regression guard in `test/integration/standalone_binary_test.go` builds the binary with no ldflags and asserts the reported version matches `VERSION`.
- **Pinned yamlfmt config** ([#3](https://github.com/3leaps/gonimbus/issues/3)). Added `.yamlfmt` at repo root with `pad_line_comments: 2` so that local `make fmt` (via goneat) and CI's `yamlfmt -lint .` agree on inline-comment spacing. Without this pin, `make check-all` could rewrite YAML files to a different convention than CI expected, producing unrelated format-check failures.
- **`content probe` decodes declared XML charsets** ([#28](https://github.com/3leaps/gonimbus/pull/28)) — previously assumed UTF-8 and produced extraction errors on POS XML with declared non-UTF-8 encodings. Now honors the XML declaration's `encoding` attribute.
- **`inspect` reports capped output explicitly** ([#8](https://github.com/3leaps/gonimbus/pull/8)) — when the result set hits the configured `--limit`, output now includes a clear truncation marker rather than silently capping. Caught after a recurring "where are the rest of my objects?" pattern.
- **`index doctor` honors positional targets** ([#10](https://github.com/3leaps/gonimbus/pull/10)) — `gonimbus index doctor <hub-uri>` was being ignored in favor of `--hub`; both forms now work.
- **`index` accepts positional hub URIs** ([#14](https://github.com/3leaps/gonimbus/pull/14)) — subcommand uniformity.
- **`index` hints expired SSO during dry-run** ([#15](https://github.com/3leaps/gonimbus/pull/15)) — clear "your AWS SSO session has expired, run `aws sso login --profile X`" message instead of an opaque SDK error.
- **Suppress S3-compatible checksum warning noise** ([#16](https://github.com/3leaps/gonimbus/pull/16)) — non-AWS S3-compatible endpoints (Wasabi, etc.) no longer flood stderr with checksum-algo-not-supported warnings.
- **Clean diagnostic command output** ([#9](https://github.com/3leaps/gonimbus/pull/9)) — `gonimbus doctor` and related commands emit cleaner JSON without redundant log preamble interfering with downstream `jq` pipelines.
- **Reject `transfer reflow` stdin positional args** ([#11](https://github.com/3leaps/gonimbus/pull/11)) — explicit error rather than silently ignoring the args.
- **CLI root help template refresh** ([#13](https://github.com/3leaps/gonimbus/pull/13)) — replaced an outdated copy of cobra's root help template with the upstream baseline.

### Internal

- **CI runner image bumped to `goneat-tools-runner-glibc:v0.4.2`** ([PR #43](https://github.com/3leaps/gonimbus/pull/43)) — the glibc variant is required because gonimbus's cgo path pulls in libsql's glibc-compiled static library. Workflow adjustments to support the new image: workspace-relative `GOPATH` (v0.3+ images run as non-root and don't expose a writable `/opt/gopath`), explicit `defaults.run.shell: bash` (the `-glibc` image doesn't surface bash as GHA's default). All three findings captured in [`docs/development/ci.md`](docs/development/ci.md) for the next contributor.
- **Dataeng role updated for parallel operations** — `config/agentic/roles/dataeng.yaml` documents the parallel-ops considerations dataeng should apply when running large reflow / index workloads.

## [0.1.8] - 2026-05-05

### Added

#### Index Hub (`index hub` + `index export` + `index hydrate`)

- **Index Hub CRUD** (`internal/cmd/index_hub.go`)
  - `gonimbus index hub init` — create a new hub root with marker file
  - `gonimbus index hub ls` — list index sets and their runs at a hub
  - `gonimbus index hub show` — show details for a specific index set or run
  - `gonimbus index hub set-latest` — advance the `latest.json` pointer for an index set (requires committed run)
  - `gonimbus index hub rm-run` — remove a specific run; protects `latest` unless `--force`
  - `gonimbus index hub gc` — garbage-collect runs by `--keep N` or `--before DATE`; supports `--dry-run` and `--json`

- **Index Export** (`internal/cmd/index_export.go`)
  - `gonimbus index export` publishes an index run to a file or S3 hub
  - Atomic publish sequence: `index.db` → `identity.json` → `complete.json` (commit marker) → `latest.json`
  - SHA-256 + size integrity manifest in `complete.json`
  - `latest.json` is best-effort last-writer-wins for v0.1.x; CAS / fail-closed semantics tracked for v0.2.x

- **Index Hydrate** (`internal/cmd/index_hydrate.go`)
  - `gonimbus index hydrate` downloads a published index run from a hub
  - Resolves run via `latest.json` pointer or explicit `--run-id`
  - SHA-256 + size verification for `index.db` and `identity.json`
  - Rejects uncommitted runs (no `complete.json`)
  - Saves `complete.json` to destination for provenance

- **Hub JSON Schemas** (`schemas/gonimbus/v1.0.0/`)
  - `index-hub.schema.json` — hub marker
  - `index-hub-complete.schema.json` — run commit marker with integrity manifest
  - `index-hub-latest.schema.json` — index-set latest pointer
  - `index-hub-identity.schema.json` — index set identity descriptor

#### Index Query Flags

- **`--index-set <id>`** (`internal/cmd/index_query.go`) — explicit index-set selection when multiple sets share a base URI; resolves prefix or full `idx_<64hex>` form
- **`--output <uri>`** — stream query results to S3 or `file://` destinations (in addition to stdout)

#### Workspace Pattern

- **Workspace convention** (`docs/user-guide/workspace.md`)
  - `workspace.yaml` schema and layout convention
  - Documented shard strategies for date-partitioned data
  - Operational flows: build+publish, hydrate+query, extract+reflow, hub maintenance
  - Rewrite template guidance and scheduling patterns

#### Role Catalog

- **Dataeng role** (`config/agentic/roles/dataeng.yaml`) — pipeline operations, manifests, integration testing; updated for v0.1.8 hub/workspace operations
- **Attribution policy** (`AGENTS.md`) — strengthened to mandate `noreply@3leaps.net` and reject model-provider domains

### Changed

- **Pre-push hook** (`.goneat/hooks.yaml`) — assess gate scoped to `--new-issues-only --new-issues-base origin/main` so unrelated changes don't pay for legacy lint debt
- **AGENTS.md** — repository-local workflow references retired; sensitive
  local context now stays outside this public repository
- **AGENTS.md DO NOT list** — replaced narrow local-workflow guidance with a
  broader prohibition on referencing client data, paths, or identifiers in repo
  content

### Fixed

- **`gonimbus index hub gc --json`** silently no-oped deletions (`internal/cmd/index_hub.go`) — fixed to honor `--dry-run` correctly and emit per-run outcomes (artifacts deleted, errors) in the JSON envelope; regression test added
- Five gosec G115 / G703 findings annotated with rationale (provably bounded conversions; user-supplied CLI paths)
- One golangci-lint QF1012 (`fmt.Sprintf` → `fmt.Fprintf`) in `pkg/manifest/validate.go`

### Removed

- **Guardian browser-intercept hooks** (`.goneat/hooks/pre-commit`, `.goneat/hooks/pre-push`) — regenerated without `--with-guardian` for the larger team feature-branch workflow

## [0.1.7] - 2026-01-28

### Added

#### Transfer Reflow (`transfer reflow`)

- **Transfer Reflow Command** (`internal/cmd/transfer_reflow.go`)
  - `gonimbus transfer reflow <source-uri>` copies objects while rewriting keys
  - Template-based path variable extraction and substitution
  - Supports probe-derived variables (e.g., `{business_date}` from content)
  - Parallel copy with configurable workers (`--parallel`, default 16)
  - Checkpoint/resume with SQLite state (`--checkpoint`, `--resume`)
  - Dry-run mode for previewing writes (`--dry-run`)
  - Collision detection and handling (`--on-collision log|fail|overwrite`)

- **Reflow Package** (`pkg/transfer/`)
  - `ReflowRewrite` for template parsing and key transformation
  - Path segment variable extraction (`{program}`, `{site}`, `{date}`, etc.)
  - Support for probe-derived variables via `ApplyWithVars`
  - Wildcard segments (`{_}`) for ignored path components

#### Content Probe (`content probe`)

- **Content Probe Command** (`internal/cmd/content_probe.go`)
  - `gonimbus content probe <uri>` extracts derived fields from content
  - Config-driven extraction rules (`--config probe.yaml`)
  - Bulk processing via `--stdin`
  - Output modes: `--emit probe|reflow-input|both`
  - Parallel probing with `--concurrency` (default 16)

- **Probe Package** (`pkg/probe/`)
  - XPath extractor for XML content (`//TagName`, `/a/b/c`)
  - Regex extractor with named/numbered capture groups
  - JSON path extractor (`$.a.b[0].id`)
  - Configurable byte window (`--bytes`, default 4096)

#### file:// Provider

- **Local Filesystem Support** (`pkg/provider/file/`)
  - `file://` URIs as transfer reflow destinations
  - Automatic directory creation
  - Collision detection for existing files
  - Overwrite support (`--overwrite --on-collision overwrite`)

#### Bulk Input Support

- **Bulk Content Head** (`internal/cmd/content_head.go`)
  - `gonimbus content head --stdin` for parallel multi-object inspection
  - JSONL input from inspect or index query output
  - Configurable concurrency (`--concurrency`)

### Changed

- Content commands consistently emit `gonimbus.error.v1` for errors
- Transfer reflow accepts `gonimbus.reflow.input.v1` records from probe

## [0.1.6] - 2026-01-25

### Added

#### Content Inspection Commands (`content head`)

- **Content Head Command** (`internal/cmd/content_head.go`)
  - `gonimbus content head <uri>` reads the first N bytes of an object
  - Uses HTTP Range requests when provider supports them (falls back to GetObject)
  - Output is JSONL-only (`gonimbus.content.head.v1`) with base64-encoded content
  - No mixed framing - suitable for simple inspection pipelines
  - Includes full metadata (etag, size, last_modified, content_type)

- **Content Package** (`pkg/content/`)
  - `HeadBytes(ctx, provider, key, n)` - read first N bytes with metadata
  - `HeadBytesMulti` - parallel multi-key content head operations
  - Automatic fallback: GetRange → GetObject (provider capability detection)

#### Provider Range Requests

- **ObjectRanger Interface** (`pkg/provider/capabilities.go`)
  - `GetRange(ctx, key, start, endInclusive)` for byte-range reads
  - HTTP Range semantics (inclusive start/end offsets)
  - S3 provider implementation with range header support

- **S3 Range Support** (`pkg/provider/s3/provider.go`)
  - Implements `ObjectRanger` interface for S3 and S3-compatible stores
  - Cloud integration tests for range request behavior

#### Documentation

- User guide: streaming vs content command mental model
- Content inspection examples

### Changed

- Provider capability detection uses interface type assertions for optional features
- Content commands emit errors to stdout as `gonimbus.error.v1` (consistent with stream commands)

## [0.1.5] - 2026-01-23

### Added

#### Content Streaming Commands (`stream get`, `stream head`)

- **Stream Get Command** (`internal/cmd/stream_get.go`)
  - `gonimbus stream get <uri>` streams object content with JSONL framing
  - Mixed-framing output: JSONL headers + raw bytes for efficient large payload handling
  - `gonimbus.stream.open.v1` with uri, size, etag, last_modified, content_type
  - `gonimbus.stream.chunk.v1` with seq, nbytes followed by raw bytes
  - `gonimbus.stream.close.v1` with status, chunks, bytes
  - Size validation: HEAD size vs GetObject size mismatch detection (stale key semantics)
  - Errors emitted to stdout as `gonimbus.error.v1` (streaming mode contract)

- **Stream Head Command** (`internal/cmd/stream_head.go`)
  - `gonimbus stream head <uri>` retrieves object metadata without content
  - Returns `gonimbus.object.v1` with full metadata including custom S3 user metadata
  - Errors emitted to stdout as `gonimbus.error.v1` (consistent with streaming mode)

- **Stream Package** (`pkg/stream/`)
  - `Writer` for producing mixed-framing streams (JSONL + raw bytes)
  - `Decoder` for consuming streams with truncation detection (`io.ErrUnexpectedEOF`)
  - Exact byte reconstruction verified via SHA256/MD5 round-trip testing

#### Transfer Size Validation

- **validate=size** (`pkg/transfer/`)
  - Compares enumerated size (from list/index) vs GetObject content-length
  - Catches stale index/list metadata before deep pipeline processing
  - Size mismatch mapped to `NOT_FOUND` error code (stale key semantics)
  - `SizeMismatchError` type with key, expected, and got fields

#### Documentation

- ADR-0004: Language-neutral content stream contract (`docs/architecture/adr/`)
- Streaming contract specification (`docs/development/streaming/`)
- QA checklist and helper replication guidance

### Fixed

- Cloud integration test credentials for stream writer tests (`pkg/stream/writer_cloudintegration_test.go`)

## [0.1.4] - 2026-01-19

### Added

#### Path-Scoped Index Builds (`build.scope`)

- **Scope Types** (`pkg/manifest/`, `internal/assets/schemas/`)
  - `prefix_list`: Explicit prefixes for deterministic crawl scope
  - `date_partitions`: Dynamic prefix generation from date ranges with segment discovery
  - `union`: Combine multiple scope definitions

- **Scope Compiler** (`pkg/scope/`)
  - Compiles `build.scope` configuration into explicit prefix plans
  - Delimiter listing for segment discovery (e.g., device IDs under store prefixes)
  - Date range expansion to concrete `YYYY-MM-DD/` prefixes
  - `--dry-run` flag previews scope plan before execution

- **Scope Guardrails** (`pkg/scope/`)
  - Warning threshold for large prefix expansions
  - Soft-delete skipped by default for scoped builds (partial coverage)
  - Scope config included in IndexSet identity hash

- **Provider Capability Contract** (`docs/architecture/adr/ADR-0003-*.md`)
  - ADR-0003: Defines prefix listing and delimiter listing requirements
  - Error classification for partial run handling
  - Provider-agnostic scope compilation contract

#### Index Job Management

- **Job Registry** (`pkg/jobregistry/`)
  - Durable on-disk job records under the app data dir (`jobs/index-build/<job_id>/job.json`)
  - Captures identity/run metadata, PID, heartbeat timestamps, and log file paths

- **Managed Background Builds** (`internal/cmd/index_build.go`, `pkg/jobregistry/executor.go`)
  - `gonimbus index build --background` spawns a managed child process and returns a job id
  - Captures stdout/stderr to per-job log files
  - Safe cancellation via SIGTERM -> context cancellation; SIGKILL fallback

- **Job CLI** (`internal/cmd/index_jobs*.go`)
  - `gonimbus index jobs list/status` with JSON output support
  - `jobs status` supports short id prefix resolution when unambiguous
  - `gonimbus index jobs stop/logs/gc` for operational control
  - `--dedupe` prevents starting duplicate running jobs for the same manifest

#### Documentation

- Enterprise indexing workflow guide with three-tier model (`docs/user-guide/index.md`)
- Indexing architecture with scope concepts (`docs/architecture/indexing.md`)
- ADR-0003: Index build provider capabilities (`docs/architecture/adr/`)

### Changed

- `--after` filter is now inclusive (was exclusive) for consistency with date range semantics
- Soft-delete skipped by default for scoped builds (partial coverage assumption)
- Index identity now includes scope configuration hash for isolation

### Fixed

- Tree traversal callback is now safe under parallel execution (`internal/cmd/tree.go`)

### Performance

- **99.5% reduction** in objects listed with `build.scope.date_partitions` on date-partitioned data
- **~10x faster** build times (3 min → 30 sec for 15-store scoped builds)
- Zero wasted enumeration: `objects_found ≈ objects_matched` with scope

## [0.1.3] - 2026-01-15

### Added

#### Index Workflow

- **Local Index Store** (`pkg/indexstore/`)
  - SQLite-based local index for offline bucket inventory
  - Per-index database isolation (hash-based identity)
  - Streaming batch ingestion from crawl results
  - Soft-delete handling for removed objects
  - Schema version tracking for upgrades

- **Index CLI Commands** (`internal/cmd/index*.go`)
  - `gonimbus index init` - Initialize local index database
  - `gonimbus index build --job <manifest>` - Build index from crawl
  - `gonimbus index list` - List local indexes with stats
  - `gonimbus index query <uri>` - Query indexed objects by pattern
  - `gonimbus index stats <uri>` - Detailed index statistics
  - `gonimbus index gc` - Garbage collect old indexes
  - `gonimbus index doctor` - Validate index integrity and identity
  - `gonimbus index show` - Display manifest provenance

- **Index Build Features**
  - Build-time include patterns for scope control
  - Derived prefix display during builds
  - Explicit identity validation (provider, region, endpoint)
  - Tolerates provider outages via SDK retry

- **Index Query Features**
  - Pattern matching with doublestar globs
  - Metadata filters: `--min-size`, `--max-size`, `--after`, `--before`
  - Count mode: `--count` for quick totals
  - JSONL output for integration with other tools

- **Index Manifest Schema** (`internal/assets/schemas/index-manifest.schema.json`)
  - Connection, identity, build, and output configuration
  - Build-time scope with include patterns
  - Provider identity for multi-cloud support

### Changed

- Index set identity now includes provider identity hash for isolation
- Index runs track partial/failed status for operational visibility

### Performance

- **Query Speedup**: 100-1000x faster than live crawl for repeated queries
- **Build Throughput**: ~3,000 objects/sec ingestion rate
- **Tested Scale**: 16M objects enumerated, 150K indexed (with filters)

## [0.1.2] - 2026-01-11

### Added

#### Transfer Workflow

- **Transfer Engine** (`pkg/transfer/`, `internal/cmd/transfer.go`)
  - Manifest-driven copy/move operations between S3 buckets
  - `gonimbus transfer --job manifest.yaml` CLI command
  - Support for same-bucket, cross-account, and cross-provider transfers
  - Configurable concurrency and `on_exists` behavior (skip, overwrite, fail)
  - Path templates for destination key transformation (`{filename}`, `{dir[n]}`, `{key}`)
  - Deduplication strategies: `etag` (default), `key`, or `none`

- **Prefix Sharding for Parallel Enumeration** (`pkg/shard/`)
  - `sharding.enabled`, `sharding.depth`, `sharding.list_concurrency` manifest options
  - Parallel prefix discovery using delimiter listing
  - Bounded concurrency with configurable worker pools
  - Up to 14x speedup for multi-level prefix trees (tested with 4K prefixes, scales to millions)
  - Live benchmark test: `pkg/shard/discovery_benchmark_test.go`

- **Preflight Permission Probing** (`pkg/preflight/`, `internal/cmd/preflight.go`)
  - Pre-transfer capability verification (read, write, delete permissions)
  - `gonimbus preflight --job manifest.yaml` standalone command
  - Three modes: `plan-only` (no calls), `read-safe` (List/Head/Get), `write-probe` (with probes)
  - Zero-side-effect probes: `multipart-abort` (preferred) and `put-delete` strategies
  - Detailed JSONL preflight records with per-capability results
  - Documentation: `docs/appnotes/preflight.md`

#### Tree Workflow

- **Tree Command for Prefix Summaries** (`internal/cmd/tree.go`)
  - `gonimbus tree <uri>` CLI command for directory-like summaries
  - Direct-only (non-recursive) operation by default
  - Depth-limited traversal with `--depth N` flag
  - Safety limits: `--timeout`, `--max-prefixes`, `--max-objects`, `--max-pages`
  - Include/exclude patterns for traversal scope (pathfinder-style)
  - Table output with formatted sizes and counts
  - JSONL output for streaming and partial results

#### Inspect Workflow

- **Advanced Metadata Filtering** (`pkg/match/filter.go`)
  - Size filtering: `min_size`, `max_size` with KB/KiB/MB/MiB/GB/GiB units
  - Date filtering: `after`, `before` with ISO 8601 dates/datetimes
  - Key regex filtering: `key_regex` with Go regexp syntax
  - CLI flags: `--min-size`, `--max-size`, `--after`, `--before`, `--key-regex`
  - Manifest configuration: `match.filters.size`, `match.filters.modified`, `match.filters.key_regex`

#### General & Safety

- **Global Readonly Safety Latch** (`internal/cmd/root.go`)
  - `--readonly` flag and `GONIMBUS_READONLY=1` environment variable
  - Blocks provider-side mutations (transfers, write-probe preflight)
  - Intended for dogfooding and lower-trust automation
  - Readonly tests: `internal/cmd/readonly_test.go`

#### Documentation

- Transfer operations user guide: `docs/user-guide/transfer.md`
- Preflight permission probe app note: `docs/appnotes/preflight.md`
- Examples cookbook: `docs/user-guide/examples/README.md`
- Tree command examples: `docs/user-guide/examples/tree.md`
- Advanced filtering examples: `docs/user-guide/examples/advanced-filtering.md`

### Changed

- Preflight probe ordering: write probes now run before read probes for faster fail-fast
- Transfer manifest schema extended with `sharding`, `path_template`, `dedup` fields
- Job manifest schema extended with `preflight` and `filters` fields

### Fixed

- **Retryable PUT Bodies** (`pkg/transfer/`)
  - Fixed "failed to rewind transport stream for retry" errors on transient failures
  - Small objects now buffered with seekable wrapper for SDK retry support

- **Tree Command** (`internal/cmd/tree.go`)
  - Fixed missing duration field in summary records
  - Fixed table output serialization for timeout/partial results
  - Ensure summary is emitted even when timeout occurs
  - Fixed timeout producing FATAL instead of clean partial output with `error.v1` + `summary.v1`

### Performance

- **Parallel Prefix Discovery**: 14x speedup at 32 concurrency for multi-level prefix trees
  - Sequential: 21.2s → Parallel: 1.5s (tested with 4K prefixes, designed for millions)
  - Recommended: `list_concurrency: 16` default, 32 for very large workloads

## [0.1.1] - 2026-01-05

### Added

- **AWS Profile Authentication** (`internal/cmd/doctor.go`)
  - `--profile` flag on `doctor` command for enterprise SSO diagnostics
  - Credential expiry check with warning when < 1 hour remaining
  - IMDS timeout optimization when profile/env credentials available
  - SSO-aware help text (`aws sso login` guidance)
  - Documentation: `docs/auth/aws-profiles.md`

- **Cloud Integration Tests** (`test/cloudtest/`, `pkg/provider/s3/`, `internal/cmd/`)
  - S3 provider integration tests using moto (AWS mock server)
  - CLI inspect command end-to-end tests
  - Test helpers for bucket creation, object upload, and isolation
  - Makefile targets: `test-cloud`, `moto-start`, `moto-stop`, `moto-status`
  - CI workflow with moto service container
  - Documentation: `docs/development/testing.md`

### Changed

- S3 provider test coverage increased from 49% to 97% with cloud integration tests
- `ec2/imds` promoted from indirect to direct dependency (IMDS timeout control)

### Fixed

- `make install` now correctly installs binary to `~/.local/bin`

## [0.1.0] - 2026-01-03

Initial public release of Gonimbus - a Go-first library + CLI + server for large-scale inspection and crawl of cloud object storage.

### Added

- **Provider Interface & S3 Implementation** (`pkg/provider/`)
  - Abstract provider interface with `List`, `Head`, and `Close` methods
  - S3 provider using AWS SDK v2 with default credential chain
  - Support for S3-compatible stores (Wasabi, Cloudflare R2, DigitalOcean Spaces)
  - Custom endpoint and explicit credential configuration

- **Pattern Matching Layer** (`pkg/match/`)
  - Doublestar glob pattern matching for cloud object keys
  - Prefix derivation algorithm for efficient listing at scale
  - Include/exclude pattern support
  - Hidden file detection and filtering

- **JSONL Output Layer** (`pkg/output/`)
  - Typed record envelopes: `gonimbus.object.v1`, `gonimbus.error.v1`, `gonimbus.progress.v1`
  - Stream-friendly JSONL writer with atomic line writes
  - Configurable progress emission

- **Crawl Engine** (`pkg/crawler/`)
  - Bounded streaming pipeline: lister → matcher → writer
  - Configurable concurrency and rate limiting
  - Backpressure via bounded channels
  - Context cancellation and graceful shutdown
  - Progress tracking and summary statistics

- **Job Manifest Schema** (`pkg/manifest/`)
  - JSON Schema validated job manifests (YAML/JSON)
  - Connection, match, crawl, and output configuration
  - Strict validation with clear error messages

- **CLI Commands** (`internal/cmd/`)
  - `gonimbus crawl` - Run crawl jobs from manifest files
  - `gonimbus inspect` - Quick inspection of objects or prefixes
  - `gonimbus doctor` - Environment and credential diagnostics
  - `gonimbus serve` - HTTP server with health endpoints
  - `gonimbus version` - Version and build information

- **Server Skeleton** (`internal/server/`)
  - Chi-based HTTP router with middleware stack
  - Health check endpoints (`/health`, `/health/live`, `/health/ready`, `/health/startup`)
  - Prometheus metrics endpoint (`/metrics`)
  - Version endpoint (`/version`)
  - Panic recovery and error handling middleware

- **Documentation**
  - Storage provider configuration guide (`docs/appnotes/storage-providers.md`)
  - Example manifests for common use cases (`examples/manifests/`)
  - CLI usage examples (`examples/cli/`)

### Infrastructure

- Makefile with quality gates (`make check-all`, `make prepush`)
- License-audit target with dependency cooling policy (`.goneat/dependencies.yaml`)
- golangci-lint integrated via goneat assess
- Release signing workflow (minisign + optional PGP)
- Embedded app identity via `.fulmen/app.yaml`
- gofulmen v0.2.1 / Crucible v0.3.0 integration
- ADR-0001: Embedded assets over directory walking
- ADR-0002: Pathfinder boundary constraints in tests

[Unreleased]: https://github.com/3leaps/gonimbus/compare/v0.6.4...HEAD
[0.6.4]: https://github.com/3leaps/gonimbus/compare/v0.6.3...v0.6.4
[0.6.3]: https://github.com/3leaps/gonimbus/compare/v0.6.2...v0.6.3
[0.6.2]: https://github.com/3leaps/gonimbus/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/3leaps/gonimbus/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/3leaps/gonimbus/compare/v0.5.4...v0.6.0
[0.5.4]: https://github.com/3leaps/gonimbus/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/3leaps/gonimbus/compare/v0.5.2...v0.5.3
[0.5.2]: https://github.com/3leaps/gonimbus/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/3leaps/gonimbus/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/3leaps/gonimbus/compare/v0.4.7...v0.5.0
[0.4.7]: https://github.com/3leaps/gonimbus/compare/v0.4.6...v0.4.7
[0.4.6]: https://github.com/3leaps/gonimbus/compare/v0.4.5...v0.4.6
[0.4.5]: https://github.com/3leaps/gonimbus/compare/v0.4.4...v0.4.5
[0.4.4]: https://github.com/3leaps/gonimbus/compare/v0.4.3...v0.4.4
[0.4.3]: https://github.com/3leaps/gonimbus/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/3leaps/gonimbus/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/3leaps/gonimbus/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/3leaps/gonimbus/compare/v0.3.7...v0.4.0
[0.3.7]: https://github.com/3leaps/gonimbus/compare/v0.3.6...v0.3.7
[0.3.6]: https://github.com/3leaps/gonimbus/compare/v0.3.5...v0.3.6
[0.3.5]: https://github.com/3leaps/gonimbus/compare/v0.3.4...v0.3.5
[0.3.4]: https://github.com/3leaps/gonimbus/compare/v0.3.3...v0.3.4
[0.3.3]: https://github.com/3leaps/gonimbus/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/3leaps/gonimbus/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/3leaps/gonimbus/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/3leaps/gonimbus/compare/v0.2.3...v0.3.0
[0.2.3]: https://github.com/3leaps/gonimbus/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/3leaps/gonimbus/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/3leaps/gonimbus/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/3leaps/gonimbus/compare/v0.1.8...v0.2.0
[0.1.8]: https://github.com/3leaps/gonimbus/compare/v0.1.7...v0.1.8
[0.1.7]: https://github.com/3leaps/gonimbus/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/3leaps/gonimbus/compare/v0.1.5...v0.1.6
[0.1.5]: https://github.com/3leaps/gonimbus/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/3leaps/gonimbus/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/3leaps/gonimbus/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/3leaps/gonimbus/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/3leaps/gonimbus/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/3leaps/gonimbus/releases/tag/v0.1.0
