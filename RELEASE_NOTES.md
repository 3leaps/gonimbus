# Release Notes

This file contains release notes for up to the three most recent releases in reverse chronological order. For the complete release history, see the [CHANGELOG](CHANGELOG.md) or the [docs/releases/](docs/releases/) directory.

---

## [0.5.2] - 2026-12-02

**Terminal `gonimbus.operation.error.v1` record for failed `transfer reflow` and `content probe` runs, distinct `CREDENTIALS_*` failure codes, opt-in `--no-credential-refresh` for AWS SSO, `--readonly` enforcement on every reflow path, a process exit status that matches the reported code, and smaller stripped release binaries**

v0.5.2 ends a `transfer reflow` or `content probe` run that fails after it has started with one machine-readable terminal record carrying a run-level error class and a stable cause code, distinguishes expired, failed and disabled credential refreshes, adds an opt-in mode that never refreshes an expired AWS SSO token, makes `transfer reflow` honor `--readonly` on every path, and ships release binaries about 30% smaller.

- **Terminal operation error record.** Once a `transfer reflow` run header is written, every handled failure ends with exactly one `gonimbus.operation.error.v1` record as the last stdout line, on both execution paths and after provider setup failures; `content probe` writes it just before its summary. Exits before the run starts (flag, argument or environment rejection, a `--readonly` refusal) write no record; a failed stdout write, hard termination or a crash may leave no complete record or summary. Classify on `error_class` and `cause.code`, reading `cause.disposition` first. Successful runs and `--dry-run` emit none.
- **Credential failure codes.** `CREDENTIALS_EXPIRED`, `CREDENTIALS_REFRESH_FAILED` and `CREDENTIALS_REFRESH_DISABLED` replace `INTERNAL` for credential refresh failures on S3 and GCS. Both reflow paths now abort on the same run-fatal failures. Upgrade producer and consumer together: older builds reject the new codes as unknown upstream codes.
- **`--no-credential-refresh` / `GONIMBUS_NO_CREDENTIAL_REFRESH`.** An expired cached AWS SSO token is never refreshed and the token cache is never rewritten; requests fail with `CREDENTIALS_REFRESH_DISABLED` or `CREDENTIALS_EXPIRED`. Off by default; applies to SSO sessions, `doctor`, and background index builds.
- **Process exit status matches the reported code.** A failed command exits with the code its error reports (for example `40`, `32`, `51`, or `130` for a cancelled reflow) instead of `1`; errors without a code, including flag parsing errors, still exit `1`. A script that tests for exactly `1` sees the specific code instead; with `pipefail` a failure is still a failure, but a caller that reads the numeric pipeline status sees the new code.
- **`--readonly` on every reflow path.** A non-dry-run reflow or any `--resume-run` exits `40` before the run starts.
- **Smaller release binaries.** Built with `-s -w` and `-trimpath`; about 30% smaller, with function names and line numbers kept in stack traces. Cooled Go dependency refresh.

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.5.2
```

See [docs/releases/v0.5.2.md](docs/releases/v0.5.2.md) for the complete release notes.

---

## [0.5.1] - 2026-11-20

**Opt-in `--require-source-match` source-read binding and input `source_version_id` native version pinning for `transfer reflow`, additive `provider.RevisionHeader` (`HeadRevision`), Go `1.26.11` security and dependency updates, and retirement of `-tags gonimbus_libsql`**

v0.5.1 adds opt-in strict source-read binding (`--require-source-match`) and input-side native version pinning (`source_version_id`) for `transfer reflow` across both `pkg/reflow` and the CLI pool so copied bytes match the admitted source revision before destination writes, adds `provider.RevisionHeader` (`HeadRevision`) on S3 and GCS providers, updates the Go toolchain pin to `go1.26.11` (`GO-2026-6859`) with cooled Go module refreshes, and retires the opt-in `-tags gonimbus_libsql` build tag.

- **Strict source-read binding (`--require-source-match`).** Binds `transfer reflow` source reads to the admitted ETag or native object version via `provider.RevisionGetter` across copy, conditional copy, quarantine copy, and duplicate body comparisons. Refuses non-`RevisionGetter` sources at preflight (exit code `40`, `reason: "replay_unverifiable"`), fails closed on missing expected tokens (`reason: "source_token_missing"`), separates `source_changed` from `not_found` without misclassifying source `412` responses as destination collisions, and records read-bound `source_etag`, optional `source_version_id`, and `source_match` on pinned terminal records while preserving byte-identical unpinned output.
- **Native input version pinning (`source_version_id`) and `provider.RevisionHeader`.** Honors optional `source_version_id` on `gonimbus.reflow.input.v1` via S3 `VersionId` and GCS generation-pinned reads (including historical versions after overwrite or behind S3 delete markers), performs dual-token ETag verification before writing destination bytes, routes mandatory metadata and `overwrite-if-source-newer` timestamp lookups through `HeadRevision` rather than unversioned `Head`, and fails closed (`replay_unverifiable`) on blank/null tokens, S3 `"null"`, non-positive GCS generations, and non-versioned (`file://`) providers.
  - **Compatibility guard:** If you rely on source binding, including `source_version_id`, pass `--require-source-match`. gonimbus 0.5.0 and earlier reject the flag, so the run fails closed. Without the flag, 0.5.0 ignores `source_version_id` and copies the current object.
- **Go `1.26.11` toolchain (`GO-2026-6859`) and cooled dependency updates.** Updates the Go toolchain pin to `go1.26.11` (keeping the `go 1.26.0` directive), refreshes cooled Go module dependencies (`aws-sdk-go-v2`, `cloud.google.com/go/storage`, `google.golang.org/api`, `modernc.org/sqlite`, `doublestar`, `chi`, `pflag`, `golang.org/x/*`, `grpc`), and bumps CI `golangci-lint` to `v2.15.0`.
- **Retirement of opt-in `-tags gonimbus_libsql`.** Removes the opt-in `-tags gonimbus_libsql` build tag and `github.com/tursodatabase/go-libsql` dependency because Go `1.26.11` rejects precompiled LTO bitcode sections in `#cgo LDFLAGS` static archives. Local SQLite indexes continue using pure-Go `modernc.org/sqlite`; remote `libsql://` and `https://` index URLs fail closed with `"remote libsql is not supported in this release"`.

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.5.1
```

See [docs/releases/v0.5.1.md](docs/releases/v0.5.1.md) for the complete release notes.

---

## [0.5.0] - 2026-11-11

**`durable-index/v0` contract adoption and plan safeguards, `parquet-inventory/v0` ZSTD segments with legacy dual-read and portable relative markers, truthful dot-segment policy and per-run engine provenance, discovered `segments` build scopes and offline `migrate-match-scope`, and Gen-2.1 release ceremony refinements**

v0.5.0 adopts the `durable-index/v0` contract (`ADR-0017`, `DDR-0004`) across
durable index planning, segment emission, and verification; enforces fail-closed
`scope_loss` admission on successor durable builds unless an explicit pinned
acknowledgment is supplied; switches durable segment writes to
`parquet-inventory/v0` with `ZSTD` compression (~3.2× smaller segments) while
preserving full dual-read compatibility with existing `0.4.x` (`durable-v2`)
indexes and adding portable relative marker paths; records truthful
`include_hidden: true` durable set identity, `dot_segment_policy`,
`dot_segment_rows`, and per-run `gonimbus_version` / `gonimbus_commit` /
`gonimbus_vcs_modified` provenance; introduces `build.scope.type: segments`
(`ADR-0009`) and offline discovered-scope proposals in
`index migrate-match-scope`; and refines the release ceremony to Gen-2.1.

- **`durable-index/v0` plan canonicalization, `plan_digest`, and `scope_loss`
  safeguards.** Vendors and pins the upstream `durable-index/v0` contract
  closure (`3leaps/crucible` `v0.2.9`) under
  `internal/contracts/durableindex/v0/upstream/` (`make
contract-fixture-integrity`). Compiles canonical `unicode-prefix/v0` prefix
  plans, computes the length-framed `durable-index/v0/plan\0` SHA-256
  `plan_digest`, compares proposed plans against the verified parent publication
  by raw UTF-8 byte-prefix containment, and refuses unexplained prefix coverage
  reductions (`scope_loss`) on `--format durable` and `--format both` (warning
  on standalone `--format sqlite`) unless all four
  `--acknowledge-scope-loss-{parent,plan,by,at}` flags binding
  `(parent_manifest_sha256, proposed_plan_digest, actor, at)` are supplied and
  persisted with `counts.retained_unobserved_rows`.
- **`parquet-inventory/v0` ZSTD segment emission, legacy `0.4.x` dual-read, and
  portable relative markers.** Emits `DDR-0004` `parquet-inventory/v0` ZSTD
  segments (nested `revision`, `first_seen`/`last_seen`/`last_changed`, optional
  `deleted`, 3-level revision-bound `enrichments` LIST, and 9-digit
  `.000000000Z` UTC timestamps) while retaining same-FD dual-read compatibility
  with `0.4.x` (`durable-v2`) flat Snappy segments (`128 MiB` whole-member
  uncompressed byte ceiling for `parquet-inventory/v0` vs `1 GiB` whole-segment
  ceiling for legacy segments). Adds `manifest_rel_path`, `segment_rel_dir`
  (`"."` in the CLI run layout or a layout-dependent relative directory), and
  `complete_rel_path` alongside primary marker paths so `v0.5.0+` readers
  resolve copied or relocated index directories locally while `<= v0.4.7`
  readers continue reading via the primary paths.
- **Truthful dot-segment policy (`include_hidden: true`), `dot_segment_rows`,
  and per-run engine provenance.** Confirmed-complete durable index builds
  (`--format durable` and `--format both`) ingest all enumerated keys in scope,
  including keys with `.`-prefixed path segments (`dot_segment_policy:
"include"`), and record `"include_hidden": true` in `identity.json` (deriving
  a distinct `v0.5.0` `index_set_id` without modifying existing `0.4.x` sets).
  Reports `dot_segment_policy` and `dot_segment_rows` in
  `gonimbus.index.manifest.v1` (`counts.dot_segment_rows`) and
  `gonimbus.index.build_result.v1`, and records `gonimbus_version`,
  `gonimbus_commit`, and `gonimbus_vcs_modified` across `manifest.json`,
  `complete.json`, and `gonimbus.index.build_result.v1`.
- **Discovered `segments` build scope (`ADR-0009`) and offline
  `index migrate-match-scope`.** Ratifies `ADR-0008`, `ADR-0009`, and `DDR-0001`
  (`Accepted`). Adds `build.scope.type: segments` (`pkg/scope`) for partitioned
  layouts with literal or discovered middle segments and a terminal `**` subtree
  without changing existing `date_partitions` identity hashes, and extends
  `gonimbus index migrate-match-scope` (`convertible`, `already_compatible`,
  `already_migrated`, `refused`) with an optional `discovered_scope_proposal`
  audit field and `--propose-discovered-scope`.
- **Gen-2.1 release ceremony refinements and pinned `0.4` minor-line packages.**
  Updates `scripts/release-publish.sh` to the verified 1+1 download pattern,
  adds staged-tag verification, `noclobber` + expected tag-object/commit anchor
  binding, `<tag>.txt` + 3-line attribution footer validation, worktree-aware
  `GONIMBUS_GPG_HOMEDIR` containment, and offline portability/write-guard/recovery
  test suites (`make release-tooling-test`), pins `goneat v0.6.8` and
  `goneat-tools-runner-glibc:v0.5.15`, and preserves `v0.4.7` as a pinned
  minor-series package (`3leaps/tap/gonimbus@0.4` and `3leaps/gonimbus-0.4`).

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.5.0
```

See [docs/releases/v0.5.0.md](docs/releases/v0.5.0.md) for the complete
release notes.
