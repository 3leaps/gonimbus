# Release Notes

This file contains release notes for up to the three most recent releases in reverse chronological order. For the complete release history, see the [CHANGELOG](CHANGELOG.md) or the [docs/releases/](docs/releases/) directory.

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

---

## [0.6.0] - 2026-12-08

**Streaming `json_path` and `delimited` (CSV/TSV) extractors for `content probe`, closed If-Absent probe cause codes in `transfer reflow`, and PDR-0008/PDR-0010 release tooling conformance**

v0.6.0 expands `content probe` under `read_strategy.mode: until_resolved` with single-pass streaming `json_path` extraction and a new `type: delimited` extractor for CSV, TSV, and custom single-rune delimited files; adds closed machine-readable cause codes (`probe_error_code`, `probe_error_reason`) for `transfer reflow --if-absent` destination probe errors with hardened CLI redaction; and conforms the release signing and publication toolchain to PDR-0008 and PDR-0010.

- **Streaming `json_path` under `until_resolved`.** All `json_path` extractors share one single-pass linear-time JSON token stream, settling on the first occurrence of each path (`all_required_settled` stops early without scanning to `max_bytes`). In both `fixed_window` and `until_resolved`, JSON `null` is now treated as unresolved (missing) rather than `"null"` (behavior change), and integer literals without a fraction or exponent preserve exact digits above 2^53 (fix).
- **Streaming `type: delimited` extractor.** New stdlib `encoding/csv` extractor with strict RFC 4180 quoting supports CSV, TSV (`"tab"` / `"\t"`), and custom single-rune delimiters, optional headers (`has_header`), preamble skipping (`skip_lines` or RE2 `header_match`), named (`column`, optional `case_insensitive`) or indexed (`column_index`) lookup, and `data_row` selection in both `fixed_window` and `until_resolved`. Extractors sharing identical table framing share one streaming reader.
- **Closed If-Absent probe cause codes.** `transfer reflow` emits additive `probe_error_code` and `probe_error_reason` fields on `gonimbus.reflow.summary.v1` and `gonimbus.warning.v1` using the same closed vocabulary as `gonimbus.operation.error.v1`, alongside hardened CLI redaction.
- **PDR-0008 / PDR-0010 release tooling conformance.** Unified release asset catalog (`config/release/release-assets.json`), `decernor >= 0.1.9` enforcement without `PATH` fallback, pre-publication verification record (`GONIMBUS_PREPUBLISH_RECORD`), `make release-find-run`, archived retired `v0.2.0`–`v0.4.2` minisign key (`DE44B5D37442A1C0`), and `pkg/reflow/source_match_test.go` stability hardening.

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.6.0
```

See [docs/releases/v0.6.0.md](docs/releases/v0.6.0.md) for the complete release notes.
