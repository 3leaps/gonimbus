# Release Notes

This file contains release notes for up to the three most recent releases in reverse chronological order. For the complete release history, see the [CHANGELOG](CHANGELOG.md) or the [docs/releases/](docs/releases/) directory.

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

---

## [0.5.4] - 2026-12-07

**Two-request bounded transport for `content probe` `until_resolved` (output-neutral) and throughput test stability fix**

v0.5.4 decouples `content probe` `until_resolved` transport range requests from logical `chunk_bytes` resolution steps (at most two range requests per object, excluding bounded retries on transient mid-stream read errors) with no output change, and hardens `TestLaneCapDoesNotReduceListBudgetUtilization` against scheduling jitter on loaded runners.

- **Two-request bounded `until_resolved` transport.** Request 1 reads `[0, min(chunk_bytes, read_limit)-1]` drained to EOF so HTTP keep-alive connection reuse stays intact for early-resolving objects. When required extractors remain unresolved, Request 2 opens one bounded range `[bytes_read, read_limit-1]` wrapped in `io.LimitReader`, stepped in exact `chunk_bytes` logical chunks with bounded offset-preserving retries on transient mid-stream read errors. Output records are unchanged.
- **Connection-setup and transfer trade.** Objects resolving during the second read close their body early (giving up the connection) and can transfer additional buffered bytes past `bytes_read` (bounded by `max_bytes`, subject to retries and server `Range` compliance). On high-latency TLS paths, chunk-2 resolutions can be slower than `v0.5.3`, chunk-3 resolutions are roughly break-even, and chunk-4 onward through unresolved objects are faster. Size `chunk_bytes` so typical objects resolve in the first chunk.
- **Test stability.** Hardened `TestLaneCapDoesNotReduceListBudgetUtilization` (`test/indexlanethroughput/sweep_test.go`) against scheduling jitter on loaded runners.

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.5.4
```

See [docs/releases/v0.5.4.md](docs/releases/v0.5.4.md) for the complete release notes.
