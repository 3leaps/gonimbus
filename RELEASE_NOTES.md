# Release Notes

This file contains release notes for up to the three most recent releases in reverse chronological order. For the complete release history, see the [CHANGELOG](CHANGELOG.md) or the [docs/releases/](docs/releases/) directory.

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

---

## [0.5.3] - 2026-12-07

**Linear-time `content probe` `until_resolved` parsing, split multi-byte UTF-8 XML chunk fix, and cooled dependency and tooling pin updates**

v0.5.3 replaces full-buffer re-parsing on every chunk in `content probe` `until_resolved` with incremental linear-time parsing for `xml_xpath` (including `xpath_priority`) and unanchored `regex` patterns with a positive maximum match width up to 64 KiB (other `regex` patterns defer full scans until a usable leading literal prefix appears, or scan the accumulated buffer when none exists), fixes a false `parse_error` when a multi-byte UTF-8 character in XML element text spans a chunk boundary (output is otherwise unchanged for valid inputs), clarifies `content probe` extractor limits and `chunk_bytes` sizing in CLI help and user guides, and refreshes cooled Go dependencies and tooling pins.

- **Linear-time `until_resolved` probing.** `xml_xpath` (including `xpath_priority`) uses a single-pass streaming XML decoder across chunks, and unanchored `regex` patterns with a positive maximum match width up to 64 KiB and no word boundaries scan incrementally in time linear in bytes read. Other `regex` patterns defer full-buffer scans until a usable leading literal prefix appears (when one exists), and patterns without a usable leading literal prefix scan the accumulated buffer on each chunk. Output records are unchanged for valid inputs outside the split-UTF-8 XML fix below.
- **Split multi-byte UTF-8 in XML element text.** Splitting a multi-byte UTF-8 character across a chunk boundary in XML element text no longer ends an `until_resolved` probe with a false `parse_error`.
- **Dependencies and tooling.** Refreshes cooled Go module dependencies and updates `goneat` (`v0.6.11`) and CI runner (`goneat-tools-runner-glibc:v0.5.18`) pins.

### Upgrade

```bash
brew install 3leaps/tap/gonimbus
go install github.com/3leaps/gonimbus/cmd/gonimbus@v0.5.3
```

See [docs/releases/v0.5.3.md](docs/releases/v0.5.3.md) for the complete release notes.
