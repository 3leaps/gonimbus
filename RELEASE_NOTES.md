# Release Notes

This file contains release notes for up to the three most recent releases in reverse chronological order. For the complete release history, see the [CHANGELOG](CHANGELOG.md) or the [docs/releases/](docs/releases/) directory.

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
