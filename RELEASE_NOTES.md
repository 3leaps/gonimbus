# Release Notes

This file contains release notes for up to the three most recent releases in reverse chronological order. For the complete release history, see the [CHANGELOG](CHANGELOG.md) or the [docs/releases/](docs/releases/) directory.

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
