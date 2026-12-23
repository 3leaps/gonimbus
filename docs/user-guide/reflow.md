# Reflow: Content-Aware Data Reorganization

## The Problem

Large-scale cloud storage grows organically. Systems accumulate millions of objects in structures that made sense when the bucket was small but break down at scale:

- **Date buried under entity**: A telemetry bucket organized as `{device_id}/{date}/data.json` — querying "all data for January 2025" requires listing every device
- **Arrival date vs actual date**: Files land in folders based on _when they arrived_, not _what they represent_ — late transmissions, retries, and network delays cause systematic misfiling
- **Duplicate files**: The same data retransmitted across multiple days, inflating storage and confusing queries
- **Mixed schemas**: Multiple data sources writing to the same bucket with different formats and naming conventions

These aren't hypothetical problems. They're the natural consequence of real-world systems operating at scale — devices with intermittent connectivity, batch jobs that retry on failure, collection systems designed for convenience rather than query patterns.

**The core issue**: The path structure tells you _where_ the data landed, not _what_ the data actually is. And at 10M+ objects, you can't afford to enumerate everything to find what you need.

## The Solution: Index → Probe → Reflow

Gonimbus addresses this with a three-stage pipeline:

```
┌─────────┐     ┌─────────┐     ┌─────────┐     ┌─────────────┐
│  Index   │ ──► │  Probe  │ ──► │ Reflow  │ ──► │ Destination │
│  Build   │     │ Content │     │ Transfer│     │  (correct   │
│          │     │         │     │         │     │  structure) │
└─────────┘     └─────────┘     └─────────┘     └─────────────┘
  Catalog         Extract         Copy with        Organized
  source          routing         key rewrite      for queries
  objects         fields
```

Each stage addresses a specific challenge:

| Stage      | Challenge                                       | What It Does                                         |
| ---------- | ----------------------------------------------- | ---------------------------------------------------- |
| **Index**  | "I can't afford to list 30M objects every time" | Build a searchable catalog with scoped enumeration   |
| **Probe**  | "The path says Dec 3 but the file says Nov 30"  | Extract the _real_ values from file content          |
| **Reflow** | "I need date-first paths, not entity-first"     | Copy to a corrected structure using extracted values |

## When You Need Reflow

Not every data movement requires the full pipeline. Here's how to decide:

| Situation                                           | Solution                                                     |
| --------------------------------------------------- | ------------------------------------------------------------ |
| Simple copy between buckets                         | `gonimbus transfer` with path template                       |
| Reorganize paths using path segments only           | `gonimbus transfer reflow` (no probe needed)                 |
| Path structure is wrong AND path values are correct | `transfer reflow` with `--rewrite-from` / `--rewrite-to`     |
| Path values are wrong — need data from inside files | Full pipeline: `index` → `content probe` → `transfer reflow` |

The full Index → Probe → Reflow pipeline is for the hardest case: **the data you need to route on is inside the files, not in the paths**.

## Terminal write receipts

Terminal `gonimbus.reflow.v1` records optionally include:

- `dest_sha256`: full logical-payload SHA-256 after an acknowledged write,
  including the empty-object digest. Retries and multipart replay are not
  counted twice. This is a transfer receipt, not independent read-back proof.
- `dest_etag`: the write-response ETag, not a payload SHA-256 or the prior
  `collision.dest_etag_observed` value. Its meaning depends on the destination
  provider:
  - S3: the object's ETag with surrounding quotes removed. For multipart uploads
    it is not an MD5 of the content.
  - GCS: the object's ETag as GCS returns it, an opaque version token.
  - `file://`: a metadata version token, the hex SHA-256 of the file's size,
    modification time and mode. It is 64 hex characters but is not a content
    digest: do not interpret it as, or compare it with, `dest_sha256`. Two
    matching tokens do not prove matching content.

  Compare `dest_etag` only with an ETag from the same provider for the same
  object. Use `dest_sha256` for content.

- `dest_version_id`: the write-response opaque revision string (S3 version or
  GCS generation). Unknown, S3 null-version, and file revisions are omitted.
- `source_last_modified`: a known input/listing or admitted source-read
  observation, formatted in UTC. It does not bind a source revision.

Destination claims are omitted for skips, failures, dry runs, and in-progress
records. A successful quarantine reports the actual quarantine destination.
Unknown or unsafe handles are omitted, never partially redacted into different
identifiers. Receipt construction adds no provider requests. Digests can
fingerprint sensitive content and are not de-identification.

`inspect-pair` passes these fields through as upstream claims, including on
mismatch or out-of-scope outcomes. They do not alter destination-scope admission
or the verdict. `dest_etag_observed` remains the independent HEAD observation;
passing a version or hash through does not verify either claim. Existing
consumers may continue ignoring the additive fields in the unchanged v1 schema.

## Stage 1: Index Build

Before probing or reflowing, you need to know _what's there_. For large buckets, a scoped index build avoids enumerating the entire bucket.

### Why Not Just List Everything?

At scale, listing is expensive:

| Objects | Approximate List Time | API Calls (1000/page) |
| ------- | --------------------- | --------------------- |
| 100K    | ~10 seconds           | 100                   |
| 1M      | ~2 minutes            | 1,000                 |
| 10M     | ~20 minutes           | 10,000                |
| 100M    | ~3 hours              | 100,000               |

If you only need December's data across 50 entities, listing all 100M objects wastes 99%+ of the work.

### Scoped Builds

Path scoping tells the index builder exactly which prefixes to enumerate:

```yaml
version: "1.0"

connection:
  provider: s3
  bucket: telemetry-data
  region: us-east-1
  base_uri: s3://telemetry-data/collection/

identity:
  storage_provider: aws_s3
  cloud_provider: aws
  region_kind: aws
  region: us-east-1

build:
  scope:
    type: date_partitions
    discover:
      segments:
        - index: 0 # Entity IDs — discover all
    date:
      segment_index: 1 # Date is second segment
      format: "2006-01-02"
      range:
        after: "2025-12-01"
        before: "2026-01-01"

  match:
    includes:
      - "**/*.json"
```

This builds an index of only December 2025 data. With scoping, a 30M-object bucket might yield 150K indexed objects in 30 seconds instead of 3 minutes.

For more on index strategy and scoped builds, see [Local Index](index.md).

### Query the Index

Once built, queries are instant:

```bash
# Count objects matching a pattern
gonimbus index query 's3://telemetry-data/collection/' \
  --pattern '**/*.json' --count

# Get full JSONL records
gonimbus index query 's3://telemetry-data/collection/' \
  --pattern '**/readings-*.json'
```

## Stage 2: Content Probe

This is the stage that makes reflow "content-aware." The probe reads the first N bytes of each object and extracts structured fields using configurable extractors.

### Why Inspect Content?

Because the path lies.

Consider a telemetry system where devices upload daily readings. Device 42 has connectivity issues — its December 8 reading doesn't arrive until December 15 and lands in the `2025-12-15/` folder. The filename says `readings-20251208.json`, and the JSON inside confirms `"date": "2025-12-08"`. But the path says December 15.

If you reorganize using path-based date alone, you'll file December 8's data under December 15. Content probing catches this:

```yaml
# probe-config.yaml
extract:
  - name: actual_date
    type: json_path
    path: $.date
```

```bash
# Extract the real date from each file
gonimbus content probe --stdin \
  --config probe-config.yaml \
  --emit reflow-input \
  < uris.txt > probe-output.jsonl
```

### Extraction Types

| Type        | Content Format | Config                              | Example                           |
| ----------- | -------------- | ----------------------------------- | --------------------------------- |
| `json_path` | JSON           | `json_path: $.data.timestamp`       | Extract nested JSON fields        |
| `xml_xpath` | XML            | `xpath: //Header/Date`              | Extract XML elements              |
| `delimited` | CSV/TSV/tables | `column: report_date`               | Extract headered/indexed columns  |
| `regex`     | Any text       | `pattern: date=(\d{4}-\d{2}-\d{2})` | Pattern match with capture groups |

### Byte Window

The probe reads only the first N bytes (default 4096, max 10MB). For most structured data, the routing fields appear in headers or early in the document. This avoids downloading entire large files just to read a date.

```bash
# Read first 8KB (enough for most XML/JSON headers)
gonimbus content probe --stdin --config probe.yaml --bytes 8192 --emit reflow-input < uris.txt
```

### When Required Fields Sit Deeper

Some structured documents put the routing field well past the prologue — large XML invoices, settlement files, or any format whose target element sits behind a long header. The 10 MB fixed-window cap protects against accidentally downloading whole files, but it also means a probe configured with `fixed_window` may not see the field at all.

For these cases, opt in to bounded incremental reads with `read_strategy.mode: until_resolved`. The probe issues monotonic range reads and stops at the first chunk that resolves every required extractor:

```yaml
# probe-config.yaml — reach deeper into large structured docs
read_strategy:
  mode: until_resolved
  max_bytes: 16MB
  chunk_bytes: 64KB
quarantine_prefix: "_unresolved/"

extract:
  - name: business_date
    type: xml_xpath
    xpath: //BusinessDate
    required: true
    on_missing: quarantine
```

Two operator choices matter here:

- **`required: true`** marks the field as load-bearing — if the probe cannot resolve it within `max_bytes`, the record is anomalous.
- **`on_missing`** decides what to do with anomalies. `fail` halts the record (emits `gonimbus.error.v1`, forwards nothing). `quarantine` keeps the pipeline moving: the probe emits a reflow input with `routing_class: "quarantine"`, and reflow files it under a parallel location — see [Quarantine Routing](#quarantine-routing) below.

`until_resolved` supports `xml_xpath`, `json_path`, `delimited`, and `regex` extractors. For `json_path`, JSON `null` is treated as unresolved (missing), and the first occurrence of a path settles the field (duplicate keys are non-standard RFC 8259 §4; under `until_resolved`, a first occurrence that is `null` or an empty/whitespace string settles the field as missing without scanning to `max_bytes`).

**Cost model and `chunk_bytes` sizing:** `xml_xpath` (including `xpath_priority`), `json_path` (all `json_path` extractors share one single-pass token stream), `delimited` (with extractors sharing the same table framing running on one single-pass streaming reader), and `regex` patterns with a positive fixed maximum length up to 64 KiB and no anchors or word boundaries parse incrementally in time linear in bytes read. Other `regex` patterns defer full scans until a usable leading literal prefix appears (when one exists), then evaluate against the accumulated buffer; patterns without a usable leading literal prefix evaluate against the accumulated buffer on each chunk. `chunk_bytes` is the logical resolution step; transport reads the first chunk `[0, chunk_bytes)` and, only if required extractors remain unresolved, opens at most one bounded range read `[chunk_bytes, read_limit)` for the remainder (at most two range requests per object, excluding bounded retries on transient mid-stream read errors). Choose `chunk_bytes` so the typical object resolves in the first chunk, keeping connection reuse intact: an object that resolves during the second read closes its body early (giving up the connection) and can transfer more than `bytes_read`, with overshoot depending on the network path and bounded by `max_bytes` (subject to transport buffering, retries, and server `Range` compliance).

### Delimited Text (`delimited`)

Use `type: delimited` to discover a header row (with optional preamble skipping) and extract named or indexed columns from CSV, TSV, pipe-delimited, or custom-delimited files in both `fixed_window` and `until_resolved` modes:

```yaml
read_strategy:
  mode: until_resolved
  max_bytes: 2MB
  chunk_bytes: 64KB
quarantine_prefix: "_unresolved/"

extract:
  - name: site_id
    type: delimited
    delimiter: "," # optional, default ","; accepts "\t" or "tab" for TSV
    has_header: true # optional, default true (false for headerless files)
    header_match: "^site_id," # optional RE2 regex; mutually exclusive with skip_lines
    column: "site_id" # column name (requires has_header: true); mutually exclusive with column_index
    case_insensitive: false # optional, default false
    data_row: 0 # optional >= 0, default 0 (first data record after header)
    required: true
    on_missing: quarantine
  - name: report_date
    type: delimited
    delimiter: ","
    header_match: "^site_id,"
    column: "report_date"
    required: true
    on_missing: quarantine
```

Parsing rules:

- **Delimiter:** single valid Unicode character (default `","`); `"tab"` and `"\t"` map to tab (`'\t'`). Multi-rune strings, NUL (`\x00`), `\r`, `\n`, and `"` are rejected at config validation.
- **BOM:** a single leading UTF-8 BOM (`0xEF 0xBB 0xBF`) is stripped before preamble scanning or CSV parsing. UTF-16 LE (`0xFF 0xFE`) and UTF-16 BE (`0xFE 0xFF`) BOMs return `parse_error` (`UTF-16 input is not supported`).
- **Line endings:** LF (`\n`) and CRLF (`\r\n`) are accepted interchangeably. Bare CR (`\r`) is not treated as a row terminator.
- **Quoting:** strict RFC 4180 double-quote rules (`LazyQuotes = false`, `TrimLeadingSpace = false`, `FieldsPerRecord = -1`). Truncation mid-quote or mid-record at `max_bytes_reached` (or a `fixed_window` boundary) is treated as incomplete (unresolved), not `parse_error`; an unclosed quote at true EOF (`stream_exhausted`) is a `parse_error`, while a valid final record without a trailing newline at EOF resolves normally.
- **Blank lines vs. empty records:** completely blank lines are skipped natively by `encoding/csv`, whereas a delimiter-only record such as `,,` counts toward `data_row` (with empty or whitespace-only cells remaining unresolved).
- **Duplicate headers:** if a requested `column` name matches more than one header cell (including under `case_insensitive: true`), the field is left unresolved with an ambiguous-header reason and handled by `required` / `on_missing`. Duplicates among unrequested columns are ignored.

For XML documents with alternate date tags, `xml_xpath` can use `xpath_priority` instead of scalar `xpath`. The first path is authoritative for early termination; lower-priority matches are fallback evidence until EOF. If a required lower-priority value wins because `max_bytes` or the fixed-window boundary stopped the read before EOF, the probe marks `truncated_fallback: true` and routes the record to quarantine by default, so required `xpath_priority` configs need a top-level `quarantine_prefix` even when `on_missing` is `fail`. Optional priority extractors do not hold the stream open; optional lower-rank values emitted at that early-stop boundary are marked `truncated_fallback` for audit.

Probe output gains a `probe` audit block capturing `bytes_read`, the per-extractor resolution state and `bytes_at_resolution`, priority fields (`resolved_priority`, `resolved_xpath`, `truncated_fallback`) when applicable, `truncated_fallback_count`, and `termination_reason` (`all_required_resolved`, `all_required_settled`, `max_bytes_reached`, `stream_exhausted`, `parse_error`, or `fixed_window`). The audit block is the operator's record of how much was actually read — useful for tuning `max_bytes` and `chunk_bytes` on subsequent runs.

### Bulk Processing

For pipelines with thousands of objects, use concurrency:

```bash
gonimbus content probe --stdin \
  --config probe.yaml \
  --concurrency 32 \
  --emit reflow-input \
  < uris.txt > probe-output.jsonl
```

### Output Modes

| Mode          | Flag                  | Use Case                                     |
| ------------- | --------------------- | -------------------------------------------- |
| Probe results | `--emit probe`        | See extracted values (debugging, validation) |
| Reflow input  | `--emit reflow-input` | Feed directly to `transfer reflow --stdin`   |
| Both          | `--emit both`         | Debugging + pipeline in one pass             |

## Stage 3: Transfer Reflow

The final stage copies objects from source to destination, rewriting keys using template variables that come from either path segments or probe-derived fields.

### Adaptive Parallelism

As of v0.3.3, `--parallel` is a **requested ceiling, not a fixed worker count.**
A run first resolves an **effective ceiling** = `min(--parallel, resource cap)`,
where the resource cap is derived from available memory and the file-descriptor
limit so a large `--parallel` can never exhaust the host. Adaptive mode (on by
default) then varies the _active_ copy concurrency within that ceiling, backing
off when the destination throttles and ramping back up gradually when it stops.

```bash
# --parallel is a requested ceiling (not a fixed dest-worker count). Dest-write
# may run above source, and dest occupancy may exceed --parallel up to the
# recorded dest-domain ceiling; see dest-biased admission below.
# (reflow-input.jsonl carries dest_rel_key per record.)
gonimbus transfer reflow --stdin \
  --dest 's3://dest-bucket/reflowed/' \
  --parallel 256 < reflow-input.jsonl

# Fixed mode: run at the resource-capped effective ceiling, no adaptation.
gonimbus transfer reflow --stdin \
  --dest 's3://dest-bucket/reflowed/' \
  --parallel 64 --no-adaptive < reflow-input.jsonl
```

- **Clamp is visible, never silent.** If the requested ceiling is reduced by the
  resource cap, the run reports it via `concurrency_ceiling_reason` (e.g.
  `resource_capped:memory:cgroup_v2` or `resource_capped:fd`) plus a stderr notice —
  so a lower-than-requested concurrency is explained, not guessed at.
- **`--no-adaptive`** runs fixed at the **effective** ceiling (still resource-capped —
  a fixed `--parallel 9385` is clamped too), for deterministic runs.
- **The run summary carries the concurrency audit** — `concurrency_ceiling_requested`,
  `concurrency_ceiling_effective`, `concurrency_ceiling_reason`, `concurrency_final`,
  `concurrency_max_active`, `concurrency_time_avg_active` (average, not peak), and
  throttle/increase/freeze counters — so you can read the settled concurrency and
  right-size the next run.
- **`--memory-budget` states the transfer's governed memory** (e.g. `8GiB`; config
  key `memory_budget`) instead of deriving it from the detected limit. It governs
  retry buffering and concurrency sizing, not total process memory; invalid values
  are refused before any destination mutation, and values above the detected limit
  are clamped to it. The summary records the limit, budget, sources, resolved retry
  cap, and admission-wait pressure.

Object-store and heterogeneous copies admit source-read and dest-write
independently (**diagnostics-first**, automatic). Dest work may run above
source up to a recorded dest-domain ceiling (twice adaptive `current`,
hard-clamped to twice the effective ceiling). That dest peak may exceed the
`--parallel` request; `--parallel` stays the request and does not need to be
raised. Dual-domain admission applies on both `engine` and `cli-pool` paths.
There is no flag to turn it on. Optional
`gonimbus.reflow.object_path_stage_stats.v1` is a per-domain occupancy
diagnostic, not a throughput claim.

See [Concurrency and Throughput](concurrency-and-throughput.md) for the full
provider-generalized model (resource cap, independent source/dest
admission, AIMD control, transport tuning).

### Execution Paths and Dispatch Transparency

`transfer reflow` has two execution paths for the same verb: the **library
engine** (the embeddable `pkg/reflow` runner) and the **CLI worker pool**.
Dispatch selects the path per run shape. The engine executes live stdin
`gonimbus.reflow.input.v1` copies with an `s3://` source and an object-store
destination, plus positional S3 sources, including the skip-if-duplicate,
fail, overwrite, and overwrite-if-source-newer collision modes for those
destinations. File destinations, file-tree sources, GCS positional sources,
`index.object.v1` stdin, quarantine collision mode, `--preserve-mode`, and a
non-default `--on-source-failure` still report `execution_path: cli-pool`.
Independent source/dest admission applies on **both** paths.

Path selection is **observable evidence, never an implementation detail**:

- Every run and summary record names its path in `execution_path`
  (`engine` | `cli-pool`).
- Requested, resolved, and observed concurrency stay separate fields —
  `parallel` (requested), `concurrency_ceiling_effective` (resolved),
  `concurrency_max_active` (observed peak). Requested is reported as operator
  intent; the execution contract is the normalized **effective** ceiling,
  which both paths execute under and truthfully report alongside the observed
  maximum.
- Both paths are held to a standing behavioral parity gate in the test suite:
  a same-input dual-path harness (output records, checkpoint state, and
  destination sets must be equivalent; both paths must prove genuine
  concurrent overlap to a deterministic lower bound while remaining at or
  below the effective ceiling, on copy-heavy and skip-heavy fixtures), and a
  flag-coverage matrix in which every flag declares and _proves_ its
  disposition on each path — honored, routes to the CLI pool, refused loudly,
  or pinned not-applicable. Silently ignored options are not a legal state.

Checkpoint acknowledgement discipline is shared by both paths: a completed
copy (or a collision-skip decision) is never acknowledged with its success
status if the checkpoint store could not durably record it — the object
reports `failed` with reason `checkpoint.write_failed` and the run exits
non-zero; a later resume against a healthy store converges without landing
any object twice.

**Stated limits of the current guarantees** (tracked, not claimed):

- Interruption/resume guarantees are proven for in-process cancellation with
  in-flight work and real checkpoint state. File destinations using IfAbsent
  publish via same-directory staging plus no-replace link so a hard interrupt
  mid-write does not leave a visible partial final object; full process-kill
  crash-window coverage for every provider path is not claimed yet.
- Concurrent multi-process runs sharing one checkpoint root are not claimed;
  run one transfer per checkpoint at a time.
- The resume pre-check (`ItemDone`) is a best-effort skip; per-destination-key
  arbitration plus conditional creates remain the correctness authority for
  duplicate input lines.
- On the engine, every collision mode shares one checkpoint discipline: the
  terminal item write is strict (a failure reports `failed`/`checkpoint.write_failed`),
  while the auxiliary collision-audit note is best-effort (a store failure warns
  and never changes the terminal). The `quarantine` collision mode still runs on
  the CLI pool and retains its historical behavior until it migrates.
- On Windows the file-descriptor probe reports a soft limit that leaves no
  usable headroom, so the FD cap binds at 1 and serializes copies regardless of
  `--parallel` or the memory budget. The clamp is still reported truthfully
  (`resource_capped:fd`), so the behavior is visible rather than silent, but a
  Windows-representative descriptor probe is not delivered yet; it is tracked
  for the next transfer-concurrency slice.
- `--src-gcp-project` has no reachable `transfer reflow` shape today
  (record streams accept `s3://` sources and positional `gs://` sources are
  refused); it becomes meaningful when GCS sources land.

### Large-Object Writes and Multipart Upload

For S3-compatible destinations, `transfer reflow` automatically uses multipart
upload for large destination writes through the shared transfer uploader. The
default multipart threshold is 64 MiB and the default part size is 8 MiB; very
large known-size objects increase part size automatically when needed to stay
within provider part-count limits. There is no separate reflow flag to turn this
on for normal use.

Multipart preserves the reflow safety posture:

- Collision policy still applies before the write path decides whether an object
  may land.
- IfAbsent-capable destinations use conditional multipart completion for
  no-overwrite modes.
- Metadata, content-type preservation, destination storage class, provenance
  sidecars, and summary records continue to describe the same per-object
  decision.
- Multipart-form ETags are not treated as blind byte-equality proof. Use size
  checks, explicit comparison records, and `inspect-pair` for verification.

Plan local resources for the full run, not just one object. Reflow streams
known-size provider objects through bounded multipart parts and does not keep a
second full local copy of every object. The host still needs memory for active
parts, retry buffers for smaller/non-multipart writes, checkpoint storage when
enabled, and normal system temp space. Keep temp locations outside the repository
working tree; the upload helper rejects repo-local temp roots.

Provider cleanup is a required operating backstop for large reflow runs.
Gonimbus aborts multipart uploads on failure paths it controls, but a killed
process, host failure, or provider-side partial state can leave incomplete
multipart uploads behind. Configure lifecycle cleanup on the destination, such
as an S3 `AbortIncompleteMultipartUpload` rule, before running repeated large
reflows.

### Path-Only Reflow

When the path structure is correct but needs reorganization:

```bash
# Source:  collection/{device}/{date}/{filename}
# Target:  by-date/{date}/{device}/{filename}

gonimbus transfer reflow 's3://telemetry/collection/' \
  --dest 's3://telemetry-lake/by-date/' \
  --rewrite-from '{device}/{date}/{file}' \
  --rewrite-to '{date}/{device}/{file}' \
  --dry-run
```

### Content-Aware Reflow

When path values are unreliable and the real value comes from content:

```bash
# Probe output provides {actual_date} from file content
# Source path: collection/{device}/{arrival_date}/{filename}
# Target path: by-date/{actual_date}/{device}/{filename}

gonimbus transfer reflow --stdin \
  --dest 's3://telemetry-lake/by-date/' \
  --rewrite-from 'collection/{device}/{_}/{file}' \
  --rewrite-to '{actual_date}/{device}/{file}' \
  < probe-output.jsonl
```

Note the `{_}` wildcard — it matches the arrival date segment but discards it. The destination uses `{actual_date}` from the probe instead.

### Cross-Account Transfers

When source and destination are in different cloud accounts:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest-bucket/landing/' \
  --src-profile source-account-readonly \
  --dest-profile dest-account-admin \
  --dest-region us-east-1 \
  --rewrite-from '{entity}/{date}/{file}' \
  --rewrite-to '{actual_date}/{entity}/{file}' \
  < probe-output.jsonl
```

Cross-account means no server-side copy optimization — objects are downloaded and re-uploaded. This is inherent to the problem, not a gonimbus limitation.

### Quarantine Routing

When `content probe` emits a record with `routing_class: "quarantine"` (because a required extractor was not resolved within `max_bytes`), `transfer reflow` files it deterministically at:

```
<dest>/<quarantine_prefix>/<source-key>
```

`<quarantine_prefix>` is the relative path configured in the probe config (for example `_unresolved/`). `--rewrite-from` and `--rewrite-to` are bypassed entirely for quarantined records, and the source key is preserved end-to-end. That lets an operator re-probe the original objects later — with a wider `max_bytes`, a different chunk size, or an additional extractor — without losing identity.

A single reflow command can land both normal and quarantined records in one pass: normal records flow through the rewrite template, quarantined records land at the parallel quarantine prefix. Operators stay in the bulk flow without an out-of-band handling step.

Records without `routing_class` (or with `routing_class: "normal"`) continue to follow the normal `--rewrite-from` / `--rewrite-to` path as before — quarantine routing is opt-in at the probe layer.

### Deduplication

Real-world data has duplicates. The same file may appear in multiple folders due to retransmissions or retry logic. When destination objects already exist:

- Default (`--on-collision skip-if-duplicate`): atomically write only if absent, then skip byte-identical duplicates and fail non-identical conflicts
- Fail: `--on-collision fail` — mark any existing-destination collision as failed after duplicate/conflict classification
- Quarantine: `--on-collision quarantine --collision-quarantine-prefix _conflict/` — route non-identical conflicts aside and leave the original intact
- Overwrite: `--on-collision overwrite --overwrite` — replace existing

`--on-collision log` is a deprecated alias for `skip-if-duplicate`. For pipelines where duplicates are expected, `skip-if-duplicate` is the safest default.

For S3-compatible destinations that do not honor `If-None-Match: *`, or where
the IfAbsent semantics probe is inconclusive, non-overwrite collision modes use
a HEAD/compare fallback before writing. The fallback keeps duplicate skips and
conflict handling correct and surfaces the degraded capability in
`gonimbus.warning.v1` (`REFLOW_IFABSENT_FALLBACK_ACTIVE`) and the final
`gonimbus.reflow.summary.v1`; when the probe fails, both records also carry
closed `probe_error_code` and `probe_error_reason` fields (or
`probe_error_reason: "mutation_disabled"` without `probe_error_code` on dry-run
or read-only runs) so consumers can classify the failure without parsing
free-text `probe_error`. Cross-process create-if-absent atomicity remains limited
by the destination.

The probe runs under `<dest>/.gonimbus-preflight/` (or `.gonimbus-preflight/`
at bucket root when the destination prefix is empty) using a unique zero-byte
key (`ifabsent-<uuid>`) per run (`PutObjectConditional` IfAbsent +
`DeleteObject`). A failed cleanup `DeleteObject` no longer invalidates a proven
`honored` or `not_honored` result: when `honored`, the run stays on the
conditional write path without emitting `REFLOW_IFABSENT_FALLBACK_ACTIVE`, and
reports the leftover relative key via `REFLOW_IFABSENT_PROBE_CLEANUP_FAILED`.
To refuse before any user-key write instead of falling back—and to write
provenance sidecars with `If-Absent` and compare-never-replace conflict
handling—pass `--require-create-only`. See the [transfer guide](transfer.md) for
scoped delete permissions, lifecycle expiry guidance on
`<dest>/.gonimbus-preflight/`, and full `--require-create-only` semantics.

`overwrite-if-source-newer` resolves a real conflict with an `If-Match` (ETag)
conditional overwrite, so its concurrent-mutation guard assumes the destination
honors `If-Match`. GCS is refused up front (it does not offer that predicate) and
AWS S3 honors it; for other S3-compatible endpoints, `If-Match` support is
assumed per the provider contract (the same trust boundary as the rest of the
conditional-write surface) and is not runtime-probed today. On an endpoint that
silently ignores `If-Match`, the concurrent-mutation guard is not enforced —
scope the mode to endpoints known to honor conditional writes.

### Checkpoint and Resume

Large reflow jobs (100K+ objects) benefit from checkpointing.

There are **two distinct resume recipes** — do not mix their flags:

| Recipe                   | When to use                                                           | Form                                                                                                                     |
| ------------------------ | --------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| **Item checkpoint**      | You have an explicit SQLite `--checkpoint` path from the original run | Re-supply the **full original invocation** plus `--resume` and the same `--checkpoint`                                   |
| **Operation checkpoint** | You have a `run_id` from a resumable failure record / hint            | `gonimbus transfer reflow --resume-run <run_id>` only — **no** foreground `--checkpoint`, source, dest, or rewrite flags |

```bash
# Start with checkpoint
gonimbus transfer reflow --stdin \
  --dest 's3://dest/landing/' \
  --rewrite-from '...' --rewrite-to '...' \
  --checkpoint ./reflow-state.db \
  < probe-output.jsonl

# If interrupted (network issue, auth expiry, etc.), resume with the SAME args:
gonimbus transfer reflow --stdin \
  --dest 's3://dest/landing/' \
  --rewrite-from '...' --rewrite-to '...' \
  --checkpoint ./reflow-state.db \
  --resume \
  < probe-output.jsonl
```

`--resume` **requires** `--checkpoint`. Passing `--checkpoint` together with
`--resume-run` is rejected (fail-closed): `--resume-run` restores config from the
operation checkpoint and does not accept a second foreground config surface.

The checkpoint database tracks which objects have been successfully copied.

Even without an explicit `--checkpoint`, reflow creates an item database at
`<data-root>/reflow/runs/<jobID>/state.db`. The job ID is the supplied `--run-id`
or a fresh UUID. The data root follows the normal application resolution
(`GONIMBUS_DATA_DIR`, its `GONIMBUS_DATA_ROOT` alias, configured `data_root`, then
the platform/XDG application data directory). `gonimbus doctor` reports the
resolved root. An explicit `--checkpoint` selects that file instead.

These per-run databases are retained; repeated invocations can accumulate them.
There is no automatic age-based reflow cleanup in this release. Keep failed or
resumable runs and their operation-checkpoint metadata until recovery is no
longer needed. Do not delete a live SQLite database or its WAL/SHM companions,
and do not use index GC or file mtime as proof that reflow state is safe to
remove. Plan retention separately after confirming no active or resumable run
depends on the state.

**Experimental (default off):** raw-exec savepoint elision may be enabled only
for measured A/B via `GONIMBUS_REFLOW_ELIDE_RAW_EXEC_SAVEPOINTS=1` (or `true`).
It is not a product default and is not a recommended operator setting for
production reflow; leave it unset unless you are running an explicit experiment.
Resume skips completed objects and picks up where it left off.

If a fatal interruption is resumable and a checkpoint was written, the
terminal `gonimbus.operation.error.v1` record (see
[Fatal-exit error record](#fatal-exit-error-record)) carries a
`gonimbus transfer reflow --resume-run <run_id>` hint. The `--resume-run` form
resumes from checkpointed config and does not require repeating the original
source or destination arguments. Runtime failure stderr uses the same redacted
summary fields and does not print command help.

### Fatal-exit error record

Once the run header record (`gonimbus.reflow.run.v1`) has been written, every
handled failure of `transfer reflow` ends with exactly one
`gonimbus.operation.error.v1` record. It is the last line on stdout. This holds
on both execution paths (`engine` and `cli-pool`). A successful run emits none,
and a `--dry-run` never emits one. A failure to connect to the source or
destination provider during setup also ends with the record, even though it
happens before the run header (for example credentials that expired before the
run started). Other failures before the run header (flag and configuration
errors, read-only refusals, unsupported input format, checkpoint open failures)
report a `gonimbus.error.v1` record or an error message and an exit code only.
A failed write to stdout, hard termination or a crash may leave no complete
record, so check the process exit status as well.

The record is the contract for classifying a failed run. Classify on
`data.error_class` and `data.cause.code`. `data.cause.message` and stderr text
are informational and may change; do not parse them. The process exit status
is the code the failure reports (for example `32` for a provider failure, `40`
for a rejected input, `130` when the run was cancelled).

```json
{
  "type": "gonimbus.operation.error.v1",
  "ts": "2026-01-02T03:04:05.123Z",
  "data": {
    "operation": "transfer-reflow",
    "run_id": "<run_id>",
    "error_class": "auth_denied",
    "cause": {
      "code": "ACCESS_DENIED",
      "reason": "access_denied",
      "message": "<redacted>",
      "resumable": false,
      "disposition": "completed_with_errors"
    },
    "progress": { "errors": 1 }
  }
}
```

| Field               | Meaning                                                                                                                          |
| ------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `ts`                | The instant the failure was **detected**, not when the record was written                                                        |
| `error_class`       | One of the classes below                                                                                                         |
| `cause.code`        | Stable code from the `gonimbus.error.v1` code vocabulary (for example `ACCESS_DENIED`, `THROTTLED`, `INVALID_INPUT`, `INTERNAL`) |
| `cause.reason`      | Finer-grained, stable snake_case reason                                                                                          |
| `cause.resumable`   | `true` only when a resumable checkpoint was written, so `--resume-run` is possible                                               |
| `cause.disposition` | How the run ended (below)                                                                                                        |
| `resume_command`    | Present if and only if `cause.resumable` is `true`                                                                               |
| `progress`          | Counters such as `errors` and `invalid_inputs`                                                                                   |

| `error_class`                | Meaning                                      | Can be resumable       |
| ---------------------------- | -------------------------------------------- | ---------------------- |
| `auth_denied`                | Access was denied or credentials are invalid | No                     |
| `interrupted`                | The run was cancelled or hit a deadline      | Yes, with a checkpoint |
| `credentials_refresh_failed` | Credentials could not be refreshed           | Yes, with a checkpoint |
| `transient_retry_exhausted`  | Reserved; not emitted in this release        | Yes, with a checkpoint |
| `runtime_failure`            | Any other failure                            | No                     |

| `cause.disposition`            | When                                                                                                                                               |
| ------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `aborted_resumable_checkpoint` | The run aborted and wrote a resumable checkpoint                                                                                                   |
| `aborted_no_checkpoint`        | The run aborted without a checkpoint (for example `--stdin` input, the checkpoint write failed, or a failure after the run header stopped the run) |
| `completed_with_errors`        | The run processed its input but some objects failed or some inputs were invalid                                                                    |

Credential failures use distinct, stable codes. Classify on these codes, not
on message text:

| `cause.code`                   | `error_class`                | Meaning                                                                                                   |
| ------------------------------ | ---------------------------- | --------------------------------------------------------------------------------------------------------- |
| `CREDENTIALS_EXPIRED`          | `credentials_refresh_failed` | Credentials or a cached sign-in token had expired and no refresh was possible                             |
| `CREDENTIALS_REFRESH_FAILED`   | `credentials_refresh_failed` | A credential refresh was attempted and failed                                                             |
| `CREDENTIALS_REFRESH_DISABLED` | `credentials_refresh_failed` | A refresh was needed but `--no-credential-refresh` disabled it (`cause.reason` `token_refresh_needed`)    |
| `ACCESS_DENIED`                | `auth_denied`                | Access was denied (`cause.reason` `access_denied`) or the credentials are invalid (`invalid_credentials`) |

Both execution paths abort on the same failures. For example, a credential
refresh failure while reading or copying one object ends the run on either path
(`aborted_*`) instead of being recorded against every remaining object.

Read `cause.disposition` before `error_class`. Only a record whose disposition
is not `completed_with_errors` describes a run-fatal stop. With
`completed_with_errors`, the run finished and `error_class` summarizes its
per-object failures: one denied object in a large run makes the whole record
`auth_denied`.

When a run completes with per-object errors, `error_class` is the most severe
class among them, in the fixed order `auth_denied`,
`credentials_refresh_failed`, `runtime_failure`, so the result does not depend
on scheduling. Classification uses each object's error code, never message
text: `ACCESS_DENIED` is `auth_denied`, the `CREDENTIALS_*` codes are
`credentials_refresh_failed`, and every other code (including `THROTTLED` and
`TRANSIENT`, already retried per object) is `runtime_failure`. `ts` is the detection time of the first error
of that class, and `cause.message` does not name any object. A run with only invalid inputs reports
`runtime_failure` with `cause.code` `INVALID_INPUT`.

The record is redacted like other output: `cause.message` never contains
credentials, tokens, or local credential file paths. It can name the bucket
and object that failed. Schema:
`schemas/gonimbus/v1.0.0/operation-error.v1.schema.json`.

## End-to-End Example

Here's a complete pipeline for reorganizing activity log data from entity-first to date-first structure.

### Source Structure (Problem)

```
s3://activity-logs/collection/
├── device-001/
│   ├── 2025-12-15/           ← arrival date (not always correct)
│   │   ├── log-20251208.json ← actual date is Dec 8
│   │   ├── log-20251209.json
│   │   └── log-20251210.json
│   └── 2025-12-16/
│       └── log-20251211.json
├── device-002/
│   └── ...
└── device-003/
    └── ...
```

### Target Structure (Goal)

```
s3://activity-lake/by-date/
├── 2025-12-08/
│   └── device-001/
│       └── log-20251208.json
├── 2025-12-09/
│   └── device-001/
│       └── log-20251209.json
└── ...
```

### Pipeline Commands

```bash
# 1. Build scoped index (December 2025 only)
gonimbus index build --job index-dec-2025.yaml

# 2. Query index for target files
gonimbus index query 's3://activity-logs/collection/' \
  --pattern '**/log-*.json' \
  | jq -r '"s3://activity-logs/" + .data.key' \
  > uris.txt

# 3. Probe content for actual date
cat > probe.yaml << 'EOF'
extract:
  - name: actual_date
    type: json_path
    path: $.date
EOF

gonimbus content probe --stdin \
  --config probe.yaml \
  --emit reflow-input \
  --concurrency 16 \
  < uris.txt > probe-output.jsonl

# 4. Reflow to date-first structure
gonimbus transfer reflow --stdin \
  --dest 's3://activity-lake/by-date/' \
  --rewrite-from 'collection/{device}/{_}/{file}' \
  --rewrite-to '{actual_date}/{device}/{file}' \
  --checkpoint ./checkpoint.db \
  --dry-run \
  < probe-output.jsonl

# 5. Review dry-run output, then execute for real
gonimbus transfer reflow --stdin \
  --dest 's3://activity-lake/by-date/' \
  --rewrite-from 'collection/{device}/{_}/{file}' \
  --rewrite-to '{actual_date}/{device}/{file}' \
  --checkpoint ./checkpoint.db \
  < probe-output.jsonl
```

### Validation

After reflow, verify the results:

```bash
# Check destination structure
gonimbus tree 's3://activity-lake/by-date/' --depth 2

# Verify destination writes from the reflow audit stream
gonimbus inspect-pair \
  --from-reflow reflow-audit.jsonl \
  --expected-dest-prefix 's3://activity-lake/by-date/'

# Spot-check a specific date (inspect defaults to --limit 100)
gonimbus inspect 's3://activity-lake/by-date/2025-12-08/' --json | head -5
```

## Common Patterns

### Pattern: Filename-Based Routing

When the correct date is embedded in the filename rather than the path, and is faster than reading file content:

```yaml
# probe.yaml — extract date from filename pattern
extract:
  - name: actual_date
    type: regex
    source: key # Match against the object key, not content
    pattern: 'log-(\d{4})(\d{2})(\d{2})'
    format: "{1}-{2}-{3}" # Reformat capture groups
```

This avoids downloading any content at all — the probe reads the key from the index record.

### Pattern: Tiered Extraction

Try fast extraction first, fall back to slower methods:

1. **Filename regex** — instant, no download
2. **Content probe (small window)** — 4KB read, covers most headers
3. **Content probe (large window)** — full header parsing if needed

### Pattern: Incremental Reflow

For ongoing data acquisition, run reflow on a schedule:

```bash
# Build rolling index (current month)
gonimbus index build --job current-month.yaml

# Query for new files since last run
gonimbus index query 's3://source/' \
  --after "$(cat last-run-date.txt)" \
  | jq -r '"s3://source/" + .data.key' \
  | gonimbus content probe --stdin --config probe.yaml --emit reflow-input \
  | gonimbus transfer reflow --stdin \
      --dest 's3://dest/' \
      --rewrite-from '...' --rewrite-to '...' \
      --on-collision skip-if-duplicate

# Record current timestamp
date -u +%Y-%m-%dT%H:%M:%SZ > last-run-date.txt
```

### Pattern: Local Staging

For validation or when the destination isn't ready, reflow to local filesystem first:

```bash
gonimbus transfer reflow --stdin \
  --dest 'file:///tmp/staging/' \
  --rewrite-from '{entity}/{date}/{file}' \
  --rewrite-to '{actual_date}/{entity}/{file}' \
  < probe-output.jsonl

# Inspect local results before uploading
find /tmp/staging -type f | head -20
```

## Performance Considerations

### Index Build

- Scoped builds are dramatically faster (10-100x) for date-partitioned data
- Build time is dominated by provider API calls, not local processing
- Use `--background` for builds exceeding a few minutes

### Content Probe

- Default 4KB window is sufficient for most XML/JSON headers
- Concurrency (`--concurrency`) is the primary throughput lever
- Each probe requires one GetObject/GetRange call

### Transfer Reflow

- Throughput is network-bound (download + upload per object)
- Parallel workers overlap I/O; `--parallel` is a requested ceiling (default 16) that
  adaptive mode tunes within the resource cap — see [Adaptive Parallelism](#adaptive-parallelism)
- Cross-account transfers can't use server-side copy — plan for 2x bandwidth
- Checkpoint/resume is essential for jobs exceeding 10K objects

### Pipeline Composition

The Unix pipeline pattern (`probe | reflow`) streams records — no intermediate file needed for small/medium jobs:

```bash
gonimbus content probe --stdin --config probe.yaml --emit reflow-input < uris.txt \
  | gonimbus transfer reflow --stdin --dest 's3://dest/' --rewrite-from '...' --rewrite-to '...'
```

When stdin records already carry `dest_rel_key`, such as records emitted by
`crawl --emit reflow-input`, `transfer reflow --stdin` can omit
`--rewrite-from` and `--rewrite-to`. Stdin records without `dest_rel_key`, such
as legacy index-object records or probe records that only carry vars, still need
rewrite templates.

For large jobs (100K+ objects), write intermediate JSONL to a file for checkpoint/resume capability.

## See Also

- [Local Index](index.md) — scoped builds, query filters, enterprise indexing
- [Transfer Operations](transfer.md) — manifest-based transfers, preflight, dedup
- [Content Access](streaming.md) — stream commands, content probe, extraction config
