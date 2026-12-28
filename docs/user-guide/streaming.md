# Content Access

Gonimbus provides two command families for accessing object content:

- **`stream`** commands - for **delivery** (getting full content to processors)
- **`content`** commands - for **inspection** (examining headers without full download)

## Command Taxonomy

| Command         | Output Format               | Bytes Delivered      | Use Case                           |
| --------------- | --------------------------- | -------------------- | ---------------------------------- |
| `stream head`   | JSONL only                  | None (metadata only) | Routing decisions, size checks     |
| `stream get`    | Mixed framing (JSONL + raw) | Full object          | Content download for processing    |
| `stream put`    | JSONL only                  | Raw stdin writes     | Upload pipeline output             |
| `content head`  | JSONL only (base64)         | First N bytes        | Header inspection, magic bytes     |
| `content probe` | JSONL only                  | First N bytes        | Extract derived fields for routing |

**Key insight**: Use `stream` when you need the actual bytes delivered to a processor. Use `content` when you need to inspect headers to make a decision. Use `content probe` when you need to extract structured fields (dates, IDs, versions) from content for downstream routing.

## When to Use Each Command

| Use Case                       | Command        | Notes                            |
| ------------------------------ | -------------- | -------------------------------- |
| Check metadata before download | `stream head`  | Size, type, custom metadata      |
| Route based on content type    | `stream head`  | Read content_type field          |
| Inspect magic bytes            | `content head` | First 4-16 bytes for file type   |
| Check XML declaration          | `content head` | First 256 bytes for encoding     |
| Process content in pipelines   | `stream get`   | Pipe to decoders/processors      |
| Write pipeline output          | `stream put`   | Raw stdin to one exact object    |
| Verify content integrity       | `stream get`   | Compute hash on streamed content |

## Commands

### `stream head`

Retrieves object metadata without downloading content.

```bash
gonimbus stream head s3://bucket/path/to/file.xml --profile my-profile
```

Output is a single `gonimbus.object.v1` JSONL record:

```json
{
  "type": "gonimbus.object.v1",
  "ts": "2026-01-23T12:28:17.349Z",
  "job_id": "...",
  "provider": "s3",
  "data": {
    "key": "path/to/file.xml",
    "size": 3729736,
    "etag": "60eda68512f8238bd2ba9abac0de63d7",
    "last_modified": "2025-12-15T20:53:44Z",
    "content_type": "application/xml",
    "metadata": { "custom": "user-metadata" }
  }
}
```

### `stream get`

Streams object content with JSONL framing (mixed-framing output).

```bash
gonimbus stream get s3://bucket/path/to/file.xml --profile my-profile
```

Output sequence:

1. `gonimbus.stream.open.v1` - metadata (uri, size, etag, last_modified)
2. `gonimbus.stream.chunk.v1` + raw bytes - repeated for each chunk
3. `gonimbus.stream.close.v1` - completion status

Example output structure:

```
{"type":"gonimbus.stream.open.v1",...,"data":{"stream_id":"...","uri":"s3://...","size":3729736,...}}
{"type":"gonimbus.stream.chunk.v1",...,"data":{"stream_id":"...","seq":0,"nbytes":65536}}
<65536 raw bytes>
{"type":"gonimbus.stream.chunk.v1",...,"data":{"stream_id":"...","seq":1,"nbytes":65536}}
<65536 raw bytes>
...
{"type":"gonimbus.stream.close.v1",...,"data":{"stream_id":"...","status":"success","chunks":58,"bytes":3729736}}
```

### `stream put`

Writes stdin to one destination object in raw mode.

```bash
cat output.xml | gonimbus stream put file:///tmp/output.xml
cat output.xml | gonimbus stream put s3://bucket/path/to/output.xml --profile my-profile
```

It can also consume framed `stream get` objects. The CLI destination is
authoritative: framed input is treated as source identity, not write authority.
An exact CLI destination writes a single framed object to that exact object;
trailing-slash destinations are roots/prefixes for one or more framed objects:

```bash
gonimbus stream get s3://bucket/path/to/input.xml --profile my-profile \
  | gonimbus stream put --framing jsonl file:///tmp/input.xml

gonimbus stream get s3://source/path/to/object.xml --profile my-profile \
  | gonimbus stream put --framing jsonl s3://dest/landing/ --profile my-profile
```

In framed mode, `open.dest_key` is optional and ignored unless
`--dest-from-frame` is set. When enabled, `dest_key` must be relative under the
CLI destination root; absolute URIs, root-anchored paths, scheme prefixes, and
`..` traversal are rejected before writing. Without `dest_key`, root/prefix
destinations derive the destination key from the source URI key. Use
`--fail-fast` to
stop framed batch processing after the first per-object failure; otherwise later
objects continue and the process exits non-zero if any object failed.

`stream put` refuses to replace an existing object by default. For `file://`
and S3-compatible destinations this default uses provider-level conditional
create semantics, so concurrent writers cannot race through a separate
existence check. If a destination provider cannot enforce that precondition,
the command fails closed rather than falling back to a non-atomic write. Use
`--overwrite` when replacement is intentional:

```bash
cat output.xml | gonimbus stream put s3://bucket/path/to/output.xml --overwrite
```

Large objects switch to multipart upload after `--multipart-threshold`
(default `64MiB`) and stream parts of `--part-size` (default `8MiB`) without
buffering the full object. Each uploaded multipart part emits
`gonimbus.stream.progress.v1`; completion returns the final provider ETag when
available.

Output is a `gonimbus.stream.put.v1` JSONL record on success:

```json
{
  "type": "gonimbus.stream.put.v1",
  "data": {
    "dest_uri": "s3://bucket/path/to/output.xml",
    "dest_key": "path/to/output.xml",
    "bytes": 3729736,
    "status": "success"
  }
}
```

## Stream Contract

The streaming output follows a language-neutral contract (ADR-0004):

| Record Type       | Required Fields                  | Notes                                            |
| ----------------- | -------------------------------- | ------------------------------------------------ |
| `stream.open.v1`  | stream_id, uri                   | size, etag, last_modified, content_type optional |
| `stream.chunk.v1` | stream_id, seq, nbytes           | Raw bytes follow immediately after the JSON line |
| `stream.close.v1` | stream_id, status, chunks, bytes | status: success/error/cancelled                  |

### Why Mixed Framing?

- **No base64 overhead**: Raw bytes are emitted directly after chunk headers
- **Incremental decode**: Consumers read one JSON line, then N bytes, repeat
- **Any language**: Contract is implementable in Go, Python, Node, Rust, C#

## Error Handling

Errors are emitted to **stdout** as `gonimbus.error.v1` records:

```json
{
  "type": "gonimbus.error.v1",
  "data": {
    "code": "NOT_FOUND",
    "message": "...",
    "key": "...",
    "details": { "mode": "streaming" }
  }
}
```

This enables consumers to rely on structured output without scraping stderr.

**Exit codes**:

- `0` - Success
- `1` - Error (with error record on stdout)

## Decoder Package (Go)

The `pkg/stream` package provides Go helpers:

```go
import "github.com/3leaps/gonimbus/pkg/stream"

d := stream.NewDecoder(r)
for {
    ev, err := d.Next()
    if err == io.EOF {
        break
    }
    if ev.Kind == stream.EventChunk {
        // ev.Chunk.Body is an io.ReadCloser for the raw bytes
        io.Copy(dst, ev.Chunk.Body)
        ev.Chunk.Body.Close()
    }
}
```

Truncation is detected: if the stream is cut mid-chunk, `Decoder` returns `io.ErrUnexpectedEOF`.

## Use Cases

### Metadata-Based Routing

Check file type before processing:

```bash
gonimbus stream head s3://bucket/data/file.xml --profile prod | jq '.data.content_type'
```

### Content Pipeline Integration

Pipe to downstream processors:

```bash
gonimbus stream get s3://bucket/data/file.xml --profile prod | ./my-decoder | ./processor
```

### Integrity Verification

Compare streamed content against expected hash:

```bash
# Stream, extract raw bytes, compute MD5
gonimbus stream get s3://bucket/file --profile prod | ./extract-stream | md5
```

### Extract and Process XML

Extract specific fields from streamed XML:

```bash
gonimbus stream get s3://bucket/data.xml --profile prod | ./extract-stream | grep -o '<BusinessDate>[^<]*'
```

## Size Validation

Both `stream get` and transfer operations validate that enumerated size matches actual content-length:

```
Enumerated size (from list/index): 3729736
GetObject content-length:          3729736  ✓
```

When sizes don't match (stale index/list):

- Error emitted with `NOT_FOUND` code (stale key semantics)
- No deep pipeline processing - fails early
- Clear error message: `source size mismatch for <key>: expected=N got=M`

## Performance

Stream commands add minimal overhead to raw provider operations:

| Operation   | Overhead         | Notes                     |
| ----------- | ---------------- | ------------------------- |
| stream head | ~1 HEAD request  | Metadata only             |
| stream get  | ~1 HEAD + 1 GET  | Size validation adds HEAD |
| Chunking    | ~200 bytes/chunk | JSONL headers             |

Tested throughput:

| File Size | Chunks | Throughput |
| --------- | ------ | ---------- |
| 466 B     | 1      | instant    |
| 3.3 MB    | 403    | ~1.5 MB/s  |
| 3.7 MB    | ~58    | ~2 MB/s    |

## Content Inspection Commands

The `content` commands provide JSONL-only output for inspection operations, making them easier to integrate with tools like `jq`.

### `content head`

Reads the first N bytes of an object using HTTP Range requests:

```bash
# Read first 4KB (default)
gonimbus content head s3://bucket/path/to/file.xml --profile my-profile

# Read first 256 bytes (magic bytes, headers)
gonimbus content head s3://bucket/path/to/file.xml --bytes 256 --profile my-profile
```

Output is a single `gonimbus.content.head.v1` JSONL record:

```json
{
  "type": "gonimbus.content.head.v1",
  "ts": "2026-01-25T12:00:00Z",
  "job_id": "...",
  "provider": "s3",
  "data": {
    "uri": "s3://bucket/path/to/file.xml",
    "key": "path/to/file.xml",
    "bytes_requested": 4096,
    "bytes_returned": 4096,
    "content_b64": "PD94bWwgdmVyc2lvbj0iMS4wIi4uLg==",
    "etag": "60eda68512f8238bd2ba9abac0de63d7",
    "size": 3729736,
    "last_modified": "2025-12-15T20:53:44Z",
    "content_type": "application/xml"
  }
}
```

### Content Inspection Use Cases

**File type detection** (magic bytes):

```bash
gonimbus content head s3://bucket/data/file --bytes 16 --profile prod | \
  jq -r '.data.content_b64' | base64 -d | xxd
```

**XML declaration extraction**:

```bash
gonimbus content head s3://bucket/data/doc.xml --bytes 256 --profile prod | \
  jq -r '.data.content_b64' | base64 -d | head -1
```

**Content-aware routing**:

```bash
header=$(gonimbus content head s3://bucket/file --bytes 64 --profile prod | \
  jq -r '.data.content_b64' | base64 -d)

case "$header" in
  *"<?xml"*) echo "XML document" ;;
  *"PK"*) echo "ZIP archive" ;;
  *) echo "Unknown format" ;;
esac
```

### Why Base64?

`content head` encodes bytes as base64 in JSONL for:

- **JSONL-only output**: No mixed framing, easy to parse with standard tools
- **Binary safety**: Works for any content type
- **Small payloads**: First N bytes are typically small (4KB default)

For full content delivery, use `stream get` to avoid base64 overhead.

### `content probe`

Extracts derived fields from object content using configurable extractors. This is the key command for content-aware routing - extracting business dates, schema versions, or other fields embedded in file content.

```bash
# Probe single object
gonimbus content probe s3://bucket/path/to/file.xml \
  --config probe.yaml --profile my-profile

# Bulk probe via stdin
gonimbus content probe --stdin --config probe.yaml --profile my-profile < uris.txt

# Output ready for transfer reflow
gonimbus content probe --stdin --config probe.yaml --emit reflow-input < uris.txt
```

#### Pattern inputs and `--include-hidden`

Pattern inputs (glob URIs) exclude keys with any dot-prefixed path segment
(such as `.a.dat` or `.tmp/a.dat`) by default, whereas prefix inputs (trailing
`/`) and exact object URIs return them.

- Pass `--include-hidden` to include dot-prefixed path segments across all
  pattern inputs for the run (arguments and `--stdin`). Once hidden keys are
  included, `*` matches a leading `.` (for example, `*.dat` matches `.a.dat`).
  The flag has no effect on prefix or exact object inputs.
- A plain basename glob such as `**/*.dat` does not match keys ending in `/`.
  Use brace syntax to select both forms in a single listing:

```bash
# Include hidden segments and keys ending in '/'
gonimbus content probe 's3://bucket/prefix/**/*.dat{,/}' \
  --include-hidden --config probe.yaml
```

#### Per-object idle read timeout (`--read-timeout`)

By default (`--read-timeout 0`), `content probe` waits until the provider
endpoint responds or the caller cancels the run. Pass `--read-timeout` (for
example `--read-timeout 15s`) to enforce an opt-in per-object idle progress
bound:

- Covers waiting for `HEAD` metadata, waiting for the `GET` / ranged `GET`
  response headers and first payload byte, and mid-body stalls where zero bytes
  arrive within the configured window.
- Resets whenever payload bytes arrive (`n > 0`), so a slow transfer that keeps
  making forward progress is not timed out even when its total read time exceeds
  `--read-timeout`.
- Cancels only the stalled object's request context: emits a `gonimbus.error.v1`
  record with `"code": "TIMEOUT"` naming the object key, skips mid-body retry on
  that stalled object, continues probing the remaining inputs, and exits with
  the standard provider read-failure status.
- The idle time for `HEAD` and initial `GET` / ranged `GET` includes the
  provider SDK's own retries and the waits between them. If `--read-timeout` is
  short, an object that is being throttled can expire while the SDK is still
  retrying and be reported as `"code": "TIMEOUT"` rather than
  `"code": "THROTTLED"`; allow enough time for those retries.

```bash
gonimbus content probe --stdin \
  --config probe.yaml \
  --read-timeout 15s \
  --emit reflow-input < uris.txt
```

#### Probe termination and process result

Handled invocations end with one `gonimbus.content.probe.summary.v1` record,
after workers drain. All records share a job ID. This includes empty stdin and
handled configuration errors, provided output remains writable. Flag rejection
before execution, hard termination, crashes, and broken output may leave no
summary. Absence means no terminal evidence; presence alone is not success.

The summary includes `inputs` (nonblank top-level inputs), `enumerated`
(admitted object tasks), `processed` (finished object outcomes), `emitted`
counts for `reflow_input` and `probe`, and effective `routing` counts for
`normal` and `quarantine`. `both` counts two emitted records but one routing
outcome per successful object. `errors` counts written error records;
`errors_by_code` is their bounded code histogram, and `invalid_inputs` overlaps
those errors. `bytes_read` includes payload bytes delivered before extraction
or read errors, not metadata or SDK retry traffic. `wall_ms` measures elapsed
execution through drain. Zero counters and empty histograms remain present.

`termination` and `exit_code` distinguish outcomes:

| Termination             | Result                                                                        |
| ----------------------- | ----------------------------------------------------------------------------- |
| `completed`             | 0                                                                             |
| `completed_with_errors` | 60 (`EXIT_DATA_INVALID`), previously 32 for mixed object-data failures        |
| `failed`                | Cause-specific failure; provider failures remain 32, invalid inputs remain 40 |
| `aborted`               | Nonzero cancellation result                                                   |

Every handled non-zero probe exit also writes exactly one
`gonimbus.operation.error.v1` record (operation `content-probe`, `data.run_id`
equal to the job ID) immediately before the summary, so the summary stays the
final line. It carries the run-level `error_class` and a stable `cause.code`;
see [Fatal-exit error record](reflow.md#fatal-exit-error-record) for the field
and class tables. A successful probe writes none. Flag and argument
rejection happens before the probe runs and writes no record. A failed write to
stdout, hard termination or a crash may leave no complete record or summary. Like
`gonimbus.error.v1`, a
`transfer reflow --stdin` consumer counts this record as an invalid input rather
than skipping it, so a failed probe never looks like clean input downstream.

Successful quarantine is a handled success. Authentication, transport,
enumeration and invalid pagination are run failures, not completed data errors.
Unknown upstream error codes are rejected without echoing the code. Output
failure takes precedence over cancellation and all reported results; once a
write fails, no later error or success summary is appended.

Updated reflow consumers validate the exact summary type as control evidence,
never as object work. This does not certify upstream completeness or undo
earlier destination writes. Check the producer process result (use shell
`pipefail`) and summary as well as the mover outcome. Upgrade producer and
consumer together, or filter control records for older consumers; third-party
consumers must dispatch on `type`. Upstream error-record handling remains
explicit rather than silently treating errors as objects or success.

##### Advisory control-record envelope contract (`v0.4.6+`)

Starting in `v0.4.6`, `content probe` emits `gonimbus.content.probe.summary.v1`
with `"advisory": true` on the **top-level JSONL envelope** (alongside `type`,
`ts`, `job_id`, `provider`, and `data` — never inside `data`):

- **Producer classification:** Only non-authoritative control/summary records
  such as `gonimbus.content.probe.summary.v1` set `"advisory": true`. Work
  records (`gonimbus.reflow.input.v1`, `gonimbus.index.object.v1`),
  per-object probe records (`gonimbus.content.probe.v1`), admission and
  completeness records (`gonimbus.crawl.selection_summary.v1`,
  `gonimbus.selection.summary.v1`, `gonimbus.index.complete.v1`/`v2`,
  `gonimbus.index.query_receipt.v1`/`v2`), and error records
  (`gonimbus.error.v1`, `gonimbus.operation.error.v1`) never set
  `"advisory": true`.
- **Consumer dispatch (`classifyReflowFirstRecord`, CLI pool, and engine):**
  1. Known record types (`gonimbus.content.probe.summary.v1`,
     `gonimbus.reflow.input.v1`, `gonimbus.index.object.v1`, and raw URI lines)
     dispatch first and are validated by their existing parsers regardless of
     `"advisory"`; a malformed known record is never skipped.
  2. Recognized work, integrity, and error families (including `gonimbus.index.*`,
     `gonimbus.reflow.*`, `gonimbus.error.*`, `gonimbus.operation.*`,
     `gonimbus.selection.*`, `gonimbus.crawl.*`, `gonimbus.content.probe.v*`,
     and `gonimbus.content.head.*`) at an unknown version are refused even when
     marked `"advisory": true`.
  3. Unknown record types outside those families are skipped only when top-level
     `"advisory": true` is present (with exact lowercase envelope key names,
     no duplicate top-level envelope keys, and a lowercase ASCII record-type
     token), emitting at most one sanitized `gonimbus.warning.v1` record
     (`code: "REFLOW_ADVISORY_RECORD_SKIPPED"`, capped at 16 distinct types per
     run followed by a single `code: "REFLOW_ADVISORY_WARNING_CAP_REACHED"`
     summary warning when exceeded) without echoing payloads. Unmarked,
     `"advisory": false`, non-boolean `"advisory"` values, or duplicate/case-variant
     envelope keys fail closed with an attributable error naming the sanitized
     record type.

| Producer (`content probe`) | Consumer (`transfer reflow --stdin`) | Behavior                                                                                                                                                                            |
| -------------------------- | ------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `v0.4.6+`                  | `v0.4.6+`                            | Validates known `gonimbus.content.probe.summary.v1`; skips future unknown `"advisory": true` control records with one bounded warning per type.                                     |
| `v0.4.6+`                  | `v0.4.4` / `v0.4.5`                  | Validates known `gonimbus.content.probe.summary.v1` (ignores top-level `"advisory": true`); rejects any record type unknown to `v0.4.4`/`v0.4.5` even if marked `"advisory": true`. |
| `v0.4.4+`                  | `v0.4.3` or earlier                  | Rejects `gonimbus.content.probe.summary.v1` as an unknown record type at stream end (`INVALID_INPUT`, exit `40`). Upgrade the consumer or apply the `jq` filter below.              |

> **Rejection is not rollback:** `transfer reflow --stdin` streams and copies
> work records as they arrive. If an older consumer rejects a trailing control
> record at stream end, objects admitted earlier in the stream have already been
> copied to the destination; the trailing rejection only turns the final
> summary and process exit code non-zero.

For Bash automation, capture each stage's result immediately after the pipeline:

```bash
set -o pipefail
gonimbus content probe --stdin --config probe.yaml --emit reflow-input < uris.txt \
  | tee probe-output.jsonl \
  | gonimbus transfer reflow --stdin --dest s3://destination/data/ \
      --rewrite-from '{key}' --rewrite-to '{key}'
stages=("${PIPESTATUS[@]}")
printf 'probe=%s capture=%s mover=%s\n' "${stages[@]}"
```

Do not run another command before saving `PIPESTATUS`. Require the probe,
capture and mover to succeed, and inspect the final probe summary. A summary
with `failed` or `completed_with_errors` is still control evidence even when a
consumer accepts it and exits zero. A streaming mover can already have copied
earlier objects; this pipeline is not an all-or-nothing transaction.

If an older mover must be retained, filter **only** the new control type (and
keep a complete captured producer stream):

```bash
set -o pipefail
gonimbus content probe --stdin --config probe.yaml --emit reflow-input < uris.txt \
  | tee probe-output.jsonl \
  | jq -c 'select(.type != "gonimbus.content.probe.summary.v1")' \
  | gonimbus transfer reflow --stdin --dest s3://destination/data/ \
      --rewrite-from '{key}' --rewrite-to '{key}'
stages=("${PIPESTATUS[@]}")
```

A pipeline that deliberately drops upstream error records before a mover
must drop both `gonimbus.error.v1` and `gonimbus.operation.error.v1`
(`v0.5.2+`); otherwise the mover counts the terminal operation error record as
an invalid input.

This compatibility filter does not erase errors or replace producer-status
checks. Scripts that previously matched code 32 for completed extraction errors
must now handle code 60; code 32 remains a run-fatal provider outcome. Check the
summary's termination rather than treating every nonzero result as retryable.

#### Probe Configuration

Create a `probe.yaml` file defining extraction rules:

```yaml
read_strategy:
  mode: fixed_window

extract:
  - name: business_date
    type: xml_xpath
    xpath: //BusinessDate

  - name: schema_version
    type: json_path
    json_path: $.metadata.version

  - name: record_id
    type: regex
    pattern: "ID=([A-Z0-9]+)"
    group: 1
```

##### Derived Variables

Use `derived` when one extracted value needs to produce additional template
variables. Derived names share the same `vars` map as extracted names, so
`transfer reflow` uses them without a separate namespace.

```yaml
extract:
  - name: date
    type: regex
    pattern: "date=([0-9-]+)"
    group: 1
    required: true

derived:
  - name: year
    from: date
    transform: substring
    args: { start: 0, end: 4 }
  - name: month
    from: date
    transform: substring
    args: { start: 5, end: 7 }
  - name: day
    from: date
    transform: substring
    args: { start: 8, end: 10 }
  - name: date_compact
    from: date
    transform: format
    args: { input_layout: "2006-01-02", output_layout: "20060102" }
```

The transform set is closed: `substring`, `regex_capture`, `format`, `pad`,
`lowercase`, `uppercase`, and `lookup`. `derived.from` must reference an
`extract[].name` or a source-key capture made available by
`content probe --rewrite-from`; chained derivations are rejected. Derived fields
default to `required: true` and support the same `on_missing: fail|quarantine`
policy as extractors. Derivation failure messages do not include the raw
extracted value by default because those messages are durable JSONL diagnostics.
For `pad`, `args.width` is bounded to 1-1024, `args.side` defaults to `left`
and must be `left` or `right` when present, and `args.char` must be exactly
one non-whitespace Unicode scalar.

For case-sensitive destinations, normalize a subject identifier before reflow:

```yaml
extract:
  - name: subject
    type: regex
    pattern: "subject=([A-Za-z0-9_-]+)"
    group: 1

derived:
  - name: subject_lower
    from: subject
    transform: lowercase
```

Use `lookup` when a single extracted or path-captured value needs recipe-local
classification:

```yaml
derived:
  - name: category
    from: file
    transform: lookup
    args:
      match_mode: prefix
      table:
        - { match: "RecordTypeAlpha", value: "category_alpha" }
        - { match: "RecordTypeBeta", value: "category_alpha" }
        - { match: "RecordTypeGamma", value: "category_beta" }
      default: "category_unclassified"
```

`lookup.args.match_mode` is required and must be `regex`, `prefix`, or `exact`.
Table entries are evaluated in order and the first match wins. If no entry
matches, `default` is returned when present; otherwise the derived field follows
its `on_missing` policy. Regex lookup patterns are compiled when the config is
loaded and reused for the run.

When `from` references a path capture such as `{file}`, pass the same
rewrite-from template to `content probe` that `transfer reflow` will use later:

```bash
gonimbus content probe --stdin \
  --config probe.yaml \
  --rewrite-from 'arrivals/{store}/{file}' \
  --emit reflow-input < uris.txt |
gonimbus transfer reflow --stdin \
  --dest 's3://dest/classified/' \
  --rewrite-from 'arrivals/{store}/{file}' \
  --rewrite-to '{category}/{store}/{file}'
```

`content probe --rewrite-from` is applied to the parsed source key, not to the
full `s3://bucket/...` URI. Its captures seed the probe variable map before
content extractors and derived fields run.

#### Extractor Types

| Type        | Use Case                    | Example                    |
| ----------- | --------------------------- | -------------------------- |
| `xml_xpath` | XML element extraction      | `//BusinessDate`           |
| `json_path` | JSON field extraction       | `$.data.timestamp`         |
| `delimited` | CSV/TSV/table column lookup | `column: report_date`      |
| `regex`     | Pattern matching            | `date=(\d{4}-\d{2}-\d{2})` |

#### Read Strategy

`content probe` defaults to `fixed_window`, which reads the first `--bytes`
bytes (default 4096, maximum 10 MB) and applies every extractor to that
buffer. This works well when routing fields sit in the document header —
most JSON metadata and small XML records resolve inside the first 4–16 KB.

For larger structured documents — especially XML where the routing element
may sit kilobytes or megabytes past the prologue — switch to
`until_resolved` to read incrementally only as far as needed:

```yaml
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

`until_resolved` evaluates monotonic logical chunks of size `chunk_bytes`
until every required extractor resolves, `max_bytes` is reached, or the
stream is exhausted. Transport uses the first chunk `[0, chunk_bytes)` and,
only if required extractors remain unresolved, opens at most one bounded
range read `[chunk_bytes, read_limit)` for the remainder — at most two
range requests per object (excluding bounded retries on transient mid-stream
read errors).

Parse cost under `until_resolved` is linear in the bytes read for `xml_xpath`
(including `xpath_priority`), `json_path` (all `json_path` extractors share one
single-pass token stream), `delimited` (extractors sharing the same
`delimiter`, `has_header`, `skip_lines`, and `header_match` share one
single-pass streaming reader and stop once their target `data_row` is parsed),
and for `regex` patterns with a positive fixed
maximum length up to 64 KiB and no anchors or word boundaries. Other `regex`
patterns defer full scans until a usable leading literal prefix appears (when
one exists), then evaluate against the accumulated buffer; patterns without a
usable leading literal prefix evaluate against the accumulated buffer on each
chunk.
`chunk_bytes` governs the logical resolution step, not the number of remote
round trips. Choose `chunk_bytes` so the typical object resolves in the first
chunk, keeping HTTP connection reuse intact. An object that resolves during
the second read closes its body early (giving up the connection) and can
transfer more bytes than `bytes_read`; `bytes_read` records what the probe
consumed, while the overshoot depends on the network path and is bounded by
`max_bytes` (subject to transport buffering, retries, and server `Range`
compliance).

Streaming extractor support covers `xml_xpath`, `json_path`, `delimited`, and
`regex`. For `json_path`:

- JSON `null` is treated as unresolved (missing), routing through `required`
  and `on_missing` (`fail` or `quarantine`) in both `fixed_window` and
  `until_resolved`.
- Integer literals without a fraction or exponent preserve exact digits (avoiding
  `float64` precision loss above 2^53), while fractional and exponential numbers
  normalize via `float64` (`1.0` -> `"1"`, `1e3` -> `"1000"`).
- Under `until_resolved`, the **first** occurrence of a path settles the field
  (duplicate keys are non-standard RFC 8259 §4). If that first occurrence is
  `null` or an empty/whitespace string, the field settles as missing and the
  probe stops early once every required field is settled rather than scanning to
  `max_bytes`.
- JSON parsing follows Go's `encoding/json` semantics: leading UTF-8 BOM is
  rejected as `parse_error`, and invalid raw UTF-8 byte sequences inside JSON
  strings are replaced with `U+FFFD` in both `fixed_window` and `until_resolved`.
  Incomplete JSON at `max_bytes` reports `max_bytes_reached`; truncated or
  malformed JSON at object EOF reports `parse_error`.

For CSV, TSV, or custom-delimited objects, use `type: delimited`:

```yaml
read_strategy:
  mode: until_resolved
  max_bytes: 2MB
  chunk_bytes: 64KB
quarantine_prefix: "_unresolved/"

extract:
  - name: site_id
    type: delimited
    delimiter: "tab" # default ","; "tab" or "\t" for TSV; or single rune (excluding NUL, CR, LF, ")
    has_header: true # default true; set false with column_index for headerless files
    skip_lines: 0 # skip N preamble lines; mutually exclusive with header_match
    column: "site_id" # mutually exclusive with column_index
    case_insensitive: false # optional header lookup folding
    data_row: 0 # 0-based data record after header
    required: true
    on_missing: quarantine
```

Delimited parsing uses Go's `encoding/csv` with strict RFC 4180 quoting
(`LazyQuotes = false`, `TrimLeadingSpace = false`, `FieldsPerRecord = -1`):

- **BOM:** strips a single leading UTF-8 BOM (`0xEF 0xBB 0xBF`); rejects
  UTF-16 LE/BE BOMs (`0xFF 0xFE`, `0xFE 0xFF`) as `parse_error`.
- **Line endings:** accepts LF (`\n`) and CRLF (`\r\n`); bare CR (`\r`) is not
  a row terminator.
- **Blank lines vs. empty records:** completely blank lines are skipped, while
  empty records such as `,,` count toward `data_row` (with empty/whitespace-only
  cells unresolved).
- **Duplicate headers:** if a requested `column` matches multiple header cells
  (including under `case_insensitive: true`), the field is unresolved with an
  ambiguous-header reason and governed by `required` / `on_missing`. Duplicates
  among unrequested columns are ignored.
- **Truncation vs. EOF:** a record cut mid-quote or without a trailing newline
  at `max_bytes_reached` (or a `fixed_window` boundary) is incomplete
  (unresolved), not `parse_error`. At true EOF (`stream_exhausted`), an unclosed
  quote is a `parse_error`, whereas a valid final record without a trailing
  newline resolves normally.

For XML documents where the routing value may appear under one of several
tag names, use `xpath_priority` instead of scalar `xpath`:

```yaml
quarantine_prefix: "_unresolved/"

extract:
  - name: business_date
    type: xml_xpath
    xpath_priority:
      - //EntryDate
      - //WindowStartDate
    required: true
    on_missing: quarantine
```

Priority candidates use the same narrow XPath grammar as `xpath`: `//TagName`
or exact `/a/b/c` paths. Nested descendant paths such as `//Envelope/Date`
are intentionally out of scope, so `//TagName` relies on tag-name uniqueness
within the bytes read. When the first priority candidate is unresolved but a
lower-rank candidate is visible, `until_resolved` keeps reading; only a rank-1
match can stop the stream early. At EOF, a lower-rank value is accepted as the
best observed value. At `max_bytes` or a fixed-window boundary, a lower-rank
value is marked as a truncated fallback and routes to quarantine by default.
Optional priority extractors do not hold the stream open after required fields
are ready; if an optional lower-rank value is emitted at that early-stop
boundary, it is marked as `truncated_fallback` and counted for audit.

##### `on_missing`: fail vs. quarantine

When a required extractor does not resolve before the read budget is spent,
`on_missing` controls what the probe does next:

| Setting      | What it does                                                       | When to use                                                                                  |
| ------------ | ------------------------------------------------------------------ | -------------------------------------------------------------------------------------------- |
| `fail`       | Emit `gonimbus.error.v1`; nothing forwarded to reflow              | Strict pipelines where unresolved objects must be reviewed before any reorganization happens |
| `quarantine` | Emit `gonimbus.reflow.input.v1` with `routing_class: "quarantine"` | Bulk pipelines where anomalies should be moved aside deterministically without halting work  |

Quarantined records carry the configured `quarantine_prefix` and any
unresolved required vars set to `"_unresolved"`. `transfer reflow` writes
quarantined objects to `<dest>/<quarantine_prefix>/<source-key>`, bypassing
`--rewrite-from` and `--rewrite-to` entirely — operators get a
deterministic parallel landing zone for anomalies without disrupting the
normal-routing flow. See [Reflow → Quarantine Routing](reflow.md#quarantine-routing)
for the end-to-end pipeline view.

`quarantine_prefix` is required when any field uses `on_missing: quarantine`
or any required `xpath_priority` extractor is configured. Required priority
extractors need the prefix even with `on_missing: fail`, because a lower-rank
winner under a non-EOF termination routes to quarantine by default. The prefix
sits at the **top level** of the probe config (sibling of `read_strategy` and
`extract`), not nested under `read_strategy`. Trailing slashes are normalized:
`"_unresolved"` and `"_unresolved/"` are equivalent and both emit as
`"_unresolved/"`.

##### Probe Audit Block

Under `until_resolved`, every probe output carries a `probe` audit block
recording what was actually read and which extractors resolved:

```json
"probe": {
  "bytes_read": 65536,
  "termination_reason": "all_required_resolved",
  "truncated_fallback_count": 0,
  "extractors": [
    {
      "name": "business_date",
      "type": "xml_xpath",
      "resolved": true,
      "required": true,
      "on_missing": "quarantine",
      "bytes_at_resolution": 65536,
      "resolved_priority": 1,
      "resolved_xpath": "//EntryDate"
    }
  ]
}
```

`termination_reason` is one of:

| Value                   | Meaning                                                                                   |
| ----------------------- | ----------------------------------------------------------------------------------------- |
| `all_required_resolved` | Every required extractor matched within the read budget; the probe stopped early          |
| `all_required_settled`  | Every required extractor settled early with at least one settled missing (e.g. JSON null) |
| `max_bytes_reached`     | The probe exhausted `max_bytes` before every required extractor settled                   |
| `stream_exhausted`      | The object ended before every required extractor resolved                                 |
| `parse_error`           | A terminal parse failure prevented further extraction                                     |
| `fixed_window`          | A fixed-window probe stopped at the configured byte window                                |

`bytes_at_resolution` is the cumulative byte offset (from object start) at
the first chunk boundary where the extractor resolved — it is chunk-aligned,
not the byte-precise position of the matching element. For `xpath_priority`,
it records the first observation of the final winning candidate, not the
point where no higher-priority candidate could still appear. A `null` value
means the extractor never resolved.

Priority extractors add `resolved_priority` (1-based) and `resolved_xpath`.
When `truncated_fallback` is true, the winning value came from a lower-rank
candidate and the probe stopped before EOF. The top-level
`truncated_fallback_count` is the number of extractor audit entries in that
state.

Two error shapes to be aware of when consuming probe output:

- `probe` block is **`null`** — extraction never started, typically a
  charset or framing problem that prevented the extractor loop from
  running. Look in `error.details` for the underlying cause.
- `probe` block is **present with `resolved: false` entries** — extraction
  ran but did not satisfy the required set within the read budget. Inspect
  `bytes_read` and `termination_reason` to decide whether to widen
  `max_bytes`, adjust the extractor, or accept the quarantine outcome.

When `on_missing: fail` triggers under `termination_reason:
max_bytes_reached`, the human-readable `error.message` field typically
surfaces the underlying partial-parse failure (for example, `XML syntax
error on line N: unexpected EOF`) because the truncated buffer at the
budget boundary is, by definition, incomplete. That is expected — the
canonical record of _why_ the probe stopped is the audit block in
`error.details.probe`. The load-bearing fields for automated consumers are
the per-extractor `resolved: false` entries and the top-level
`termination_reason`; treat the parse-error wording in `message` as
diagnostic context, not as the failure reason itself.

#### Output Modes

| Mode           | Description                         | Use Case           |
| -------------- | ----------------------------------- | ------------------ |
| `reflow-input` | Ready for `transfer reflow --stdin` | Pipeline to reflow |
| `probe`        | Raw probe results                   | Analysis/debugging |
| `both`         | Both formats (one record each)      | Auditing           |

#### Probe Output

```json
{
  "type": "gonimbus.content.probe.v1",
  "data": {
    "uri": "s3://bucket/path/to/file.xml",
    "key": "path/to/file.xml",
    "bytes_requested": 4096,
    "bytes_returned": 2069,
    "vars": {
      "business_date": "2025-12-25",
      "schema_version": "2.1"
    },
    "etag": "...",
    "size": 2069,
    "probe": {
      "bytes_read": 2069,
      "termination_reason": "all_required_resolved",
      "extractors": [
        {
          "name": "business_date",
          "type": "xml_xpath",
          "resolved": true,
          "required": true,
          "on_missing": "fail",
          "bytes_at_resolution": 2069
        }
      ]
    }
  }
}
```

`probe.termination_reason` is one of `all_required_resolved`,
`all_required_settled`, `max_bytes_reached`, `stream_exhausted`, `parse_error`,
or `fixed_window`.

### Bulk Input (`--stdin`)

Both `content head` and `content probe` support bulk processing via stdin:

```bash
# Spot-check up to --limit objects (inspect defaults to --limit 100;
# raise --limit or pipe from 'index query' / pass the prefix URI to 'content probe' for full enumeration)
gonimbus inspect 's3://bucket/prefix/' --json --limit 1000 --profile prod | \
  jq -r 'select(.key?) | "s3://bucket/" + .key' | \
  gonimbus content probe --stdin --config probe.yaml --profile prod

# Or from a file of URIs
gonimbus content probe --stdin --config probe.yaml --profile prod < uris.txt
```

**Performance**: Bulk operations run with configurable parallelism (`--concurrency`, default 16), making them efficient for large-scale inspection.

## Writing a Decoder (Other Languages)

The stream contract is language-neutral. To implement a decoder:

1. Read one line (JSONL record)
2. Parse JSON to get record type
3. If `stream.chunk.v1`, read exactly `nbytes` raw bytes after the newline
4. Repeat until `stream.close.v1` or EOF
5. Handle truncation: if EOF before expected bytes, report error

See `docs/development/streaming/helper-guidance.md` for detailed implementation guidance.
