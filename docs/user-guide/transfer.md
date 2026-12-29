# Transfer Operations

The `gonimbus transfer` command copies or moves objects between S3-compatible buckets with optional path transformation.

## Quick Start

```bash
# Validate manifest syntax
gonimbus transfer --job transfer.yaml --plan

# Safety latch (recommended when dogfooding): disable all provider-side mutations
# This blocks both transfers and write-probe preflight.
export GONIMBUS_READONLY=1

# Run preflight checks without transferring
gonimbus transfer --job transfer.yaml --dry-run

# Execute transfer (requires readonly disabled)
unset GONIMBUS_READONLY
# or: gonimbus transfer --job transfer.yaml --readonly=false

gonimbus transfer --job transfer.yaml
```

## Transfer Manifest

Transfer operations are defined in YAML manifests:

```yaml
version: "1.0"

source:
  provider: s3
  bucket: source-bucket
  region: us-east-1

target:
  provider: s3
  bucket: target-bucket
  region: us-west-2

match:
  includes:
    - "data/**/*.parquet"
  excludes:
    - "**/_temporary/**"

transfer:
  mode: copy # copy or move
  concurrency: 16 # parallel workers
  on_exists: skip # skip, overwrite, or fail
  path_template: "" # optional path transformation
  dedup:
    enabled: true
    strategy: etag # etag, key, or none
  preflight:
    mode: write-probe # plan-only, read-safe, or write-probe
    probe_strategy: multipart-abort

output:
  destination: stdout # or file:/path/to/output.jsonl
```

## Transfer Modes

| Mode   | Description                                       |
| ------ | ------------------------------------------------- |
| `copy` | Copy objects, keep source intact (default)        |
| `move` | Copy objects, delete source after successful copy |

## On-Exists Behavior

| Setting     | Description                     |
| ----------- | ------------------------------- |
| `skip`      | Skip if target exists (default) |
| `overwrite` | Replace existing target objects |
| `fail`      | Error if target exists          |

## Deduplication

When `on_exists: skip`, deduplication prevents redundant transfers:

| Strategy | Comparison    | Use Case                         |
| -------- | ------------- | -------------------------------- |
| `etag`   | Compare ETags | Same content detection (default) |
| `key`    | Key exists    | Skip if target key exists        |
| `none`   | Disabled      | Always transfer                  |

**Note:** ETag comparison may not work reliably for multipart uploads or server-side encrypted objects.

## Path Transformation

The `path_template` field transforms source keys to target keys during transfer.

### Supported Placeholders

| Placeholder  | Description             | Example Input               | Example Output |
| ------------ | ----------------------- | --------------------------- | -------------- |
| `{filename}` | Final path segment      | `a/b/c.txt`                 | `c.txt`        |
| `{dir[n]}`   | Nth directory (0-based) | `a/b/c.txt` with `{dir[0]}` | `a`            |

Manifest `path_template` also supports a full-source-key placeholder for simple
prefixing use cases. Prefer named directory placeholders in examples so the
mapping is explicit and does not get copied into `transfer reflow`
`--rewrite-from` templates, which use a different matcher.

### Examples

**Flatten structure:**

```yaml
# Source: region/store/device/2024/01/file.json
# Target: file.json
transfer:
  path_template: "{filename}"
```

**Date-first reorganization:**

```yaml
# Source: region/store/device/2024/01/file.json
# Target: 2024/01/region/file.json
transfer:
  path_template: "{dir[3]}/{dir[4]}/{dir[0]}/{filename}"
```

**Add archive prefix:**

```yaml
# Source: data/file.json
# Target: archive/2024/data/file.json
transfer:
  path_template: "archive/2024/{dir[0]}/{filename}"
```

**Remove middle layers:**

```yaml
# Source: vendor/raw/unprocessed/data/file.json
# Target: data/file.json
transfer:
  path_template: "{dir[3]}/{filename}"
```

### Validation

Templates are validated before any transfers occur. Invalid templates (unsupported placeholders, out-of-range directory indices) cause immediate failure with a clear error message.

## Preflight Checks

Transfer operations run preflight checks before enumeration to fail fast on permission issues.

**Readonly safety latch:** If `--readonly` (or `GONIMBUS_READONLY=1`) is set, Gonimbus refuses `write-probe` preflight and refuses to execute transfers.

### Preflight Modes

| Mode          | Provider Calls      | Use Case                      |
| ------------- | ------------------- | ----------------------------- |
| `plan-only`   | None                | Validate manifest syntax only |
| `read-safe`   | List, Head, Get     | Validate read permissions     |
| `write-probe` | Above + write probe | Validate write permissions    |

### Capability Checks

Preflight validates these capabilities in fail-fast order:

1. **target.write** (write-probe mode only): Can we write to the target?
2. **source.list**: Can we list the source prefix?
3. **source.read**: Can we read objects from source?
4. **target.head**: Can we check target existence? (when `on_exists != overwrite`)

### Write Probe Strategies

| Strategy          | Operation                       | Side Effects       |
| ----------------- | ------------------------------- | ------------------ |
| `multipart-abort` | Create + abort multipart upload | None (preferred)   |
| `put-delete`      | Put 0-byte object + delete      | Minimal (fallback) |

## Output Records

Transfer emits JSONL records for each operation:

### Transfer Record

```json
{
  "type": "gonimbus.transfer.v1",
  "ts": "2024-01-15T10:00:00Z",
  "job_id": "abc123",
  "provider": "s3",
  "data": {
    "source_key": "data/input/file.json",
    "target_key": "archive/2024/file.json",
    "bytes": 1048576
  }
}
```

### Skip Record

```json
{
  "type": "gonimbus.skip.v1",
  "ts": "2024-01-15T10:00:01Z",
  "job_id": "abc123",
  "provider": "s3",
  "data": {
    "source_key": "data/input/existing.json",
    "target_key": "archive/2024/existing.json",
    "reason": "dedup.etag"
  }
}
```

### Error Record and Failure Classes

Per-object transfer and reflow failures are emitted as `gonimbus.error.v1`
records with a machine-readable `code` and a human-readable `message`. The
stable failure classes are:

| Code                           | Meaning                                                                                                                                 |
| ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------- |
| `ACCESS_DENIED`                | Credentials or policy denied the operation, or the credentials are invalid.                                                             |
| `NOT_FOUND`                    | The source object, destination object, or bucket was missing for the attempted operation.                                               |
| `TIMEOUT`                      | The operation context expired or was canceled before completion.                                                                        |
| `THROTTLED`                    | The provider reported rate limiting.                                                                                                    |
| `PROVIDER_UNAVAILABLE`         | The provider service reported an availability failure.                                                                                  |
| `TRANSIENT`                    | A temporary network or transport failure, such as DNS failure, connection reset, mid-stream EOF, I/O timeout, or TLS handshake timeout. |
| `ALREADY_EXISTS`               | An atomic destination create was refused because the object already exists.                                                             |
| `INVALID_INPUT`                | The input record, template, metadata expression, or caller configuration was malformed.                                                 |
| `INTERNAL`                     | An unexpected Gonimbus failure that does not match a more specific class.                                                               |
| `CREDENTIALS_EXPIRED`          | Credentials or a cached sign-in token had expired and were not refreshed (no refresh was possible).                                     |
| `CREDENTIALS_REFRESH_FAILED`   | A credential refresh was attempted and failed.                                                                                          |
| `CREDENTIALS_REFRESH_DISABLED` | Credentials needed a refresh, but refreshing was disabled for the run.                                                                  |

Use `TRANSIENT` for caller-side retry decisions when orchestrating reflow over
flaky networks. Gonimbus v0.3.0 classifies these failures but does not add a new
automatic retry policy inside `transfer reflow`; callers that own the broader
pipeline can retry or resume based on the emitted class.

### Summary Record

```json
{
  "type": "gonimbus.summary.v1",
  "ts": "2024-01-15T10:01:00Z",
  "job_id": "abc123",
  "provider": "s3",
  "data": {
    "objects_found": 1000,
    "objects_matched": 850,
    "bytes_total": 1073741824,
    "duration_ns": 60000000000,
    "duration": "1m0s",
    "errors": 2
  }
}
```

## Cross-Account Transfers

For transfers between different AWS accounts, use separate credentials:

```yaml
source:
  provider: s3
  bucket: source-bucket
  profile: source-account # Uses ~/.aws/credentials [source-account]

target:
  provider: s3
  bucket: target-bucket
  profile: target-account # Uses ~/.aws/credentials [target-account]
```

Or use environment variables with role assumption.

## S3-Compatible Storage

Transfer works with any S3-compatible storage:

```yaml
# Wasabi to AWS S3
source:
  provider: s3
  bucket: wasabi-bucket
  endpoint: https://s3.us-east-2.wasabisys.com
  region: us-east-2

target:
  provider: s3
  bucket: aws-bucket
  region: us-east-1

transfer:
  preflight:
    mode: write-probe
    probe_strategy: put-delete # Use fallback for Wasabi
```

## Best Practices

1. **Always run preflight first**: Use `--dry-run` to validate permissions before large transfers
2. **Use write-probe for production**: Validates write permissions before wasting time on enumeration
3. **Start with small batches**: Test path_template with a narrow include pattern first
4. **Monitor with JSONL output**: Pipe output to analysis tools for large transfers
5. **Use dedup for reruns**: `on_exists: skip` with `strategy: etag` prevents redundant copies

## Transfer Reflow

The `transfer reflow` command reorganizes objects by rewriting keys based on templates. Unlike manifest-based transfers, reflow operates directly from URIs or probe output, making it ideal for:

- **Reorganizing misfiled data** - files placed by arrival date but need organization by business date
- **Structural migrations** - flattening hierarchies or adding prefix layers
- **Content-aware routing** - using fields extracted from file content to determine destination paths

### Quick Start

```bash
# Path-based reflow (extract variables from path segments)
gonimbus transfer reflow 's3://source/data/' \
  --dest 's3://dest/reorganized/' \
  --rewrite-from '{region}/{store}/{date}/{file}' \
  --rewrite-to '{date}/{region}/{store}/{file}' \
  --dry-run

# Content-aware reflow (using probe-derived variables)
gonimbus content probe --stdin --config probe.yaml < uris.txt | \
  gonimbus transfer reflow --stdin \
    --dest 's3://dest/by-business-date/' \
    --rewrite-from '{_}/{store}/{device}/{folder_date}/{file}' \
    --rewrite-to '{business_date}/{store}/{file}'
```

For S3 destinations, `transfer reflow --dry-run` performs one explicit
conditional zero-byte write probe under `<dest>/.gonimbus-preflight/`, then
deletes the probe object. Set `--readonly` or `GONIMBUS_READONLY=1` to suppress
that provider-side mutation.

With `--readonly` (or `GONIMBUS_READONLY=1`) set, `transfer reflow` refuses to
copy and exits `40` before the run starts, on every execution path. A
`--resume-run` is refused too, even with `--dry-run`, because a resume always
copies. `--dry-run` is still allowed.

### Large Reflow Writes

For S3-compatible destinations, reflow automatically switches large destination
writes to multipart upload through the shared transfer uploader. The default
threshold is 64 MiB and the default part size is 8 MiB; very large known-size
objects increase part size automatically when needed to stay within provider
part-count limits. Normal reflow use does not require a separate multipart flag.

Multipart writes keep the same operator contract as smaller writes: collision
policy still gates the destination, IfAbsent-capable destinations complete
conditionally for no-overwrite modes, metadata/provenance options still apply,
and terminal reflow records still describe the per-object outcome. Multipart
ETags remain provider-specific, so use `inspect-pair` and size-authoritative
records for verification instead of treating multipart ETags as portable content
hashes.

Before sustained large reflows, verify host headroom for active part buffers,
checkpoint files, retry/temp spooling, and normal system temp usage. Keep temp
locations outside the repository working tree. Also configure destination
lifecycle cleanup for incomplete multipart uploads, such as an S3
`AbortIncompleteMultipartUpload` rule; Gonimbus aborts uploads on controlled
failure paths, but lifecycle cleanup is the backstop for killed processes or
provider-side partial state.

### Template Variables

Templates use `{variable}` placeholders that are extracted from source paths or probe output:

| Variable    | Source                     | Example                           |
| ----------- | -------------------------- | --------------------------------- |
| `{segment}` | Path segment by name       | `{store}`, `{date}`, `{file}`     |
| `{_}`       | Ignored segment (wildcard) | Matches any segment, not captured |
| Probe vars  | From `content probe`       | `{business_date}`, `{version}`    |

Template segments may be fully literal, a single placeholder, or one
placeholder with a literal prefix and/or suffix. This supports segments such
as `year={year}` and `prefix-{token}-suffix`. A segment may contain only one
placeholder; templates such as `{a}-{b}` remain unsupported.

When a probe recipe derives values from path captures, pass the same
`--rewrite-from` template to `content probe` and `transfer reflow`.
`content probe --rewrite-from` applies to the parsed source key, not the full
URI, and seeds captures such as `{file}` before `derived` evaluation.

### Path-Based Reflow

Extract variables directly from source path structure:

```bash
# Source: data/us-east/store-123/2024-01-15/receipt.xml
# Template: data/{region}/{store}/{date}/{file}
# Variables: region=us-east, store=store-123, date=2024-01-15, file=receipt.xml

gonimbus transfer reflow 's3://bucket/data/' \
  --dest 's3://bucket/reorganized/' \
  --rewrite-from 'data/{region}/{store}/{date}/{file}' \
  --rewrite-to '{date}/{region}/{store}/{file}' \
  --dry-run
```

### Content-Aware Reflow

When the destination path depends on content inside files (not just the path), use `content probe` to extract variables first:

```bash
# 1. Create probe config
cat > probe.yaml << 'EOF'
extract:
  - name: business_date
    type: xml_xpath
    xpath: //BusinessDate
EOF

# 2. Spot-check and probe objects (inspect defaults to --limit 100;
#    raise --limit or pass the prefix URI directly to 'content probe' for full enumeration)
gonimbus inspect 's3://source/prefix/' --json --limit 1000 | \
  jq -r 'select(.key?) | "s3://source/" + .key' | \
  gonimbus content probe --stdin --config probe.yaml \
  --rewrite-from 'prefix/{store}/{device}/{folder_date}/{file}' \
  --emit reflow-input \
  > probe-output.jsonl

# 3. Reflow using extracted business_date
gonimbus transfer reflow --stdin \
  --dest 's3://dest/by-date/' \
  --rewrite-from 'prefix/{store}/{device}/{folder_date}/{file}' \
  --rewrite-to '{business_date}/{store}/{file}' \
  < probe-output.jsonl
```

Derived probe variables can decompose one extracted value before reflow:

```yaml
extract:
  - name: date
    type: regex
    pattern: "date=([0-9-]+)"
    group: 1
  - name: subject
    type: regex
    pattern: "subject=([A-Za-z0-9_-]+)"
    group: 1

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
  - name: subject_lower
    from: subject
    transform: lowercase
```

Those derived names render like any other variable:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest/partitioned/' \
  --rewrite-from 'prefix/{subject}/{file}' \
  --rewrite-to 'year={year}/month={month}/day={day}/subject={subject_lower}/{file}' \
  < probe-output.jsonl
```

`lookup` can classify a path-captured basename in the same recipe:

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

```bash
gonimbus content probe --stdin \
  --config probe.yaml \
  --rewrite-from 'prefix/{store}/{device}/{folder_date}/{file}' \
  --emit reflow-input < uris.txt |
gonimbus transfer reflow --stdin \
  --dest 's3://dest/classified/' \
  --rewrite-from 'prefix/{store}/{device}/{folder_date}/{file}' \
  --rewrite-to '{category}/{business_date}/{store}/{file}'
```

### Hive-Style Partition Layouts

Operators emitting into downstream-discoverable data trees for tools such as
Spark, Trino, Glue crawlers, or Iceberg often want Hive-style partition segments
such as `year=2026/month=01/day=12`. Gonimbus does not need a dedicated
partition-style flag for this: compose
`content probe` [`extract`](streaming.md#probe-configuration) rules, optional
[`derived`](streaming.md#derived-variables) transforms, and mixed
literal-variable rewrite segments from [Template Variables](#template-variables).

Suppose a source object at `s3://<bucket>/<source-prefix>/record-001.xml`
contains:

```xml
<record>
  <business_date>20260112</business_date>
  <subject_id>00042</subject_id>
  <body>...</body>
</record>
```

Use one probe recipe for both positional and Hive-style destination layouts:

```yaml
# recipe.yaml
extract:
  - name: business_date
    type: xml_xpath
    xpath: "//business_date"
    required: true
  - name: subject_id
    type: xml_xpath
    xpath: "//subject_id"
    required: true

derived:
  - name: year
    from: business_date
    transform: substring
    args: { start: 0, end: 4 }
  - name: month
    from: business_date
    transform: substring
    args: { start: 4, end: 6 }
  - name: day
    from: business_date
    transform: substring
    args: { start: 6, end: 8 }
```

`xml_xpath` extractors accept the bare-element-name form (`//business_date`).
Deeper paths such as `//header/business_date` and XPath function calls such as
`/text()` are out of scope for the current extractor.

Each example below uses the same two-step pipeline: `content probe
--emit reflow-input` resolves source URIs into JSONL records carrying the
extracted and derived `vars`, then `transfer reflow --stdin` renders destination
keys with the operator-chosen `--rewrite-to` template. This split is
intentional: operators can cache probe output, parallelize stages, or re-emit
the same probed records with a different template without re-probing.

Example A uses positional rendering:

```bash
gonimbus content probe \
    --config recipe.yaml \
    --emit reflow-input \
    s3://<bucket>/<source-prefix>/ \
  | gonimbus transfer reflow --stdin \
    --dest s3://<bucket>/<dest-prefix>/ \
    --rewrite-to '{year}/{month}/{day}/{subject_id}/{file}'
```

It renders:

```text
s3://<bucket>/<dest-prefix>/2026/01/12/00042/record-001.xml
```

Example B uses Hive-style rendering. The recipe and probe stage are unchanged;
only the `--rewrite-to` template differs:

```bash
gonimbus content probe \
    --config recipe.yaml \
    --emit reflow-input \
    s3://<bucket>/<source-prefix>/ \
  | gonimbus transfer reflow --stdin \
    --dest s3://<bucket>/<dest-prefix>/ \
    --rewrite-to 'year={year}/month={month}/day={day}/subject={subject_id}/{file}'
```

It renders:

```text
s3://<bucket>/<dest-prefix>/year=2026/month=01/day=12/subject=00042/record-001.xml
```

The same recipe and the same probe invocation produce both renderings. Operators
choose positional or Hive-style output in the `transfer reflow` template, not in
the probe recipe.

`derived.substring` is a positional slice over a string, so the input's
zero-padded shape is preserved in the output. In the example above,
`business_date: "20260112"` yields `month: "01"` and `day: "12"` without an
extra `pad` transform, and `subject_id: "00042"` renders unchanged. Use
`derived.pad` only when the source value is short and needs padding added.

Two concerns stay separate:

- **Which dimensions appear**: the operator or orchestration layer decides which
  path-captured vars and content-probed vars should participate.
- **How dimensions render**: the `--rewrite-to` template decides whether those
  vars render positionally (`2026/01/12`) or as Hive-style segments
  (`year=2026/month=01/day=12`).

Gonimbus deliberately does not auto-promote every extracted variable into a
partition dimension. Omit any extracted or derived variable from `--rewrite-to`
when it should remain available for audit but not appear in the destination key.

This section does not add or imply these deferred capabilities:

- **Auto-Hive-emission flag**: there is no `--hive-partition` flag that wraps
  every extracted token as `<name>={<name>}`. Write the template explicitly when
  a real pipeline needs Hive-style output.
- **Dimension-name aliases**: reuse extracted and derived names directly in the
  template. If recipes routinely grow large enough that aliasing matters, file a
  follow-on brief with that operator need.
- **Partition-character validation**: Gonimbus does not currently reject
  extracted values containing characters such as `/`, `=`, `?`, `#`, or `%`.
  If a downstream partition-discovery tool needs a specific reserved set, file a
  follow-on brief grounded in that tool's rule.
- **Type-aware formatting or int conversion**: the current closed transform set
  covers `substring`, `regex_capture`, `format`, `pad`, `lowercase`, and
  `uppercase`. If a real consumer needs integer conversion, file a follow-on
  brief for that transform.

### Destination Providers

Reflow supports multiple destination types:

| Destination | Example                            | Use Case                 |
| ----------- | ---------------------------------- | ------------------------ |
| S3          | `s3://bucket/prefix/`              | Cloud-to-cloud migration |
| S3-compat   | `s3://bucket/` + `--dest-endpoint` | Wasabi, R2, MinIO        |
| Local       | `file:///tmp/output/`              | Download and reorganize  |

For local `file://` destinations under no-overwrite collision modes, Gonimbus
does **not** stream bytes straight into the final path. It stages the write in
the same directory, then publishes with a no-replace link so a hard interrupt
mid-write does not leave a visible truncated final object. That is publish
atomicity for IfAbsent landings — not a claim that every provider path has
full process-kill crash-window coverage.

### Collision Handling

Control behavior when destination objects already exist:

| Option                                       | Behavior                                                                                                                            |
| -------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `--on-collision skip-if-duplicate` (default) | Atomically write only if absent; if the destination exists, skip byte-identical duplicates and fail non-identical conflicts         |
| `--on-collision fail`                        | Atomically write only if absent; if the destination exists, mark the object failed whether it is duplicate or conflicting           |
| `--on-collision overwrite --overwrite`       | Replace the destination object unconditionally                                                                                      |
| `--on-collision overwrite-if-source-newer`   | On non-identical conflicts, replace the destination only when the source LastModified is newer, or equal-time with a different size |
| `--on-collision quarantine`                  | Atomically write only if absent; route non-identical conflicts to `--collision-quarantine-prefix` and leave the original intact     |

`--on-collision log` remains a deprecated alias for `skip-if-duplicate` for one minor-version cycle.

For S3-compatible destinations, Gonimbus probes whether `If-None-Match: *`
is semantically honored before non-overwrite collision modes run. The probe
performs two operations under the reserved prefix
`<dest>/.gonimbus-preflight/` using a unique key per run
(`ifabsent-<uuid>`):

1. Two zero-byte conditional creates (`PutObjectConditional` with
   `If-None-Match: *`) to the same unique key — a refusal on the second create
   proves `honored`; a second success proves `not_honored`.
2. `DeleteObject` on that exact probe key to remove the zero-byte probe object.

The semantic probe result (`honored` or `not_honored`) is preserved
independently of cleanup:

- **Delete denied or cleanup error:** if `DeleteObject` fails after the probe
  created its zero-byte object, `honored` and `not_honored` are kept as proven.
  When `honored`, the run proceeds on the conditional write path and does not
  emit `REFLOW_IFABSENT_FALLBACK_ACTIVE`. Cleanup failure is reported separately
  via a `gonimbus.warning.v1` record (`code: "REFLOW_IFABSENT_PROBE_CLEANUP_FAILED"`)
  carrying `probe_cleanup_status: "failed"`, the leftover key relative to the
  probe prefix (`probe_cleanup_key: "ifabsent-<uuid>"`), and the closed
  classifier fields `probe_cleanup_error_code` and `probe_cleanup_error_reason`
  (no bucket name, endpoint, or absolute key).
- **Scoped delete or lifecycle expiry:** a failed cleanup may leave one
  zero-byte object per run under `<dest>/.gonimbus-preflight/` (or
  `.gonimbus-preflight/` at the bucket root when the destination prefix is
  empty). If the first create fails ambiguously (for example, a timeout or lost
  connection after the store accepted the write), no cleanup is attempted and
  no cleanup warning is emitted, so a zero-byte probe object may still exist
  there. Operators using credentials without bucket-wide delete permission can
  either scope delete permission strictly to `<dest>/.gonimbus-preflight/*` (or
  `.gonimbus-preflight/*` for an empty destination prefix), or configure an
  object lifecycle expiration rule on `<dest>/.gonimbus-preflight/` (or
  `.gonimbus-preflight/` at bucket root, for example 1-day expiry) to reap
  leftover probe objects automatically—covering both failed cleanups and
  ambiguous first-create failures.
- **Provider without delete support:** a provider implementation that does not
  support `ObjectDeleter` is distinct from a runtime delete denial — the probe
  returns `inconclusive` (`CleanupStatus: "unsupported"`) before creating any
  probe object.

If the destination accepts a second IfAbsent write (`not_honored`), or if the
probe is `inconclusive` (writes disabled for dry-run/read-only, provider lacks
probe/delete support, first PUT failed, or second PUT failed with a
non-precondition error such as HTTP 409 or a network/auth error), Gonimbus
routes `skip-if-duplicate`, `fail`, `quarantine`, and
`overwrite-if-source-newer` through a HEAD/compare fallback before writing. The
fallback preserves duplicate/conflict correctness and emits a once-per-run
`gonimbus.warning.v1` (`code: "REFLOW_IFABSENT_FALLBACK_ACTIVE"`) plus a
terminal `gonimbus.reflow.summary.v1` with `dest_ifabsent_honored`,
`dest_ifabsent_probe_status`, `fallback_active`, and
`ifabsent_fallback_objects`. It does not restore cross-process create-if-absent
atomicity on destinations that do not enforce the precondition.

When the probe ends with an error (`dest_ifabsent_probe_status: "inconclusive"`),
both `REFLOW_IFABSENT_FALLBACK_ACTIVE` (`details`) and
`gonimbus.reflow.summary.v1` include closed cause fields produced by the same
reflow error classifier used for `gonimbus.error.v1` and
`gonimbus.operation.error.v1`:

| Field                | Meaning                                                                                                                                                                                                                                                                                                                                                                                  |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `probe_error_code`   | Closed error code (`CREDENTIALS_EXPIRED`, `CREDENTIALS_REFRESH_FAILED`, `CREDENTIALS_REFRESH_DISABLED`, `ACCESS_DENIED`, `NOT_FOUND`, `TIMEOUT`, `THROTTLED`, `PROVIDER_UNAVAILABLE`, `TRANSIENT`, `INTERNAL`, …).                                                                                                                                                                       |
| `probe_error_reason` | Closed cause reason from the full reflow classifier vocabulary (`credentials_expired`, `credentials_refresh_failed`, `token_refresh_needed`, `access_denied`, `invalid_credentials`, `not_found`, `interrupted.canceled`, `provider.throttled`, `provider.unavailable`, `transient.network`, `internal`, or `mutation_disabled` when writes are disabled for dry-run or read-only mode). |

For dry-run and read-only runs, `probe_error_reason` is `"mutation_disabled"`
and `probe_error_code` is omitted. When the probe succeeds (`honored`, or
`not_honored` without an error), both `probe_error_code` and
`probe_error_reason` are omitted. Downstream consumers should match the closed
`probe_error_code` and `probe_error_reason` fields rather than parsing the
free-text `probe_error` message.

### Destination HEAD Precheck (`--dest-precheck head` and `--s3-etag-semantics`)

On large S3 or S3-compatible backfills, interrupted reruns, and overlapping
`index` → `content probe` → `transfer reflow` windows where most destination
keys already exist with identical content, `--dest-precheck head` avoids
redundant source `GET` traffic, read/egress costs, and wasted conditional `PUT`
attempts by checking destination `HEAD` metadata before opening the source body.

By default (`--dest-precheck none`), `transfer reflow` on a destination that
honors `If-Absent` streams each source object into a conditional `PUT` and only
`HEAD`s the destination after a precondition refusal (`ifabsent_then_head`),
settling duplicates from metadata alone only when both sides carry qualified
S3 plaintext-MD5 ETag evidence (otherwise streaming and SHA-256-comparing both
object bodies; passing `--s3-etag-semantics md5` even without
`--dest-precheck head` avoids that post-PUT body comparison on eligible S3
`LIST`/JSONL inputs). To enable metadata-first duplicate skips before opening
the source body on S3 `LIST`, JSONL inputs, or eligible S3-compatible
endpoints, pair `--dest-precheck head` with `--s3-etag-semantics md5`
(`Config.DestPrecheck = "head"` and `Config.S3ETagSemantics = "md5"` in
`pkg/reflow`):

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest/by-business-date/' \
  --dest-precheck head \
  --s3-etag-semantics md5 \
  --require-create-only \
  < reflow-input.jsonl > reflow-output.jsonl
```

- **Zero-body duplicate resolution:** when the listing or input record carries a
  known byte size (`>= 0`, where `0` matches only `0`), no native `version_id`
  pin, and a qualified single-part 32-hex S3 ETag, and destination `HEAD`
  reports an existing object with equal known byte size and equal normalized
  single-part ETag, Gonimbus resolves the duplicate immediately (`skipped` /
  `collision.duplicate` under `skip-if-duplicate`, `quarantine`, and
  `overwrite-if-source-newer`; `failed` / `collision.exists.duplicate` under
  `fail`) with zero source body reads and zero destination `PUT`s.
- **How `--s3-etag-semantics` (`auto` vs `md5`) prevents false equivalence:** a
  32-hex single-part ETag string from S3 `ListObjectsV2`, preselected JSONL
  records (`gonimbus.reflow.input.v1`, `gonimbus.index.object.v1`), or a custom
  S3-compatible endpoint (`--src-endpoint` / `--dest-endpoint`) does not by
  itself prove plaintext MD5 equivalence across providers or encryption modes.
  - **`--s3-etag-semantics auto` (default):** requires independent
    adapter-proven native AWS S3 plaintext-MD5 `HEAD`/`GET` headers on both
    sides (`etag_basis: "proven_s3_md5"`). When `--dest-precheck head` sees
    unqualified 32-hex S3 candidate ETags (the common case for `LIST`, JSONL
    stdin, or custom endpoints without `--s3-etag-semantics md5`), Gonimbus
    does **not** silently guess MD5: it emits one deduplicated
    `gonimbus.warning.v1` (`code: "REFLOW_DEST_PRECHECK_UNQUALIFIED_ETAG"`) per
    run and falls through cleanly to the standard `If-Absent` conditional write
    and SHA-256 stream comparison path.
  - **`--s3-etag-semantics md5`:** records an explicit operator assertion that
    uncontradicted single-part 32-hex S3 ETags across the run's non-directory S3
    sources and configured S3 endpoints represent plaintext MD5 digests
    (`etag_basis: "asserted_s3_md5"`).
  - **When NOT to assert `md5`:** do **not** pass `--s3-etag-semantics md5` when
    either source or destination uses SSE-KMS, SSE-C, S3 Express One Zone
    directory or table buckets (`*--x-s3`, `*--table-s3`), or an S3-compatible
    object store whose single-part 32-hex ETags are opaque tokens or non-MD5
    hashes. As defense in depth, any live destination or mandatory source `HEAD`
    that reports SSE-KMS, SSE-C, or a directory/table bucket—as well as GCS,
    `file://`, weak `W/`, or multipart `-N` ETags—automatically overrides `md5`
    and verifies byte equality by streaming object bodies, but Gonimbus cannot
    detect unadvertised non-MD5 32-hex ETags on custom endpoints or source-side
    SSE-KMS/SSE-C when no source `HEAD` runs.
- **Write protection and safe fallbacks preserved:** when destination `HEAD`
  returns `NotFound`, or when metadata alone cannot prove equality (unknown size
  on either side, `version_id`-pinned inputs, empty or multipart `-N` ETag,
  unqualified or encrypted ETag, or non-comparable providers), Gonimbus takes
  the standard copy and collision path unchanged—keeping `If-Absent` conditional
  `PUT`s and `--require-create-only` guarantees intact against concurrent
  writers arriving between `HEAD` and `PUT`. Non-`NotFound` `HEAD` errors
  (`AccessDenied`, `Throttled`, `Timeout`, transient network failures) follow
  the probe retry budget and fail the item or run rather than skipping.
- **Audit records, summary counters, and schema consumers:** `head_precheck`
  collision records emit `collision.decision_path: "head_precheck"`,
  `collision.src_etag_compared`, `collision.src_size_compared`,
  `collision.source_basis: "listed_metadata"`, `collision.etag_basis`
  (`"proven_s3_md5"` or `"asserted_s3_md5"`), `collision.dest_etag_observed`,
  and `collision.dest_size_observed` (`collision.etag_basis` is also recorded
  on post-PUT `ifabsent_then_head` / `head_compare_fallback` duplicate records
  whenever equality was proven from qualified metadata without reading object
  bodies, so closed `gonimbus.reflow.v1` and `gonimbus.provenance.v1` schema
  validators should include the current `collision` schema fields regardless of
  whether `--dest-precheck head` is enabled). Because the
  source object is not opened, `source_match`, `dest_etag`, and `dest_sha256`
  remain omitted: a `head_precheck` skip attests that the destination already
  matches the listed metadata, not that the live source was re-read during the
  run. If a mandatory source `HEAD` (such as `--metadata-policy preserve`) ran
  first and detected that the source changed relative to its listed token,
  precheck is bypassed in favor of the standard copy/source-binding path.
  `gonimbus.reflow.run.v1` and `gonimbus.reflow.summary.v1` emit
  `dest_precheck: "head"` (and `s3_etag_semantics: "md5"` when asserted), the
  summary reports `prechecks`, `precheck_skips`, and `precheck_bytes_avoided`,
  and both flags are bound into checkpoint resume fingerprints.

### Create-Only Publication (`--require-create-only`)

Pass `--require-create-only` (`Config.RequireCreateOnly` in `pkg/reflow`) when a
run must **never** replace an existing user object or provenance sidecar and
must refuse up front rather than falling back to HEAD-then-PUT.

**Guarantee and required option set:**

- Combine `--require-create-only` with `--on-collision=skip-if-duplicate`
  (default) or `--on-collision=fail`, plus optional `--provenance=sidecar`.
  Under this option set, every user-object publication (including multipart
  completion) and every provenance sidecar write carries an `If-Absent`
  (`If-None-Match: *` / generation `DoesNotExist`) precondition.
- Contradictory modes are refused at startup before any I/O: `--overwrite`,
  `--on-collision=overwrite`, `--on-collision=overwrite-if-source-newer`
  (`If-Match` permits replacement), and `--on-collision=quarantine`.
- **Outside the publication guarantee:** multipart part uploads (`UploadPart`
  does not publish a key) and the preflight probe's zero-byte conditional PUT
  and `DeleteObject` under `<dest>/.gonimbus-preflight/` (or
  `.gonimbus-preflight/` when the destination prefix is empty) still occur.

**Pre-write verification across all enabled roots:**

- Before any user-key write, Gonimbus verifies declared capabilities and
  callable interfaces (`ConditionalCapabilityReporter` with `IfAbsent`,
  `ConditionalPutter`, `ObjectGetter` when provenance sidecars are enabled, and
  `ConditionalMultipartCompletion` + `ConditionalMultipartCompleter` whenever
  the provider implements `MultipartUploader`) and runs the live If-Absent
  probe on **every distinct write root/prefix**—the destination prefix and any
  mirrored sidecar prefix (even within the same bucket, as prefixes can carry
  different policies). `file://` destinations and `file://` mirrored sidecar
  roots are refused up front (`CREATE_ONLY_UNVERIFIED` /
  `create_only_unsupported`) because local filesystem auxiliary metadata
  sidecar handling uses unconditional unlink/rename rather than create-only
  publication.
- If any enabled root is unsupported, `not_honored`, or `inconclusive`, the run
  refuses before writing any user key or sidecar: exits non-zero and emits a
  typed `gonimbus.operation.error.v1` record preserving closed credential/auth/
  transport codes when present, or `CREATE_ONLY_UNVERIFIED` (`create_only_not_honored`,
  `create_only_unsupported`, `create_only_noncanonical_prefix`, `mutation_disabled`,
  or `create_only_unverified`). If the probe created
  a probe object whose cleanup failed before refusal,
  `REFLOW_IFABSENT_PROBE_CLEANUP_FAILED` is still emitted.
- **Endpoint trust boundary for multipart:** the small zero-byte probe exercises
  single-PUT If-Absent. Reachable multipart paths require provider declaration
  and callable `ConditionalMultipartCompleter`; remote endpoint enforcement of
  `If-None-Match: *` on `CompleteMultipartUpload` remains part of the endpoint
  trust boundary.
- **Dry-run and read-only:** `--dry-run` performs no live create-only proof and
  reports `create_only_requested: true`, `create_only_verified: false` in
  `gonimbus.reflow.run.v1` and `gonimbus.reflow.summary.v1`. Verified live runs
  report `create_only_requested: true`, `create_only_verified: true`. Without
  `--require-create-only`, both fields are omitted.
- **Checkpoint and resume:** `--require-create-only` is bound into the
  checkpoint config fingerprint and restored by `--resume-run`. A bound
  create-only checkpoint cannot be used without `--require-create-only`
  (refused as `checkpoint_identity_mismatch`, with or without `--resume`), and
  a checkpoint that already records completed or skipped items cannot be used
  with `--require-create-only` unless it was create-only from the start (with
  or without `--resume`; an unbound checkpoint with zero completed/skipped
  items may still opt in). Every live resume re-probes all enabled roots.
- **Matching item-level conflicts:** Match item-level collisions on the closed
  `reason` field (`collision.exists.conflict`, `collision.exists.duplicate`,
  `provenance.sidecar_conflict`, `provenance.sidecar_conditional_conflict`)
  rather than `error_code`, since ordinary item-level conflicts record
  `error_code: "INTERNAL"`.

**Conditional sidecars and byte-compare rule:**

- Under `--require-create-only`, provenance sidecars are marshaled once per
  logical write (frozen bytes across any retry) and written with `If-Absent`.
- If a sidecar already exists, Gonimbus never replaces it: it reads the existing
  sidecar (bounded to the expected payload size + 1 byte) and compares exact
  bytes. Identical bytes count as written. Different bytes fail the item with
  closed reason `provenance.sidecar_conflict`, an unreadable or unverifiable
  comparison fails the item with `provenance.sidecar_compare_failed`, and
  exhausted HTTP `409` conditional conflict retries fail the item with
  `provenance.sidecar_conditional_conflict`—**all three fail
  closed even under `--provenance-on-write-error warn`**, leaving the landed
  object and existing sidecar untouched.
- **Resume and re-run consequence:** because `run.ts` uses the write timestamp
  per logical write, a resume that re-drives an item whose sidecar was written
  before checkpointing—or a plain re-run into the same sidecar root where an
  already-landed object resolves as `skipped.duplicate`—will observe different
  sidecar bytes and fail that item with `provenance.sidecar_conflict` for
  operator inspection.

**Concurrent writers and HTTP 409 (`ConditionalRequestConflict`):**

- Create-only prevents replacement, not late publication into an empty key: a
  stalled or killed attempt can still win an unoccupied key before a newer
  attempt writes. Downstream runners must reconcile content and attempt
  ownership (for example via attempt-isolated staging and conditional manifest
  publication) before promoting or retrying.
- S3 conditional writes can return HTTP `409` (`ConditionalRequestConflict`)
  under concurrent operations; Gonimbus never maps `409` to `ALREADY_EXISTS`.
  Single conditional PUTs perform bounded retries with the same precondition,
  and conditional multipart uploads restart from a fresh multipart upload after
  aborting the conflicted upload (grant the destination identity
  `s3:AbortMultipartUpload` so refused or conflicted conditional multipart
  completions can abort their uploaded parts rather than leaving incomplete
  parts behind, and configure a bucket lifecycle rule for incomplete multipart
  uploads alongside `.gonimbus-preflight/` expiry in case an abort fails during
  a restart). Because multipart `409` restarts re-read the
  source object, `--require-create-only` alone permits a mutated same-sized
  source in unpinned mode; pair with `--require-source-match` (and an immutable
  source version where supported) for deterministic replay, while still keeping
  downstream attempt reconciliation. If retries are exhausted, the failure is
  classified with closed code `CONDITIONAL_REQUEST_CONFLICT` and reason
  `conditional_request_conflict` (or `provenance.sidecar_conditional_conflict`
  on provenance sidecars).

For `quarantine`, provide a relative collision prefix:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest/landing/' \
  --on-collision quarantine \
  --collision-quarantine-prefix '_conflict/'
```

Collision records include a nested `collision` object when a collision was actually observed:

```json
{
  "status": "skipped",
  "reason": "collision.duplicate",
  "collision": {
    "kind": "duplicate",
    "dest_etag_observed": "60eda685...",
    "dest_size_observed": 3729736,
    "decision_path": "ifabsent_then_head"
  }
}
```

The nested `collision` field is omitted on the no-collision happy path. Audit logs from older gonimbus versions may also include legacy flat collision fields; current output uses only the nested object.

`overwrite-if-source-newer` first attempts the same atomic IfAbsent write as the default mode. If a non-identical destination already exists, Gonimbus HEADs the destination, compares source and destination `LastModified`, and overwrites only when the source is newer or when both timestamps are equal but sizes differ. The overwrite PUT is guarded with the observed destination ETag (`IfMatch`), so a destination mutation between HEAD and PUT is reported as a deterministic skip with `reason: "collision.skipped_concurrent_mutation"` rather than retried as an unconditional overwrite.

This mode uses object-store `LastModified`, which is a provider write timestamp, not a business/content timestamp. A later but smaller source object can replace an earlier larger destination object; that is intentional newest-wins mirror semantics. The `IfMatch` guard protects against concurrent mutation of the destination object that was HEADed, but it does not correct LastModified skew between buckets, accounts, or providers.

`overwrite-if-source-newer` adds collision outcomes:

| Outcome                         | Record fields                                                                                                           |
| ------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| Source replaces destination     | `status: "complete"`, `collision.kind: "overwritten"`, `decision_reason: "src_newer"` or `equal_time_size_differs`      |
| Destination is newer/equivalent | `status: "skipped"`, `reason: "collision.skipped_src_older"`, `collision.kind: "skipped_src_older"`                     |
| Destination changed after HEAD  | `status: "skipped"`, `reason: "collision.skipped_concurrent_mutation"`, `collision.kind: "skipped_concurrent_mutation"` |

The `collision` object also includes `src_last_modified`, `dest_last_modified_observed`, and `decision_reason` for this mode. Existing modes omit those fields.

`decision_path` values are `ifabsent_then_head`, `head_precheck`, `unconditional_overwrite`, `quarantine_routed`, `head_compare_then_conditional_overwrite`, and `head_compare_fallback`. `ifabsent_succeeded` is reserved in schemas but not emitted by the default happy path.

### Source-Read Binding (`--require-source-match`)

By default, `transfer reflow` issues unpinned source reads and echoes the input or pre-copy observation in `source_etag`. That default preserves v0.5.0 behavior and record shape, but does not prevent a source object from being overwritten between admission (crawl/index/manifest generation) and copy.

Pass `--require-source-match` (or set `Config.RequireSourceMatch: true` in `pkg/reflow`) to opt in to strict source-read binding:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest/landing/' \
  --require-source-match \
  < reflow-input.jsonl > reflow-output.jsonl
```

Behavior when `--require-source-match` is enabled:

- **Preflight refusal (`replay_unverifiable`, exit code 40):** If the resolved source provider does not support pinned revision reads (`provider.RevisionGetter`), reflow refuses at preflight before copying any object, emitting a `gonimbus.error.v1` record with `reason: "replay_unverifiable"` and `missing_capability: "RevisionGetter"`.
- **Per-provider enforcement:**
  - **S3 / S3-compatible:** Sends `GetObject` with HTTP `If-Match` set to the expected ETag (supporting single-part, multipart `<hex>-<N>`, and opaque KMS ETags). A `412 PreconditionFailed` response is never retried as an unconditional GET; Gonimbus emits `status: "failed"`, `reason: "source_changed"`, performs a best-effort follow-up `HEAD` to populate `source_match.observed_etag` (and `observed_version_id` when available), and writes nothing to the destination. A `404 NoSuchKey` reports `reason: "not_found"`, not `source_changed`.
  - **GCS (`pkg/reflow` library):** Verifies the expected ETag and binds the read to the matched object generation; a changed object reports `source_changed` and a deleted object reports `not_found`.
  - **Local filesystem (`file://`):** Enforces the configured symlink policy (refusing symlinks under the default `skip` policy) and verifies the open descriptor's `fstat` size+mtime revision token against the expected token (best-effort compared to atomic object-store preconditions). Deleted files report `not_found`.
- **Missing expected token (`source_token_missing`):** Any input item with an absent or empty `source_etag` (and no `source_version_id`) fails cleanly with `status: "failed"`, `reason: "source_token_missing"` and writes nothing to the destination.
- **Native version pinning (`source_version_id` on `gonimbus.reflow.input.v1`):** Input records may supply an optional `source_version_id` (S3 `VersionId` or GCS generation number). When `source_version_id` is present on a record, Gonimbus always honors it via native version-pinned reads (`GetObject` with `VersionId` on S3, generation-pinned read on GCS), allowing historical versions to be copied even after the key has been overwritten with a newer version.
  - **Dual-token verification:** When a record carries both `source_version_id` and `source_etag`, Gonimbus reads the pinned version and verifies its observed ETag against the input `source_etag` before writing any destination bytes; a mismatch fails closed with `status: "failed"`, `reason: "source_changed"` and reports both expected and observed tokens in `source_match`.
  - **Missing version vs deleted key:** On S3 and GCS, if the requested version/generation is absent while the object still exists (at another version), Gonimbus reports `reason: "source_changed"`; if the object itself does not exist, it reports `reason: "not_found"`.
  - **Unsupported providers, blank tokens, and `"null"`:** Providers without native object versions (such as `file://`), blank/whitespace-only `source_version_id` values, and the S3 `"null"` sentinel version ID are refused with `reason: "replay_unverifiable"`: at preflight (exit code 40, before destination probing) when `--require-source-match` is set and the first resolvable record carries an unsupported pin, and per item (`status: "failed"`, `reason: "replay_unverifiable"`, zero destination bytes written) for any unsupported pin encountered on subsequent records or when `--require-source-match` is not set.
  - **Compatibility guard against older binaries:** If you rely on source binding, including `source_version_id`, pass `--require-source-match`. gonimbus 0.5.0 and earlier reject the flag, so the run fails closed. Without the flag, 0.5.0 ignores `source_version_id` and copies the current object.
- **Metadata/collision HEAD preservation:** When `--metadata-policy=preserve` or `--on-collision=overwrite-if-source-newer` requires source metadata or timestamps, Gonimbus preserves the manifest's expected `source_etag` (never overwriting it from `HEAD`). For ETag-pinned reads (without `source_version_id`), a mismatch observed at `HEAD` fails early with `source_changed` and both `expected_etag` and `observed_etag`; a mutation between `HEAD` and `GET` is still caught by the pinned `GET`. When `source_version_id` is set, optional unversioned `HEAD` probes are skipped and mandatory metadata/timestamp lookups resolve strictly against the pinned historical version via `HeadRevision` (never falling back to an unversioned `HEAD` of the current object).
- **Read-bound receipt fields:** On pinned `complete` and `quarantined` records (either via `--require-source-match` or input `source_version_id`), `source_etag` reflects the exact ETag returned by the read that supplied the landed bytes, optional `source_version_id` records the provider version/generation when non-empty and not `"null"`, and `source_match` records `expected_etag`, `expected_version_id`, `observed_etag`, and `observed_version_id` when present. In default unpinned mode (without `--require-source-match` or `source_version_id`), `source_match` and `source_version_id` are omitted and `source_etag` retains its existing unpinned observation semantics.

```json
{
  "type": "gonimbus.reflow.v1",
  "data": {
    "source_uri": "s3://source/data/object.xml",
    "source_key": "data/object.xml",
    "source_etag": "d41d8cd98f00b204e9800998ecf8427e-3",
    "source_version_id": "v-42",
    "source_match": {
      "expected_etag": "d41d8cd98f00b204e9800998ecf8427e-3",
      "observed_etag": "d41d8cd98f00b204e9800998ecf8427e-3",
      "observed_version_id": "v-42"
    },
    "dest_uri": "s3://dest/landing/object.xml",
    "dest_key": "landing/object.xml",
    "status": "complete"
  }
}
```

### Post-Reflow Verification

Use `inspect-pair` after a reflow run to verify the destination objects claimed
by the reflow audit stream:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest/landing/' \
  < reflow-input.jsonl > reflow-output.jsonl

gonimbus inspect-pair \
  --from-reflow reflow-output.jsonl \
  --expected-dest-prefix 's3://dest/landing/'
```

`inspect-pair` is audit-driven. It reads `gonimbus.reflow.v1` records,
ignoring other envelope records in complete reflow stdout, validates each
`dest_uri` against the operator-supplied
`--expected-dest-prefix`, and then HEADs only in-scope destination objects. The
expected destination prefix is required and repeatable. A record outside every
declared scope emits `verdict: "invalid_dest"` before any provider is
constructed or any HEAD/stat-like operation is issued.

The destination scope prevents an untrusted or mixed audit stream from choosing
arbitrary HEAD targets. Scope matching requires the same provider scheme,
bucket, and prefix root. For `file://` destinations, paths are canonicalized
under the declared root and symlink escapes are rejected before HEAD.

`inspect-pair` verifies terminal write claims:

- `status: "complete"`
- `status: "quarantined"` against the quarantine `dest_uri`
- records with `collision.kind: "overwritten"`

`status: "skipped"` and `status: "failed"` emit `verdict: "not_verified"` and
do not HEAD the destination. `status: "in_progress"` and `status: "planned"`
are ignored before scope checks, provider construction, or HEAD; they emit no
per-object record and are counted only in the summary's
`ignored_nonterminal`.

Records use the standard JSONL envelope:

```json
{
  "type": "gonimbus.inspect.pair.v1",
  "data": {
    "source_uri": "s3://source/path/object.json",
    "dest_uri": "s3://dest/landing/2026-05-30/object.json",
    "verdict": "verified",
    "source_size_bytes": 1048576,
    "dest_size_bytes": 1048576,
    "source_etag": "abc123",
    "dest_etag_observed": "abc123",
    "etag_comparable": true
  }
}
```

The stream ends with `gonimbus.inspect.pair.summary.v1`. `total` is the number
of terminal records considered, not raw input lines. `ignored_nonterminal`
counts `planned` and `in_progress` reflow records that were dropped before any
handling.

Verdicts are size-authoritative and ETag-confirming:

| Verdict                      | Meaning                                                                                                    |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `verified`                   | Destination exists, sizes match, and ETags are equal or at least one ETag is absent                        |
| `verified_size_etag_differs` | Destination exists, sizes match, and both ETags are present but differ; advisory, not an integrity failure |
| `size_mismatch`              | Destination exists but size differs; hard verification failure                                             |
| `missing`                    | Destination HEAD returned not-found                                                                        |
| `error`                      | Destination HEAD failed for another reason                                                                 |
| `invalid_dest`               | Destination URI is outside every declared expected destination prefix; no HEAD issued                      |
| `not_verified`               | Upstream record did not claim a write (`skipped` or `failed`)                                              |

`etag_comparable` is true only when both ETags are present and plain
non-multipart ETags. It is false when either ETag is absent or multipart-form.
At equal size, differing present ETags always produce
`verified_size_etag_differs`, even when one or both ETags are multipart-form.
Equal multipart ETags still produce `verified`, with `etag_comparable: false`.

The process exits non-zero when any `size_mismatch`, `missing`, `error`, or
`invalid_dest` verdict occurs. `verified_size_etag_differs` is advisory and
does not fail the process by itself, which makes the command suitable as a CI
or batch gate without treating multipart ETag differences as content
corruption.

#### Reconciling Quarantined Conflicts

When collision quarantine triggers, the destination keeps two versions: the original object at the normal key and the incoming source object under `<dest>/<collision_quarantine_prefix>/<source-key>`. A typical reconciliation pass is:

1. List the quarantine prefix with `gonimbus inspect <dest>/<collision_quarantine_prefix>/`.
2. Compare each quarantined object with the corresponding normal-key object using provider-native object metadata commands such as `aws s3api head-object`, `gcloud storage objects describe`, or `mc stat`; use `gonimbus content probe` when a content-aware comparison is useful.
3. Pick the canonical version using domain knowledge.
4. Promote or delete objects with the normal object-store CLI for that provider, such as `aws s3 cp` / `aws s3 rm`, `gcloud storage cp` / `gcloud storage rm`, or `mc cp` / `mc rm`.

### Quarantine Routing

Probe-emitted records may carry `routing_class: "quarantine"` when a required extractor could not be resolved within the probe's read budget. For these records `transfer reflow` writes to a deterministic parallel location:

```
<dest>/<quarantine_prefix>/<source-key>
```

`--rewrite-from` and `--rewrite-to` are bypassed for quarantined records — they land under the probe-configured `quarantine_prefix` with the original source key preserved. Normal records in the same input stream continue to flow through the rewrite templates, so a single reflow run can process both classes without an out-of-band step.

Use this when bulk pipelines should keep moving past anomalies. See [Reflow → Quarantine Routing](reflow.md#quarantine-routing) for the end-to-end flow, including how to configure `on_missing: quarantine` on the probe side.

### Destination Metadata

By default, `transfer reflow` preserves the historical behavior: destination objects are written without caller-controlled user metadata, without preserving source content type, and without setting a storage class.

Use explicit metadata flags when destination consumers need durable object attributes:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest/landing/' \
  --metadata-policy clear \
  --metadata-set dataset=transactions \
  --metadata-set owner=data-platform \
  --preserve-content-type \
  --destination-storage-class STANDARD_IA
```

User metadata policy:

| Policy     | Behavior                                                                                         |
| ---------- | ------------------------------------------------------------------------------------------------ |
| `clear`    | Do not copy source user metadata; only `--metadata-set` values are used                          |
| `preserve` | Copy source user metadata; fail the object if source keys collide after lower-case normalization |
| `merge`    | Copy source user metadata, then apply `--metadata-set` overrides                                 |

`--metadata-set key=value` is repeatable. Keys are normalized to lower case when the command starts, and the last value wins for repeated keys. Values are not redacted at the destination.

Per-object metadata derivation is also available when destination metadata must vary by source object:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest/landing/' \
  --metadata-policy clear \
  --metadata-set source-system=example \
  --metadata-set-from-source-key source-md5=md5 \
  --metadata-set-from-source-derived source-etag='system.etag' \
  --metadata-set-from-source-derived broker-device='urldecode(meta.payload).device' \
  --metadata-on-missing-source skip
```

`--metadata-set-from-source-key dest=src` copies one source user-metadata key into one destination user-metadata key per object. `--metadata-set-from-source-derived dest=expr` evaluates a small per-object expression against the source object's metadata and system fields. Supported v1 expressions are JSON subfield access (`meta.payload.device`), URL-decoded JSON subfield access (`urldecode(meta.payload).device`), system fields (`system.etag`, `system.last_modified`, `system.content_length`, `system.content_type`, `system.storage_class`), and one string concatenation (`system.etag + "-src"`).

`--metadata-on-missing-source` controls absent source keys, missing JSON subfields, invalid JSON, URL-decode failures, null values, and unsupported non-scalar results. The default `skip` omits only the affected destination key; `fail` emits a per-object `gonimbus.error.v1`; `empty` writes an empty string.

Per-object derivation is an explicit allow-list. Gonimbus rejects wildcard destination keys and wildcard subfield projection; it never auto-projects all source subfields. Audit each `--metadata-set-from-source-derived` expression against the actual source-side subfield inventory before running against source buckets that may contain sensitive subfields.

`--preserve-content-type` copies the source object's content type. `--destination-storage-class <class>` sets a storage class for destination PUTs; use `--destination-storage-class propagate` to copy the source storage class. Gonimbus accepts only PUT-target classes such as `STANDARD`, `INTELLIGENT_TIERING`, `STANDARD_IA`, `ONEZONE_IA`, `GLACIER_IR`, and `REDUCED_REDUNDANCY`; archive classes such as Glacier and Deep Archive are rejected as destination PUT targets.

Metadata warning: values supplied via `--metadata-set`, `--metadata-set-from-source-key`, `--metadata-set-from-source-derived`, or carried by `--metadata-policy=preserve|merge`, `--preserve-content-type`, or `--destination-storage-class` are durable destination metadata visible to callers with destination HEAD/GET permission and are not redacted at destination. Use `--metadata-policy clear` plus explicit `--metadata-set` and per-object allow-list rules when source metadata might contain credential URIs, tokens, or other sensitive values.

For local file destinations, Gonimbus stores destination metadata in a cleartext JSON sidecar next to the object. The default suffix is `.gnb-meta.json` and can be changed with `--metadata-sidecar-suffix`.

### Provenance Sidecars

`transfer reflow` can write an opt-in JSON sidecar next to each destination object:

```bash
gonimbus content probe --stdin --config probe.yaml --emit reflow-input < uris.txt |
  gonimbus transfer reflow --stdin \
    --dest 's3://dest/landing/' \
    --provenance sidecar
```

Sidecar mode writes one JSON object at `<dest-key>.gnb.json` by default. Each sidecar uses the `gonimbus.provenance.v1` schema and records the source URI, source ETag and size when known, destination URI and available metadata, run ID, tool version, rewrite routing, collision decision when present, probe-derived `vars`, the full `probe.extractors[]` audit block when the input record carries it, and the object action:

| Action              | When written                                  |
| ------------------- | --------------------------------------------- |
| `landed`            | A new destination object was written          |
| `skipped.duplicate` | Existing destination bytes matched the source |
| `quarantined`       | The object landed under the quarantine prefix |

No sidecar is written for `gonimbus.error.v1` records because there is no successful destination object to colocate with.

For production data lake landing zones where recursive listings should contain only data files, use a mirrored sidecar root:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://bucket/data/landing/' \
  --provenance sidecar \
  --provenance-sidecar-root 's3://bucket/runs/run-001/sidecars/' < reflow-input.jsonl
```

Each reflow-input record carries its own `dest_rel_key`, so no rewrite template is
needed here; data lands under `s3://bucket/data/landing/<dest_rel_key>` and sidecars land under `s3://bucket/runs/run-001/sidecars/<dest_rel_key>.gnb.json`. The stdout `provenance.key` remains the provider-relative sidecar object key, while `provenance.uri` carries the full sidecar URI. The sidecar root must end in `/`; it must use the same provider scheme as `--dest`, and object-store sidecar roots (S3 and GCS) must use the same bucket as the destination. A cross-bucket object-store root is refused before any I/O: the sidecar is written through the destination's bucket-bound handle, so its `provenance.uri` must name the bucket actually written to. If the sidecar root is nested inside the destination root, or the destination root is nested inside the sidecar root, Gonimbus warns but does not reject the run.

The sidecar key suffix is configurable:

```bash
gonimbus transfer reflow --stdin \
  --dest 's3://dest/landing/' \
  --provenance sidecar \
  --provenance-suffix '.audit.json' \
  --provenance-on-write-error warn
```

The same defaults can live in the normal Gonimbus config file:

```yaml
provenance:
  mode: sidecar
  sidecar_root: "s3://bucket/runs/run-001/sidecars/"
  suffix: ".gnb.json"
  on_write_error: warn
```

Suffixes must start with a dot, must not contain `/`, and must not look like glob patterns. Gonimbus also rejects common data extensions such as `.xml`, `.json`, `.jsonl`, `.csv`, `.parquet`, `.avro`, `.txt`, `.gz`, `.zst`, `.zip`, `.tar`, `.html`, and `.pdf` unless `--allow-unsafe-suffix` is passed.

Sidecars are written after the main object, inside the same per-destination-key
section as the land, so a **successfully written** sidecar describes the same
operation as the final object even when several sources fan in on one key. By
default (without `--require-create-only`), a sidecar write is an unconditional
PUT with no invalidation, so if a **replacement** sidecar write fails, the prior
sidecar remains: after a sidecar write failure the durable sidecar may be absent
**or stale** (still describe a superseded operation). With
`--require-create-only`, sidecars are written conditionally with `If-Absent` and
existing sidecars are never replaced—see [Create-Only Publication](#create-only-publication---require-create-only)
above. With `--provenance-on-write-error warn` (default), a sidecar write failure emits a
`gonimbus.warning.v1` record and reflow continues — so under `warn`, a sidecar is
**not guaranteed** to be present or current after a `complete`. The item is already
acknowledged complete, so a resume does not re-drive it: an absent or stale sidecar
under `warn` persists until an operator, or a later run that overwrites the same
key, replaces it. With `fail`, the failure emits `gonimbus.error.v1` and marks that
per-object reflow as `failed` with reason `provenance.write_failed`; the main object
may already have landed, but the item is never acknowledged complete until a later
run records a terminal. A stale or absent sidecar is corrected **only** when a later
re-drive lands in a recovery-matrix row that repairs (the proven-duplicate skip and
the overwrite/source-newer re-land rows below); under `fail` mode and the
source-older / concurrent-mutation outcomes the item does not repair, so operator
action is required.

Whether a resume repairs a missing sidecar depends on the collision mode and how
the re-drive resolves against the now-existing destination:

- **skip-if-duplicate** and **overwrite-if-source-newer**, when the re-drive is a
  proven duplicate (identical bytes): the sidecar is re-attempted with **no**
  additional data-object write.
- **overwrite** (and **overwrite-if-source-newer** when the source is still newer):
  the object is re-landed, repairing the sidecar at the cost of **one** additional
  PUT — a new version on a versioned bucket.
- **fail** mode, and the **source-older** or **concurrent-mutation** outcomes of
  overwrite-if-source-newer: the object exists but the item does not re-land, so
  the sidecar is **not** repaired automatically and requires operator action.

These are operator-visible limitations, not a silent repair contract.

Operational cost is one extra PUT per landed, duplicate, or quarantined object plus storage for the sidecar objects and any later list/get activity by audit jobs. Before enabling sidecars on sustained high-volume runs, estimate:

```
expected_objects_per_run * provider_put_price * run_cadence
```

Then add storage for sidecar size times retention duration. On versioned buckets, sidecar overwrite-on-duplicate creates a new sidecar version per touch, so lifecycle rules should account for sidecar versions as well as data-object versions.

`destination.etag` is included only when reflow already has it without issuing an additional request, such as a duplicate-skip path that has already checked the existing destination object. For S3 multipart uploads, large objects may have a `<md5>-<part-count>` ETag, and it is normal for source and destination ETags to differ when provider multipart behavior differs.

### Checkpoint and Resume

For large reflow jobs, use checkpointing to enable resume after interruption:

```bash
# Start with checkpoint
gonimbus transfer reflow 's3://source/' \
  --dest 's3://dest/' \
  --rewrite-from '...' \
  --rewrite-to '...' \
  --checkpoint /tmp/reflow-state.db

# Resume after interruption
gonimbus transfer reflow 's3://source/' \
  --dest 's3://dest/' \
  --checkpoint /tmp/reflow-state.db \
  --resume
```

Every handled failure of a started reflow run ends with one redacted
`gonimbus.operation.error.v1` record on stdout; see
[Fatal-exit error record](reflow.md#fatal-exit-error-record) for the contract.
For resumable fatal interruptions, Gonimbus also writes an operation checkpoint,
and the record includes `run_id`, `error_class`, progress counters, and a safe
command:

```bash
gonimbus transfer reflow --resume-run <run_id>
```

This operation-level resume path is explicit and uses checkpointed config. It
does not require echoing source or destination arguments on the command line.
Runtime failures print a short stderr summary with the same fields and no
command help dump; argument errors still show usage.

### Dry Run

Always preview before executing:

```bash
gonimbus transfer reflow 's3://source/' \
  --dest 's3://dest/' \
  --rewrite-from '{region}/{date}/{file}' \
  --rewrite-to '{date}/{region}/{file}' \
  --dry-run
```

Dry run output shows planned mappings without writing:

```json
{
  "type": "gonimbus.reflow.v1",
  "data": {
    "source_uri": "s3://source/us-east/2024-01-15/file.xml",
    "dest_uri": "s3://dest/2024-01-15/us-east/file.xml",
    "status": "planned"
  }
}
```

## See Also

- [Content Access (streaming.md)](streaming.md) - `content probe` for derived field extraction
- [Storage Provider Configuration](../appnotes/storage-providers.md)
- [Preflight Permission Probes](../appnotes/storage-providers.md#preflight-permission-probes)
