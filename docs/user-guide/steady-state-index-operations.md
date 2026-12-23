# Steady-State Index Operations

Gonimbus indexes are designed for repeated operational builds. A build records
one run inside an index set, and queries read the latest object state for that
index set.

This page is for operators running recurring `index build` jobs against large
or growing buckets, where each build should add to an index set's run history
rather than create a new index set. It describes the repeat-build pattern and
the `index build --since` mode for incremental top-ups.

For managed (`--background`) builds that appear stuck — heartbeat past grace
or a dead PID under a running record — plan first, then recover with confirm:

```bash
gonimbus index jobs plan-stalled job_...
gonimbus index jobs recover-stalled job_...          # dry-run
gonimbus index jobs recover-stalled job_... --confirm
```

Full steps and authority boundaries (vs `stop` / `lease reap`) live under
[Job Management — stalled recovery](index.md#stalled-managed-job-recovery).

## Mental Model

An index set is the stable identity for an indexed source. The same manifest
continues to use the same index set when these identity inputs stay unchanged:

- Base URI
- Provider identity, including provider type, region, and endpoint
- Match and filter configuration
- `build.scope` configuration

Each successful repeat build appends a new run to that index set. The run is a
record of one traversal, and the index set's current object table
(`objects_current`) is updated to the latest indexed state. `index query` reads
that current table, so query results answer "what is current for this index
set?" rather than "what did run N see?"

Changing the base URI, provider identity, match filters, or `build.scope` can
produce a different index set. The identity is derived from those inputs; it is
not a durable human-selected name. Use `index list`, `index stats`, or
`index doctor` to confirm which `idx_*` identity a manifest is using before
comparing runs.

### Exact build → export/query handoff

Configured `build.scope` is part of index-set identity (`scope_hash`). Distinct
scopes over the same `base_uri` produce distinct full `index_set_id` values.

Automation that chains `index build` into `index export` or `index query` must
pass the **exact** full `index_set_id` and `run_id` from the just-built
artifact—do not rediscover the set from `index list` ordering or base-URI
heuristics. `index list` is format-aware (durable and SQLite), but multiple
scopes or runs over the same base URI can still make rediscovery ambiguous;
receipt-pinned `--index-set` / `--run-id` selection remains required for
automation handoff.

Use `index build --json` for a machine-stable `gonimbus.index.build_result.v1`
receipt (success status, requested/committed formats, full set/run/scope
identity, committed counts, durable `manifest_sha256`). Progress stays on
stderr. Dry-run prints the computed `index_set_id` and `scope_hash` without
creating artifacts.

The receipt is a standalone document, not a stream record. `type`,
`schema_version` and `status` are top-level fields beside the receipt data; there
is no `{type, data}` envelope as in JSONL record families such as
`gonimbus.reflow.v1`. A consumer that handles every record as `{type, data}`
should read `index build --json` output by its top-level `type`. The command
writes one line; formatted, a durable success looks like this:

```json
{
  "type": "gonimbus.index.build_result.v1",
  "schema_version": "1.0.0",
  "status": "success",
  "requested_format": "durable",
  "formats_committed": ["durable-v2"],
  "index_set_id": "...",
  "run_id": "...",
  "scope_hash": "...",
  "rows": 1200,
  "active_rows": 1180,
  "tombstones": 20,
  "segments": 3,
  "objects_observed": 1200,
  "manifest_sha256": "...",
  "diagnostics": {
    "elapsed_ms": 4820,
    "phases": {
      "prepare_setup_ms": 115,
      "prepare_discovery_ms": 420,
      "crawl_ms": 3810,
      "journal_seal_ms": 45,
      "compact_and_publish_ms": 410,
      "finalize_ms": 20
    },
    "list": {
      "calls": 18,
      "throttled_calls": 0,
      "latency_ms": { "p50": 189, "p95": 429, "max": 610 },
      "concurrency_limit": 4,
      "peak_in_flight": 4,
      "in_flight_ms": 3790
    },
    "discovery": {
      "calls": 3,
      "throttled_calls": 0,
      "latency_ms": { "p50": 139, "p95": 150, "max": 150 }
    }
  }
}
```

Accept the receipt as authoritative only when `status` is `success`.

**Receipt `diagnostics` object (metadata-only, default-on under `--json` with `--no-diagnostics` opt-out):**

Diagnostics collection runs only when `--json` is set and `--no-diagnostics` is
not. Pass `--no-diagnostics` to disable collection and omit the `diagnostics`
object completely (keeps `schema_version` at `1.0.0` with the exact
pre-diagnostics receipt shape for strict readers, verbatim receipt diffing, or
zero-collection runs).

- `elapsed_ms`: monotonic wall time from `index build` command entry (before
  preflight and maintenance lease acquisition) through the terminal commit
  decision, excluding JSON receipt delivery and process startup/exit. A
  wall-clock step cannot move `elapsed_ms` backward.
- `phases`: exclusive wall-time intervals in integer milliseconds from the same
  monotonic origin, reconciling to `elapsed_ms` within rounding. Inapplicable
  phases are omitted (`verify_ms` appears only for `--format both`;
  `journal_seal_ms` and `compact_and_publish_ms` appear only for durable /
  `both` builds):
  - `prepare_setup_ms`: command setup, manifest/identity checks, maintenance
    lease, provider construction, storage path setup, post-compilation
    prefix-plan validation, and pre-crawl engine write-lease / parent-capture
    setup.
  - `prepare_discovery_ms`: scope compilation including prefix listing
    (`ListCommonPrefixes`); subsequent prefix-plan validation is counted in
    `prepare_setup_ms`.
  - `crawl_ms`: object listing and observation ingestion across lanes.
  - `journal_seal_ms`: sealing and closing lane journals.
  - `compact_and_publish_ms`: durable merge/compaction, Parquet segment write,
    and manifest/complete/latest CAS publication.
  - `verify_ms`: `--format both` parity verification against the run-scoped
    SQLite projection.
  - `finalize_ms`: final run/job status persistence and target close before
    receipt emission.
- `list`: run-global crawler `List` statistics (metadata-only; zero means
  measured and none):
  - `calls`: total logical `provider.List` invocations across all lanes
    (including empty pages and calls returning an error).
  - `throttled_calls`: subset of `calls` returning a classified throttle error
    (the crawler does not retry returned throttles). A returned throttle fails
    its lane, and a failed `durable` or `both` build writes no receipt, so a
    committed `durable` or `both` receipt reports `0` (a partial
    `--format sqlite` receipt can report non-zero). A `0` here is not evidence
    that the store did not throttle — SDK-absorbed throttling appears only in
    `latency_ms`.
  - `latency_ms` (`p50`, `p95`, `max`): nearest-rank integer-millisecond
    quantiles over completed logical `provider.List` calls (measured after
    rate-limiter waits and including SDK-internal waits) computed from a shared
    bounded log-linear histogram. `p50` and `p95` are reported as the upper
    bound of their histogram bucket, capped at exact `max` (1 ms step under
    100 ms, 10 ms step from 100 ms to 999 ms, 100 ms step from 1 s to 9.999 s,
    1 s step from 10 s to 59.999 s, 10 s step from 60 s to 599.999 s, exact
    `max`). Omitted when `calls == 0` so no observations is distinct from zero.
    Because lanes overlap, the sum of logical call latencies can exceed
    `elapsed_ms`.
  - `concurrency_limit` and `peak_in_flight`: run-global effective permit
    ceiling and maximum simultaneous in-flight `List` calls observed.
  - `in_flight_ms`: monotonic wall time with one or more `List` calls
    outstanding (overlapping calls counted once).
- `discovery`: present when scope compilation invokes `ListCommonPrefixes`;
  reports discovery `calls`, `throttled_calls`, and `latency_ms` separately from
  crawler `list` metrics.
- **Not observed:** retries recovered internally inside the storage SDK below
  `provider.List` are not counted separately (their wait time is included in
  `latency_ms`); no retry counter is emitted until an attempt observer exists.
  Diagnostics never alter publication, manifests, verification, or exit status.

For durable query of a specific snapshot, pass `--index-set` with `--run-id`
to pin the receipt's run (bypasses `latest.json`). `transfer reflow` does not
yet validate a snapshot-source receipt; exact export/query selection is the
supported handoff boundary for this release train.

## Cadence Guidance

Choose rebuild cadence based on how likely a partition is to receive new,
changed, or corrected objects.

| Data window    | Suggested cadence                      | Reason                                      |
| -------------- | -------------------------------------- | ------------------------------------------- |
| Current period | Nightly or more often                  | New objects and corrections are expected    |
| Recent periods | Weekly during the close window         | Late arrivals still happen                  |
| Closed periods | Frozen except audit or incident work   | Avoid relisting stable data unnecessarily   |
| Audit pass     | Monthly, or after major source changes | Validate deletion state and source coverage |

The close window is an operational decision. A useful default is a rolling
14-day close window after the end of a period: keep the current period hot,
continue rebuilding the just-ended period during the grace window, then freeze
older periods unless an audit or incident requires another pass. Adjust the
window for sources with longer delivery lag, such as late-arriving objects from
upstream producers.

When you need a quick operator check, `index list` shows whether repeated
builds are landing in the same index set and how many runs that set has
accumulated. A run-count increase after the scheduled build is the first signal
that the repeat-build path is using the same manifest identity.

## Scoped Builds and Soft-Delete

Scoped builds reduce provider listing work by limiting the prefix plan. They are
appropriate for date-partitioned or shard-oriented operations, but they are not
full-coverage audits. This distinction matters most for deletion detection.

For recurring date-partitioned operations, make the manifest scoped first, then
layer `--since` on top. A `date_partitions` scope can reduce the recurring
baseline before any incremental watermark is applied because Gonimbus lists only
the partition prefixes described by the manifest instead of the whole source.
`--since` then narrows within that scoped plan for steady-state top-ups.

Soft-delete behavior depends on run coverage:

- A successful full-coverage build can mark previously seen objects as deleted
  when they are missing from the latest traversal.
- A scoped build skips soft-delete by default because objects outside the scoped
  prefix plan were not checked.
- A partial or interrupted run is not authoritative for deletion detection.

This means a scoped index can remain stale for deleted objects outside the
latest prefix plan until a full-coverage audit build is run. That tradeoff is
intentional for recurring operational builds: Gonimbus avoids interpreting
"not listed in this scope" as "deleted from the source."

`index build --since` follows the same rule. A since build is not a
full-coverage audit, even when it exits successfully, so it skips soft-delete.
Objects deleted outside the since listing plan can remain visible until a
full-coverage audit build runs.

## Incremental Top-Ups with `--since`

Use `--since <timestamp>` when a recurring build should ingest objects modified
at or after a known lower bound:

```bash
gonimbus index build --job manifests/current.yaml --since 2026-07-02T00:00:00Z
```

Use `--since auto` to let Gonimbus read the latest successful run for the same
IndexSet and use that run's start time as the lower bound:

```bash
gonimbus index build --job manifests/current.yaml --since auto
```

Bare `--since` is accepted as shorthand for `--since auto`.

The watermark comes only from Gonimbus-written run metadata for the same
IndexSet. If the prior successful run is missing, unreadable, ambiguous, or in
the future, Gonimbus fails closed to full enumeration and prints a warning. It
does not fabricate `now`, use source-object metadata as authority, or produce
an empty listing scope.

Dry-run plans do not open the local index database. `--dry-run --since auto`
therefore shows the fail-closed full-enumeration preview; use an explicit
timestamp with dry-run to inspect the narrowed date-partition prefix plan.

For manifests with `build.scope.type: date_partitions`, `--since` narrows the
date range before provider LIST calls. This is the mode that reduces
enumeration cost for date-partitioned layouts. Mixed `union` scopes can report
`enumeration_reduction: partial` when only some child scopes can be narrowed;
the remaining child scopes still use full enumeration with a last-modified
ingest filter. For non-date-ordered layouts, Gonimbus cannot infer a cheaper
listing plan from a timestamp; it falls back to full enumeration with that same
filter and reports that enumeration reduction was not applied.

Each since run prints a small delta report by effective crawl prefix:
`added`, `changed`, and `unchanged`. The report is emitted on the same
operator-controlled output surfaces as the normal run summary.

### Confirming the reduction signal

Treat the since-plan signal as required run evidence. A successful `--since`
build means the index was updated; it does not automatically mean provider
enumeration was reduced.

Check the run output before treating a top-up as the cheaper path:

- `enumeration_reduction: yes` means the listing plan was narrowed before
  provider LIST.
- `enumeration_reduction: partial` means only part of a mixed scope could be
  narrowed; the remaining scope still used full enumeration with the
  last-modified ingest filter.
- `enumeration_reduction: no` means Gonimbus could not derive a cheaper
  prefix plan and used full enumeration with the ingest filter.

The stored `since_plan` event also includes
`enumeration_reduction_applied` and `enumeration_reduction_partial` booleans
for scripts that should not parse display text.

The fallback is deliberately visible. If you expected reduction and the run
reported `no`, check whether the manifest has a `date_partitions` scope, the
manifest identity still matches the prior IndexSet, and the resolved watermark
is plausible for the operational shard.

### Downstream deltas with `--since-run`

After a successful top-up, a pinned durable query can read current objects
added or changed after a completed boundary run:

```bash
INDEX_SET_ID=idx_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
RUN_ID=run_1783173600000000000
BASELINE_RUN_ID=run_1783087200000000000

gonimbus index query \
  --index-set "$INDEX_SET_ID" \
  --run-id "$RUN_ID" \
  --since-run "$BASELINE_RUN_ID"
```

This is useful for "process only new or changed objects" flows. For example, a
consumer can feed the JSONL output into a reorganization or validation stage
without relisting the source.

The boundary run must be known, successful, and in the same IndexSet. Gonimbus
compares stored run ordering metadata rather than sorting run ID strings. For
indexes migrated from older schemas, precise added/changed classification
starts at the migration baseline; older boundary runs are rejected.

`--since-run` is latest-state delta query. It does not reconstruct historical
snapshots and does not report deletion deltas. `--include-deleted --since-run`
is rejected rather than implying deletion history.

## Recommended Pattern

1. Create one manifest per operational shard, such as a prefix, collection, or
   time window.
2. Keep the manifest identity stable for repeat builds of the same shard.
3. Run frequent scoped builds for current or otherwise active shards.
4. Continue rebuilding recent shards through the close window.
5. Use `--since auto` for steady-state top-ups when the manifest identity stays
   stable.
6. Confirm the since-plan signal reports the expected enumeration reduction.
7. Use exact `--index-set`, `--run-id`, and `--since-run` pins for durable
   current-state deltas.
8. Freeze closed shards unless an audit or incident response requires a rebuild.
9. Schedule periodic full-coverage audit builds when deletion detection matters.
10. Compare run counts and stats after each scheduled build before treating the
    run as ready for downstream queries.
11. Export validated runs to an index hub so automation can acquire an exact
    set/run bundle without rebuilding.

## Useful Commands

Build the same manifest repeatedly:

```bash
gonimbus index build --job manifests/current-month.yaml
```

List index sets and run counts:

```bash
gonimbus index list
```

The same manifest should continue to report the same `idx_*` identity with an
increasing run count. If a scheduled build creates a new index set, compare the
manifest's base URI, provider identity, match filters, and `build.scope`.

Commands that accept an index set ID also accept an unambiguous short prefix.
Use the full `idx_*` value in automation, and use short prefixes only for
interactive inspection.

Inspect one index set and its identity:

```bash
gonimbus index doctor idx_1234abcd --detail
```

Review object counts, run history, and prefix stats:

```bash
gonimbus index stats s3://bucket/data/ --runs --prefixes
```

Publish a validated run to a hub:

```bash
INDEX_SET_ID=idx_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
RUN_ID=run_1783173600000000000

gonimbus index export \
  --hub s3://ops-bucket/index-hub/ \
  --index-set "$INDEX_SET_ID" \
  --run-id "$RUN_ID" \
  --hub-profile hub-admin
```

Acquire and query an exact published run:

```bash
INDEX_SET_ID=idx_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
RUN_ID=run_1783173600000000000
BASELINE_RUN_ID=run_1783087200000000000
BUNDLE_DIR="/var/lib/gonimbus/acquired/${INDEX_SET_ID}-${RUN_ID}-through-${BASELINE_RUN_ID}"

gonimbus index acquire \
  --hub-read-handle archive-read \
  --index-set "$INDEX_SET_ID" \
  --run-id "$RUN_ID" \
  --proof-through-run "$BASELINE_RUN_ID" \
  --dest "$BUNDLE_DIR"

gonimbus index query \
  --snapshot-dir "$BUNDLE_DIR" \
  --since-run "$BASELINE_RUN_ID" \
  --count \
  --output-format receipt-jsonl-v1
```

Configure `archive-read` under `hub_read_handles` with read-only credentials.
The exact set/run pins come from the trusted producer handoff, never hub
`latest.json`. Re-running acquire against the same valid bundle is idempotent.
An ordinary hydrate directory or a bundle with different set, run, or
proof-through identity is not reusable and is refused without overlay. The
destination's parent directory must already exist.

## Current Limits

`--since` reduces enumeration only when the manifest can map the watermark to a
narrower listing plan, such as `date_partitions`. It is not a general
provider-side modified-time query for arbitrary key layouts.

Gonimbus does not yet provide:

- query-time historical object views over prior runs
- `index query --at-run` for historical run snapshots

For query-time deltas, `index query --since-run <run_id>` emits the current
active rows first seen or meaningfully changed after a successful run in the
same IndexSet. SQLite uses latest state; durable requires exact full
`--index-set`, current `--run-id`, and `--since-run` pins. It is a forward delta
over selected current state, not point-in-time history. For indexes migrated
from older schemas, precise `added` / `changed` classification begins at the
migration baseline, and boundary runs before that baseline are rejected.

Use a full-coverage audit build when you need deletion detection.
`--since-run` does not track deletion history, so it rejects
`--include-deleted --since-run` rather than implying a deletion delta. Use
stable manifest identities when you need comparable run history.
