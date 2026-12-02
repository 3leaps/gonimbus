# Library Consumers

Gonimbus exposes a small Go library surface for applications that want the
same object-storage parsing, matching, and provider behavior used by the CLI.
This page is the supported embedded-use contract for that surface.
See [`docs/api-stability.md`](api-stability.md) for stability tiers and the
breakage-notification protocol for Stable packages.

## Supported Import Surface

Recommended packages:

- `github.com/3leaps/gonimbus/pkg/uri` for cloud object URI parsing
- `github.com/3leaps/gonimbus/pkg/match` for object-key pattern matching
- `github.com/3leaps/gonimbus/pkg/provider` for provider interfaces and capability types
- `github.com/3leaps/gonimbus/pkg/provider/s3` for AWS S3 and S3-compatible storage
- `github.com/3leaps/gonimbus/pkg/provider/file` for local filesystem-backed tests and workflows
- `github.com/3leaps/gonimbus/pkg/content` for provider-backed object head-byte reads

Discouraged surfaces:

- `internal/...` is private to gonimbus and cannot be imported by Go consumers
- CLI command packages and server packages are not part of the library contract
- Index-store packages are internal product substrate, not a stable embedding API

Experimental workflow surface:

- `github.com/3leaps/gonimbus/pkg/reflow` exposes shared reflow workflow
  substrate and the migrated stdin / positional-S3 execution subset. As of
  v0.4.2 it includes metadata and dry-run planning, concurrent record-stream
  copy execution, independent source/dest admission, collision and durability,
  provenance sidecars, budgeted partitioned work, typed run/summary records,
  and the provider-error redaction helpers used by CLI `transfer reflow`.
  The package remains **Experimental**; pin a release.
- `github.com/3leaps/gonimbus/pkg/indexbuild` is the durable index build
  workflow engine (v0.4.0 default artifact path). See
  [Durable index builds (pkg/indexbuild)](#durable-index-builds-pkgindexbuild) below.
- `github.com/3leaps/gonimbus/pkg/indexreader` is the format-aware local index
  read seam: `ResolveIndexReader` dispatches on `sqlite-v1` / `durable-v2`
  markers and exposes streaming query over durable segments.
  `AcquireBundle` accepts only a caller-resolved `HubExactObjectReader`
  capability and an immutable set/run target; it has no provider-construction,
  configuration, listing, latest, write, or delete surface.
  `OpenAcquiredBundle` revalidates a final-marked acquired artifact chain for
  exact local query. **Experimental**; durable-v2 remains
  internal-render-only.

Gonimbus is pre-v1.0. Stable packages are supported for embedded use under the
notification protocol documented in [`docs/api-stability.md`](api-stability.md);
Experimental packages may change with only an in-release note. Pin consumers to
a specific gonimbus release.

## URI Contract

`pkg/uri.ParseURI` accepts `s3://` object URIs and local `file://` URIs.
S3 URIs keep the historical shape:

- `Provider`: `s3`
- `Bucket`: bucket name
- `Key`: object key or listing prefix

File URIs are additive in v0.2.2 and use a sentinel bucket:

- `Provider`: `file`
- `Bucket`: `local`
- `Key`: absolute local filesystem path

Only local absolute file paths are accepted. `file:///absolute/path` is the
canonical form. Relative forms and remote-host forms such as
`file://host/path` are rejected. `file://local/<relative-path>` is reserved for
redacted audit output from `transfer reflow`; it is not an accepted input URI.

## Credential Injection

Use each provider package's explicit config type. For S3, construct
`s3.Config` and pass it to `s3.New(ctx, cfg)`.

S3 credential resolution is:

1. `Anonymous: true` for unsigned read requests.
2. `CredentialsProvider` for caller-managed AWS credential handles.
3. `AccessKeyID` plus `SecretAccessKey`.
4. `Profile`.
5. The AWS SDK default credential chain.

`Anonymous` is mutually exclusive with every credential source. It does not
fall back to environment variables, profiles, or instance credentials, even
when those are present in the embedding process.

```go
package main

import (
	"context"

	"github.com/3leaps/gonimbus/pkg/provider/s3"
)

func main() {
	ctx := context.Background()

	cfg := s3.Config{
		Bucket:          "your-bucket-here",
		Region:          "us-east-1",
		AccessKeyID:     "access-key-managed-by-your-app",
		SecretAccessKey: "secret-key-managed-by-your-app",
	}

	provider, err := s3.New(ctx, cfg)
	if err != nil {
		panic(err)
	}
	defer provider.Close()
}
```

To use the AWS SDK default chain intentionally, pass a profile or leave
credentials empty and let the SDK resolve them:

```go
cfg := s3.Config{
	Bucket:  "your-bucket-here",
	Region:  "us-east-1",
	Profile: "my-aws-profile",
}
provider, err := s3.New(ctx, cfg)
```

For public buckets that allow unauthenticated reads, use `Anonymous`. This
sends unsigned `List`, `Head`, `GetObject`, `GetObjectVersioned`, and
`GetRange` requests with no `Authorization` header:

```go
cfg := s3.Config{
	Bucket:    "public-bucket",
	Region:    "us-east-1",
	Anonymous: true,
}
provider, err := s3.New(ctx, cfg)
```

Anonymous does not enable anonymous writes. S3 write methods such as
`PutObject`, `DeleteObject`, conditional PUT, and multipart upload fail closed
with `provider.ErrAnonymousReadOnly` and classify as
`provider.ErrAccessDenied`. Treat anonymous as "unsigned public read", not
"public write".

For applications that already manage AWS credential handles, inject an AWS SDK
credentials provider:

```go
cfg := s3.Config{
	Bucket:              "your-bucket-here",
	Region:              "us-east-1",
	CredentialsProvider: yourProvider,
}
provider, err := s3.New(ctx, cfg)
```

`CredentialsProvider` overrides credential resolution and skips lower-priority
credential sources. If `Profile` is also set, gonimbus does not load that
profile for credentials or profile-derived non-credential config such as
region. Pass `Region`, `Endpoint`, and `ForcePathStyle` directly when those
values are needed alongside an injected provider. Use injected credentials when
the embedding application owns credential sources beyond simple static keys or
shared AWS profiles.

Multiple providers can coexist in one process. Each provider instance carries
its own config and SDK client stack:

```go
sourceProvider, err := s3.New(ctx, s3.Config{
	Bucket:  "source-bucket",
	Profile: "source-readonly",
	Region:  "us-east-1",
})
if err != nil {
	panic(err)
}
defer sourceProvider.Close()

destProvider, err := s3.New(ctx, s3.Config{
	Bucket:          "dest-bucket",
	AccessKeyID:     "dest-access-key",
	SecretAccessKey: "dest-secret-key",
	Region:          "us-east-2",
	Endpoint:        "https://s3.us-east-2.example.com",
	ForcePathStyle:  true,
})
if err != nil {
	panic(err)
}
defer destProvider.Close()
```

## Environment Reads

Importing the supported library packages does not read `AWS_*`, `GONIMBUS_*`,
or other environment variables as a package side effect. A struct literal such
as `s3.Config{}` is also passive and reads nothing.

S3 provider construction is different. `s3.New(ctx, cfg)` calls the AWS SDK v2
default config loader. During that call, the SDK may read environment variables
and shared AWS config files to resolve credentials, region, profile, and
configured endpoints.

Explicit `AccessKeyID` and `SecretAccessKey` values suppress credential-chain
lookup for credentials only. They do not suppress ambient region, profile, or
endpoint settings. In particular, when `cfg.Endpoint` is empty, the AWS SDK can
use `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_S3`, or shared-config `endpoint_url`
to redirect S3 traffic.

Consumers that need hermetic S3 construction should pass explicit credentials
and region, then choose one endpoint posture:

- Pass a non-empty `cfg.Endpoint`, which gonimbus forwards as the S3 client
  `BaseEndpoint`.
- Or set `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true` in the embedding process.
  If shared AWS config must also be suppressed, set `AWS_SDK_LOAD_CONFIG=0`
  and point `AWS_CONFIG_FILE` at an empty file or `/dev/null`.

Leaving `cfg.Endpoint` empty without those mitigations is intentionally
non-hermetic. In that posture, ambient AWS endpoint configuration is part of
the embedding application's threat model.

The supported library packages do not read `GONIMBUS_*` variables. Those belong
to the gonimbus CLI configuration layer.

Provider construction convenience APIs must not accept credential file paths
from parsed object URIs or untrusted option maps. Credential material must come
from typed injected handles, explicit operator-owned config, or documented SDK
default credential chains. Some credential-file formats can execute commands
while loading credentials, so treating URI-sourced or caller-option-sourced
credential paths as config is a code-execution risk, not just a logging risk.

## Secret Handling

Preferred: pass handles managed by the embedding application, such as AWS
profile names or credentials supplied by the embedding process.

Acceptable: pass explicit credential values in `s3.Config`. The embedding
application remains responsible for not logging or persisting those values.
Gonimbus does not automatically zero the caller's config value after provider
construction.

Not supported: storing secrets in recipes, examples, or other persisted
gonimbus artifacts.

## Reflow Redaction Boundary

`pkg/reflow` redaction helpers define the sanitized provider-error surface used
by CLI `transfer reflow` and future reflow engine callbacks. Records,
warnings, summaries, and checkpoint/error payloads should cross public callback
or storage boundaries only after provider errors have been sanitized with this
surface. Raw `error` values remain useful for control flow, but callers should
treat them as unredacted and not safe for logs unless they have been passed
through the reflow redaction helpers.

## Experimental Reflow Engine

`pkg/reflow` is a workflow-oriented library surface in Gonimbus. It is useful
when an embedding application wants the same reflow decision engine that the
CLI uses for stdin record-stream copy runs, while still owning provider
construction, orchestration, logging, and release pinning.

The package remains **Experimental**. Embedders should pin an exact Gonimbus
release and expect the API to evolve until at least one downstream embedder has
exercised the engine in production-shaped workflows and the package is promoted
through the stability process. Experimental changes are called out in release
notes; they do not carry the Stable advance-notice guarantee.

v0.4.2 grew this Experimental surface (courtesy, not a Stable break): concurrent
worker-pool execution, a memory admission ledger, independent source/dest copy
permits with a dest-biased dest cap (dest occupancy may exceed the operator
`--parallel` request up to the recorded ceiling; source stays at adaptive
`current`), collision/durability and keyed partitioned work, engine-authored
provenance sidecars, and S3-compatible positional sources. `pkg/provider`
(**Stable**) is additive only in this cut — `ResolveConnectionPool`,
`ConditionalWriteCapabilities` / `ConditionalCapabilityReporter`, and optional
`Revision` / `RevisionGetter` source-revision reads. Existing embedders that do
not implement the reporter are treated as unable to prove If-Match and are
refused fail-closed by `overwrite-if-source-newer`. In v0.5.1, `pkg/provider`
adds the optional `RevisionHeader` interface (`HeadRevision`) implemented by
`pkg/provider/s3` and `pkg/provider/gcs` for revision-pinned metadata lookups,
and `pkg/reflow` adds `Config.RequireSourceMatch` and input `source_version_id`
native version pinning. In v0.5.2, `pkg/provider` adds the credential sentinels
`ErrCredentialsExpired` and `ErrCredentialsRefreshDisabled` (both match
`ErrCredentialsRefreshFailed`), `pkg/provider/s3` adds
`Config.NoCredentialRefresh` and `NoCredentialRefreshLoadOption` to refuse
refreshing an expired cached SSO token, and the `pkg/reflow` engine aborts on
run-fatal copy failures, as it already did when reading source metadata.

Use the CLI when you want a supported operator interface. Use `pkg/reflow` when
you are building a Go application that needs to compose the reflow data and
decision plane directly. Do not import `internal/cmd` to reuse CLI behavior;
that path is intentionally private and outside the library contract.

## Durable index builds (pkg/indexbuild)

As of v0.4.0, durable-v2 is the default CLI index artifact. `pkg/indexbuild` is
the **Experimental** embeddable engine behind that path: crawl with an injected
provider, seal journals, compact, publish immutable segments and an internal
manifest, write the complete marker, and advance the local latest pointer.

Embedding contract highlights:

- **Providers are injected.** The package does not import concrete provider
  packages, command packages, cobra/viper, or SQLite-backed `pkg/indexstore`.
  Callers construct a `pkg/provider` handle and pass it as `Config.Source`.
- **The observation plan is faithful and integrity-bound.** Optional
  `Config.CrawlPrefixes` is the exact provider-prefix observation plan (the
  library form of a compiled `build.scope`); an unscoped build's plan is the
  full base prefix. `Build` refuses — before any crawl or sink side effect — a
  plan/coverage pair that does not faithfully describe the observation universe:
  non-canonical plan entries (leading slash / surrounding whitespace, so the
  bytes compared are the bytes crawled); a coverage attestation that is not
  exactly the plan and confirmed-complete (set equality — no roll-up, extra,
  missing, duplicate, windowed, inferred, incomplete, or gapped entries — so an
  unscoped build must attest exactly full-base coverage); and, for every durable
  build, an observation selector that would reduce below the plan (non-default
  `Match.Includes`, any `Excludes`, `IncludeHidden`, or a `Filter`). Restrictive
  match/filter selection is intentionally **not** a durable-build surface in this
  Experimental API — the plan alone defines what is observed. Coverage is
  destructive authority over the verified-parent rows, so the plan is recorded in
  each journal header (`crawl_prefixes`) and the journal footer carries a
  writer-generated integrity checksum (`content_sha256`) over the header and
  records. A later `Retry` derives the plan from the journals (never a caller
  field), rejects a journal that lacks the checksum or records a non-canonical
  plan, and requires its `Coverage` to match the derived plan; prior rows outside
  the attested plan are retained verbatim, and journals without a recorded plan or
  checksum fail closed.

  How the recorded plans combine is decided by each header's `crawl_plan_mode`,
  which is covered by the same `content_sha256` and is never inferred from the
  plan data. With the mode absent — the form a single-journal build writes — the
  journal records the whole run plan and every supplied journal must agree on it.
  With `crawl_plan_mode: lane-local`, each journal attests only the subset it
  observed: no plan entry may be claimed by two journals, and the derived plan is
  the union of the journals actually supplied. Authority is therefore bounded by
  what recovery was handed — omitting one journal of a multi-journal run narrows
  the derived plan, so whole-run `Coverage` refuses rather than authorizing
  tombstones over rows no supplied journal observed. A set mixing the two forms,
  or carrying a mode this build does not recognize, fails closed.

  Recovery diagnostics are not forward-compatible. A reader older than lane
  support ignores `crawl_plan_mode`: handed a complete multi-journal set it
  applies the all-journals-agree rule to disjoint plans and refuses, which is
  fail-closed but reports a plan disagreement rather than the real cause.
  Authority still holds in such a reader — handed one journal it derives only that
  journal's local plan — but do not use a pre-lane reader for forward recovery.
  Trust model: `Retry` consumes
  `JournalPaths` as **engine-produced recovery artifacts** in the engine's
  working storage, which is assumed trusted. The `content_sha256` is an unkeyed
  integrity checksum that detects corruption, truncation, and partial
  modification of a journal on read (at both validation and the
  streaming-compaction reopen); it is not a cryptographic authentication
  mechanism. Stronger authentication for deployments where recovery artifacts are
  not trusted storage is a tracked follow-up.

- **Paths are caller-owned; continuity is canonical.** `PathConfig` points at
  journal/segment/manifest locations resolved by the adapter. The engine
  rejects journal/segment paths under a supplied `IndexDBDir` so v2 working
  state is not silently nested under a legacy SQLite directory. Multi-run
  continuity additionally requires the canonical latest-owned layout
  (`<dir(LatestPath)>/runs/<run_id>/complete.json`, manifest/segments contained
  in the run directory): a build that records a state parent refuses — before
  any crawl or sink — a parent or target outside that layout, because
  continuity edges are pathless and the production ancestry lookup rediscovers
  parents only under the latest-owned `runs/` root. A standalone first
  publication may use any layout but cannot be extended until canonical.
  Same-run recovery must target the run's exact recorded locus.
- **Whole-set mutation authority is shared.** `pkg/indexbuild` and
  `pkg/indexenrich` acquire an OS-backed `pkg/indexcoord` lease before opening
  or creating set state. Its lock lives in the stable sibling
  `.gonimbus-set-authority`, outside the renameable segment-set root, so a GC
  quarantine cannot let a new library writer re-create the canonical root.
  The inner durable publish lock remains a second, narrower commit guard.
- **Caller-owned SQLite sinks join the same authority.** An embedder that opens
  or migrates the canonical `index.db`, including an observation sink used
  beside a durable build, must first call `indexcoord.Acquire` and pass that
  same lease in `indexbuild.Config.Authority` or
  `indexenrich.Config.Authority`. The engine validates its set/root binding and
  leaves caller-supplied leases open. Direct canonical mutations through
  `pkg/indexstore` carry the same requirement; `indexstore.Open` alone is not a
  whole-set concurrency guard.
- **Observation fanout is library-owned.** `ObservationSinks` receive the same
  crawl stream as the durable journal materializer — this is how dual-format
  CLI builds share one crawl without forking providers.
- **Progress is observational.** Optional `OnSegmentProgress` emits count-only
  segment progress; it must never be a publish failure vector.
- **Segment packing default** is 500,000 rows per segment when
  `TargetRowsPerSegment` is unset. Treat that as an engine default, not a
  Stable configuration surface.

Hub and parity consumers outside the build engine should:

1. Branch on hub markers `sqlite-v1` and `durable-v2`; **reject unknown formats**.
2. For durable artifacts, verify manifest and per-segment digests before trust
   (the CLI hydrate path does this).
3. Read `gonimbus.index.compare_result.v1` `projection_semantics` when consuming
   dual-format parity — green means LIST-projection fidelity, not reflow
   readiness or HEAD-enrichment parity.
4. Stop assuming every successful build produces `index.db`. Open SQLite only
   when the embedding path requested sqlite or dual-format materialization.
5. Use `indexreader.OpenSQLiteSnapshot` for canonical SQLite reads, supplying
   the full index-set ID and its segment-set root. The snapshot holds stable
   whole-set authority for its lifetime, rejects WAL/SHM, rollback, master, and
   statement journals before and after inspection, binds the base file without
   following links, and requires the current schema without migration. For an
   authority-held read, the database must contain exactly one index set and its
   ID must equal the authority ID. Canonical CLI resolution also requires a
   valid `identity.json`; a missing or corrupt marker fails closed rather than
   probing SQLite without authority. `ListIndexReaders` preserves such a
   canonical `index.db` as a report-only `ListedIndex` with typed
   `IdentityStatusMissing`, `IdentityStatusInvalid`, or
   `IdentityStatusMismatch`; consumers must not treat those entries as live
   readers or infer zero counts from their absent metadata. The CLI marks these
   rows with `metadata_trusted: false` and omits object/byte/run counts. Always
   check the snapshot `Close` error before beginning a later mutation. Raw
   `indexstore.OpenLocalReadOnly` is an
   immutable base-file primitive, not a concurrency contract; use it directly
   only when the caller has independently excluded writers/GC and performs the
   documented pre/post sidecar checks. Older schemas require a guarded writer
   migration.
6. Use `indexreader.OpenSQLiteWriteTarget` for canonical SQLite mutation under
   a caller-held `indexcoord.Lease`. The operation validates a valid matching
   marker and the single database index-set ID before reusing an existing
   target, atomically reserves an absent target, and retains a no-follow file
   binding while SQLite opens the canonical `index.db` name. A dedicated
   per-connection VFS attests the exact driver `sqlite3_file` OS handle against
   that retained file; it does not infer the connection from process-wide
   descriptor or handle deltas. The ordinary writer passes an explicit
   sidecar-absence expectation from validation into VFS registration; a WAL,
   SHM, rollback, master, or statement journal that appears in that handoff
   interval is refused rather than adopted. For every absent-to-present
   transition, the VFS retains a no-follow canonical-directory handle and
   exclusively creates the sidecar relative to that handle from the retained
   main path plus a known suffix: WAL and main rollback journals are selected
   from SQLite open-type flags (not opportunistic zName string matching alone),
   and SHM is reserved before delegated shared-memory mapping. The VFS requires
   the eventual SQLite fd/handle to match the reserved object and keeps the
   reservation handle through SQLite close (or SHM unmap). Classified sidecar
   cleanup captures the live name into a transaction-owned quarantine entry,
   opens and attests that capture, and truncates reserved content only through
   that open descriptor. Ordinary mutation and close do not pathname-unlink
   quarantine names after attestation. Transaction inventory is read-only and
   reports every quarantine-prefix name as blocking residue without deleting
   unproven entries. Whole-set authority alone does not authorize prefix-wide or
   emptiness-based quarantine deletion; no production library API deletes by
   prefix possession. Directory-entry removal requires an explicit receipt- or
   exact-binding-backed recovery transaction. Ordinary open of later canonical
   readers and writers refuses while unreclaimed residue exists, including empty
   fd-truncated captures. Restore of a mismatched capture uses an atomic
   no-replace rename and never overwrites a newly live canonical name.
   The VFS then reasserts authority, the main-file binding, and each opened
   sidecar binding at SQLite access, open, read, write, lock, sync, and
   shared-memory boundaries through connection close. The concrete canonical name
   is important: guarded and uncoordinated SQLite writers share one lock/WAL
   namespace instead of creating alias-named transaction state. Use the returned
   `DB`; do not reopen `Path`,
   publish `identity.json` and `manifest.json` with the target's
   `PublishIdentity` and `PublishManifest` methods, and check `Close`. Those
   publishers bind the canonical directory, reject link/non-regular
   destinations, and fsync an atomic same-directory replacement. Close never
   deletes transaction sidecars after a close/checkpoint error. A durable-only
   workflow that publishes canonical metadata but intentionally does not create
   SQLite must retain validation through both metadata boundaries with
   `indexreader.OpenSQLiteIdentityPublicationGuard`, then call
   `PublishIdentity`, `PublishManifest`, and `Close`.
   `ValidateSQLiteWriteTarget` remains the check-only compatibility helper; it
   refuses an untrusted existing database while leaving an absent target
   absent, but does not retain proof for a later write. The CLI delegates these
   boundaries to the same library operations.

An explicit SQLite path outside the configured canonical indexes root remains
caller-owned and externally quiesced. It does not receive a canonical identity
marker or whole-set authority automatically. An explicit path lexically inside
that root, or resolving into it through links, cannot downgrade to this weaker
contract: it must be the requested set's canonical target and uses the guarded
workflow above.

`pkg/indexbuild` and `pkg/indexstore` remain **Experimental**. Pin an exact
release. `pkg/reflow` is unchanged in stability tier in v0.4.0 (still
Experimental; no Stable library API break). See
[`docs/api-stability.md`](api-stability.md) and the
[v0.4.0 release notes](releases/v0.4.0.md).

## Dependency Boundary

The library-consumer dependency boundary is enforced by
`testdata/library-consumers/dep-boundary.json` and the
`internal/embeddingtest` package. Consumers importing the recommended embed
packages should not pull in CLI-only dependencies such as gofulmen, viper, chi,
libsql, or sqlite.

The current recommended surface may include the AWS SDK v2 for S3, doublestar
for matching, and standard Go packages. It must not include the CLI config,
server routing, or index-store substrate dependencies listed in the boundary
artifact.

When a dependency boundary changes intentionally, update the machine-readable
artifact and review that change alongside the code or documentation that
requires it.

### Storage-Free and Storageful Packages

The supported storage-free public package set is:

- `pkg/uri`
- `pkg/match`
- `pkg/provider`
- `pkg/provider/s3`
- `pkg/provider/file`
- `pkg/content`

These packages are expected to stay outside the index-store compile graph.
CI runs `go list -deps ./internal/embeddingtest` and fails if this surface pulls
in `pkg/indexstore`, `pkg/reflowstate`, or `modernc.org/sqlite`.

Storageful public packages are:

- `pkg/indexcoord`
- `pkg/indexstore`
- `pkg/opcheckpoint`
- `pkg/reflowstate`

Those packages intentionally use local persistence substrates and are
Experimental-tier. Import them only when your application deliberately wants
gonimbus index or operation-checkpoint persistence.

`pkg/reflow` is Experimental workflow substrate. It is not part of the
recommended lightweight storage-free surface, and it has its own dependency
boundary tests so it can remain free of CLI, provider-dispatch, and concrete
provider SDK dependencies while the embeddable engine matures.

### SQLite Driver and Remote Libsql

All builds use the pure-Go `modernc.org/sqlite` driver for local index
databases, regardless of `CGO_ENABLED`. The opt-in `-tags gonimbus_libsql` build
tag and its cgo `github.com/tursodatabase/go-libsql` dependency were retired
when moving to Go 1.26.11 (which rejects precompiled LTO bitcode archives in
`#cgo LDFLAGS`).

Remote libsql/Turso URLs (`libsql://`, `https://`) fail closed with a
`"remote libsql is not supported in this release"` diagnostic instead of
silently falling back to a local database.
