package indexbuild

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/3leaps/gonimbus/internal/indexsubstrate"
	"github.com/3leaps/gonimbus/pkg/crawler"
	"github.com/3leaps/gonimbus/pkg/durableindex"
	"github.com/3leaps/gonimbus/pkg/indexcoord"
	"github.com/3leaps/gonimbus/pkg/match"
	"github.com/3leaps/gonimbus/pkg/uri"
)

// Runner executes durable index build workflows.
type Runner struct {
	config Config
}

// NewRunner returns a Runner for config.
func NewRunner(config Config) *Runner {
	return &Runner{config: config}
}

// Build crawls the injected provider, seals journals, and publishes a snapshot
// through the durable publication gate.
//
// The index-set write lease is acquired before any ObservationSink mutation
// (including SQLite dual-format sinks) and held through durable latest advance.
func (r *Runner) Build(ctx context.Context) (summary Summary, buildErr error) {
	var monoNow crawler.MonotonicClock
	var buildStart time.Duration
	if r.config.CollectDiagnostics {
		monoNow = resolveMonotonicClock(r.config.MonotonicClock)
		buildStart = monoNow()
	}
	cfg, err := normalizeConfig(r.config)
	if err != nil {
		return Summary{}, err
	}
	if err := emitEvent(ctx, cfg.Events, Event{
		Type:  EventTypeRunStart,
		RunID: cfg.RunID,
		Details: map[string]any{
			"index_set_id": cfg.IndexSetID,
			"base_uri":     cfg.BaseURI,
		},
	}); err != nil {
		return Summary{}, err
	}

	// Acquire the shared durable write transaction before crawl sinks mutate
	// any substrate (SQLite observation fanout in --format both).
	segmentRoot := filepath.Dir(cfg.Paths.LatestPath)
	authority, authorityOwned, err := acquireIndexSetAuthority(ctx, cfg.Authority, segmentRoot, cfg.IndexSetID, "build-"+cfg.RunID)
	if err != nil {
		return Summary{}, fmt.Errorf("acquire index set authority: %w", err)
	}
	if authorityOwned {
		defer func() { buildErr = joinAuthorityRelease(buildErr, authority) }()
	}
	lease, err := indexsubstrate.AcquireWriteLease(segmentRoot, cfg.IndexSetID, "build-"+cfg.RunID, 0)
	if err != nil {
		return Summary{}, fmt.Errorf("acquire durable write lease: %w", err)
	}
	defer func() { _ = lease.Release() }()
	// Capture/validate the verified parent under the held authority/lease before
	// any mutable sinks run. This single capture is the canonical parent authority
	// for the whole build; retryWithLease reuses it rather than reopening latest.
	plan, parentErr := captureVerifiedParent(cfg.Paths.LatestPath, cfg.IndexSetID, cfg.ExpectedParent)
	if parentErr != nil {
		return Summary{}, parentErr
	}
	cfg.ExpectedParent = plan.expectedToken()
	// Enforce the continuity layout contract now — before the provider crawl,
	// journal creation, or any observation-sink mutation: same-run recovery at
	// its exact captured locus; an edge-emitting build only over a canonically
	// resolvable parent and into a canonical target.
	if err := plan.preflightContinuityLayout(cfg.RunID, cfg.Paths); err != nil {
		return Summary{}, err
	}
	_, _, substrateAck, err := evaluateBuildAdmission(plan, cfg.IndexSetID, cfg.RunID, cfg.BaseURI, cfg.Coverage, cfg.LossAcknowledgment)
	if err != nil {
		return Summary{}, err
	}

	basePrefix, err := basePrefixFromURI(cfg.BaseURI)
	if err != nil {
		return Summary{}, err
	}
	matcher, err := buildMatcher(basePrefix, cfg.Match)
	if err != nil {
		return Summary{}, err
	}
	// The sealed journal records the canonical observation plan so a later
	// recovery re-publish can bind its coverage authority to what was actually
	// crawled (scoped plan, or the full base prefix when unscoped).
	journalPlan, err := journalCrawlPlan(basePrefix, cfg.CrawlPrefixes)
	if err != nil {
		return Summary{}, err
	}
	crawlCfg := cfg.Crawl
	if crawlCfg.Concurrency <= 0 {
		crawlCfg.Concurrency = crawler.DefaultConfig().Concurrency
	}
	if crawlCfg.ChannelBuffer <= 0 {
		crawlCfg.ChannelBuffer = crawler.DefaultConfig().ChannelBuffer
	}
	if crawlCfg.ProgressEvery <= 0 {
		crawlCfg.ProgressEvery = crawler.DefaultConfig().ProgressEvery
	}
	maxLanes, err := resolveMaxJournalLanes(cfg.MaxJournalLanes)
	if err != nil {
		return Summary{}, err
	}
	prefixes := append([]string(nil), cfg.CrawlPrefixes...)
	if len(prefixes) == 0 {
		prefixes = matcher.Prefixes()
	}
	if len(prefixes) == 0 {
		prefixes = []string{""}
	}

	crawlResult, err := runCrawlLanes(ctx, crawlLanesConfig{
		build:              cfg,
		basePrefix:         basePrefix,
		matcher:            matcher,
		crawl:              crawlCfg,
		maxLanes:           maxLanes,
		journalPlan:        journalPlan,
		prefixes:           prefixes,
		lossAcknowledgment: substrateAck,
		collectDiagnostics: cfg.CollectDiagnostics,
		monoNow:            r.config.MonotonicClock,
	})
	if err != nil {
		return Summary{}, err
	}
	if len(crawlResult.prefixesCrawled) > 0 {
		prefixes = crawlResult.prefixesCrawled
	}

	retryCfg := RetryConfig{
		IndexSetID:           cfg.IndexSetID,
		RunID:                cfg.RunID,
		GonimbusVersion:      cfg.GonimbusVersion,
		GonimbusCommit:       cfg.GonimbusCommit,
		GonimbusVCSModified:  cfg.GonimbusVCSModified,
		BaseURI:              cfg.BaseURI,
		Paths:                cfg.Paths,
		JournalPaths:         crawlResult.journalPaths,
		Coverage:             cfg.Coverage,
		ExpectedParent:       cfg.ExpectedParent,
		LossAcknowledgment:   cfg.LossAcknowledgment,
		RunStartedAt:         cfg.RunStartedAt,
		ManifestCreatedAt:    cfg.ManifestCreatedAt,
		Clock:                cfg.Clock,
		CollectDiagnostics:   cfg.CollectDiagnostics,
		MonotonicClock:       monoNow,
		TargetRowsPerSegment: cfg.TargetRowsPerSegment,
		Spill:                cfg.Spill,
		Events:               cfg.Events,
		OnSegmentProgress:    cfg.OnSegmentProgress,
		Authority:            cfg.Authority,
	}
	// Private path: reuse the held Build lease (never a public forgeable guard)
	// and the parent captured once above (no second latest reopen).
	result, err := retryWithLease(ctx, retryCfg, plan, authority, lease)
	if err != nil {
		return Summary{}, err
	}
	if cfg.CollectDiagnostics && monoNow != nil {
		buildEnd := monoNow()
		prepDur := clampedSpan(crawlResult.crawlStart, buildStart)
		crawlDur := clampedSpan(crawlResult.crawlEnd, crawlResult.crawlStart)
		sealDur := clampedSpan(crawlResult.sealEnd, crawlResult.crawlEnd)
		publishDur := clampedSpan(buildEnd, crawlResult.sealEnd)
		result.Diagnostics = &BuildDiagnostics{
			Elapsed: clampedSpan(buildEnd, buildStart),
			Phases: PhaseDurations{
				Prepare:           durationPtr(prepDur),
				Crawl:             durationPtr(crawlDur),
				JournalSeal:       durationPtr(sealDur),
				CompactAndPublish: durationPtr(publishDur),
			},
			Marks: PhaseMarks{
				Start:        buildStart,
				CrawlStart:   crawlResult.crawlStart,
				CrawlEnd:     crawlResult.crawlEnd,
				SealEnd:      crawlResult.sealEnd,
				PublishStart: crawlResult.sealEnd,
				End:          buildEnd,
			},
			List: crawlResult.listStats,
		}
	}
	result.PrefixesCrawled = append([]string(nil), prefixes...)
	result.ObjectsObserved = crawlResult.objectsObserved
	return result, nil
}

// Retry publishes a snapshot from already sealed journals. It is the library
// recovery entry point for compaction or publication interruptions after a crawl
// completed.
//
// Public Retry always acquires the real OS write lease (callers cannot inject
// a no-op guard). Build reuses its held lease via unexported retryWithLease.
func Retry(ctx context.Context, cfg RetryConfig) (summary Summary, retryErr error) {
	var monoNow crawler.MonotonicClock
	var retryStart time.Duration
	if cfg.CollectDiagnostics {
		monoNow = resolveMonotonicClock(cfg.MonotonicClock)
		retryStart = monoNow()
	}
	cfg, err := normalizeRetryConfig(cfg)
	if err != nil {
		return Summary{}, err
	}
	segmentRoot := filepath.Dir(cfg.Paths.LatestPath)
	authority, authorityOwned, err := acquireIndexSetAuthority(ctx, cfg.Authority, segmentRoot, cfg.IndexSetID, "build-publish-"+cfg.RunID)
	if err != nil {
		return Summary{}, fmt.Errorf("acquire index set authority: %w", err)
	}
	if authorityOwned {
		defer func() { retryErr = joinAuthorityRelease(retryErr, authority) }()
	}
	lease, err := indexsubstrate.AcquireWriteLease(segmentRoot, cfg.IndexSetID, "build-publish-"+cfg.RunID, 0)
	if err != nil {
		return Summary{}, fmt.Errorf("acquire durable write lease: %w", err)
	}
	defer func() { _ = lease.Release() }()
	// Capture the verified parent once under the held authority/lease, bound to
	// the requested set.
	plan, err := captureVerifiedParent(cfg.Paths.LatestPath, cfg.IndexSetID, cfg.ExpectedParent)
	if err != nil {
		return Summary{}, err
	}
	// Enforce the continuity layout contract before any publication work (same
	// boundary contract as Build's pre-crawl check).
	if err := plan.preflightContinuityLayout(cfg.RunID, cfg.Paths); err != nil {
		return Summary{}, err
	}
	// Bind coverage authority to sealed-journal provenance before any publish
	// side effect. Coverage authorizes tombstones over the verified-parent rows,
	// so the plan it must match comes from the journals (what was actually
	// observed), never from a caller field that could widen both plan and
	// coverage together. Legacy journals without a recorded plan fail closed.
	// Runs after capture/authority so wrong-set and stale-parent refusals keep
	// priority; no publish artifact exists yet, so latest stays byte-identical.
	// The read is bounded by the resolved record budget (normalizeRetryConfig
	// already refused an invalid explicit value) so this first validation pass
	// cannot allocate an over-budget line before enforcement.
	budget, err := cfg.Spill.resolveBudget()
	if err != nil {
		return Summary{}, err
	}
	boundPlan, sealedAck, err := boundJournalProvenance(cfg.JournalPaths, budget.MaxRecordBytes)
	if err != nil {
		return Summary{}, err
	}
	if cfg.LossAcknowledgment != nil && !equalLossAcknowledgment(cfg.LossAcknowledgment, sealedAck) {
		return Summary{}, durableindex.NewRefusal("acknowledgment_mismatch", "retry loss_acknowledgment disagrees with sealed journal provenance")
	}
	cfg.LossAcknowledgment = sealedAck
	if err := validateCoverageMatchesCrawlPlan(cfg.BaseURI, boundPlan, cfg.Coverage); err != nil {
		return Summary{}, fmt.Errorf("retry coverage authority: %w", err)
	}
	var publishStart time.Duration
	if monoNow != nil {
		publishStart = monoNow()
	}
	res, err := retryWithLease(ctx, cfg, plan, authority, lease)
	if err != nil {
		return res, err
	}
	if cfg.CollectDiagnostics && monoNow != nil {
		retryEnd := monoNow()
		prepDur := clampedSpan(publishStart, retryStart)
		pubDur := clampedSpan(retryEnd, publishStart)
		res.Diagnostics = &BuildDiagnostics{
			Elapsed: clampedSpan(retryEnd, retryStart),
			Phases: PhaseDurations{
				Prepare:           durationPtr(prepDur),
				CompactAndPublish: durationPtr(pubDur),
			},
			Marks: PhaseMarks{
				Start:        retryStart,
				PublishStart: publishStart,
				End:          retryEnd,
			},
			// Publish-only recovery performs zero listing work; LatencyMS and
			// ConcurrencyLimit remain nil so no-observations is distinct from zero.
			List: &crawler.ListStats{},
		}
	}
	return res, nil
}

// joinAuthorityRelease releases an authority this package owns and folds a
// release failure into the operation's result.
//
// Release removes the lease artifact and reports a refusal when it cannot.
// Discarding that would let an operation report success with residue behind it.
// The operation's own error is preserved alongside, never replaced.
//
// Only authorities this package acquired are released here; a caller-supplied
// lease stays the caller's to release.
func joinAuthorityRelease(err error, authority *indexcoord.Lease) error {
	releaseErr := authority.Release()
	if releaseErr == nil {
		return err
	}
	return errors.Join(err, fmt.Errorf("release index set authority: %w", releaseErr))
}

func acquireIndexSetAuthority(ctx context.Context, held *indexcoord.Lease, segmentRoot, indexSetID, holder string) (*indexcoord.Lease, bool, error) {
	if held != nil {
		if err := held.AssertHeldFor(indexSetID, segmentRoot); err != nil {
			return nil, false, err
		}
		return held, false, nil
	}
	authority, err := indexcoord.Acquire(ctx, segmentRoot, indexSetID, holder)
	if err != nil {
		return nil, false, err
	}
	return authority, true, nil
}

// retryWithLease publishes under an already-held package-owned lease, using the
// parent captured once by the caller (Build or public Retry). It does not reopen
// latest to re-derive the parent; the publish-time CAS revalidation is the sole
// later read of the authoritative latest pointer.
func retryWithLease(ctx context.Context, cfg RetryConfig, plan *verifiedParentPlan, authority *indexcoord.Lease, lease *indexsubstrate.WriteLease) (Summary, error) {
	if authority == nil {
		return Summary{}, fmt.Errorf("index set authority is required")
	}
	segmentRoot := filepath.Dir(cfg.Paths.LatestPath)
	if err := authority.AssertHeldFor(cfg.IndexSetID, segmentRoot); err != nil {
		return Summary{}, fmt.Errorf("index set authority: %w", err)
	}
	if lease == nil {
		return Summary{}, fmt.Errorf("write lease is required")
	}
	if err := lease.AssertHeld(); err != nil {
		return Summary{}, fmt.Errorf("write lease: %w", err)
	}
	// The verified-parent plan is the sole canonical parent authority. Validate it
	// as one invariant (both-absent first publication, or both-present and mutually
	// consistent) before any token or continuity use, so an inconsistent plan can
	// never degrade into a baseline or a token/continuity disagreement.
	if err := plan.validate(); err != nil {
		return Summary{}, err
	}
	coverage, err := normalizeCoverageForBaseURI(cfg.BaseURI, cfg.Coverage)
	if err != nil {
		return Summary{}, err
	}

	expectedParent := plan.expectedToken()
	var substrateParent *indexsubstrate.ExpectedParentToken
	if expectedParent != nil {
		substrateParent = &indexsubstrate.ExpectedParentToken{
			IndexSetID:     expectedParent.IndexSetID,
			RunID:          expectedParent.RunID,
			ManifestSHA256: expectedParent.ManifestSHA256,
			CoverageSHA256: expectedParent.CoverageSHA256,
		}
	}
	// Derive continuity inputs (parent rows, state parent, lineage, parent
	// manifests) from the single verified capture under the three-way rule; this
	// validates a continuous parent's ancestry before extension.
	continuity, err := plan.continuityInputs(cfg.RunID, cfg.Paths)
	if err != nil {
		return Summary{}, err
	}
	planDigest, admission, substrateAck, err := evaluateBuildAdmission(plan, cfg.IndexSetID, cfg.RunID, cfg.BaseURI, cfg.Coverage, cfg.LossAcknowledgment)
	if err != nil {
		return Summary{}, err
	}
	if continuity.lineage != nil {
		cp := *continuity.lineage
		cp.PlanDigest = planDigest
		cp.Admission = admission
		cp.LossAcknowledgment = substrateAck
		continuity.lineage = &cp
	}

	// Revalidate the stable authority at the commit boundary. This is separate
	// from the inner publish lease because GC can rename the whole segment root.
	if err := authority.AssertHeldFor(cfg.IndexSetID, segmentRoot); err != nil {
		return Summary{}, fmt.Errorf("index set authority: %w", err)
	}

	result, err := indexsubstrate.PublishSnapshotContext(ctx, indexsubstrate.PublishConfig{
		IndexSetID:              cfg.IndexSetID,
		RunID:                   cfg.RunID,
		GonimbusVersion:         cfg.GonimbusVersion,
		GonimbusCommit:          cfg.GonimbusCommit,
		GonimbusVCSModified:     cfg.GonimbusVCSModified,
		RunStartedAt:            cfg.RunStartedAt,
		ManifestCreatedAt:       cfg.ManifestCreatedAt,
		SnapshotCompletionClock: func() time.Time { return cfg.Clock() },
		JournalPaths:            append([]string(nil), cfg.JournalPaths...),
		Coverage:                toSubstrateCoverage(coverage),
		SegmentDir:              cfg.Paths.SegmentDir,
		ManifestPath:            cfg.Paths.ManifestPath,
		CompletePath:            cfg.Paths.CompletePath,
		LatestPath:              cfg.Paths.LatestPath,
		ExpectedParent:          substrateParent,
		ParentSource:            continuity.parentSource,
		StateParent:             continuity.stateParent,
		Lineage:                 continuity.lineage,
		ParentManifests:         continuity.parentManifests,
		WriteLease:              lease,
		TargetRowsPerSegment:    cfg.TargetRowsPerSegment,
		SpillBudget: indexsubstrate.SpillMergeBudget{
			MaxWorkspaceBytes: cfg.Spill.WorkspaceBytes,
			MaxRecordBytes:    cfg.Spill.RecordBytes,
		},
		SpillRoot:         cfg.Spill.Root,
		OnSegmentProgress: toSubstrateSegmentProgress(cfg.OnSegmentProgress),
	})
	if err != nil {
		return Summary{}, err
	}
	summary := Summary{
		IndexSetID:          cfg.IndexSetID,
		RunID:               cfg.RunID,
		JournalPaths:        append([]string(nil), cfg.JournalPaths...),
		ManifestSHA256:      result.ManifestSHA256,
		SnapshotCompletedAt: result.SnapshotCompletedAt,
		Manifest:            manifestSummary(result.Manifest),
		PeakWorkspaceBytes:  result.Compaction.PeakWorkspaceBytes,
	}
	if err := emitEvent(ctx, cfg.Events, Event{
		Type:  EventTypeSnapshotPublished,
		RunID: cfg.RunID,
		Details: map[string]any{
			"index_set_id": cfg.IndexSetID,
			"segments":     len(result.Manifest.Segments),
			"rows":         result.Manifest.Counts.Rows,
		},
	}); err != nil {
		return summary, err
	}
	return summary, nil
}

// ReadLatest reads the latest published internal snapshot through the same
// digest and traversal guards used by the substrate.
func ReadLatest(latestPath string) (ManifestSummary, []ObjectState, error) {
	manifest, rows, err := indexsubstrate.ReadLatestPublishedRows(latestPath)
	if err != nil {
		return ManifestSummary{}, nil, err
	}
	return manifestSummary(manifest), fromSubstrateRows(rows), nil
}

// verifiedParentPlan is the single lease-held capture of the canonical parent.
// One latest -> complete -> digest-checked manifest open supplies every
// downstream input derived from the same verified bytes: the CAS assertion
// token today, and (as continuity activates) the parent row source, StateParent,
// lineage decision, coverage, and ParentManifests. Caller-supplied metadata is
// never authority; a provided ExpectedParent is only asserted against this live
// capture. A nil snapshot with a nil token means a proven first publication.
type verifiedParentPlan struct {
	snapshot *indexsubstrate.PublishedSnapshot
	expected *ParentToken
}

// expectedToken returns the CAS assertion token from the capture (nil only for a
// proven first publication — a non-nil plan with no captured parent). It does
// not tolerate a nil receiver: a missing plan must fail closed at the call site,
// never silently degrade to a first-publication token.
func (p *verifiedParentPlan) expectedToken() *ParentToken {
	return p.expected
}

// validate enforces the typed-plan invariant before any token or continuity use.
// The only legal shapes are a proven first publication (snapshot and token both
// absent) or a fully consistent captured parent (both present and mutually
// identical on index set, run, manifest digest, and coverage digest derived from
// the captured snapshot). Every mixed or mismatched shape — and a nil plan —
// fails closed, so an inconsistent plan can never degrade into a baseline
// first-publication or a token/continuity disagreement.
func (p *verifiedParentPlan) validate() error {
	if p == nil {
		return fmt.Errorf("verified parent plan is required")
	}
	hasSnapshot := p.snapshot != nil
	hasToken := p.expected != nil
	if hasSnapshot != hasToken {
		return fmt.Errorf("%w: inconsistent verified parent plan (snapshot and token must both be present or both absent)", indexsubstrate.ErrStaleParent)
	}
	if !hasSnapshot {
		return nil
	}
	snap := p.snapshot
	tok := p.expected
	if strings.TrimSpace(snap.Complete.IndexSetID) != strings.TrimSpace(tok.IndexSetID) ||
		strings.TrimSpace(snap.Complete.RunID) != strings.TrimSpace(tok.RunID) ||
		strings.TrimSpace(snap.Complete.ManifestSHA256) != strings.TrimSpace(tok.ManifestSHA256) {
		return fmt.Errorf("%w: verified parent plan snapshot and token identity disagree", indexsubstrate.ErrStaleParent)
	}
	covDigest, err := indexsubstrate.CoverageSHA256(snap.Manifest.Coverage)
	if err != nil {
		return fmt.Errorf("hash captured parent coverage: %w", err)
	}
	if strings.TrimSpace(tok.CoverageSHA256) != covDigest {
		return fmt.Errorf("%w: verified parent plan coverage digest disagrees with the captured snapshot", indexsubstrate.ErrStaleParent)
	}
	return nil
}

// captureVerifiedParent opens the canonical latest once under the caller's held
// authority/write lease and returns the verified-parent plan. The captured
// snapshot must belong to the requested index set (indexSetID); a validly
// digested foreign-set latest is refused before any sink/publish so a build for
// set B can never adopt or advance set A's latest. Only a true "not published"
// state is a first publish (empty plan). Any other open/trust error fails
// closed. Callers must not independently reopen latest to derive rows versus
// lineage; the sole later reopen is the publish-time CAS revalidation.
//
// When provided is non-nil it must equal the live parent token (including
// coverage digest); otherwise it is rejected as stale before sinks run. The
// caller assertion is checked, never trusted as authority.
func captureVerifiedParent(latestPath, indexSetID string, provided *ParentToken) (*verifiedParentPlan, error) {
	indexSetID = strings.TrimSpace(indexSetID)
	snap, err := indexsubstrate.OpenLatestPublishedSnapshotBounded(
		latestPath,
		indexsubstrate.DefaultMaxPublishedMarkerBytes,
		indexsubstrate.DefaultMaxPublishedManifestBytes,
	)
	if err != nil {
		if errors.Is(err, indexsubstrate.ErrSnapshotNotPublished) {
			if _, statErr := os.Stat(latestPath); !os.IsNotExist(statErr) {
				if statErr != nil {
					return nil, fmt.Errorf("stat durable latest for parent capture: %w", statErr)
				}
				return nil, fmt.Errorf("open durable latest for parent capture: latest pointer references missing complete marker: %w", err)
			}
			if provided != nil {
				return nil, fmt.Errorf("%w: ExpectedParent provided but latest is not published", indexsubstrate.ErrStaleParent)
			}
			return &verifiedParentPlan{}, nil
		}
		// Malformed/unreadable/digest-invalid latest must not be treated as
		// first publication (would silently overwrite a damaged pointer).
		return nil, fmt.Errorf("open durable latest for parent capture: %w", err)
	}
	// Bind the capture to the requested set: a foreign latest (even validly
	// digested) is not a parent of this set. Same-set continuity is mandatory;
	// cross-set adoption is prohibited.
	if strings.TrimSpace(snap.Complete.IndexSetID) != indexSetID {
		return nil, fmt.Errorf("%w: latest belongs to a different index set", indexsubstrate.ErrStaleParent)
	}
	covDigest, err := indexsubstrate.CoverageSHA256(snap.Manifest.Coverage)
	if err != nil {
		return nil, fmt.Errorf("hash parent coverage: %w", err)
	}
	live := &ParentToken{
		IndexSetID:     snap.Complete.IndexSetID,
		RunID:          snap.Complete.RunID,
		ManifestSHA256: snap.Complete.ManifestSHA256,
		CoverageSHA256: covDigest,
	}
	if provided != nil {
		if strings.TrimSpace(provided.IndexSetID) != live.IndexSetID ||
			strings.TrimSpace(provided.RunID) != live.RunID ||
			strings.TrimSpace(provided.ManifestSHA256) != live.ManifestSHA256 ||
			(strings.TrimSpace(provided.CoverageSHA256) != "" && strings.TrimSpace(provided.CoverageSHA256) != live.CoverageSHA256) {
			return nil, fmt.Errorf("%w: provided ExpectedParent does not match live latest", indexsubstrate.ErrStaleParent)
		}
	}
	// If the captured parent carries a state parent, any continuation (extend or
	// continuous re-publish) walks ancestry through the canonical runs layout;
	// validate that layout now — before any sink — so an off-layout captured
	// pointer fails closed early rather than mid-publish. The runs root is bound
	// to the directory that owns the configured latest, and the captured run's
	// recorded manifest/segment loci must be contained in its run directory.
	if snap.Manifest.StateParent != nil {
		if _, err := canonicalRunsRoot(snap.CompletePath, snap.Complete.RunID, latestPath); err != nil {
			return nil, err
		}
		runDir := filepath.Dir(filepath.Clean(snap.CompletePath))
		if !pathWithinDir(snap.ManifestPath, runDir) || !pathWithinDir(snap.SegmentDir, runDir) {
			return nil, fmt.Errorf("%w: captured parent artifacts are not contained in its canonical run directory", indexsubstrate.ErrStaleParent)
		}
	}
	captured := snap
	return &verifiedParentPlan{snapshot: &captured, expected: live}, nil
}

// hasParent reports whether a verified parent snapshot was captured.
func (p *verifiedParentPlan) hasParent() bool {
	return p != nil && p.snapshot != nil
}

// preflightContinuityLayout enforces the continuity layout contract before any
// provider crawl, journal creation, or observation-sink mutation. Build and
// public Retry call it immediately after the verified capture; the publish
// seam re-checks it as defense.
//
//   - Same-run recovery: the requested paths must equal the captured run's
//     recorded immutable locus exactly (complete marker, manifest, segment dir).
//     A same set/run id at any other locus is not idempotent recovery — it
//     would write a second artifact identity for that run id.
//   - New run over a captured parent (an edge-emitting publication): the
//     captured parent — whatever its own lineage shape — must sit at the
//     latest-owned canonical runs/<run>/complete.json locus with its recorded
//     manifest/segment artifacts contained in that run directory, because the
//     child records it as a pathless state_parent that the production ancestry
//     lookup can only rediscover at that root. The new target must satisfy the
//     same canonical contract, so the advanced latest is never a
//     continuity-bearing root the next capture would reject.
//   - First publication (no captured parent): no layout constraint. It emits
//     no edge and resolves without any ancestry lookup; extending it later
//     requires the canonical layout.
func (p *verifiedParentPlan) preflightContinuityLayout(runID string, paths PathConfig) error {
	if !p.hasParent() {
		return nil
	}
	runID = strings.TrimSpace(runID)
	snap := p.snapshot
	if strings.TrimSpace(snap.Complete.RunID) == runID {
		if filepath.Clean(paths.CompletePath) != filepath.Clean(snap.CompletePath) ||
			filepath.Clean(paths.ManifestPath) != filepath.Clean(snap.ManifestPath) ||
			filepath.Clean(paths.SegmentDir) != filepath.Clean(snap.SegmentDir) {
			return fmt.Errorf("%w: same run id at a different artifact locus is not a recovery re-publish", indexsubstrate.ErrStaleParent)
		}
		return nil
	}
	// Edge-emitting publication: the captured parent becomes the child's
	// pathless state_parent, so it must be resolvable at the canonical root.
	if _, err := canonicalRunsRoot(snap.CompletePath, snap.Complete.RunID, paths.LatestPath); err != nil {
		return fmt.Errorf("captured parent for continuity edge: %w", err)
	}
	parentRunDir := filepath.Dir(filepath.Clean(snap.CompletePath))
	if !pathWithinDir(snap.ManifestPath, parentRunDir) || !pathWithinDir(snap.SegmentDir, parentRunDir) {
		return fmt.Errorf("%w: captured parent artifacts are not contained in its canonical run directory", indexsubstrate.ErrStaleParent)
	}
	// The new continuity-bearing target must itself be canonical.
	if _, err := canonicalRunsRoot(paths.CompletePath, runID, paths.LatestPath); err != nil {
		return fmt.Errorf("continuity target: %w", err)
	}
	targetRunDir := filepath.Dir(filepath.Clean(paths.CompletePath))
	if !pathWithinDir(paths.ManifestPath, targetRunDir) || !pathWithinDir(paths.SegmentDir, targetRunDir) {
		return fmt.Errorf("%w: continuity target manifest/segment paths are not contained in the canonical run directory", indexsubstrate.ErrStaleParent)
	}
	return nil
}

// continuityPublication is the same-set continuity metadata plus the streaming
// parent row source derived from the single verified capture, ready to thread
// into publication.
type continuityPublication struct {
	parentSource    indexsubstrate.ParentRowSource
	stateParent     *indexsubstrate.StateParent
	lineage         *indexsubstrate.LineageRecord
	parentManifests []indexsubstrate.ManifestReference
}

// safeRunComponent reports whether s is a single safe path component usable as a
// run directory name (no separators, traversal, or empty/dot names).
func safeRunComponent(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" || s == "." || s == ".." {
		return false
	}
	if strings.ContainsAny(s, `/\`) || strings.Contains(s, "..") {
		return false
	}
	return s == filepath.Base(s)
}

// canonicalRunsRoot validates that a captured complete-marker path is exactly
// <set-root>/runs/<capturedRunID>/complete.json, where <set-root> is the
// directory that owns the configured latest pointer. The root is derived from
// the trusted latest location — never from the pointer under validation — so a
// digest-valid pointer cannot redirect ancestry/re-publish lookups to a
// renamed marker, a sibling directory, or a foreign tree that merely imitates
// the runs/<run>/complete.json shape.
func canonicalRunsRoot(completePath, capturedRunID, latestPath string) (string, error) {
	completePath = filepath.Clean(completePath)
	if filepath.Base(completePath) != "complete.json" {
		return "", fmt.Errorf("%w: captured parent marker is not a canonical complete.json", indexsubstrate.ErrStaleParent)
	}
	runDir := filepath.Dir(completePath)
	if filepath.Base(runDir) != strings.TrimSpace(capturedRunID) {
		return "", fmt.Errorf("%w: captured complete marker is not under its canonical run directory", indexsubstrate.ErrStaleParent)
	}
	runsRoot := filepath.Dir(runDir)
	if filepath.Base(runsRoot) != "runs" {
		return "", fmt.Errorf("%w: captured complete marker is not under a canonical runs/ root", indexsubstrate.ErrStaleParent)
	}
	owned := filepath.Join(filepath.Dir(filepath.Clean(strings.TrimSpace(latestPath))), "runs")
	if runsRoot != owned {
		return "", fmt.Errorf("%w: captured runs/ root is not the set root that owns latest", indexsubstrate.ErrStaleParent)
	}
	return runsRoot, nil
}

// pathWithinDir reports whether p is contained in dir — the directory itself
// or below it. Equality is allowed because the enrich publisher records its
// segment directory as the run directory itself.
func pathWithinDir(p, dir string) bool {
	rel, err := filepath.Rel(filepath.Clean(dir), filepath.Clean(strings.TrimSpace(p)))
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// runCompleteLookup returns a PublishedRunLookup rooted at the captured snapshot.
// It validates the canonical runs/<run_id>/complete.json layout on every call —
// with the runs root bound to the directory that owns the captured latest
// pointer, so an off-layout or foreign-tree pointer fails closed rather than
// redirecting the walk — reasserts the captured index set, rejects unsafe run
// components, and keeps every resolved marker contained directly under the
// canonical runs root. The validation is per-call so a baseline parent that
// never triggers an ancestry walk does not require the canonical layout.
func runCompleteLookup(snap *indexsubstrate.PublishedSnapshot) indexsubstrate.PublishedRunLookup {
	setID := strings.TrimSpace(snap.Complete.IndexSetID)
	completePath := snap.CompletePath
	latestPath := snap.LatestPath
	capturedRun := strings.TrimSpace(snap.Complete.RunID)
	return func(reqSetID, runID string) (string, error) {
		if strings.TrimSpace(latestPath) == "" {
			return "", fmt.Errorf("%w: ancestry lookup requires a latest-owned capture", indexsubstrate.ErrStaleParent)
		}
		runsRoot, err := canonicalRunsRoot(completePath, capturedRun, latestPath)
		if err != nil {
			return "", err
		}
		if s := strings.TrimSpace(reqSetID); s != "" && s != setID {
			return "", fmt.Errorf("%w: ancestry lookup crossed index sets", indexsubstrate.ErrStaleParent)
		}
		runID = strings.TrimSpace(runID)
		if !safeRunComponent(runID) {
			return "", fmt.Errorf("ancestry lookup requires a safe run id")
		}
		resolved := filepath.Join(runsRoot, runID, "complete.json")
		if filepath.Dir(filepath.Dir(resolved)) != runsRoot {
			return "", fmt.Errorf("%w: ancestry lookup escaped the canonical runs root", indexsubstrate.ErrStaleParent)
		}
		return resolved, nil
	}
}

// continuityInputs derives the publication continuity inputs from the captured
// verified parent under the three-way baseline/generation rule. Every input
// comes only from the single retained same-set capture (plus, for an idempotent
// re-publish, that run's own recorded parent). For a continuous parent it
// validates bounded ancestry before extending and fails closed on any defect.
//
//  1. no verified parent      -> baseline gen 1, no state_parent, no parent rows;
//  2. pre-continuity parent   -> baseline gen 1 + digest-bound state_parent;
//  3. continuous parent        -> gen = parent.gen + 1, non-baseline, digest-bound.
//
// When latest already names the run being published (idempotent recovery
// re-publish), the run's own recorded lineage/state_parent/parent_manifests are
// reproduced verbatim — the run never extends itself into a self-cycle.
func (p *verifiedParentPlan) continuityInputs(runID string, publishPaths PathConfig) (continuityPublication, error) {
	runID = strings.TrimSpace(runID)
	// Publish-seam defense re-check of the continuity layout contract that
	// Build/Retry already enforced before any sink ran: same-run recovery at the
	// exact captured locus; edge emission only over a canonically resolvable
	// parent into a canonical target.
	if err := p.preflightContinuityLayout(runID, publishPaths); err != nil {
		return continuityPublication{}, err
	}
	if !p.hasParent() {
		return continuityPublication{
			lineage: &indexsubstrate.LineageRecord{
				Version:    indexsubstrate.LineageVersionV1,
				Generation: indexsubstrate.LineageBaselineGeneration,
				Baseline:   true,
			},
		}, nil
	}
	snap := p.snapshot
	if strings.TrimSpace(snap.Complete.RunID) == runID {
		return reproduceRunInputs(snap)
	}

	stateParent := &indexsubstrate.StateParent{
		IndexSetID:     strings.TrimSpace(snap.Complete.IndexSetID),
		RunID:          strings.TrimSpace(snap.Complete.RunID),
		ManifestSHA256: strings.TrimSpace(snap.Complete.ManifestSHA256),
	}
	parentManifests := []indexsubstrate.ManifestReference{{
		IndexSetID:     stateParent.IndexSetID,
		RunID:          stateParent.RunID,
		ManifestSHA256: stateParent.ManifestSHA256,
	}}
	// Validate the parent's ancestry before extending. A legacy (no-lineage)
	// parent is an accepted verified state source (ResolveAncestry returns legacy
	// mode without walking); a continuous parent's chain is walked to its baseline
	// under a run lookup derived from the canonical runs/<run_id>/complete.json
	// layout of the parent's own complete marker.
	if _, err := indexsubstrate.ResolveAncestry(*snap, indexsubstrate.AncestryResolveConfig{
		Lookup: runCompleteLookup(snap),
	}); err != nil {
		return continuityPublication{}, fmt.Errorf("verify parent ancestry before extend: %w", err)
	}
	var lineage *indexsubstrate.LineageRecord
	if indexsubstrate.HasContinuousLineage(snap.Manifest) {
		lineage = &indexsubstrate.LineageRecord{
			Version:    indexsubstrate.LineageVersionV1,
			Generation: snap.Manifest.Lineage.Generation + 1,
			Baseline:   false,
		}
	} else {
		lineage = &indexsubstrate.LineageRecord{
			Version:    indexsubstrate.LineageVersionV1,
			Generation: indexsubstrate.LineageBaselineGeneration,
			Baseline:   true,
		}
	}
	return continuityPublication{
		parentSource:    indexsubstrate.NewPublishedParentRowSource(*snap),
		stateParent:     stateParent,
		lineage:         lineage,
		parentManifests: parentManifests,
	}, nil
}

// reproduceRunInputs reproduces a run's own recorded continuity metadata for an
// idempotent re-publish. Parent rows come from the run's recorded state parent
// (the grandparent), opened digest-bound; a baseline run with no state parent
// re-publishes with no parent rows.
func reproduceRunInputs(snap *indexsubstrate.PublishedSnapshot) (continuityPublication, error) {
	out := continuityPublication{
		stateParent:     snap.Manifest.StateParent,
		lineage:         snap.Manifest.Lineage,
		parentManifests: snap.Manifest.ParentManifests,
	}
	lookup := runCompleteLookup(snap)
	// A continuous run must revalidate its own bounded ancestry before reproducing
	// — the same fail-closed contract as extension, so a re-publish cannot re-emit
	// a continuous claim over a broken deep ancestor.
	if indexsubstrate.HasContinuousLineage(snap.Manifest) {
		if _, err := indexsubstrate.ResolveAncestry(*snap, indexsubstrate.AncestryResolveConfig{
			Lookup: lookup,
		}); err != nil {
			return continuityPublication{}, fmt.Errorf("verify re-publish ancestry: %w", err)
		}
	}
	sp := snap.Manifest.StateParent
	if sp == nil {
		return out, nil
	}
	gpComplete, err := lookup(strings.TrimSpace(sp.IndexSetID), strings.TrimSpace(sp.RunID))
	if err != nil {
		return continuityPublication{}, fmt.Errorf("resolve re-publish parent: %w", err)
	}
	gp, err := indexsubstrate.OpenPublishedRunSnapshot(gpComplete, strings.TrimSpace(sp.IndexSetID), strings.TrimSpace(sp.RunID))
	if err != nil {
		return continuityPublication{}, fmt.Errorf("open re-publish parent: %w", err)
	}
	if strings.TrimSpace(gp.Complete.ManifestSHA256) != strings.TrimSpace(sp.ManifestSHA256) {
		return continuityPublication{}, fmt.Errorf("%w: re-publish parent digest mismatch", indexsubstrate.ErrStaleParent)
	}
	out.parentSource = indexsubstrate.NewPublishedParentRowSource(gp)
	return out, nil
}

// rejectCallerPriorRows fails closed when a public Build/Retry caller supplies
// prior rows. Durable prior state is canonical only when loaded from the verified
// parent under the held lease; caller-supplied rows plus independently supplied
// parent metadata cannot authorize continuity. The PriorRows fields remain for
// API compatibility but are not an accepted canonical-state channel. The check
// is strict presence (any non-nil slice, including an empty non-nil slice), so
// the field's rejected status is unambiguous.
func rejectCallerPriorRows(rows []ObjectState) error {
	if rows != nil {
		return fmt.Errorf("PriorRows is not an accepted input: durable prior state is loaded from the verified parent, not caller-supplied rows")
	}
	return nil
}

// journalCrawlPlan returns the canonical observation plan to seal into the
// journal header. A scoped build stamps its exact crawl prefixes; an unscoped
// build stamps the full base prefix (or the relative-root sentinel for a
// bucket-root base), so every U4+ journal records a non-empty plan and a later
// recovery can distinguish it from a legacy (pre-provenance) journal.
func journalCrawlPlan(basePrefix string, crawlPrefixes []string) ([]string, error) {
	if len(crawlPrefixes) > 0 {
		return append([]string(nil), crawlPrefixes...), nil
	}
	basePrefix = strings.TrimSpace(basePrefix)
	if basePrefix == "" {
		return []string{indexsubstrate.RelativeRootScopePrefix}, nil
	}
	return []string{basePrefix}, nil
}

// boundCrawlPlanFromJournals reads the sealed journal headers and returns the
// crawl-prefix plan the supplied set attests. This is the observation provenance
// that bounds recovery coverage authority, so every journal must:
//   - be content-integrity verified (the bounded validator recomputes the footer
//     ContentSHA256 over the header+records, so a post-seal header edit fails);
//   - carry that sealed digest (a journal without one is not tamper-evident and
//     fails closed — a plan added to an unauthenticated legacy journal is not
//     provenance);
//   - record a canonical, non-empty plan (leading slash / whitespace / empty /
//     duplicate entries are invalid provenance, never trimmed into validity).
//
// How the recorded plans combine is decided by the header's CrawlPlanMode
// discriminator, which is integrity-bound by the same sealed digest, never by
// the shape of the plan data itself. That distinction is the point: a defect
// that corrupts lane plans into agreement must not be readable as the legacy
// form, which is the accepting branch. Over the supplied set:
//
//  1. every mode absent — the legacy/single-lane form: every journal must record
//     the exact same plan (order-independent), and that plan is returned;
//  2. every mode lane-local — each journal attests only its own subset, so no
//     exact plan entry may appear in more than one journal and the canonical
//     union of the subsets is returned. Authority is therefore bounded by what
//     was actually supplied: omitting a lane narrows the derived plan, and the
//     caller's whole-run coverage then refuses rather than authorizing tombstones
//     over rows no supplied journal observed;
//  3. anything else — a mode mixed across the set, or a mode value this reader
//     does not recognize — refuses. An unrecognized value is refused rather than
//     defaulted, so a form written by a newer writer cannot be silently read
//     under legacy rules.
//
// The mode is interpreted here, at the recovery trust boundary, rather than in
// journal validation, so an additional future mode stays additive to the journal
// format and fails closed only where its meaning matters.
//
// maxRecordBytes is the resolved record budget: every line read in this pass is
// bounded, so an over-budget journal refuses with the typed
// SpillMergeBudgetExhausted here — before any publish work — rather than
// allocating unbounded during provenance binding.
func boundCrawlPlanFromJournals(journalPaths []string, maxRecordBytes int64) ([]string, error) {
	prefixes, _, err := boundJournalProvenance(journalPaths, maxRecordBytes)
	return prefixes, err
}

func boundJournalProvenance(journalPaths []string, maxRecordBytes int64) ([]string, *durableindex.TransitionAcknowledgment, error) {
	if len(journalPaths) == 0 {
		return nil, nil, fmt.Errorf("journal paths are required")
	}
	type journalPlan struct {
		mode     string
		prefixes []string
		ack      *durableindex.TransitionAcknowledgment
	}
	plans := make([]journalPlan, 0, len(journalPaths))
	for i, path := range journalPaths {
		summary, err := indexsubstrate.ValidateJournalBounded(path, maxRecordBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("read journal header for coverage provenance: %w", err)
		}
		if strings.TrimSpace(summary.ContentSHA256) == "" {
			return nil, nil, fmt.Errorf("%w: journal %d is not content-integrity sealed; recovery cannot trust its crawl-plan provenance", indexsubstrate.ErrStaleParent, i)
		}
		if len(summary.Header.CrawlPrefixes) == 0 {
			return nil, nil, fmt.Errorf("%w: journal %d predates crawl-plan provenance; recovery cannot validate coverage authority", indexsubstrate.ErrStaleParent, i)
		}
		mode := summary.Header.CrawlPlanMode
		if mode != "" && mode != indexsubstrate.CrawlPlanModeLaneLocal {
			return nil, nil, fmt.Errorf("%w: journal %d records unrecognized crawl_plan_mode %q; recovery cannot interpret its crawl-plan provenance", indexsubstrate.ErrStaleParent, i, mode)
		}
		if err := validateJournalPlanCanonical(mode, summary.Header.CrawlPrefixes); err != nil {
			return nil, nil, fmt.Errorf("%w: journal %d: %v", indexsubstrate.ErrStaleParent, i, err)
		}
		if len(plans) > 0 && mode != plans[0].mode {
			return nil, nil, fmt.Errorf("%w: sealed journals mix legacy whole-plan and lane-local crawl-plan provenance", indexsubstrate.ErrStaleParent)
		}
		ack := fromSubstrateLossAcknowledgment(summary.Header.LossAcknowledgment)
		if len(plans) > 0 && !equalLossAcknowledgment(ack, plans[0].ack) {
			return nil, nil, fmt.Errorf("%w: sealed journals disagree on their loss_acknowledgment provenance", indexsubstrate.ErrStaleParent)
		}
		plans = append(plans, journalPlan{mode: mode, prefixes: append([]string(nil), summary.Header.CrawlPrefixes...), ack: ack})
	}
	if plans[0].mode == indexsubstrate.CrawlPlanModeLaneLocal {
		union := make([]string, 0, len(plans))
		claimedBy := make(map[string]int, len(plans))
		for i, p := range plans {
			for _, prefix := range p.prefixes {
				if j, dup := claimedBy[prefix]; dup {
					return nil, nil, fmt.Errorf("%w: crawl-plan entry %q is claimed by journals %d and %d; lane-local plans must be disjoint", indexsubstrate.ErrStaleParent, prefix, j, i)
				}
				claimedBy[prefix] = i
				union = append(union, prefix)
			}
		}
		sort.Strings(union)
		return union, plans[0].ack, nil
	}
	planKey := crawlPlanSetKey(plans[0].prefixes)
	for i := 1; i < len(plans); i++ {
		if crawlPlanSetKey(plans[i].prefixes) != planKey {
			return nil, nil, fmt.Errorf("%w: sealed journals disagree on their crawl-prefix plan", indexsubstrate.ErrStaleParent)
		}
	}
	return append([]string(nil), plans[0].prefixes...), plans[0].ack, nil
}

func evaluateBuildAdmission(
	plan *verifiedParentPlan,
	indexSetID string,
	runID string,
	baseURI string,
	coverage []CoverageAttestation,
	ack *durableindex.TransitionAcknowledgment,
) (string, string, *indexsubstrate.LossAcknowledgment, error) {
	normalizedCov, err := normalizeCoverageForBaseURI(baseURI, coverage)
	if err != nil {
		return "", "", nil, err
	}
	currScopes, err := durableScopesFromCoverage(normalizedCov)
	if err != nil {
		return "", "", nil, err
	}
	setID := strings.TrimSpace(indexSetID)
	_, _, currDigest, err := durableindex.BuildIndexPlan(setID, currScopes)
	if err != nil {
		return "", "", nil, err
	}
	if !plan.hasParent() {
		admission, err := durableindex.EvaluateAdmission(durableindex.ModeBaseline, setID, "", nil, currScopes, ack)
		if err != nil {
			return "", "", nil, err
		}
		return currDigest, admission, nil, nil
	}

	parentSnap := plan.snapshot
	if strings.TrimSpace(parentSnap.Complete.RunID) == strings.TrimSpace(runID) {
		sp := parentSnap.Manifest.StateParent
		if sp == nil {
			admission, err := durableindex.EvaluateAdmission(durableindex.ModeBaseline, setID, "", nil, currScopes, ack)
			if err != nil {
				return "", "", nil, err
			}
			return currDigest, admission, nil, nil
		}
		lookup := runCompleteLookup(parentSnap)
		gpComplete, err := lookup(strings.TrimSpace(sp.IndexSetID), strings.TrimSpace(sp.RunID))
		if err != nil {
			return "", "", nil, fmt.Errorf("resolve re-publish parent for admission: %w", err)
		}
		gp, err := indexsubstrate.OpenPublishedRunSnapshot(gpComplete, strings.TrimSpace(sp.IndexSetID), strings.TrimSpace(sp.RunID))
		if err != nil {
			return "", "", nil, fmt.Errorf("open re-publish parent for admission: %w", err)
		}
		parentSnap = &gp
	}

	parentScopes, err := durableScopesFromSubstrateCoverage(parentSnap.Manifest.Coverage)
	if err != nil {
		if !indexsubstrate.HasContinuousLineage(parentSnap.Manifest) {
			admission, err := durableindex.EvaluateAdmission(durableindex.ModeBaseline, setID, "", nil, currScopes, ack)
			if err != nil {
				return "", "", nil, err
			}
			return currDigest, admission, nil, nil
		}
		return "", "", nil, err
	}

	parentSHA256 := strings.TrimSpace(parentSnap.Complete.ManifestSHA256)
	admission, err := durableindex.EvaluateAdmission(durableindex.ModeObserve, setID, parentSHA256, parentScopes, currScopes, ack)
	if err != nil {
		return "", "", nil, err
	}
	return currDigest, admission, toSubstrateLossAcknowledgment(ack), nil
}

func durableScopesFromCoverage(normalized []CoverageAttestation) ([]durableindex.Scope, error) {
	if len(normalized) == 0 {
		return nil, durableindex.NewRefusal("incomplete_coverage", "coverage attestation is required")
	}
	scopes := make([]durableindex.Scope, 0, len(normalized))
	for _, entry := range normalized {
		if entry.Scope == nil || entry.Scope.Window != nil || !entry.Complete || entry.Basis != CoverageBasisConfirmed || len(entry.Gaps) > 0 {
			return nil, durableindex.NewRefusal("incomplete_coverage", "coverage attestation must be confirmed, complete, non-windowed, and gap-free")
		}
		p := entry.Scope.Prefix
		if p == indexsubstrate.RelativeRootScopePrefix {
			p = ""
		}
		scopes = append(scopes, durableindex.Scope{
			Namespace: durableindex.DefaultObjectNamespace,
			Prefix:    p,
		})
	}
	return scopes, nil
}

func durableScopesFromSubstrateCoverage(in []indexsubstrate.CoverageAttestation) ([]durableindex.Scope, error) {
	if len(in) == 0 {
		return nil, durableindex.NewRefusal("incomplete_coverage", "coverage attestation is required")
	}
	scopes := make([]durableindex.Scope, 0, len(in))
	for _, entry := range in {
		if entry.Scope == nil || entry.Scope.Window != nil || !entry.Complete || entry.Basis != indexsubstrate.CoverageBasisConfirmed || len(entry.Gaps) > 0 {
			return nil, durableindex.NewRefusal("incomplete_coverage", "coverage attestation must be confirmed, complete, non-windowed, and gap-free")
		}
		p := entry.Scope.Prefix
		if p == indexsubstrate.RelativeRootScopePrefix {
			p = ""
		}
		scopes = append(scopes, durableindex.Scope{
			Namespace: durableindex.DefaultObjectNamespace,
			Prefix:    p,
		})
	}
	return scopes, nil
}

func toSubstrateLossAcknowledgment(ack *durableindex.TransitionAcknowledgment) *indexsubstrate.LossAcknowledgment {
	if ack == nil {
		return nil
	}
	return &indexsubstrate.LossAcknowledgment{
		ParentSHA256:   ack.ParentSHA256,
		PlanDigest:     ack.PlanDigest,
		AcknowledgedBy: ack.AcknowledgedBy,
		AcknowledgedAt: ack.AcknowledgedAt,
	}
}

func fromSubstrateLossAcknowledgment(ack *indexsubstrate.LossAcknowledgment) *durableindex.TransitionAcknowledgment {
	if ack == nil {
		return nil
	}
	return &durableindex.TransitionAcknowledgment{
		ParentSHA256:   ack.ParentSHA256,
		PlanDigest:     ack.PlanDigest,
		AcknowledgedBy: ack.AcknowledgedBy,
		AcknowledgedAt: ack.AcknowledgedAt,
	}
}

func equalLossAcknowledgment(a, b *durableindex.TransitionAcknowledgment) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.ParentSHA256 == b.ParentSHA256 &&
		a.PlanDigest == b.PlanDigest &&
		a.AcknowledgedBy == b.AcknowledgedBy &&
		a.AcknowledgedAt == b.AcknowledgedAt
}

// crawlPlanSetKey is an order-independent identity for a canonical plan so
// journals recorded in any order compare equal. It does not trim: canonicality
// is enforced separately by validateJournalPlanCanonical so a plan cannot be
// normalized into agreement.
func crawlPlanSetKey(prefixes []string) string {
	sorted := append([]string(nil), prefixes...)
	sort.Strings(sorted)
	return strings.Join(sorted, "\x00")
}

// validateJournalPlanCanonical enforces the same canonical-bytes and
// no-duplicate rules on a recovered journal plan that Build enforces on the
// caller plan, so a structurally valid but non-canonical or duplicated journal
// plan is rejected rather than trimmed/deduplicated into agreement.
func validateJournalPlanCanonical(mode string, prefixes []string) error {
	if err := validateCrawlPlanCanonical(prefixes); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(prefixes))
	for _, p := range prefixes {
		if _, dup := seen[p]; dup {
			return fmt.Errorf("crawl plan has duplicate prefix %q", p)
		}
		if p == indexsubstrate.RelativeRootScopePrefix && (mode == indexsubstrate.CrawlPlanModeLaneLocal || len(prefixes) > 1) {
			return fmt.Errorf("crawl plan reserves %q solely for a single-lane unscoped bucket-root build", indexsubstrate.RelativeRootScopePrefix)
		}
		seen[p] = struct{}{}
	}
	return nil
}

func validateCallerCrawlPlanCanonical(crawlPrefixes []string) error {
	if err := validateCrawlPlanCanonical(crawlPrefixes); err != nil {
		return err
	}
	for i, raw := range crawlPrefixes {
		if raw == indexsubstrate.RelativeRootScopePrefix {
			return fmt.Errorf("crawl prefix plan[%d] must not be the relative-root sentinel %q; omit CrawlPrefixes for an unscoped bucket-root build", i, indexsubstrate.RelativeRootScopePrefix)
		}
	}
	return nil
}

// validateCrawlPlanCanonical refuses a crawl-prefix plan entry whose bytes are
// not the exact provider-key prefix that drives LIST. Surrounding whitespace or
// a leading slash would let the coverage equality gate normalize a different
// string than the crawler observes, so a scoped build could attest complete
// coverage of a prefix it never listed and tombstone live parent rows.
func validateCrawlPlanCanonical(crawlPrefixes []string) error {
	for i, raw := range crawlPrefixes {
		if strings.TrimSpace(raw) == "" {
			return fmt.Errorf("crawl prefix plan[%d] is empty", i)
		}
		if raw != indexsubstrate.RelativeRootScopePrefix && strings.TrimRight(raw, " \t\r\n") != raw {
			return fmt.Errorf("crawl prefix plan[%d] has trailing whitespace; supply the exact provider-key prefix", i)
		}
	}
	return nil
}

// validateDurableObservationSelector refuses any durable build whose match or
// filter would observe fewer objects than its recorded plan attests complete.
// Coverage is destructive authority over verified-parent rows, and the sealed
// crawl plan is the observation universe recovery re-publishes against — so an
// exclude, non-default include, hidden inclusion, or post-list filter would make
// the plan a false record of what was observed and authorize tombstones over
// rows the run intentionally skipped. The check is unconditional (scoped and
// unscoped): an unscoped build stamps its base prefix as the plan, so the base
// prefix must genuinely be the complete observation universe. This mirrors the
// CLI adapter's faithful-coverage match gate at the engine seam; it intentionally
// narrows the Experimental library API — restrictive match/filter selection is
// no longer a durable-build surface.
func validateDurableObservationSelector(cfg Config) error {
	const reason = "coverage and the sealed crawl plan attest complete observation"
	if len(cfg.Match.Excludes) > 0 {
		return fmt.Errorf("a durable build does not support match excludes: %s", reason)
	}
	if cfg.Match.IncludeHidden {
		return fmt.Errorf("a durable build does not support include_hidden: %s", reason)
	}
	if !isDefaultObservationIncludes(cfg.Match.Includes) {
		return fmt.Errorf("a durable build supports only the default include: %s", reason)
	}
	if cfg.Filter != nil {
		return fmt.Errorf("a durable build does not support a post-list filter: %s", reason)
	}
	return nil
}

// isDefaultObservationIncludes reports whether includes is the unrestricted
// default (empty or a single "**"), the only match include compatible with a
// complete-coverage attestation over the crawl plan.
func isDefaultObservationIncludes(includes []string) bool {
	if len(includes) == 0 {
		return true
	}
	if len(includes) != 1 {
		return false
	}
	switch strings.TrimSpace(includes[0]) {
	case "", "**":
		return true
	default:
		return false
	}
}

func normalizeConfig(cfg Config) (Config, error) {
	if strings.TrimSpace(cfg.IndexSetID) == "" {
		return Config{}, fmt.Errorf("index_set_id is required")
	}
	if err := rejectCallerPriorRows(cfg.PriorRows); err != nil {
		return Config{}, err
	}
	if strings.TrimSpace(cfg.RunID) == "" {
		cfg.RunID = "run_" + uuid.NewString()
	}
	if strings.TrimSpace(cfg.BaseURI) == "" {
		return Config{}, fmt.Errorf("base_uri is required")
	}
	if cfg.Source.Provider == nil {
		return Config{}, fmt.Errorf("source provider is required")
	}
	if err := validatePaths(cfg.Paths); err != nil {
		return Config{}, err
	}
	// Coverage authorizes tombstones over verified-parent rows and the crawl
	// plan is the observation universe recovery re-publishes against, so both
	// must be faithful to what is actually observed — validated before any event,
	// sink, or crawl side effect. The effective plan is the explicit crawl
	// prefixes when scoped, or the full base prefix when unscoped; coverage must
	// equal it exactly (so an unscoped [base] stamp is truthful and Build/Retry
	// are symmetric), the plan bytes must be exactly what drives LIST, and the
	// observation selector must not reduce below the plan.
	basePrefix, err := basePrefixFromURI(cfg.BaseURI)
	if err != nil {
		return Config{}, err
	}
	if err := validateCallerCrawlPlanCanonical(cfg.CrawlPrefixes); err != nil {
		return Config{}, err
	}
	if err := validateDurableObservationSelector(cfg); err != nil {
		return Config{}, err
	}
	// Refuse an out-of-range lane count here, before any event, sink, or crawl
	// side effect, so an operator asking for more lanes than publication can stage
	// learns that instead of silently receiving fewer.
	if _, err := resolveMaxJournalLanes(cfg.MaxJournalLanes); err != nil {
		return Config{}, err
	}
	effectivePlan, err := journalCrawlPlan(basePrefix, cfg.CrawlPrefixes)
	if err != nil {
		return Config{}, err
	}
	if err := validateCoverageMatchesCrawlPlan(cfg.BaseURI, effectivePlan, cfg.Coverage); err != nil {
		return Config{}, err
	}
	cfg.IndexSetID = strings.TrimSpace(cfg.IndexSetID)
	cfg.RunID = strings.TrimSpace(cfg.RunID)
	cfg.BaseURI = strings.TrimSpace(cfg.BaseURI)
	cfg.Clock = normalizeClock(cfg.Clock)
	runStartedAt, err := resolveRunStartedAtUTC(cfg.RunStartedAt, cfg.Clock)
	if err != nil {
		return Config{}, err
	}
	cfg.RunStartedAt = runStartedAt
	if cfg.ManifestCreatedAt.IsZero() {
		cfg.ManifestCreatedAt = cfg.RunStartedAt
	}
	cfg.ManifestCreatedAt = cfg.ManifestCreatedAt.UTC()
	if cfg.TargetRowsPerSegment <= 0 {
		cfg.TargetRowsPerSegment = indexsubstrate.DefaultTargetRowsPerSegment
	}
	// Refuse an invalid explicit spill budget before any event, sink, or crawl
	// side effect (typed SpillMergeInvalidConfig); zero fields select defaults.
	if _, err := cfg.Spill.resolveBudget(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func normalizeRetryConfig(cfg RetryConfig) (RetryConfig, error) {
	if strings.TrimSpace(cfg.IndexSetID) == "" {
		return RetryConfig{}, fmt.Errorf("index_set_id is required")
	}
	if err := rejectCallerPriorRows(cfg.PriorRows); err != nil {
		return RetryConfig{}, err
	}
	if strings.TrimSpace(cfg.RunID) == "" {
		return RetryConfig{}, fmt.Errorf("run_id is required")
	}
	if len(cfg.JournalPaths) == 0 {
		return RetryConfig{}, fmt.Errorf("journal paths are required")
	}
	if err := validatePaths(cfg.Paths); err != nil {
		return RetryConfig{}, err
	}
	cfg.IndexSetID = strings.TrimSpace(cfg.IndexSetID)
	cfg.RunID = strings.TrimSpace(cfg.RunID)
	cfg.BaseURI = strings.TrimSpace(cfg.BaseURI)
	cfg.Clock = normalizeClock(cfg.Clock)
	runStartedAt, err := resolveRunStartedAtUTC(cfg.RunStartedAt, cfg.Clock)
	if err != nil {
		return RetryConfig{}, err
	}
	cfg.RunStartedAt = runStartedAt
	if cfg.ManifestCreatedAt.IsZero() {
		cfg.ManifestCreatedAt = cfg.RunStartedAt
	}
	cfg.ManifestCreatedAt = cfg.ManifestCreatedAt.UTC()
	if cfg.TargetRowsPerSegment <= 0 {
		cfg.TargetRowsPerSegment = indexsubstrate.DefaultTargetRowsPerSegment
	}
	// Refuse an invalid explicit spill budget before authority acquisition, the
	// provenance journal read, or any publish side effect; zero selects defaults.
	if _, err := cfg.Spill.resolveBudget(); err != nil {
		return RetryConfig{}, err
	}
	return cfg, nil
}

func normalizeClock(clock Clock) Clock {
	if clock != nil {
		return clock
	}
	return func() time.Time { return time.Now().UTC() }
}

// resolveRunStartedAtUTC defaults a zero run start to the clock, then refuses a
// non-UTC value (caller-supplied or clock-produced) on the raw input before any
// .UTC() laundering, so direct-library Build/Retry callers receive the
// authoritative-time contract before crawl or observation-sink mutation. The
// returned value is UTC-normalized.
func resolveRunStartedAtUTC(runStartedAt time.Time, clock Clock) (time.Time, error) {
	if runStartedAt.IsZero() {
		runStartedAt = clock()
	}
	if err := indexsubstrate.ValidateAuthoritativeRunStartedAt(runStartedAt); err != nil {
		return time.Time{}, err
	}
	return runStartedAt.UTC(), nil
}

func basePrefixFromURI(baseURI string) (string, error) {
	parsed, err := uri.ParseURI(baseURI)
	if err != nil {
		return "", err
	}
	if !parsed.IsPrefix() {
		return "", fmt.Errorf("base_uri must end with '/': %s", sanitizeURI(baseURI))
	}
	return parsed.Key, nil
}

func buildMatcher(basePrefix string, cfg MatchConfig) (*match.Matcher, error) {
	// durable-index/v0 A2 (enumerated_key_omitted): confirmed-complete durable
	// scopes are exact UTF-8 byte-prefix slices and never omit dot-prefixed
	// segments within an observed scope.
	matchCfg := match.Config{
		Includes:      prefixPatterns(basePrefix, cfg.Includes),
		Excludes:      prefixPatterns(basePrefix, cfg.Excludes),
		IncludeHidden: true,
	}
	if len(matchCfg.Includes) == 0 {
		matchCfg.Includes = []string{basePrefix + "**"}
	}
	return match.New(matchCfg)
}

func prefixPatterns(basePrefix string, patterns []string) []string {
	if basePrefix == "" {
		return append([]string(nil), patterns...)
	}
	if !strings.HasSuffix(basePrefix, "/") {
		basePrefix += "/"
	}
	out := make([]string, 0, len(patterns))
	for _, raw := range patterns {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		p = strings.TrimPrefix(p, "/")
		if strings.HasPrefix(p, basePrefix) {
			out = append(out, p)
			continue
		}
		out = append(out, basePrefix+p)
	}
	return out
}

func deriveRelKey(baseURI, fullKey string) string {
	parsed, err := uri.ParseURI(baseURI)
	if err != nil {
		return strings.TrimPrefix(fullKey, "/")
	}
	basePrefix := strings.TrimSuffix(parsed.Key, "/")
	if basePrefix == "" {
		return fullKey
	}
	if strings.HasPrefix(fullKey, basePrefix+"/") {
		return strings.TrimPrefix(fullKey, basePrefix+"/")
	}
	if strings.HasPrefix(fullKey, basePrefix) {
		return strings.TrimPrefix(strings.TrimPrefix(fullKey, basePrefix), "/")
	}
	return fullKey
}

func manifestSummary(manifest indexsubstrate.InternalManifest) ManifestSummary {
	var vcsMod *bool
	if manifest.GonimbusVCSModified != nil {
		v := *manifest.GonimbusVCSModified
		vcsMod = &v
	}
	out := ManifestSummary{
		GonimbusVersion:        manifest.GonimbusVersion,
		GonimbusCommit:         manifest.GonimbusCommit,
		GonimbusVCSModified:    vcsMod,
		DotSegmentPolicy:       manifest.DotSegmentPolicy,
		Rows:                   manifest.Counts.Rows,
		ActiveRows:             manifest.Counts.ActiveRows,
		Tombstones:             manifest.Counts.Tombstones,
		DistinctETags:          manifest.Counts.DistinctETags,
		RetainedUnobservedRows: manifest.Counts.RetainedUnobservedRows,
		DotSegmentRows:         manifest.Counts.DotSegmentRows,
		Segments:               make([]SegmentSummary, 0, len(manifest.Segments)),
	}
	if manifest.Lineage != nil {
		out.PlanDigest = manifest.Lineage.PlanDigest
		out.Admission = manifest.Lineage.Admission
	}
	for _, segment := range manifest.Segments {
		out.Segments = append(out.Segments, SegmentSummary{
			SegmentID:  segment.SegmentID,
			Path:       segment.Path,
			Rows:       segment.Rows,
			Tombstones: segment.Tombstones,
			Digest: Digest{
				Algorithm: segment.Digest.Algorithm,
				Hex:       segment.Digest.Hex,
			},
		})
	}
	return out
}

func toSubstrateCoverage(in []CoverageAttestation) []indexsubstrate.CoverageAttestation {
	out := make([]indexsubstrate.CoverageAttestation, 0, len(in))
	for _, entry := range in {
		out = append(out, indexsubstrate.CoverageAttestation{
			Scope:    toSubstrateScope(entry.Scope),
			Basis:    indexsubstrate.CoverageBasis(entry.Basis),
			Complete: entry.Complete,
			Gaps:     toSubstrateScopes(entry.Gaps),
		})
	}
	return out
}

func toSubstrateSegmentProgress(fn OnSegmentProgressFunc) indexsubstrate.OnSegmentProgressFunc {
	if fn == nil {
		return nil
	}
	return func(progress indexsubstrate.SegmentProgress) {
		fn(SegmentProgress{
			Segment:  progress.Segment,
			Total:    progress.Total,
			Rows:     progress.Rows,
			RowsDone: progress.RowsDone,
		})
	}
}

func toSubstrateScope(scope *Scope) *indexsubstrate.Scope {
	if scope == nil {
		return nil
	}
	return &indexsubstrate.Scope{Prefix: scope.Prefix, Window: toSubstrateWindow(scope.Window)}
}

func toSubstrateWindow(window *Window) *indexsubstrate.Window {
	if window == nil {
		return nil
	}
	return &indexsubstrate.Window{From: window.From, To: window.To}
}

func toSubstrateScopes(in []Scope) []indexsubstrate.Scope {
	out := make([]indexsubstrate.Scope, 0, len(in))
	for i := range in {
		out = append(out, *toSubstrateScope(&in[i]))
	}
	return out
}

func fromSubstrateRows(in []indexsubstrate.CurrentObjectRow) []ObjectState {
	out := make([]ObjectState, 0, len(in))
	for _, row := range in {
		out = append(out, ObjectState(row))
	}
	return out
}

func ensureDir(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return fmt.Errorf("create directory: %w", err)
	}
	return nil
}
