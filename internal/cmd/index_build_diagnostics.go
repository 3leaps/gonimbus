package cmd

import (
	"context"
	"time"

	"github.com/3leaps/gonimbus/pkg/crawler"
	"github.com/3leaps/gonimbus/pkg/indexbuild"
	"github.com/3leaps/gonimbus/pkg/provider"
)

// indexBuildMonotonicNow is the monotonic clock used by `index build` receipt
// diagnostics. Production uses crawler.DefaultMonotonicNow (which cannot move
// backward across wall-clock steps); tests may override it with a deterministic
// monotonic clock.
var indexBuildMonotonicNow crawler.MonotonicClock = crawler.DefaultMonotonicNow

// indexBuildDiagnosticsRecord carries metadata-only timing and provider listing
// diagnostics attached to a committed gonimbus.index.build_result.v1 receipt.
// No provider name, URI, bucket, prefix, key, endpoint, or credential detail
// may appear here.
type indexBuildDiagnosticsRecord struct {
	ElapsedMS int64                           `json:"elapsed_ms"`
	Phases    indexBuildPhasesRecord          `json:"phases"`
	List      *indexBuildListStatsRecord      `json:"list,omitempty"`
	Discovery *indexBuildDiscoveryStatsRecord `json:"discovery,omitempty"`
}

// indexBuildPhasesRecord holds exclusive wall-time phase durations in integer
// milliseconds derived from a single monotonic origin. Applicable phases always
// appear (including 0); phases that do not apply to the build format are omitted.
type indexBuildPhasesRecord struct {
	PrepareSetupMS      *int64 `json:"prepare_setup_ms,omitempty"`
	PrepareDiscoveryMS  *int64 `json:"prepare_discovery_ms,omitempty"`
	CrawlMS             *int64 `json:"crawl_ms,omitempty"`
	JournalSealMS       *int64 `json:"journal_seal_ms,omitempty"`
	CompactAndPublishMS *int64 `json:"compact_and_publish_ms,omitempty"`
	VerifyMS            *int64 `json:"verify_ms,omitempty"`
	FinalizeMS          *int64 `json:"finalize_ms,omitempty"`
}

// indexBuildListStatsRecord reports run-global crawler provider.List metrics.
type indexBuildListStatsRecord struct {
	Calls            int64                    `json:"calls"`
	ThrottledCalls   int64                    `json:"throttled_calls"`
	LatencyMS        *indexBuildLatencyRecord `json:"latency_ms,omitempty"`
	ConcurrencyLimit *int                     `json:"concurrency_limit,omitempty"`
	PeakInFlight     int                      `json:"peak_in_flight"`
	InFlightMS       int64                    `json:"in_flight_ms"`
}

// indexBuildDiscoveryStatsRecord reports scope discovery ListCommonPrefixes
// metrics separately from crawler List calls.
type indexBuildDiscoveryStatsRecord struct {
	Calls          int64                    `json:"calls"`
	ThrottledCalls int64                    `json:"throttled_calls"`
	LatencyMS      *indexBuildLatencyRecord `json:"latency_ms,omitempty"`
}

// indexBuildLatencyRecord holds integer-millisecond latency quantiles over
// completed logical provider calls.
type indexBuildLatencyRecord struct {
	P50 int64 `json:"p50"`
	P95 int64 `json:"p95"`
	Max int64 `json:"max"`
}

// observingPrefixLister wraps a provider.PrefixLister so scope compilation
// ListCommonPrefixes calls are measured separately from crawler List calls
// without altering discovery behavior or errors.
type observingPrefixLister struct {
	inner provider.PrefixLister
	stats *crawler.ListStatsCollector
}

func (o *observingPrefixLister) ListCommonPrefixes(ctx context.Context, opts provider.ListCommonPrefixesOptions) (*provider.ListCommonPrefixesResult, error) {
	start := o.stats.BeginCall()
	res, err := o.inner.ListCommonPrefixes(ctx, opts)
	o.stats.EndCall(start, err)
	return res, err
}

// indexBuildTimeline records exclusive monotonic phase boundaries from command
// entry through terminal decision (excluding receipt delivery) and collects
// separate discovery and crawler listing statistics.
type indexBuildTimeline struct {
	clock crawler.MonotonicClock

	start time.Duration

	hasDiscovery   bool
	discoveryStart time.Duration
	discoveryEnd   time.Duration
	discoveryStats *crawler.ListStatsCollector

	// Engine diagnostics (durable and both paths).
	engineDiag *indexbuild.BuildDiagnostics

	// Verification boundary (both path only).
	hasVerify bool
	verifyEnd time.Duration

	// SQLite-only crawl boundaries and list stats.
	hasSQLiteCrawl bool
	crawlStart     time.Duration
	crawlEnd       time.Duration
	sqliteList     *crawler.ListStats
}

func newIndexBuildTimeline(clock crawler.MonotonicClock) *indexBuildTimeline {
	if clock == nil {
		clock = crawler.DefaultMonotonicNow
	}
	return &indexBuildTimeline{
		clock: clock,
		start: clock(),
	}
}

func (t *indexBuildTimeline) now() time.Duration {
	if t == nil || t.clock == nil {
		return crawler.DefaultMonotonicNow()
	}
	return t.clock()
}

func (t *indexBuildTimeline) clockFunc() crawler.MonotonicClock {
	if t == nil {
		return nil
	}
	return t.now
}

func (t *indexBuildTimeline) beginDiscovery(usesPrefixLister bool) *crawler.ListStatsCollector {
	if t == nil {
		return nil
	}
	t.hasDiscovery = true
	t.discoveryStart = t.now()
	if usesPrefixLister {
		t.discoveryStats = crawler.NewListStatsCollector(0, t.clock)
	}
	return t.discoveryStats
}

func (t *indexBuildTimeline) endDiscovery() {
	if t == nil {
		return
	}
	t.discoveryEnd = t.now()
}

func (t *indexBuildTimeline) recordEngineDiagnostics(diag *indexbuild.BuildDiagnostics) {
	if t == nil {
		return
	}
	t.engineDiag = diag
}

func (t *indexBuildTimeline) recordVerifyEnd() {
	if t == nil {
		return
	}
	t.hasVerify = true
	t.verifyEnd = t.now()
}

func (t *indexBuildTimeline) beginSQLiteCrawl() {
	if t == nil {
		return
	}
	t.hasSQLiteCrawl = true
	t.crawlStart = t.now()
}

func (t *indexBuildTimeline) endSQLiteCrawl(stats crawler.ListStats) {
	if t == nil {
		return
	}
	t.crawlEnd = t.now()
	cp := stats
	t.sqliteList = &cp
}

func clampedDuration(end, start time.Duration) time.Duration {
	if end <= start {
		return 0
	}
	return end - start
}

func toLatencyRecord(s *crawler.LatencySummary) *indexBuildLatencyRecord {
	if s == nil {
		return nil
	}
	return &indexBuildLatencyRecord{P50: s.P50, P95: s.P95, Max: s.Max}
}

func toListStatsRecord(s *crawler.ListStats) *indexBuildListStatsRecord {
	if s == nil {
		return nil
	}
	var limitCopy *int
	if s.ConcurrencyLimit != nil {
		v := *s.ConcurrencyLimit
		limitCopy = &v
	}
	return &indexBuildListStatsRecord{
		Calls:            s.Calls,
		ThrottledCalls:   s.ThrottledCalls,
		LatencyMS:        toLatencyRecord(s.LatencyMS),
		ConcurrencyLimit: limitCopy,
		PeakInFlight:     s.PeakInFlight,
		InFlightMS:       s.InFlightMS,
	}
}

func toDiscoveryStatsRecord(c *crawler.ListStatsCollector) *indexBuildDiscoveryStatsRecord {
	if c == nil {
		return nil
	}
	snap := c.Snapshot()
	if snap.Calls == 0 {
		return nil
	}
	return &indexBuildDiscoveryStatsRecord{
		Calls:          snap.Calls,
		ThrottledCalls: snap.ThrottledCalls,
		LatencyMS:      toLatencyRecord(snap.LatencyMS),
	}
}

// finalize builds the immutable receipt diagnostics at the terminal decision
// boundary (before JSON receipt delivery). Every nanosecond of [start, end] is
// assigned to exactly one exclusive phase.
func (t *indexBuildTimeline) finalize(format string) *indexBuildDiagnosticsRecord {
	if t == nil {
		return nil
	}
	terminal := t.now()
	elapsed := clampedDuration(terminal, t.start)

	var phases indexBuildPhasesRecord
	var listRec *indexBuildListStatsRecord

	var discoveryDur time.Duration
	if t.hasDiscovery {
		discoveryDur = clampedDuration(t.discoveryEnd, t.discoveryStart)
	}

	switch format {
	case "durable", "both":
		if t.engineDiag != nil {
			marks := t.engineDiag.Marks
			var setupDur time.Duration
			if t.hasDiscovery {
				// [start .. discoveryStart] + [discoveryEnd .. marks.CrawlStart]
				setupDur = clampedDuration(t.discoveryStart, t.start) + clampedDuration(marks.CrawlStart, t.discoveryEnd)
			} else {
				setupDur = clampedDuration(marks.CrawlStart, t.start)
			}
			crawlDur := clampedDuration(marks.CrawlEnd, marks.CrawlStart)
			sealDur := clampedDuration(marks.SealEnd, marks.CrawlEnd)
			pubDur := clampedDuration(marks.End, marks.SealEnd)

			phases.PrepareSetupMS = int64Ptr(setupDur.Milliseconds())
			phases.PrepareDiscoveryMS = int64Ptr(discoveryDur.Milliseconds())
			phases.CrawlMS = int64Ptr(crawlDur.Milliseconds())
			phases.JournalSealMS = int64Ptr(sealDur.Milliseconds())
			phases.CompactAndPublishMS = int64Ptr(pubDur.Milliseconds())

			if format == "both" {
				verifyEnd := marks.End
				if t.hasVerify {
					verifyEnd = t.verifyEnd
				}
				verifyDur := clampedDuration(verifyEnd, marks.End)
				finalizeDur := clampedDuration(terminal, verifyEnd)
				phases.VerifyMS = int64Ptr(verifyDur.Milliseconds())
				phases.FinalizeMS = int64Ptr(finalizeDur.Milliseconds())
			} else {
				finalizeDur := clampedDuration(terminal, marks.End)
				phases.FinalizeMS = int64Ptr(finalizeDur.Milliseconds())
			}
			listRec = toListStatsRecord(t.engineDiag.List)
		}
	case "sqlite":
		var setupDur, crawlDur, finalizeDur time.Duration
		if t.hasSQLiteCrawl {
			if t.hasDiscovery {
				setupDur = clampedDuration(t.discoveryStart, t.start) + clampedDuration(t.crawlStart, t.discoveryEnd)
			} else {
				setupDur = clampedDuration(t.crawlStart, t.start)
			}
			crawlDur = clampedDuration(t.crawlEnd, t.crawlStart)
			finalizeDur = clampedDuration(terminal, t.crawlEnd)
		} else {
			setupDur = elapsed
		}
		phases.PrepareSetupMS = int64Ptr(setupDur.Milliseconds())
		phases.PrepareDiscoveryMS = int64Ptr(discoveryDur.Milliseconds())
		phases.CrawlMS = int64Ptr(crawlDur.Milliseconds())
		phases.FinalizeMS = int64Ptr(finalizeDur.Milliseconds())
		listRec = toListStatsRecord(t.sqliteList)
	}

	return &indexBuildDiagnosticsRecord{
		ElapsedMS: elapsed.Milliseconds(),
		Phases:    phases,
		List:      listRec,
		Discovery: toDiscoveryStatsRecord(t.discoveryStats),
	}
}
