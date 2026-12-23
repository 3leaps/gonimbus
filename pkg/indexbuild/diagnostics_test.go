package indexbuild

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/crawler"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/provider"
)

type diagClockSink struct {
	onClose func()
}

func (s *diagClockSink) WriteObject(context.Context, *output.ObjectRecord) error       { return nil }
func (s *diagClockSink) WritePrefix(context.Context, *output.PrefixRecord) error       { return nil }
func (s *diagClockSink) WriteSkip(context.Context, *output.SkipRecord) error           { return nil }
func (s *diagClockSink) WriteProgress(context.Context, *output.ProgressRecord) error   { return nil }
func (s *diagClockSink) WriteSummary(context.Context, *output.SummaryRecord) error     { return nil }
func (s *diagClockSink) WriteError(context.Context, *output.ErrorRecord) error         { return nil }
func (s *diagClockSink) WriteTransfer(context.Context, *output.TransferRecord) error   { return nil }
func (s *diagClockSink) WritePreflight(context.Context, *output.PreflightRecord) error { return nil }
func (s *diagClockSink) WriteAny(context.Context, string, any) error                   { return nil }
func (s *diagClockSink) Close() error {
	if s.onClose != nil {
		s.onClose()
	}
	return nil
}

type diagEventSinkFunc func(context.Context, Event) error

func (f diagEventSinkFunc) OnEvent(ctx context.Context, ev Event) error { return f(ctx, ev) }

type diagFakeProvider struct {
	pages  map[string][]provider.ObjectSummary
	onList func(prefix string)
}

func (p *diagFakeProvider) List(_ context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	if p.onList != nil {
		p.onList(opts.Prefix)
	}
	return &provider.ListResult{Objects: p.pages[opts.Prefix]}, nil
}

func (p *diagFakeProvider) Head(context.Context, string) (*provider.ObjectMeta, error) {
	return nil, provider.ErrNotFound
}

func (p *diagFakeProvider) Close() error { return nil }

func TestBuildAndRetryDiagnostics_MonotonicPhasesAndPublishOnlyRecovery(t *testing.T) {
	// Fake monotonic clock that advances deterministically on each read + on
	// provider.List calls so exclusive phase reconciliation is exact.
	var mono atomic.Int64
	clock := func() time.Duration {
		return time.Duration(mono.Add(int64(10 * time.Millisecond)))
	}

	root := t.TempDir()
	segmentRoot := filepath.Join(root, "segments")
	runDir := filepath.Join(segmentRoot, "runs", "run_diag_1")
	journalDir := filepath.Join(root, "journals", "run_diag_1")

	now := time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)
	prov := &diagFakeProvider{
		pages: map[string][]provider.ObjectSummary{
			"data/a/": {{Key: "data/a/1.txt", Size: 10, ETag: `"e1"`, LastModified: now}},
			"data/b/": {{Key: "data/b/2.txt", Size: 20, ETag: `"e2"`, LastModified: now}},
		},
		onList: func(_ string) {
			mono.Add(int64(40 * time.Millisecond))
		},
	}

	cfg := Config{
		IndexSetID:      "idx_diag_set_1",
		RunID:           "run_diag_1",
		BaseURI:         "s3://synthetic-bucket/data/",
		Source:          Source{Provider: prov, ProviderName: "s3"},
		Crawl:           crawler.Config{Concurrency: 4},
		MaxJournalLanes: 2,
		CrawlPrefixes:   []string{"data/a/", "data/b/"},
		ObservationSinks: []output.Writer{
			&diagClockSink{onClose: func() {
				mono.Add(int64(200 * time.Millisecond))
			}},
		},
		OnSegmentProgress: func(SegmentProgress) {
			mono.Add(int64(400 * time.Millisecond))
		},
		Paths: PathConfig{
			JournalDir:   journalDir,
			SegmentDir:   runDir,
			ManifestPath: filepath.Join(runDir, "manifest.json"),
			CompletePath: filepath.Join(runDir, "complete.json"),
			LatestPath:   filepath.Join(segmentRoot, "latest.json"),
		},
		Coverage: []CoverageAttestation{
			{Scope: &Scope{Prefix: "data/a/"}, Basis: CoverageBasisConfirmed, Complete: true},
			{Scope: &Scope{Prefix: "data/b/"}, Basis: CoverageBasisConfirmed, Complete: true},
		},
		RunStartedAt:       now,
		ManifestCreatedAt:  now,
		Clock:              func() time.Time { return now },
		CollectDiagnostics: true,
		MonotonicClock:     clock,
	}

	sum, err := NewRunner(cfg).Build(context.Background())
	require.NoError(t, err)
	require.NotNil(t, sum.Diagnostics)
	require.NotNil(t, sum.Diagnostics.Phases.Prepare)
	require.NotNil(t, sum.Diagnostics.Phases.Crawl)
	require.NotNil(t, sum.Diagnostics.Phases.JournalSeal)
	require.NotNil(t, sum.Diagnostics.Phases.CompactAndPublish)

	// Distinct injected phase delays stay in their own phase (journal_seal >= 200ms,
	// compact_and_publish >= 400ms, crawl < 200ms).
	require.GreaterOrEqual(t, *sum.Diagnostics.Phases.JournalSeal, 200*time.Millisecond)
	require.GreaterOrEqual(t, *sum.Diagnostics.Phases.CompactAndPublish, 400*time.Millisecond)
	require.Less(t, *sum.Diagnostics.Phases.Crawl, 200*time.Millisecond)

	// Exclusive phases sum EXACTLY to Elapsed and match Marks boundaries exactly.
	phaseSum := *sum.Diagnostics.Phases.Prepare +
		*sum.Diagnostics.Phases.Crawl +
		*sum.Diagnostics.Phases.JournalSeal +
		*sum.Diagnostics.Phases.CompactAndPublish
	require.Equal(t, sum.Diagnostics.Elapsed, phaseSum, "exclusive engine phases must reconcile exactly to elapsed")
	require.Greater(t, *sum.Diagnostics.Phases.Prepare, time.Duration(0))
	require.Greater(t, *sum.Diagnostics.Phases.Crawl, time.Duration(0))
	m := sum.Diagnostics.Marks
	require.True(t, m.Start < m.CrawlStart && m.CrawlStart < m.CrawlEnd && m.CrawlEnd < m.SealEnd && m.SealEnd == m.PublishStart && m.PublishStart < m.End)
	require.Equal(t, *sum.Diagnostics.Phases.Prepare, m.CrawlStart-m.Start)
	require.Equal(t, *sum.Diagnostics.Phases.Crawl, m.CrawlEnd-m.CrawlStart)
	require.Equal(t, *sum.Diagnostics.Phases.JournalSeal, m.SealEnd-m.CrawlEnd)
	require.Equal(t, *sum.Diagnostics.Phases.CompactAndPublish, m.End-m.SealEnd)
	require.Equal(t, sum.Diagnostics.Elapsed, m.End-m.Start)

	require.NotNil(t, sum.Diagnostics.List)
	require.Equal(t, int64(2), sum.Diagnostics.List.Calls)
	require.Equal(t, int64(0), sum.Diagnostics.List.ThrottledCalls)
	require.NotNil(t, sum.Diagnostics.List.ConcurrencyLimit)
	require.Equal(t, 4, *sum.Diagnostics.List.ConcurrencyLimit, "concurrency_limit must reflect crawl concurrency, not lane count")
	require.LessOrEqual(t, sum.Diagnostics.List.PeakInFlight, 4)
	require.NotNil(t, sum.Diagnostics.List.LatencyMS)
	require.GreaterOrEqual(t, sum.Diagnostics.List.LatencyMS.Max, int64(40))

	// Acceptance case 3: publish-only recovery via Retry shows ZERO listing work,
	// omits Crawl/JournalSeal/LatencyMS/ConcurrencyLimit, and reconciles Prepare + CompactAndPublish.
	retrySum, err := Retry(context.Background(), RetryConfig{
		IndexSetID:         "idx_diag_set_1",
		RunID:              "run_diag_1",
		BaseURI:            "s3://synthetic-bucket/data/",
		JournalPaths:       sum.JournalPaths,
		Paths:              cfg.Paths,
		Coverage:           cfg.Coverage,
		RunStartedAt:       now,
		ManifestCreatedAt:  now,
		Clock:              func() time.Time { return now },
		CollectDiagnostics: true,
		MonotonicClock:     clock,
	})
	require.NoError(t, err)
	require.NotNil(t, retrySum.Diagnostics)
	require.NotNil(t, retrySum.Diagnostics.Phases.Prepare)
	require.NotNil(t, retrySum.Diagnostics.Phases.CompactAndPublish)
	require.Nil(t, retrySum.Diagnostics.Phases.Crawl, "publish-only retry must omit crawl phase")
	require.Nil(t, retrySum.Diagnostics.Phases.JournalSeal, "publish-only retry must omit journal_seal phase")
	require.Greater(t, *retrySum.Diagnostics.Phases.Prepare, time.Duration(0), "retry prepare span must be measured")
	require.Greater(t, *retrySum.Diagnostics.Phases.CompactAndPublish, time.Duration(0))
	require.Equal(t, retrySum.Diagnostics.Elapsed, *retrySum.Diagnostics.Phases.Prepare+*retrySum.Diagnostics.Phases.CompactAndPublish)
	rm := retrySum.Diagnostics.Marks
	require.True(t, rm.Start < rm.PublishStart && rm.PublishStart < rm.End)
	require.Equal(t, *retrySum.Diagnostics.Phases.Prepare, rm.PublishStart-rm.Start)
	require.Equal(t, *retrySum.Diagnostics.Phases.CompactAndPublish, rm.End-rm.PublishStart)
	require.Equal(t, retrySum.Diagnostics.Elapsed, rm.End-rm.Start)
	require.NotNil(t, retrySum.Diagnostics.List)
	require.Equal(t, int64(0), retrySum.Diagnostics.List.Calls)
	require.Nil(t, retrySum.Diagnostics.List.LatencyMS, "zero calls must omit latency_ms")
	require.Nil(t, retrySum.Diagnostics.List.ConcurrencyLimit, "publish-only recovery must omit concurrency_limit")
}

func TestBuildAndRetryDiagnostics_DisabledByDefaultZeroClockReads(t *testing.T) {
	var clockReads atomic.Int64
	clock := func() time.Duration {
		clockReads.Add(1)
		return time.Second
	}

	root := t.TempDir()
	segmentRoot := filepath.Join(root, "segments")
	runDir := filepath.Join(segmentRoot, "runs", "run_diag_off")
	journalDir := filepath.Join(root, "journals", "run_diag_off")

	now := time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)
	prov := &diagFakeProvider{
		pages: map[string][]provider.ObjectSummary{
			"data/a/": {{Key: "data/a/1.txt", Size: 10, ETag: `"e1"`, LastModified: now}},
		},
	}

	cfg := Config{
		IndexSetID:      "idx_diag_set_off",
		RunID:           "run_diag_off",
		BaseURI:         "s3://synthetic-bucket/data/",
		Source:          Source{Provider: prov, ProviderName: "s3"},
		Crawl:           crawler.Config{Concurrency: 1},
		MaxJournalLanes: 1,
		CrawlPrefixes:   []string{"data/a/"},
		Paths: PathConfig{
			JournalDir:   journalDir,
			SegmentDir:   runDir,
			ManifestPath: filepath.Join(runDir, "manifest.json"),
			CompletePath: filepath.Join(runDir, "complete.json"),
			LatestPath:   filepath.Join(segmentRoot, "latest.json"),
		},
		Coverage: []CoverageAttestation{
			{Scope: &Scope{Prefix: "data/a/"}, Basis: CoverageBasisConfirmed, Complete: true},
		},
		RunStartedAt:      now,
		ManifestCreatedAt: now,
		Clock:             func() time.Time { return now },
		MonotonicClock:    clock,
	}

	sum, err := NewRunner(cfg).Build(context.Background())
	require.NoError(t, err)
	require.Nil(t, sum.Diagnostics, "Build must not collect Diagnostics unless CollectDiagnostics is enabled")
	require.Equal(t, int64(0), clockReads.Load(), "Build must not read monotonic clock when CollectDiagnostics is false")

	retrySum, err := Retry(context.Background(), RetryConfig{
		IndexSetID:        "idx_diag_set_off",
		RunID:             "run_diag_off",
		BaseURI:           "s3://synthetic-bucket/data/",
		JournalPaths:      sum.JournalPaths,
		Paths:             cfg.Paths,
		Coverage:          cfg.Coverage,
		RunStartedAt:      now,
		ManifestCreatedAt: now,
		Clock:             func() time.Time { return now },
		MonotonicClock:    clock,
	})
	require.NoError(t, err)
	require.Nil(t, retrySum.Diagnostics, "Retry must not collect Diagnostics unless CollectDiagnostics is enabled")
	require.Equal(t, int64(0), clockReads.Load(), "Retry must not read monotonic clock when CollectDiagnostics is false")

	// Clock-independent check on runCrawlLanes: with collectDiagnostics=false and
	// monoNow=nil (default fallback clock), runCrawlLanes must still leave listStats
	// nil and all timing marks zero.
	laneJournalDir := filepath.Join(root, "journals-lane-off")
	laneCfg := cfg
	laneCfg.Paths.JournalDir = laneJournalDir
	matcher, err := buildMatcher("data/", laneCfg.Match)
	require.NoError(t, err)
	journalPlan, err := journalCrawlPlan("data/", laneCfg.CrawlPrefixes)
	require.NoError(t, err)
	laneRes, err := runCrawlLanes(context.Background(), crawlLanesConfig{
		build:              laneCfg,
		basePrefix:         "data/",
		matcher:            matcher,
		crawl:              crawler.DefaultConfig(),
		maxLanes:           1,
		journalPlan:        journalPlan,
		prefixes:           laneCfg.CrawlPrefixes,
		collectDiagnostics: false,
		monoNow:            nil,
	})
	require.NoError(t, err)
	require.Nil(t, laneRes.listStats, "runCrawlLanes must not populate listStats when collectDiagnostics is false")
	require.Zero(t, laneRes.crawlStart)
	require.Zero(t, laneRes.crawlEnd)
	require.Zero(t, laneRes.sealEnd)
}

func TestRetry_PreservesPopulatedSummaryOnPostPublishEventError(t *testing.T) {
	root := t.TempDir()
	segmentRoot := filepath.Join(root, "segments")
	runDir := filepath.Join(segmentRoot, "runs", "run_diag_sink_err")
	journalDir := filepath.Join(root, "journals", "run_diag_sink_err")

	now := time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)
	prov := &diagFakeProvider{
		pages: map[string][]provider.ObjectSummary{
			"data/a/": {{Key: "data/a/1.txt", Size: 10, ETag: `"e1"`, LastModified: now}},
		},
	}

	cfg := Config{
		IndexSetID:      "idx_diag_set_sink_err",
		RunID:           "run_diag_sink_err",
		BaseURI:         "s3://synthetic-bucket/data/",
		Source:          Source{Provider: prov, ProviderName: "s3"},
		Crawl:           crawler.Config{Concurrency: 1},
		MaxJournalLanes: 1,
		CrawlPrefixes:   []string{"data/a/"},
		Paths: PathConfig{
			JournalDir:   journalDir,
			SegmentDir:   runDir,
			ManifestPath: filepath.Join(runDir, "manifest.json"),
			CompletePath: filepath.Join(runDir, "complete.json"),
			LatestPath:   filepath.Join(segmentRoot, "latest.json"),
		},
		Coverage: []CoverageAttestation{
			{Scope: &Scope{Prefix: "data/a/"}, Basis: CoverageBasisConfirmed, Complete: true},
		},
		RunStartedAt:      now,
		ManifestCreatedAt: now,
		Clock:             func() time.Time { return now },
	}
	sum, err := NewRunner(cfg).Build(context.Background())
	require.NoError(t, err)

	sinkErr := errors.New("synthetic publish event sink failure")
	retrySum, err := Retry(context.Background(), RetryConfig{
		IndexSetID:         cfg.IndexSetID,
		RunID:              cfg.RunID,
		BaseURI:            cfg.BaseURI,
		JournalPaths:       sum.JournalPaths,
		Paths:              cfg.Paths,
		Coverage:           cfg.Coverage,
		RunStartedAt:       now,
		ManifestCreatedAt:  now,
		Clock:              func() time.Time { return now },
		CollectDiagnostics: true,
		Events: diagEventSinkFunc(func(_ context.Context, ev Event) error {
			if ev.Type == EventTypeSnapshotPublished {
				return sinkErr
			}
			return nil
		}),
	})
	require.ErrorIs(t, err, sinkErr)
	require.Equal(t, cfg.RunID, retrySum.RunID, "Retry must preserve populated Summary on post-publish event error")
	require.NotEmpty(t, retrySum.ManifestSHA256, "Retry must preserve ManifestSHA256 on post-publish event error")
	require.Nil(t, retrySum.Diagnostics, "Diagnostics must only be attached on error-free Retry return")
}
