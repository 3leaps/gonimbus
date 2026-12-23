package crawler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/match"
	"github.com/3leaps/gonimbus/pkg/provider"
)

func TestLatencyHistogram_BoundsAndQuantiles(t *testing.T) {
	var empty latencyHistogram
	require.Nil(t, empty.summary(), "unobserved histogram must return nil Summary, not zero")

	// Shared histogram across 9 fast calls at 10ms and 1 slow call at 1500ms:
	// nearest-rank p50=10ms, p95=1500ms (bucket upper capped at exact max), max=1500ms.
	var h latencyHistogram
	for i := 0; i < 9; i++ {
		h.observe(10 * time.Millisecond)
	}
	h.observe(1500 * time.Millisecond)
	s := h.summary()
	require.NotNil(t, s)
	require.Equal(t, int64(10), s.P50)
	require.Equal(t, int64(1500), s.P95)
	require.Equal(t, int64(1500), s.Max)

	// Negative durations clamp to 0 without panicking or going backward.
	var neg latencyHistogram
	neg.observe(-50 * time.Millisecond)
	ns := neg.summary()
	require.NotNil(t, ns)
	require.Equal(t, int64(0), ns.P50)
	require.Equal(t, int64(0), ns.P95)
	require.Equal(t, int64(0), ns.Max)

	// Overflow tier (>= 600s) preserves exact max even alongside fast calls
	// (9 fast + 1 overflow = 10 calls; ceil(0.95*10) = 10 lands in overflow tier).
	var huge latencyHistogram
	for i := 0; i < 9; i++ {
		huge.observe(10 * time.Millisecond)
	}
	huge.observe(750 * time.Second)
	hs := huge.summary()
	require.NotNil(t, hs)
	require.Equal(t, int64(10), hs.P50)
	require.Equal(t, int64(750000), hs.Max)
	require.Equal(t, int64(750000), hs.P95)

	// 100-999ms tier reports bucket upper bound (ending in 9) and tracks max
	// past the first observation with p95 < max.
	var mid latencyHistogram
	for i := 0; i < 19; i++ {
		mid.observe(180 * time.Millisecond)
	}
	mid.observe(500 * time.Millisecond)
	ms := mid.summary()
	require.NotNil(t, ms)
	require.Equal(t, int64(189), ms.P50, "180ms lands in [180..189]ms bucket")
	require.Equal(t, int64(189), ms.P95, "19th of 20 observations lands in [180..189]ms bucket")
	require.Equal(t, int64(500), ms.Max, "max tracks past the first observation and stays distinct from p95")
}

func TestListStatsCollector_OverlappingInFlightAndNonMonotonicGuard(t *testing.T) {
	var now atomic.Int64
	clock := func() time.Duration { return time.Duration(now.Load()) }
	col := NewListStatsCollector(2, clock)

	// Call 1 starts at 100ms, Call 2 starts at 150ms (overlap), Call 1 ends at 250ms (150ms),
	// Call 2 ends at 300ms (150ms). Total active wall span is [100ms..300ms] = 200ms
	// (strictly less than 150 + 150 = 300ms sum of individual latencies!).
	now.Store(int64(100 * time.Millisecond))
	s1 := col.BeginCall()
	now.Store(int64(150 * time.Millisecond))
	s2 := col.BeginCall()
	now.Store(int64(250 * time.Millisecond))
	col.EndCall(s1, nil)
	now.Store(int64(300 * time.Millisecond))
	col.EndCall(s2, nil)

	snap := col.Snapshot()
	require.Equal(t, int64(2), snap.Calls)
	require.Equal(t, int64(0), snap.ThrottledCalls)
	require.NotNil(t, snap.ConcurrencyLimit)
	require.Equal(t, 2, *snap.ConcurrencyLimit)
	require.Equal(t, 2, snap.PeakInFlight)
	require.Equal(t, int64(200), snap.InFlightMS, "overlapping calls must count wall overlap once")
	require.NotNil(t, snap.LatencyMS)
	require.Equal(t, int64(150), snap.LatencyMS.P50)
	require.Equal(t, int64(150), snap.LatencyMS.P95)
	require.Equal(t, int64(150), snap.LatencyMS.Max)

	// Non-throttle error increments calls and records latency while leaving
	// throttled_calls unchanged at 0.
	now.Store(int64(400 * time.Millisecond))
	s3 := col.BeginCall()
	now.Store(int64(720 * time.Millisecond))
	col.EndCall(s3, &provider.ProviderError{Op: "List", Provider: provider.ProviderS3, Err: provider.ErrAccessDenied})

	snapErr := col.Snapshot()
	require.Equal(t, int64(3), snapErr.Calls)
	require.Equal(t, int64(0), snapErr.ThrottledCalls, "non-throttle error must not increment throttled_calls")
	require.NotNil(t, snapErr.LatencyMS)
	require.Equal(t, int64(320), snapErr.LatencyMS.Max, "failed call latency must be recorded in histogram")
}

type statsTestProvider struct {
	pages   map[string][]*provider.ListResult
	errByP  map[string]error
	onList  func(prefix string)
	callsMu sync.Mutex
	calls   map[string]int
}

func (p *statsTestProvider) List(_ context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	if p.onList != nil {
		p.onList(opts.Prefix)
	}
	p.callsMu.Lock()
	if p.calls == nil {
		p.calls = map[string]int{}
	}
	idx := p.calls[opts.Prefix]
	p.calls[opts.Prefix]++
	p.callsMu.Unlock()

	if err, ok := p.errByP[opts.Prefix]; ok {
		return nil, err
	}
	seq := p.pages[opts.Prefix]
	if idx < len(seq) {
		return seq[idx], nil
	}
	return &provider.ListResult{}, nil
}

func (p *statsTestProvider) Head(context.Context, string) (*provider.ObjectMeta, error) {
	return nil, provider.ErrNotFound
}
func (p *statsTestProvider) Close() error { return nil }

func TestCrawlerListStats_OverlappingFilteredPrefixesEmptyPagesAndRateLimitExcluded(t *testing.T) {
	// Acceptance case 2:
	// Two overlapping prefixes ("keep/" and "drop/"); filter drops ALL objects
	// from "drop/" (which also has an empty page!). Both prefixes' page calls
	// must be counted, peak_in_flight <= concurrency_limit, and rate-limit wait
	// stays outside provider.List latency.
	startedBoth := make(chan struct{})
	var active atomic.Int32
	var releaseGate sync.Once
	var fakeNow atomic.Int64
	clock := func() time.Duration { return time.Duration(fakeNow.Load()) }

	prov := &statsTestProvider{
		pages: map[string][]*provider.ListResult{
			"keep/": {
				{
					Objects:           []provider.ObjectSummary{{Key: "keep/a.parquet", Size: 10}},
					IsTruncated:       true,
					ContinuationToken: "t1",
				},
				{
					Objects:     []provider.ObjectSummary{{Key: "keep/b.parquet", Size: 20}},
					IsTruncated: false,
				},
			},
			"drop/": {
				{
					Objects:           nil, // Empty page must still be counted!
					IsTruncated:       true,
					ContinuationToken: "d1",
				},
				{
					Objects:     []provider.ObjectSummary{{Key: "drop/ignored.txt", Size: 5}},
					IsTruncated: false,
				},
			},
		},
		onList: func(_ string) {
			if active.Add(1) == 2 {
				releaseGate.Do(func() { close(startedBoth) })
			}
			select {
			case <-startedBoth:
			case <-time.After(2 * time.Second):
			}
			fakeNow.Add(int64(25 * time.Millisecond))
		},
	}

	m, err := match.New(match.Config{Includes: []string{"keep/*.parquet"}})
	require.NoError(t, err)

	budget := NewRequestBudget(2, 0)
	stats := NewListStatsCollector(budget.Concurrency(), clock)
	c := New(prov, m, &mockWriter{}, "job-stats", Config{Concurrency: 2}).
		WithRequestBudget(budget).
		WithListStats(stats).
		WithPrefixes([]string{"keep/", "drop/"})

	sum, err := c.Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(2), sum.ObjectsMatched, "only keep/*.parquet matches")
	require.NotNil(t, sum.ListStats)
	require.Equal(t, int64(4), sum.ListStats.Calls, "all 4 page calls across keep/ and drop/ (including empty page) must be counted")
	require.Equal(t, int64(0), sum.ListStats.ThrottledCalls)
	require.NotNil(t, sum.ListStats.ConcurrencyLimit)
	require.Equal(t, 2, *sum.ListStats.ConcurrencyLimit)
	require.Equal(t, 2, sum.ListStats.PeakInFlight)
	require.LessOrEqual(t, sum.ListStats.PeakInFlight, *sum.ListStats.ConcurrencyLimit)
	require.NotNil(t, sum.ListStats.LatencyMS)
	require.Greater(t, sum.ListStats.LatencyMS.Max, int64(0))

	// Rate-limit wait must fall outside provider.List latency:
	// Use the real advancing monotonic clock (DefaultMonotonicNow) with a
	// 20 req/s rate limit (~50ms between calls) and instant fake List calls.
	// Real wall time waits >= 35ms, while measured logical List latency stays
	// well under 20ms (moving BeginCall before waitForRateLimit would include
	// the ~50ms wait and fail this assertion).
	rlProv := &statsTestProvider{
		pages: map[string][]*provider.ListResult{
			"p/": {
				{Objects: []provider.ObjectSummary{{Key: "p/1"}}, IsTruncated: true, ContinuationToken: "tok"},
				{Objects: []provider.ObjectSummary{{Key: "p/2"}}, IsTruncated: false},
			},
		},
	}
	mAll, err := match.New(match.Config{Includes: []string{"**"}})
	require.NoError(t, err)
	rlBudget := NewRequestBudget(1, 20)
	rlStats := NewListStatsCollector(rlBudget.Concurrency(), DefaultMonotonicNow)
	cRL := New(rlProv, mAll, &mockWriter{}, "job-rl", Config{Concurrency: 1, RateLimit: 20}).
		WithRequestBudget(rlBudget).
		WithListStats(rlStats).
		WithPrefixes([]string{"p/"})
	rlStart := time.Now()
	rlSum, err := cRL.Run(context.Background())
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(rlStart), 35*time.Millisecond, "rate limiter actually waited")
	require.NotNil(t, rlSum.ListStats)
	require.Equal(t, int64(2), rlSum.ListStats.Calls)
	require.NotNil(t, rlSum.ListStats.LatencyMS)
	require.Less(t, rlSum.ListStats.LatencyMS.Max, int64(40), "rate-limit wait must stay outside logical List latency")
}

func TestCrawlerListStats_OptInDisabledByDefault(t *testing.T) {
	prov := &statsTestProvider{
		pages: map[string][]*provider.ListResult{
			"p/": {{Objects: []provider.ObjectSummary{{Key: "p/1", Size: 10}}}},
		},
	}
	m, err := match.New(match.Config{Includes: []string{"**"}})
	require.NoError(t, err)

	sum, err := New(prov, m, &mockWriter{}, "job-no-stats", Config{Concurrency: 1}).
		WithPrefixes([]string{"p/"}).
		Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), sum.ObjectsMatched)
	require.Nil(t, sum.ListStats, "crawler must not collect or populate ListStats without WithListStats")
}

func TestCrawlerListStats_ReturnedThrottleCountedWithoutRetry(t *testing.T) {
	// Acceptance case 4: a returned throttle records 1 failed call, 1 throttled
	// call, and NO added retry.
	prov := &statsTestProvider{
		errByP: map[string]error{
			"throttled/": &provider.ProviderError{Op: "List", Provider: provider.ProviderS3, Err: provider.ErrThrottled},
		},
	}
	m, err := match.New(match.Config{Includes: []string{"**"}})
	require.NoError(t, err)

	sum, err := New(prov, m, &mockWriter{}, "job-throttle", Config{Concurrency: 1}).
		WithListStats(NewListStatsCollector(1, nil)).
		WithPrefixes([]string{"throttled/"}).
		Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), sum.Errors)
	require.NotNil(t, sum.ListStats)
	require.Equal(t, int64(1), sum.ListStats.Calls, "throttle must not trigger hidden retry")
	require.Equal(t, int64(1), sum.ListStats.ThrottledCalls)
	require.Equal(t, 1, prov.calls["throttled/"])
}
