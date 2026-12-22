package crawler

import (
	"math"
	"sync"
	"time"

	"github.com/3leaps/gonimbus/pkg/provider"
)

// MonotonicClock returns a monotonic duration since an arbitrary fixed origin.
// Production uses time.Since(processMonotonicOrigin), which reads Go's
// monotonic clock and cannot move backward across wall-clock adjustments.
type MonotonicClock func() time.Duration

var processMonotonicOrigin = time.Now()

// DefaultMonotonicNow returns the elapsed monotonic duration since process
// initialization.
func DefaultMonotonicNow() time.Duration {
	return time.Since(processMonotonicOrigin)
}

func resolveMonotonicClock(clock MonotonicClock) MonotonicClock {
	if clock != nil {
		return clock
	}
	return DefaultMonotonicNow
}

// LatencySummary summarizes observed logical provider-call latencies in integer
// milliseconds.
type LatencySummary struct {
	P50 int64 `json:"p50"`
	P95 int64 `json:"p95"`
	Max int64 `json:"max"`
}

// ListStats is an immutable snapshot of logical provider listing statistics.
// Metadata-only: carries no provider name, bucket, prefix, key, or credential.
type ListStats struct {
	Calls            int64           `json:"calls"`
	ThrottledCalls   int64           `json:"throttled_calls"`
	LatencyMS        *LatencySummary `json:"latency_ms,omitempty"`
	ConcurrencyLimit *int            `json:"concurrency_limit,omitempty"`
	PeakInFlight     int             `json:"peak_in_flight"`
	InFlightMS       int64           `json:"in_flight_ms"`
}

// Bounded log-linear millisecond latency histogram:
//   - [0..99] ms: 1 ms buckets (100 buckets, indices 0..99)
//   - [100..999] ms: 10 ms buckets (90 buckets, indices 100..189)
//   - [1,000..9,999] ms: 100 ms buckets (90 buckets, indices 190..279)
//   - [10,000..59,999] ms: 1,000 ms buckets (50 buckets, indices 280..329)
//   - [60,000..599,999] ms: 10,000 ms buckets (54 buckets, indices 330..383)
//   - >= 600,000 ms: overflow bucket (index 384)
const (
	histBucketCount = 385
	histOverflowIdx = 384
)

// LatencyHistogram is a fixed-memory, mergeable millisecond latency histogram.
// Merging two histograms sums their bucket counts without averaging percentiles.
type LatencyHistogram struct {
	buckets [histBucketCount]uint64
	count   uint64
	minMS   int64
	maxMS   int64
}

// Observe records a single completed call duration. Negative durations are
// clamped to zero.
func (h *LatencyHistogram) Observe(d time.Duration) {
	if d < 0 {
		d = 0
	}
	ms := d.Milliseconds()
	idx := latencyBucketIndex(ms)
	h.buckets[idx]++
	if h.count == 0 || ms < h.minMS {
		h.minMS = ms
	}
	if h.count == 0 || ms > h.maxMS {
		h.maxMS = ms
	}
	h.count++
}

// Merge folds all observations from other into h without averaging percentiles.
func (h *LatencyHistogram) Merge(other *LatencyHistogram) {
	if other == nil || other.count == 0 {
		return
	}
	for i := range h.buckets {
		h.buckets[i] += other.buckets[i]
	}
	if h.count == 0 || other.minMS < h.minMS {
		h.minMS = other.minMS
	}
	if h.count == 0 || other.maxMS > h.maxMS {
		h.maxMS = other.maxMS
	}
	h.count += other.count
}

// Count returns the number of recorded observations.
func (h *LatencyHistogram) Count() uint64 { return h.count }

// Summary computes nearest-rank p50, p95, and exact max in integer
// milliseconds, returning nil when no calls have been observed.
func (h *LatencyHistogram) Summary() *LatencySummary {
	if h.count == 0 {
		return nil
	}
	p50 := h.quantileMS(0.50)
	p95 := h.quantileMS(0.95)
	if p95 < p50 {
		p95 = p50
	}
	return &LatencySummary{
		P50: p50,
		P95: p95,
		Max: h.maxMS,
	}
}

func (h *LatencyHistogram) quantileMS(q float64) int64 {
	if h.count == 0 {
		return 0
	}
	if h.minMS == h.maxMS {
		return h.maxMS
	}
	target := uint64(math.Ceil(q * float64(h.count)))
	if target < 1 {
		target = 1
	}
	if target > h.count {
		target = h.count
	}
	var cum uint64
	for idx, n := range h.buckets {
		if n == 0 {
			continue
		}
		cum += n
		if cum >= target {
			v := latencyBucketUpperMS(idx, h.maxMS)
			if v < h.minMS {
				v = h.minMS
			}
			if v > h.maxMS {
				v = h.maxMS
			}
			return v
		}
	}
	return h.maxMS
}

func latencyBucketIndex(ms int64) int {
	switch {
	case ms < 0:
		return 0
	case ms < 100:
		return int(ms)
	case ms < 1000:
		return 100 + int((ms-100)/10)
	case ms < 10000:
		return 190 + int((ms-1000)/100)
	case ms < 60000:
		return 280 + int((ms-10000)/1000)
	case ms < 600000:
		return 330 + int((ms-60000)/10000)
	default:
		return histOverflowIdx
	}
}

func latencyBucketUpperMS(idx int, exactMax int64) int64 {
	switch {
	case idx < 100:
		return int64(idx)
	case idx < 190:
		return 100 + int64(idx-100)*10 + 9
	case idx < 280:
		return 1000 + int64(idx-190)*100 + 99
	case idx < 330:
		return 10000 + int64(idx-280)*1000 + 999
	case idx < 384:
		return 60000 + int64(idx-330)*10000 + 9999
	default:
		return exactMax
	}
}

// ListStatsCollector safely records run-global logical provider listing calls,
// latency quantiles, throttled calls, peak concurrency, and non-overlapping
// in-flight wall time across one or more concurrent lanes.
type ListStatsCollector struct {
	mu               sync.Mutex
	clock            MonotonicClock
	concurrencyLimit *int
	calls            int64
	throttledCalls   int64
	inFlight         int
	peakInFlight     int
	activeSince      time.Duration
	activeDur        time.Duration
	hist             LatencyHistogram
}

// NewListStatsCollector constructs a collector. When concurrencyLimit > 0 it is
// reported as concurrency_limit; when <= 0 the field is omitted (for example,
// for serial scope discovery).
func NewListStatsCollector(concurrencyLimit int, clock MonotonicClock) *ListStatsCollector {
	var limitPtr *int
	if concurrencyLimit > 0 {
		v := concurrencyLimit
		limitPtr = &v
	}
	return &ListStatsCollector{
		clock:            resolveMonotonicClock(clock),
		concurrencyLimit: limitPtr,
	}
}

// BeginCall marks the start of one logical provider call (after any rate-limit
// wait has completed) and returns its monotonic start timestamp.
func (c *ListStatsCollector) BeginCall() time.Duration {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()
	c.inFlight++
	if c.inFlight == 1 {
		c.activeSince = now
	}
	if c.inFlight > c.peakInFlight {
		c.peakInFlight = c.inFlight
	}
	return now
}

// EndCall marks completion of one logical provider call started at start.
func (c *ListStatsCollector) EndCall(start time.Duration, err error) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()
	dur := now - start
	if dur < 0 {
		dur = 0
	}
	c.calls++
	if err != nil && provider.IsThrottled(err) {
		c.throttledCalls++
	}
	c.hist.Observe(dur)
	if c.inFlight > 0 {
		c.inFlight--
		if c.inFlight == 0 {
			span := now - c.activeSince
			if span > 0 {
				c.activeDur += span
			}
		}
	}
}

// Snapshot returns a point-in-time immutable ListStats summary.
func (c *ListStatsCollector) Snapshot() ListStats {
	if c == nil {
		return ListStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	active := c.activeDur
	if c.inFlight > 0 {
		if span := c.clock() - c.activeSince; span > 0 {
			active += span
		}
	}
	var limitCopy *int
	if c.concurrencyLimit != nil {
		v := *c.concurrencyLimit
		limitCopy = &v
	}
	return ListStats{
		Calls:            c.calls,
		ThrottledCalls:   c.throttledCalls,
		LatencyMS:        c.hist.Summary(),
		ConcurrencyLimit: limitCopy,
		PeakInFlight:     c.peakInFlight,
		InFlightMS:       active.Milliseconds(),
	}
}

// HistogramCopy returns a copy of the underlying histogram so callers can merge
// across independent collectors without averaging percentiles.
func (c *ListStatsCollector) HistogramCopy() LatencyHistogram {
	if c == nil {
		return LatencyHistogram{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hist
}
