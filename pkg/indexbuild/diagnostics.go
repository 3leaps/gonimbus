package indexbuild

import (
	"time"

	"github.com/3leaps/gonimbus/pkg/crawler"
)

// BuildDiagnostics carries monotonic phase durations and run-global provider
// listing statistics for an indexbuild.Build or indexbuild.Retry execution.
// Metadata-only: never carries URIs, prefixes, keys, endpoints, or credentials.
type BuildDiagnostics struct {
	Elapsed time.Duration
	Phases  PhaseDurations
	// Marks records the exact monotonic boundaries from the same origin so CLI
	// adapters can stitch outer setup/discovery/verify/finalize intervals with
	// zero gaps or overlap.
	Marks PhaseMarks
	List  *crawler.ListStats
}

// PhaseDurations holds exclusive monotonic phase durations within the engine.
// Nil pointers denote phases that do not apply to the execution path (for
// example, Crawl and JournalSeal are nil on publish-only Retry).
type PhaseDurations struct {
	Prepare           *time.Duration
	Crawl             *time.Duration
	JournalSeal       *time.Duration
	CompactAndPublish *time.Duration
}

// PhaseMarks captures monotonic clock instants along the engine's execution
// timeline from the caller's (or default) monotonic origin.
type PhaseMarks struct {
	Start        time.Duration
	CrawlStart   time.Duration
	CrawlEnd     time.Duration
	SealEnd      time.Duration
	PublishStart time.Duration
	End          time.Duration
}

func resolveMonotonicClock(clock crawler.MonotonicClock) crawler.MonotonicClock {
	if clock != nil {
		return clock
	}
	return crawler.DefaultMonotonicNow
}

func clampedSpan(end, start time.Duration) time.Duration {
	if end <= start {
		return 0
	}
	return end - start
}

func durationPtr(d time.Duration) *time.Duration { return &d }
