package cmd

import (
	"sync"

	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
)

type reflowRunStats struct {
	mu                        sync.Mutex
	statuses                  map[string]int64
	collisions                map[string]int64
	fallbackObjects           int64
	prechecks                 int64
	precheckSkips             int64
	precheckBytesAvoided      int64
	unqualifiedPrecheckWarned bool
}

func newReflowRunStats() *reflowRunStats {
	return &reflowRunStats{
		statuses:   map[string]int64{},
		collisions: map[string]int64{},
	}
}

func (s *reflowRunStats) record(rec reflowpkg.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.Status != "" {
		s.statuses[rec.Status]++
	}
	if rec.Collision != nil && rec.Collision.Kind != "" {
		s.collisions[rec.Collision.Kind]++
	}
}

func (s *reflowRunStats) recordFallbackObject() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fallbackObjects++
}

func (s *reflowRunStats) recordPrecheck() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prechecks++
}

func (s *reflowRunStats) recordPrecheckSkip(avoidedBytes int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.precheckSkips++
	if avoidedBytes > 0 {
		s.precheckBytesAvoided += avoidedBytes
	}
}

func (s *reflowRunStats) claimUnqualifiedPrecheckWarning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unqualifiedPrecheckWarned {
		return false
	}
	s.unqualifiedPrecheckWarned = true
	return true
}

func (s *reflowRunStats) summary(destURI string, dryRun bool, collCfg collisionConfig, destPrecheck, s3ETagSemantics string, capability reflowIfAbsentCapability, concurrency reflowpkg.ConcurrencyStats, invalidCount, errorCount int64) reflowpkg.SummaryRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := reflowpkg.SummaryRecord{
		DestURI:                 destURI,
		DryRun:                  dryRun,
		OnCollision:             collCfg.Mode,
		DestPrecheck:            reflowpkg.DestPrecheckRecordValue(destPrecheck),
		S3ETagSemantics:         reflowpkg.S3ETagSemanticsRecordValue(s3ETagSemantics),
		ExecutionPath:           reflowpkg.ExecutionPathCLIPool,
		ConcurrencyStats:        concurrency,
		CreateOnlyRequested:     capability.CreateOnlyRequested,
		CreateOnlyVerified:      capability.CreateOnlyVerified,
		DestIfAbsentHonored:     capability.Honored,
		DestIfAbsentProbeStatus: string(capability.ProbeStatus),
		ProbeErrorCode:          capability.ProbeErrorCode,
		ProbeErrorReason:        capability.ProbeErrorReason,
		FallbackActive:          capability.FallbackActive,
		IfAbsentFallbackObjects: s.fallbackObjects,
		Statuses:                cloneInt64Map(s.statuses),
		Collisions:              cloneInt64Map(s.collisions),
		InvalidInputs:           invalidCount,
		Errors:                  errorCount,
	}
	if out.DestPrecheck == reflowpkg.DestPrecheckHead {
		prechecks := s.prechecks
		skips := s.precheckSkips
		avoided := s.precheckBytesAvoided
		out.Prechecks = &prechecks
		out.PrecheckSkips = &skips
		out.PrecheckBytesAvoided = &avoided
	}
	return out
}

func cloneInt64Map(in map[string]int64) map[string]int64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
