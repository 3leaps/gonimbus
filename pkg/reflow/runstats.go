package reflow

import "sync"

// runStats accumulates per-object outcomes into the terminal SummaryRecord. It is
// safe for concurrent use so workers can record as they complete.
type runStats struct {
	mu                        sync.Mutex
	statuses                  map[string]int64
	collisions                map[string]int64
	invalidInputs             int64
	errors                    int64
	fallbackItems             int64
	prechecks                 int64
	precheckSkips             int64
	precheckBytesAvoided      int64
	unqualifiedPrecheckWarned bool
}

func newRunStats() *runStats {
	return &runStats{statuses: map[string]int64{}, collisions: map[string]int64{}}
}

func (s *runStats) record(rec Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.Status != "" {
		s.statuses[rec.Status]++
	}
	if rec.Collision != nil && rec.Collision.Kind != "" {
		s.collisions[rec.Collision.Kind]++
	}
}

func (s *runStats) recordInvalidInput() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.invalidInputs++
}

func (s *runStats) recordError() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errors++
}

func (s *runStats) recordFallbackObject() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fallbackItems++
}

func (s *runStats) recordPrecheck() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prechecks++
}

func (s *runStats) recordPrecheckSkip(avoidedBytes int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.precheckSkips++
	if avoidedBytes > 0 {
		s.precheckBytesAvoided += avoidedBytes
	}
}

func (s *runStats) claimUnqualifiedPrecheckWarning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unqualifiedPrecheckWarned {
		return false
	}
	s.unqualifiedPrecheckWarned = true
	return true
}

// summary builds the terminal SummaryRecord for the run.
func (s *runStats) summary(destURI, collisionMode, destPrecheck, s3ETagSemantics string, dryRun bool, capability IfAbsentCapability, concurrency ConcurrencyStats) SummaryRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := SummaryRecord{
		DestURI:                 destURI,
		DryRun:                  dryRun,
		OnCollision:             collisionMode,
		DestPrecheck:            DestPrecheckRecordValue(destPrecheck),
		S3ETagSemantics:         S3ETagSemanticsRecordValue(s3ETagSemantics),
		ConcurrencyStats:        concurrency,
		CreateOnlyRequested:     capability.CreateOnlyRequested,
		CreateOnlyVerified:      capability.CreateOnlyVerified,
		DestIfAbsentHonored:     capability.Honored,
		DestIfAbsentProbeStatus: string(capability.ProbeStatus),
		ProbeErrorCode:          capability.ProbeErrorCode,
		ProbeErrorReason:        capability.ProbeErrorReason,
		FallbackActive:          capability.FallbackActive,
		IfAbsentFallbackObjects: s.fallbackItems,
		Statuses:                cloneInt64Map(s.statuses),
		Collisions:              cloneInt64Map(s.collisions),
		InvalidInputs:           s.invalidInputs,
		Errors:                  s.errors,
	}
	if out.DestPrecheck == DestPrecheckHead {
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
