package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
)

const reflowOperationCauseDispositionCompletedWithErrors = "completed_with_errors"

// errReflowSidecarWriteFailed stands in for per-object provenance sidecar
// failures, which are reported without an underlying error value.
var errReflowSidecarWriteFailed = errors.New("provenance sidecar write failed")

// reflowClassRank orders operation error classes for run-level aggregation.
// It mirrors the classifier's precedence so the class reported for a run that
// completed with per-object errors does not depend on goroutine scheduling.
func reflowClassRank(class opcheckpoint.ErrorClass) int {
	switch class {
	case opcheckpoint.ErrorClassAuthDenied:
		return 5
	case opcheckpoint.ErrorClassInterrupted:
		return 4
	case opcheckpoint.ErrorClassCredentialsRefreshFailed:
		return 3
	case opcheckpoint.ErrorClassTransientRetryExhausted:
		return 2
	default:
		return 1
	}
}

// reflowClassForCode maps a stable per-object error code to its operation
// error class. Aggregation classifies on the typed code only, never on message
// text, so object keys or provider wording cannot change the run's class.
func reflowClassForCode(code string) opcheckpoint.ErrorClass {
	switch code {
	case output.ErrCodeAccessDenied:
		return opcheckpoint.ErrorClassAuthDenied
	case output.ErrCodeCredentialsExpired, output.ErrCodeCredentialsRefreshFailed, output.ErrCodeCredentialsRefreshDisabled:
		return opcheckpoint.ErrorClassCredentialsRefreshFailed
	default:
		return opcheckpoint.ErrorClassRuntimeFailure
	}
}

// reflowRunErrors aggregates per-object failures into the single run-level
// classification carried by the terminal operation error record when a run
// ends without a run-fatal abort. The winning class is the highest precedence
// observed; among equals, the earliest detection wins and its time is the
// record timestamp. Invalid inputs rank below every object failure.
type reflowRunErrors struct {
	mu sync.Mutex

	set    bool
	class  opcheckpoint.ErrorClass
	code   string
	reason string
	at     time.Time

	firstInvalidAt time.Time

	// inputAborted records that the input stream itself failed, so the run did
	// not finish its input.
	inputAborted bool
}

func (r *reflowRunErrors) observeCode(code string, at time.Time) {
	r.observeCodeWithReason(code, "", at)
}

func (r *reflowRunErrors) observeCodeWithReason(code, reason string, at time.Time) {
	if code == "" {
		code = output.ErrCodeInternal
	}
	if reason == "" {
		reason = reflowReasonForErrCode(code)
	}
	class := reflowClassForCode(code)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.set {
		rank, current := reflowClassRank(class), reflowClassRank(r.class)
		if rank < current || (rank == current && !at.Before(r.at)) {
			return
		}
	}
	r.set = true
	r.class = class
	r.code = code
	r.reason = reason
	r.at = at
}

func (r *reflowRunErrors) observeInvalid(at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.firstInvalidAt.IsZero() || at.Before(r.firstInvalidAt) {
		r.firstInvalidAt = at
	}
}

// observeInputFailure records a failure of the input stream itself.
func (r *reflowRunErrors) observeInputFailure(code string, at time.Time) {
	r.observeInputFailureWithReason(code, "", at)
}

func (r *reflowRunErrors) observeInputFailureWithReason(code, reason string, at time.Time) {
	r.observeCodeWithReason(code, reason, at)
	r.mu.Lock()
	r.inputAborted = true
	r.mu.Unlock()
}

// terminal returns the class, cause and detection time for the terminal
// record of a run that ended non-zero without a run-fatal abort. ok is false
// when nothing failed. The cause message never names an object.
func (r *reflowRunErrors) terminal() (class opcheckpoint.ErrorClass, cause *opcheckpoint.ErrorCause, at time.Time, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	disposition := reflowOperationCauseDispositionCompletedWithErrors
	if r.inputAborted {
		disposition = reflowOperationCauseDispositionNoCheckpt
	}
	switch {
	case r.set:
		message := "one or more objects failed (" + r.code + ")"
		if r.inputAborted {
			message = "reflow input could not be read (" + r.code + ")"
		}
		reason := r.reason
		if reason == "" {
			reason = reflowReasonForErrCode(r.code)
		}
		return r.class, &opcheckpoint.ErrorCause{
			Code:        r.code,
			Reason:      reason,
			Message:     message,
			Resumable:   false,
			Disposition: disposition,
		}, r.at, true
	case !r.firstInvalidAt.IsZero():
		return opcheckpoint.ErrorClassRuntimeFailure, &opcheckpoint.ErrorCause{
			Code:        output.ErrCodeInvalidInput,
			Reason:      reflowReasonForErrCode(output.ErrCodeInvalidInput),
			Message:     "one or more inputs were invalid",
			Resumable:   false,
			Disposition: disposition,
		}, r.firstInvalidAt, true
	default:
		return "", nil, time.Time{}, false
	}
}

// reflowTerminalState tracks, for one transfer reflow command invocation,
// whether the run has started (its run header record was written) and whether
// the single terminal operation error record has been emitted. Once a run has
// started, every non-zero exit must end with exactly one terminal record.
type reflowTerminalState struct {
	mu      sync.Mutex
	runID   string
	started bool
	emitted bool
	dryRun  bool

	// setupFailed records that connecting to a source or destination provider
	// failed before the run header was written. Such a failure is a provider
	// outcome (for example expired credentials at startup), not a refused
	// configuration, so it also ends with a terminal record.
	setupFailed bool

	// interruptedAt is when an external interruption (signal, parent
	// deadline) was first observed.
	interruptedAt time.Time

	// pending holds an engine-path record computed when the engine returned,
	// written after the engine's trailing diagnostics.
	pending *reflowPendingRecord

	runErrs reflowRunErrors
}

type reflowPendingRecord struct {
	class    opcheckpoint.ErrorClass
	cause    *opcheckpoint.ErrorCause
	progress map[string]int64
	at       time.Time
}

type reflowTerminalStateKey struct{}

func withReflowTerminalState(ctx context.Context, st *reflowTerminalState) context.Context {
	return context.WithValue(ctx, reflowTerminalStateKey{}, st)
}

// reflowTerminalStateFrom returns the invocation's terminal state, or a fresh
// one when the caller did not install one (direct calls in tests).
func reflowTerminalStateFrom(ctx context.Context) *reflowTerminalState {
	if ctx != nil {
		if st, ok := ctx.Value(reflowTerminalStateKey{}).(*reflowTerminalState); ok && st != nil {
			return st
		}
	}
	return &reflowTerminalState{}
}

// prepare records the run identity before the run header is written.
func (st *reflowTerminalState) prepare(runID string, dryRun bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.runID = runID
	st.dryRun = dryRun
}

// markStarted records that the run header record was written.
func (st *reflowTerminalState) markStarted(runID string, dryRun bool) {
	st.prepare(runID, dryRun)
	st.markHeaderWritten()
}

func (st *reflowTerminalState) markHeaderWritten() {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.started = true
}

// markProviderSetupFailed records a provider connection failure before the run
// header. It is a no-op once the run has started.
func (st *reflowTerminalState) markProviderSetupFailed() {
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.started {
		st.setupFailed = true
	}
}

func (st *reflowTerminalState) noteInterrupted(at time.Time) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.interruptedAt.IsZero() {
		st.interruptedAt = at
	}
}

// detectionTime picks the record timestamp: for an interrupted run, the
// earlier of the observed interruption and the failure's own detection time.
func (st *reflowTerminalState) detectionTime(class opcheckpoint.ErrorClass, detectedAt time.Time) time.Time {
	st.mu.Lock()
	interrupted := st.interruptedAt
	st.mu.Unlock()
	if class == opcheckpoint.ErrorClassInterrupted && !interrupted.IsZero() && (detectedAt.IsZero() || interrupted.Before(detectedAt)) {
		return interrupted
	}
	return detectedAt
}

// setPending stores the engine-path terminal record until the caller has
// written the engine's trailing diagnostics.
func (st *reflowTerminalState) setPending(rec *reflowPendingRecord) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.pending = rec
}

func (st *reflowTerminalState) flushPending(out io.Writer) {
	st.mu.Lock()
	rec := st.pending
	st.pending = nil
	st.mu.Unlock()
	if rec == nil {
		return
	}
	_ = st.emit(out, rec.class, rec.cause, rec.progress, rec.at, false)
}

// emit writes the terminal record once. It is a no-op for dry runs, before the
// run has started (unless a provider connection failed during setup), or after
// a record was already written.
func (st *reflowTerminalState) emit(out io.Writer, class opcheckpoint.ErrorClass, cause *opcheckpoint.ErrorCause, progress map[string]int64, detectedAt time.Time, withResume bool) error {
	st.mu.Lock()
	if (!st.started && !st.setupFailed) || st.emitted || st.dryRun || st.runID == "" {
		st.mu.Unlock()
		return nil
	}
	st.emitted = true
	runID := st.runID
	st.mu.Unlock()
	return emitTerminalOperationErrorRecord(json.NewEncoder(out), operationTransferReflow, runID, class, cause, progress, detectedAt, withResume)
}

// emitFallback covers non-zero exits that did not produce a terminal record on
// their own path: failures after the run started (for example a post-run
// bookkeeping failure) and provider connection failures during setup. The
// cause is derived from the error's typed code.
func (st *reflowTerminalState) emitFallback(out io.Writer, err error) {
	if err == nil {
		return
	}
	code := reflowErrCode(err)
	class := reflowClassForCode(code)
	cause := &opcheckpoint.ErrorCause{
		Code:        code,
		Reason:      reflowReasonForErr(err, code),
		Message:     reflowFallbackCauseMessage(err),
		Resumable:   false,
		Disposition: reflowOperationCauseDispositionNoCheckpt,
	}
	_ = st.emit(out, class, cause, nil, time.Now().UTC(), false)
}

// reflowFallbackCauseMessage uses the command's static failure summary (the
// exitError prefix), which never names an object, rather than the wrapped
// error text.
func reflowFallbackCauseMessage(err error) string {
	msg := err.Error()
	if i := strings.Index(msg, ": "); i > 0 {
		return msg[:i]
	}
	return "reflow failed"
}

// recordEngineFailure derives the terminal record for an engine-path run that
// returned an error. Per-object outcomes use the aggregate built from the
// engine's error events; any other error is a run-fatal abort classified like
// the worker-pool path. The engine path writes no resumable operation
// checkpoint, so the record is never resumable.
func (st *reflowTerminalState) recordEngineFailure(runErr error, summary reflowpkg.Summary) {
	if runErr == nil {
		return
	}
	var createOnlyErr *reflowpkg.CreateOnlyUnverifiedError
	if errors.As(runErr, &createOnlyErr) {
		st.markProviderSetupFailed()
		code := reflowErrCode(createOnlyErr)
		reason := reflowReasonForErr(createOnlyErr, code)
		class := reflowClassForCode(code)
		cause := &opcheckpoint.ErrorCause{
			Code:        code,
			Reason:      reason,
			Message:     "create-only publication capability could not be verified",
			Resumable:   false,
			Disposition: reflowOperationCauseDispositionNoCheckpt,
		}
		st.setPending(&reflowPendingRecord{class: class, cause: cause, at: time.Now().UTC()})
		return
	}
	var objectErr *reflowpkg.ObjectErrorsError
	var invalidErr *reflowpkg.InvalidInputsError
	if errors.As(runErr, &objectErr) || errors.As(runErr, &invalidErr) {
		// Counts come from the engine summary: the returned error type carries
		// only one of them when a run has both invalid inputs and errors.
		errorsCount, invalidCount := summary.Errors, summary.InvalidInputs
		if objectErr != nil && objectErr.Count > errorsCount {
			errorsCount = objectErr.Count
		}
		if invalidErr != nil && invalidErr.Count > invalidCount {
			invalidCount = invalidErr.Count
		}
		progress := transferReflowProgress(invalidCount, errorsCount)
		class, cause, at, ok := st.runErrs.terminal()
		if !ok {
			code := output.ErrCodeInternal
			message := "one or more objects failed"
			if objectErr == nil {
				code, message = output.ErrCodeInvalidInput, "one or more inputs were invalid"
			}
			class = opcheckpoint.ErrorClassRuntimeFailure
			cause = &opcheckpoint.ErrorCause{Code: code, Reason: reflowReasonForErrCode(code), Message: message, Disposition: reflowOperationCauseDispositionCompletedWithErrors}
			at = time.Now().UTC()
		}
		st.setPending(&reflowPendingRecord{class: class, cause: cause, progress: progress, at: at})
		return
	}
	classification := classifyTransferReflowRunErrorWithConfig(runErr, transferReflowCheckpointConfig{})
	cause := reflowTerminalCause(reflowOperationErrorCause(runErr, classification), false)
	detectedAt, ok := reflowpkg.FailureDetectedAt(runErr)
	if !ok {
		detectedAt = time.Now().UTC()
	}
	st.setPending(&reflowPendingRecord{class: classification.Class, cause: cause, at: st.detectionTime(classification.Class, detectedAt)})
}
