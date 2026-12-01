package cmd

import (
	"errors"
	"sync"
	"time"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
)

const reflowOperationCauseDispositionCompletedWithErrors = "completed_with_errors"

var (
	// errReflowSidecarWriteFailed stands in for per-object provenance sidecar
	// failures, which are reported without an underlying error value.
	errReflowSidecarWriteFailed = errors.New("provenance sidecar write failed")
	errReflowObjectFailed       = errors.New("object processing failed")
)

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

// reflowRunErrors aggregates per-object failures into the single run-level
// classification carried by the terminal operation error record when a run
// completes with errors (no run-fatal abort). The winning class is the highest
// precedence observed; among equals, the first observed wins, and its
// detection time is the record timestamp.
type reflowRunErrors struct {
	mu sync.Mutex

	set   bool
	class opcheckpoint.ErrorClass
	err   error
	at    time.Time

	firstInvalidAt time.Time

	inputErr   error
	inputErrAt time.Time
}

func (r *reflowRunErrors) observe(err error, classification opcheckpoint.Classification) {
	if err == nil {
		err = errReflowObjectFailed
	}
	now := time.Now().UTC()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.set && reflowClassRank(classification.Class) <= reflowClassRank(r.class) {
		return
	}
	r.set = true
	r.class = classification.Class
	r.err = err
	r.at = now
}

func (r *reflowRunErrors) observeInvalid() {
	now := time.Now().UTC()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.firstInvalidAt.IsZero() {
		r.firstInvalidAt = now
	}
}

func (r *reflowRunErrors) observeInputErr(err error) {
	if err == nil {
		return
	}
	now := time.Now().UTC()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inputErr == nil {
		r.inputErr = err
		r.inputErrAt = now
	}
}

// terminal returns the class, cause and detection time for the terminal
// record of a run that ended non-zero without a run-fatal abort. ok is false
// when nothing failed.
func (r *reflowRunErrors) terminal() (class opcheckpoint.ErrorClass, cause *opcheckpoint.ErrorCause, at time.Time, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.inputErr != nil:
		// The input stream itself failed: the run did not finish its input.
		classification := opcheckpoint.Classification{Class: opcheckpoint.ErrorClassRuntimeFailure}
		cause = reflowOperationErrorCause(r.inputErr, classification)
		cause.Resumable = false
		cause.Disposition = reflowOperationCauseDispositionNoCheckpt
		return classification.Class, cause, r.inputErrAt, true
	case r.set:
		cause = reflowOperationErrorCause(r.err, opcheckpoint.Classification{Class: r.class})
		cause.Resumable = false
		cause.Disposition = reflowOperationCauseDispositionCompletedWithErrors
		return r.class, cause, r.at, true
	case !r.firstInvalidAt.IsZero():
		return opcheckpoint.ErrorClassRuntimeFailure, &opcheckpoint.ErrorCause{
			Code:        output.ErrCodeInvalidInput,
			Reason:      reflowReasonForErrCode(output.ErrCodeInvalidInput),
			Message:     reflowpkg.SanitizeOperationCauseMessage(errors.New("one or more inputs were invalid")),
			Resumable:   false,
			Disposition: reflowOperationCauseDispositionCompletedWithErrors,
		}, r.firstInvalidAt, true
	default:
		return "", nil, time.Time{}, false
	}
}
