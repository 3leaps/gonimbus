package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/probe"
	"github.com/fulmenhq/gofulmen/foundry"
)

const operationContentProbe = "content-probe"

// contentProbeTerminalRecord builds the single terminal
// gonimbus.operation.error.v1 record for a content probe that will exit
// non-zero. setupErr is the error returned by the probe work, if any. The
// cause message is a fixed summary and never names an object.
func contentProbeTerminalRecord(w *probeTerminalWriter, s probe.Summary, setupErr error, callerErr error) (opcheckpoint.ErrorRecord, error) {
	var (
		class       = opcheckpoint.ErrorClassRuntimeFailure
		code        = output.ErrCodeInternal
		message     string
		disposition = reflowOperationCauseDispositionNoCheckpt
		at          time.Time
	)
	switch {
	case callerErr != nil:
		class, code, message = opcheckpoint.ErrorClassInterrupted, output.ErrCodeTimeout, "content probe cancelled"
		if n := w.interruptedAt.Load(); n != 0 {
			at = time.Unix(0, n).UTC()
		}
	case setupErr != nil:
		code = contentProbeErrCode(setupErr)
		var cause *probeExitCause
		if code == output.ErrCodeInternal && errors.As(setupErr, &cause) && cause.code == foundry.ExitInvalidArgument {
			code = output.ErrCodeInvalidInput
		}
		class, message = reflowClassForCode(code), "content probe setup failed"
	case w.fatalCode != 0:
		fatalClass, fatalCause, fatalAt, ok := w.fatals.terminal()
		if ok {
			class, code, at = fatalClass, fatalCause.Code, fatalAt
		}
		message = "content probe failed (" + code + ")"
	case s.InvalidInputs > 0:
		code, message, disposition = output.ErrCodeInvalidInput, "one or more inputs were invalid", reflowOperationCauseDispositionCompletedWithErrors
		at = w.invalid.firstAt()
	default:
		// Completed with per-object errors that were not run-fatal.
		code = dominantProbeErrorCode(s.ErrorsByCode)
		message, disposition = "one or more objects failed ("+code+")", reflowOperationCauseDispositionCompletedWithErrors
		w.mu.Lock()
		at = w.firstErrorAt
		w.mu.Unlock()
	}
	if class == opcheckpoint.ErrorClassInterrupted {
		reason := "interrupted"
		switch {
		case errors.Is(callerErr, context.Canceled):
			reason = "interrupted.canceled"
		case errors.Is(callerErr, context.DeadlineExceeded):
			reason = "interrupted.deadline_exceeded"
		}
		return newContentProbeErrorRecord(w, s, class, code, reason, message, disposition, at)
	}
	return newContentProbeErrorRecord(w, s, class, code, reflowReasonForErrCode(code), message, disposition, at)
}

func newContentProbeErrorRecord(w *probeTerminalWriter, s probe.Summary, class opcheckpoint.ErrorClass, code, reason, message, disposition string, at time.Time) (opcheckpoint.ErrorRecord, error) {
	progress := map[string]int64{}
	if s.Errors > 0 {
		progress["errors"] = s.Errors
	}
	if s.InvalidInputs > 0 {
		progress["invalid_inputs"] = s.InvalidInputs
	}
	if s.Processed > 0 {
		progress["processed"] = s.Processed
	}
	if len(progress) == 0 {
		progress = nil
	}
	return opcheckpoint.NewErrorRecordWithoutResume(operationContentProbe, w.jobID, class, &opcheckpoint.ErrorCause{
		Code:        code,
		Reason:      reason,
		Message:     message,
		Resumable:   false,
		Disposition: disposition,
	}, progress, at)
}

// contentProbeOperationErrorEnvelope is the probe stream's envelope for the
// terminal record: the operation.error.v1 shape plus the job_id and provider
// every probe record carries. ts stays the detection time.
type contentProbeOperationErrorEnvelope struct {
	Type     string                       `json:"type"`
	TS       string                       `json:"ts"`
	JobID    string                       `json:"job_id"`
	Provider string                       `json:"provider"`
	Data     opcheckpoint.ErrorRecordData `json:"data"`
}

func writeContentProbeTerminalRecord(out io.Writer, rec opcheckpoint.ErrorRecord, providerName string) error {
	return json.NewEncoder(out).Encode(contentProbeOperationErrorEnvelope{
		Type:     rec.Type,
		TS:       rec.TS,
		JobID:    rec.Data.RunID,
		Provider: providerName,
		Data:     rec.Data,
	})
}

// dominantProbeErrorCode returns the most frequent per-object error code, with
// ties broken by code name so the result does not depend on map order.
func dominantProbeErrorCode(byCode map[string]int64) string {
	best, bestCount := output.ErrCodeInternal, int64(0)
	for code, count := range byCode {
		if count > bestCount || (count == bestCount && count > 0 && code < best) {
			best, bestCount = code, count
		}
	}
	return best
}
