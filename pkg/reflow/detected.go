package reflow

import (
	"errors"
	"time"
)

// detectedError records when a run-terminating failure was first detected,
// so callers can report detection time rather than the time the run finished
// draining. It is transparent to errors.Is and errors.As.
type detectedError struct {
	err error
	at  time.Time
}

func (e *detectedError) Error() string { return e.err.Error() }

func (e *detectedError) Unwrap() error { return e.err }

// markDetected stamps err with the current time unless it already carries a
// detection time.
func markDetected(err error) error {
	if err == nil {
		return nil
	}
	var existing *detectedError
	if errors.As(err, &existing) {
		return err
	}
	return &detectedError{err: err, at: time.Now().UTC()}
}

// FailureDetectedAt reports when a run-terminating failure returned by
// Runner.Run was first detected. ok is false when the time is unknown.
func FailureDetectedAt(err error) (at time.Time, ok bool) {
	var detected *detectedError
	if errors.As(err, &detected) {
		return detected.at, true
	}
	return time.Time{}, false
}
