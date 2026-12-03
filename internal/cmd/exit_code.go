package cmd

import (
	"errors"
	"fmt"

	"github.com/fulmenhq/gofulmen/foundry"
)

// commandExitError is a command failure that carries the process exit status
// for the CLI entrypoint. Its text is unchanged from the plain wrapped form,
// and it unwraps to the underlying error.
type commandExitError struct {
	code    int
	message string
	err     error
}

func (e *commandExitError) Error() string {
	return fmt.Sprintf("%s: %v (exit code %d)", e.message, e.err, e.code)
}

func (e *commandExitError) Unwrap() error { return e.err }

// exitError creates an error that makes the CLI exit with the given code.
func exitError(code int, message string, err error) error {
	return &commandExitError{code: code, message: message, err: err}
}

// CommandExitCode returns the process exit status carried by a command error.
// The outermost carried code wins. Errors without one, and codes outside
// 1-255, report false so the caller falls back to a generic failure; a
// failed command never exits 0.
func CommandExitCode(err error) (foundry.ExitCode, bool) {
	var carried *commandExitError
	if !errors.As(err, &carried) || carried.code < 1 || carried.code > 255 {
		return 0, false
	}
	return foundry.ExitCode(carried.code), true
}
