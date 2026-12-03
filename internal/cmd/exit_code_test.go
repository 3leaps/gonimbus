package cmd

import (
	"errors"
	"fmt"
	"testing"

	"github.com/fulmenhq/gofulmen/foundry"
	"github.com/stretchr/testify/require"
)

func TestCommandExitCode(t *testing.T) {
	base := errors.New("boom")
	for _, tc := range []struct {
		name string
		err  error
		code foundry.ExitCode
		ok   bool
	}{
		{name: "carried", err: exitError(foundry.ExitInvalidArgument, "bad input", base), code: foundry.ExitInvalidArgument, ok: true},
		{name: "wrapped", err: fmt.Errorf("context: %w", exitError(foundry.ExitFileNotFound, "missing", base)), code: foundry.ExitFileNotFound, ok: true},
		{name: "outermost wins", err: exitError(foundry.ExitSignalInt, "cancelled", exitError(foundry.ExitExternalServiceUnavailable, "inner", base)), code: foundry.ExitSignalInt, ok: true},
		{name: "plain error", err: base},
		{name: "zero is not a failure code", err: exitError(0, "odd", base)},
		{name: "out of range", err: exitError(256, "odd", base)},
		{name: "nil", err: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, ok := CommandExitCode(tc.err)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.code, code)
		})
	}
}

func TestExitErrorKeepsTextAndChain(t *testing.T) {
	base := errors.New("boom")
	err := exitError(foundry.ExitInvalidArgument, "bad input", base)
	require.Equal(t, fmt.Sprintf("bad input: boom (exit code %d)", foundry.ExitInvalidArgument), err.Error())
	require.ErrorIs(t, err, base)
}
