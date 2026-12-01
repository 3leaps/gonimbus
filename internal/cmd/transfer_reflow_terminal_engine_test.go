package cmd

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/providerdispatch"
	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/provider/s3"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
)

func engineStdinArgs() []string {
	return []string{
		"--stdin",
		"--dest", "s3://dest-bucket/data/",
		"--rewrite-from", "{key}",
		"--rewrite-to", "{key}",
	}
}

func TestTransferReflowEngineSuccessEmitsNoOperationErrorRecord(t *testing.T) {
	env := newFlagProbeEnv(t)
	input := reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", "")
	stdout, err := env.runRaw(t, strings.NewReader(input), engineStdinArgs()...)
	require.NoError(t, err)
	require.Equal(t, reflowpkg.ExecutionPathEngine, executionPathOf(t, stdout))
	require.NotContains(t, stdout, opcheckpoint.ErrorRecordType)
}

func TestTransferReflowEngineCompletedWithErrorsEmitsKeyFreeTerminalRecord(t *testing.T) {
	env := newFlagProbeEnv(t)
	// The second object does not exist at the source.
	input := reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", "") + "\n" +
		reflowInputLine("private-area/missing.xml", "etag-missing", 7, "", "")
	stdout, err := env.runRaw(t, strings.NewReader(input), engineStdinArgs()...)
	require.Error(t, err)
	require.Contains(t, err.Error(), "reflow completed with errors")
	require.Equal(t, reflowpkg.ExecutionPathEngine, executionPathOf(t, stdout))

	terminal := requireTerminalOperationError(t, stdout)
	require.Equal(t, opcheckpoint.ErrorClassRuntimeFailure, terminal.Data.ErrorClass)
	require.Equal(t, output.ErrCodeNotFound, terminal.Data.Cause.Code)
	require.Equal(t, "completed_with_errors", terminal.Data.Cause.Disposition)
	require.NotContains(t, terminal.Data.Cause.Message, "private-area")
	require.NotContains(t, terminal.Data.Cause.Message, "missing.xml")
	require.Equal(t, int64(1), terminal.Data.Progress["errors"])
}

func TestTransferReflowEngineCredentialRefreshFailureEmitsTerminalRecord(t *testing.T) {
	withTransferReflowTestState(t)
	src := newReflowMemoryProvider()
	dst := newReflowMemoryProvider()
	src.putFixture("source/file.xml", "payload", "src-etag", time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC))
	useTransferReflowProviderFactories(t, providerdispatch.Factories{
		S3: func(_ context.Context, cfg s3.Config) (provider.Provider, error) {
			if cfg.Bucket == "source-bucket" {
				return refreshFailingGetProvider{Provider: src}, nil
			}
			return dst, nil
		},
	})
	var env flagProbeEnv
	input := reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", "")
	stdout, err := env.runRaw(t, strings.NewReader(input), append(engineStdinArgs(), "--checkpoint", t.TempDir()+"/state.db")...)
	require.Error(t, err)
	require.Equal(t, reflowpkg.ExecutionPathEngine, executionPathOf(t, stdout))

	terminal := requireTerminalOperationError(t, stdout)
	require.Equal(t, opcheckpoint.ErrorClassCredentialsRefreshFailed, terminal.Data.ErrorClass)
	require.Equal(t, output.ErrCodeCredentialsRefreshFailed, terminal.Data.Cause.Code)
	require.False(t, terminal.Data.Cause.Resumable)
	// The engine records a refresh failure on a single object read as a
	// per-object failure and finishes its input.
	require.Equal(t, "completed_with_errors", terminal.Data.Cause.Disposition)
	require.Empty(t, terminal.Data.ResumeCommand)
}

func TestTransferReflowEngineInvalidInputEmitsTerminalRecord(t *testing.T) {
	env := newFlagProbeEnv(t)
	input := reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", "") + "\n{not json}\n"
	stdout, err := env.runRaw(t, strings.NewReader(input), engineStdinArgs()...)
	require.Error(t, err)
	require.Equal(t, reflowpkg.ExecutionPathEngine, executionPathOf(t, stdout))
	terminal := requireTerminalOperationError(t, stdout)
	require.Equal(t, opcheckpoint.ErrorClassRuntimeFailure, terminal.Data.ErrorClass)
	require.Equal(t, output.ErrCodeInvalidInput, terminal.Data.Cause.Code)
}

func TestTransferReflowEngineDryRunEmitsNoOperationErrorRecord(t *testing.T) {
	env := newFlagProbeEnv(t)
	input := reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", "") + "\n{not json}\n"
	stdout, err := env.runRaw(t, strings.NewReader(input), append(engineStdinArgs(), "--dry-run")...)
	require.Error(t, err)
	require.NotContains(t, stdout, opcheckpoint.ErrorRecordType)
}

func TestTransferReflowEngineProgressCarriesErrorsAndInvalidInputs(t *testing.T) {
	env := newFlagProbeEnv(t)
	input := reflowInputLine("source/file.xml", "src-etag", int64(len("payload")), "", "") + "\n" +
		reflowInputLine("private-area/missing.xml", "etag-missing", 7, "", "") + "\n{not json}\n"
	stdout, err := env.runRaw(t, strings.NewReader(input), engineStdinArgs()...)
	require.Error(t, err)
	require.Equal(t, reflowpkg.ExecutionPathEngine, executionPathOf(t, stdout))
	terminal := requireTerminalOperationError(t, stdout)
	require.Equal(t, int64(1), terminal.Data.Progress["invalid_inputs"])
	require.GreaterOrEqual(t, terminal.Data.Progress["errors"], int64(1))
	// An object failure outranks invalid inputs.
	require.Equal(t, output.ErrCodeNotFound, terminal.Data.Cause.Code)
}
