package cmd

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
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

// countingRefreshFailingGetProvider fails every object read with a credential
// refresh failure and counts the attempts.
type countingRefreshFailingGetProvider struct {
	provider.Provider
	attempts *atomic.Int64
}

func (p countingRefreshFailingGetProvider) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	p.attempts.Add(1)
	return refreshFailingGetProvider{Provider: p.Provider}.GetObject(ctx, key)
}

func TestTransferReflowEngineCredentialRefreshFailureAbortsRun(t *testing.T) {
	withTransferReflowTestState(t)
	src := newReflowMemoryProvider()
	dst := newReflowMemoryProvider()
	const objects = 20
	var input strings.Builder
	for i := 0; i < objects; i++ {
		key := fmt.Sprintf("source/file-%02d.xml", i)
		src.putFixture(key, "payload", "src-etag", time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC))
		// Inputs carry etag and size, so the engine skips the metadata read and
		// the failure surfaces on the copy itself.
		input.WriteString(reflowInputLine(key, "src-etag", int64(len("payload")), "", "") + "\n")
	}
	var attempts atomic.Int64
	useTransferReflowProviderFactories(t, providerdispatch.Factories{
		S3: func(_ context.Context, cfg s3.Config) (provider.Provider, error) {
			if cfg.Bucket == "source-bucket" {
				return countingRefreshFailingGetProvider{Provider: src, attempts: &attempts}, nil
			}
			return dst, nil
		},
	})
	var env flagProbeEnv
	stdout, err := env.runRaw(t, strings.NewReader(input.String()), append(engineStdinArgs(), "--parallel", "1", "--checkpoint", t.TempDir()+"/state.db")...)
	require.Error(t, err)
	require.Equal(t, reflowpkg.ExecutionPathEngine, executionPathOf(t, stdout))

	terminal := requireTerminalOperationError(t, stdout)
	require.Equal(t, opcheckpoint.ErrorClassCredentialsRefreshFailed, terminal.Data.ErrorClass)
	require.Equal(t, output.ErrCodeCredentialsRefreshFailed, terminal.Data.Cause.Code)
	require.False(t, terminal.Data.Cause.Resumable)
	// The first refresh failure ends the run; the remaining inputs are not
	// attempted.
	require.Equal(t, "aborted_no_checkpoint", terminal.Data.Cause.Disposition)
	require.Empty(t, terminal.Data.ResumeCommand)
	require.Less(t, attempts.Load(), int64(objects), "the engine must stop copying after a run-fatal credential failure")
	require.Empty(t, dst.putCallsSnapshot())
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
