package cmd

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/fulmenhq/gofulmen/foundry"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/providerdispatch"
	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/provider/s3"
)

var errSetupCredentialsExpired = fmt.Errorf("s3 config: token has expired: %w", provider.ErrCredentialsExpired)

// setupFailureEnv serves the flag-matrix source and destination, failing the
// connection to the named bucket with expired credentials.
func setupFailureEnv(t *testing.T, failBucket string) *flagProbeEnv {
	t.Helper()
	env := newFlagProbeEnv(t)
	useTransferReflowProviderFactories(t, providerdispatch.Factories{
		S3: func(_ context.Context, cfg s3.Config) (provider.Provider, error) {
			switch cfg.Bucket {
			case failBucket:
				return nil, errSetupCredentialsExpired
			case "source-bucket":
				return env.src, nil
			case "dest-bucket":
				return env.dst, nil
			default:
				return nil, fmt.Errorf("unexpected bucket %q", cfg.Bucket)
			}
		},
	})
	return env
}

func requireSetupFailureRecord(t *testing.T, stdout string) {
	t.Helper()
	terminal := requireTerminalOperationError(t, stdout)
	require.Equal(t, opcheckpoint.ErrorClassCredentialsRefreshFailed, terminal.Data.ErrorClass)
	require.Equal(t, output.ErrCodeCredentialsExpired, terminal.Data.Cause.Code)
	require.Equal(t, "aborted_no_checkpoint", terminal.Data.Cause.Disposition)
	require.False(t, terminal.Data.Cause.Resumable)
	require.NotContains(t, stdout, `"type":"gonimbus.reflow.run.v1"`, "the failure precedes the run header")
}

func TestTransferReflowDestinationConnectFailureEmitsTerminalRecord(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*flagProbeEnv, *testing.T, ...string) (string, error)
	}{
		{name: "engine", run: (*flagProbeEnv).run},
		{name: "cli-pool", run: (*flagProbeEnv).runPool},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := setupFailureEnv(t, "dest-bucket")
			stdout, err := tc.run(env, t)
			require.Error(t, err)
			require.Contains(t, err.Error(), fmt.Sprintf("(exit code %d)", foundry.ExitExternalServiceUnavailable))
			requireSetupFailureRecord(t, stdout)
		})
	}
}

func TestTransferReflowSourcePreflightConnectFailureEmitsTerminalRecord(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*flagProbeEnv, *testing.T, ...string) (string, error)
	}{
		{name: "engine", run: (*flagProbeEnv).run},
		{name: "cli-pool", run: (*flagProbeEnv).runPool},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := setupFailureEnv(t, "source-bucket")
			stdout, err := tc.run(env, t, "--require-source-match")
			require.Error(t, err)
			requireSetupFailureRecord(t, stdout)
			require.Empty(t, env.dst.putCallsSnapshot())
		})
	}
}

func TestTransferReflowSetupFailureDryRunEmitsNoTerminalRecord(t *testing.T) {
	env := setupFailureEnv(t, "dest-bucket")
	stdout, err := env.run(t, "--dry-run")
	require.Error(t, err)
	require.False(t, strings.Contains(stdout, opcheckpoint.ErrorRecordType))
}
