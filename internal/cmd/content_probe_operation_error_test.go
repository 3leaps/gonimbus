package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/uri"
)

// probeOperationError returns the single terminal operation error record from
// a probe's stdout (the line before the summary).
func probeOperationError(t *testing.T, stdout string) opcheckpoint.ErrorRecord {
	t.Helper()
	terminalProbeSummary(t, stdout)
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	require.GreaterOrEqual(t, len(lines), 2)
	var rec opcheckpoint.ErrorRecord
	require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-2]), &rec))
	require.Equal(t, opcheckpoint.ErrorRecordType, rec.Type)
	return rec
}

func TestProbeProviderSetupCredentialFailureEmitsTerminalRecord(t *testing.T) {
	cmd, buf := probeSummaryTestCommand(t, "s3://bucket/key", nil)
	newContentProbeProvider = func(context.Context, *uri.ObjectURI, int) (contentProbeProvider, error) {
		return nil, &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Bucket: "bucket", Key: "private-area/key",
			Err: errors.Join(provider.ErrCredentialsExpired, fmt.Errorf("token=synthetic-secret"))}
	}
	before := time.Now().UTC()
	require.Error(t, runContentProbe(cmd, nil))
	rec := probeOperationError(t, buf.String())
	require.Equal(t, opcheckpoint.ErrorClassCredentialsRefreshFailed, rec.Data.ErrorClass)
	require.Equal(t, output.ErrCodeCredentialsExpired, rec.Data.Cause.Code)
	require.Equal(t, "aborted_no_checkpoint", rec.Data.Cause.Disposition)
	require.NotContains(t, rec.Data.Cause.Message, "private-area")
	require.NotContains(t, buf.String(), "synthetic-secret")
	at, err := time.Parse(time.RFC3339Nano, rec.TS)
	require.NoError(t, err)
	require.False(t, at.Before(before.Add(-time.Second)))
}

func TestProbeProviderSetupDeniedEmitsAuthDenied(t *testing.T) {
	cmd, buf := probeSummaryTestCommand(t, "s3://bucket/key", nil)
	newContentProbeProvider = func(context.Context, *uri.ObjectURI, int) (contentProbeProvider, error) {
		return nil, fmt.Errorf("%w: synthetic", provider.ErrAccessDenied)
	}
	require.Error(t, runContentProbe(cmd, nil))
	rec := probeOperationError(t, buf.String())
	require.Equal(t, opcheckpoint.ErrorClassAuthDenied, rec.Data.ErrorClass)
	require.Equal(t, output.ErrCodeAccessDenied, rec.Data.Cause.Code)
}

func TestProbeCancellationEmitsInterruptedRecord(t *testing.T) {
	p := &probeCancelledProvider{rangeProbeProvider: newRangeProbeProvider("key", nil), started: make(chan struct{})}
	cmd, buf := probeSummaryTestCommand(t, "s3://bucket/key", p)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd.SetContext(ctx)
	done := make(chan error, 1)
	go func() { done <- runContentProbe(cmd, nil) }()
	<-p.started
	cancelledAt := time.Now().UTC()
	cancel()
	require.Error(t, <-done)
	rec := probeOperationError(t, buf.String())
	require.Equal(t, opcheckpoint.ErrorClassInterrupted, rec.Data.ErrorClass)
	require.Equal(t, "interrupted.canceled", rec.Data.Cause.Reason)
	at, err := time.Parse(time.RFC3339Nano, rec.TS)
	require.NoError(t, err)
	require.WithinDuration(t, cancelledAt, at, time.Second)
}

func TestProbeSuccessEmitsNoOperationErrorRecord(t *testing.T) {
	cmd, buf := probeSummaryTestCommand(t, "", nil)
	require.NoError(t, runContentProbe(cmd, nil))
	require.NotContains(t, buf.String(), opcheckpoint.ErrorRecordType)
}

func TestDominantProbeErrorCodeIsDeterministic(t *testing.T) {
	require.Equal(t, output.ErrCodeInternal, dominantProbeErrorCode(nil))
	require.Equal(t, output.ErrCodeNotFound, dominantProbeErrorCode(map[string]int64{"NOT_FOUND": 3, "INTERNAL": 1}))
	require.Equal(t, "ALREADY_EXISTS", dominantProbeErrorCode(map[string]int64{"NOT_FOUND": 2, "ALREADY_EXISTS": 2}))
}
