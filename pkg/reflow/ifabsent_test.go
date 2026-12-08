package reflow

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
)

type probeTestProvider struct {
	putErr         error
	ignoreIfAbsent bool
	created        map[string]bool
}

func newProbeTestProvider() *probeTestProvider {
	return &probeTestProvider{created: map[string]bool{}}
}

func (p *probeTestProvider) List(context.Context, provider.ListOptions) (*provider.ListResult, error) {
	return &provider.ListResult{}, nil
}

func (p *probeTestProvider) Head(context.Context, string) (*provider.ObjectMeta, error) {
	return nil, &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Err: provider.ErrNotFound}
}

func (p *probeTestProvider) Close() error { return nil }

func (p *probeTestProvider) DeleteObject(_ context.Context, key string) error {
	delete(p.created, key)
	return nil
}

func (p *probeTestProvider) PutObjectConditional(_ context.Context, key string, _ io.Reader, _ int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	if p.putErr != nil {
		return provider.PutResult{}, p.putErr
	}
	if precond.IfAbsent && p.created[key] && !p.ignoreIfAbsent {
		return provider.PutResult{}, &provider.ProviderError{
			Op:       "PutObjectConditional",
			Provider: provider.ProviderS3,
			Key:      key,
			Err:      provider.ErrPreconditionFailed,
		}
	}
	p.created[key] = true
	return provider.PutResult{ETag: "probe-etag"}, nil
}

func probeProviderErr(sentinel error) error {
	return &provider.ProviderError{
		Op:       "PutObjectConditional",
		Provider: provider.ProviderS3,
		Bucket:   "dest-bucket",
		Key:      ".gonimbus-preflight/probe",
		Err:      errors.Join(sentinel, errors.New("sdk detail")),
	}
}

func TestIfAbsentProbeCauseCodeAllErrorClasses(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantCode   string
		wantReason string
	}{
		{
			name:       "credentials expired",
			err:        probeProviderErr(provider.ErrCredentialsExpired),
			wantCode:   ErrCodeCredentialsExpired,
			wantReason: "credentials_expired",
		},
		{
			name:       "credentials refresh failed",
			err:        probeProviderErr(provider.ErrCredentialsRefreshFailed),
			wantCode:   ErrCodeCredentialsRefreshFailed,
			wantReason: "credentials_refresh_failed",
		},
		{
			name:       "credentials refresh disabled",
			err:        probeProviderErr(provider.ErrCredentialsRefreshDisabled),
			wantCode:   ErrCodeCredentialsRefreshDisabled,
			wantReason: "token_refresh_needed",
		},
		{
			name:       "access denied",
			err:        probeProviderErr(provider.ErrAccessDenied),
			wantCode:   ErrCodeAccessDenied,
			wantReason: "access_denied",
		},
		{
			name:       "invalid credentials",
			err:        probeProviderErr(provider.ErrInvalidCredentials),
			wantCode:   ErrCodeAccessDenied,
			wantReason: "invalid_credentials",
		},
		{
			name:       "throttled",
			err:        probeProviderErr(provider.ErrThrottled),
			wantCode:   ErrCodeThrottled,
			wantReason: "provider.throttled",
		},
		{
			name:       "provider unavailable",
			err:        probeProviderErr(provider.ErrProviderUnavailable),
			wantCode:   ErrCodeProviderUnavailable,
			wantReason: "provider.unavailable",
		},
		{
			name:       "transient network",
			err:        &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: io.ErrUnexpectedEOF},
			wantCode:   ErrCodeTransient,
			wantReason: "transient.network",
		},
		{
			name:       "context canceled",
			err:        &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: context.Canceled},
			wantCode:   ErrCodeTimeout,
			wantReason: "interrupted.canceled",
		},
		{
			name:       "internal",
			err:        &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New("unexpected failure")},
			wantCode:   ErrCodeInternal,
			wantReason: "internal",
		},
	}

	layout := DestLayout{ProviderID: string(provider.ProviderS3), Prefix: "landing/"}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dst := newProbeTestProvider()
			dst.putErr = tt.err

			cap := liveIfAbsentCapability(context.Background(), dst, layout, CollisionSkipIfDuplicate, false)
			require.Equal(t, preflight.IfAbsentProbeInconclusive, cap.ProbeStatus)
			require.Nil(t, cap.Honored)
			require.True(t, cap.FallbackActive)
			require.NotEmpty(t, cap.ProbeError)
			require.Equal(t, tt.wantCode, cap.ProbeErrorCode)
			require.Equal(t, tt.wantReason, cap.ProbeErrorReason)

			// Verify warning details survive sanitizeDetails intact.
			warn := fallbackWarning(string(provider.ProviderS3), CollisionSkipIfDuplicate, cap)
			require.NotNil(t, warn)
			require.Equal(t, ifAbsentFallbackWarningCode, warn.Code)
			sanitized := sanitizeDetails(warn.Details)
			require.Equal(t, string(preflight.IfAbsentProbeInconclusive), sanitized["dest_ifabsent_probe_status"])
			require.Equal(t, tt.wantCode, sanitized["probe_error_code"])
			require.Equal(t, tt.wantReason, sanitized["probe_error_reason"])
			require.NotEmpty(t, sanitized["probe_error"])

			// Verify SummaryRecord struct and JSON wire shape.
			stats := newRunStats()
			summary := stats.summary("s3://dest-bucket/landing/", CollisionSkipIfDuplicate, false, cap, ConcurrencyStats{})
			require.Equal(t, tt.wantCode, summary.ProbeErrorCode)
			require.Equal(t, tt.wantReason, summary.ProbeErrorReason)

			raw, err := json.Marshal(summary)
			require.NoError(t, err)
			var wire map[string]any
			require.NoError(t, json.Unmarshal(raw, &wire))
			require.Equal(t, tt.wantCode, wire["probe_error_code"])
			require.Equal(t, tt.wantReason, wire["probe_error_reason"])
		})
	}
}

func TestIfAbsentProbeDryRunAndReadOnlyEmitMutationDisabledReasonWithoutCode(t *testing.T) {
	layout := DestLayout{ProviderID: string(provider.ProviderS3), Prefix: "landing/"}
	cases := []struct {
		name string
		cap  IfAbsentCapability
	}{
		{
			name: "dry-run",
			cap:  dryRunIfAbsentCapability(string(provider.ProviderS3), CollisionSkipIfDuplicate),
		},
		{
			name: "read-only",
			cap:  liveIfAbsentCapability(context.Background(), newProbeTestProvider(), layout, CollisionSkipIfDuplicate, true),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, preflight.IfAbsentProbeInconclusive, tc.cap.ProbeStatus)
			require.Nil(t, tc.cap.Honored)
			require.True(t, tc.cap.FallbackActive)
			require.Equal(t, "mutation disabled for dry-run or readonly mode", tc.cap.ProbeError)
			require.Empty(t, tc.cap.ProbeErrorCode)
			require.Equal(t, ProbeErrorReasonMutationDisabled, tc.cap.ProbeErrorReason)

			warn := fallbackWarning(string(provider.ProviderS3), CollisionSkipIfDuplicate, tc.cap)
			require.NotNil(t, warn)
			_, hasCode := warn.Details["probe_error_code"]
			require.False(t, hasCode, "probe_error_code must be absent for %s", tc.name)
			require.Equal(t, ProbeErrorReasonMutationDisabled, warn.Details["probe_error_reason"])

			summary := newRunStats().summary("s3://dest-bucket/landing/", CollisionSkipIfDuplicate, tc.name == "dry-run", tc.cap, ConcurrencyStats{})
			raw, err := json.Marshal(summary)
			require.NoError(t, err)
			var wire map[string]any
			require.NoError(t, json.Unmarshal(raw, &wire))
			_, hasCode = wire["probe_error_code"]
			require.False(t, hasCode, "summary probe_error_code must be absent for %s", tc.name)
			require.Equal(t, ProbeErrorReasonMutationDisabled, wire["probe_error_reason"])
		})
	}
}

func TestIfAbsentProbeHonoredAndErrorFreeNotHonoredOmitCauseFields(t *testing.T) {
	layout := DestLayout{ProviderID: string(provider.ProviderS3), Prefix: "landing/"}

	t.Run("honored", func(t *testing.T) {
		dst := newProbeTestProvider()
		cap := liveIfAbsentCapability(context.Background(), dst, layout, CollisionSkipIfDuplicate, false)
		require.Equal(t, preflight.IfAbsentProbeHonored, cap.ProbeStatus)
		require.NotNil(t, cap.Honored)
		require.True(t, *cap.Honored)
		require.False(t, cap.FallbackActive)
		require.Empty(t, cap.ProbeError)
		require.Empty(t, cap.ProbeErrorCode)
		require.Empty(t, cap.ProbeErrorReason)
		require.Nil(t, fallbackWarning(string(provider.ProviderS3), CollisionSkipIfDuplicate, cap))

		summary := newRunStats().summary("s3://dest-bucket/landing/", CollisionSkipIfDuplicate, false, cap, ConcurrencyStats{})
		raw, err := json.Marshal(summary)
		require.NoError(t, err)
		var wire map[string]any
		require.NoError(t, json.Unmarshal(raw, &wire))
		_, hasCode := wire["probe_error_code"]
		_, hasReason := wire["probe_error_reason"]
		require.False(t, hasCode)
		require.False(t, hasReason)
	})

	t.Run("not_honored without error", func(t *testing.T) {
		dst := newProbeTestProvider()
		dst.ignoreIfAbsent = true
		cap := liveIfAbsentCapability(context.Background(), dst, layout, CollisionSkipIfDuplicate, false)
		require.Equal(t, preflight.IfAbsentProbeNotHonored, cap.ProbeStatus)
		require.NotNil(t, cap.Honored)
		require.False(t, *cap.Honored)
		require.True(t, cap.FallbackActive)
		require.Empty(t, cap.ProbeError)
		require.Empty(t, cap.ProbeErrorCode)
		require.Empty(t, cap.ProbeErrorReason)

		warn := fallbackWarning(string(provider.ProviderS3), CollisionSkipIfDuplicate, cap)
		require.NotNil(t, warn)
		expectedDetails := map[string]any{
			"on_collision":                    CollisionSkipIfDuplicate,
			"fallback":                        "head_compare",
			"dest_ifabsent_probe_status":      string(preflight.IfAbsentProbeNotHonored),
			"dest_ifabsent_honored":           cap.Honored,
			"cross_process_atomicity_limited": true,
			"provider":                        string(provider.ProviderS3),
		}
		require.Equal(t, expectedDetails, warn.Details)

		summary := newRunStats().summary("s3://dest-bucket/landing/", CollisionSkipIfDuplicate, false, cap, ConcurrencyStats{})
		raw, err := json.Marshal(summary)
		require.NoError(t, err)
		var wire map[string]any
		require.NoError(t, json.Unmarshal(raw, &wire))
		_, hasCode := wire["probe_error_code"]
		_, hasReason := wire["probe_error_reason"]
		require.False(t, hasCode)
		require.False(t, hasReason)
	})
}

func TestRunnerEmitsProbeCauseCodeOnWarningAndSummary(t *testing.T) {
	dst := newProbeTestProvider()
	dst.putErr = probeProviderErr(provider.ErrCredentialsRefreshDisabled)

	src := newCopyMemoryProvider()
	src.putFixture("a/file.txt", "hello", "etag-1")

	sink := &collectSink{}
	cfg := dryRunConfig(sink)
	cfg.Destination.Provider = dst
	cfg.DryRun = false
	runner, err := NewRunner(cfg)
	require.NoError(t, err)

	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`
	sum, _ := runner.Run(context.Background(), copySource(src, inputLine))

	require.Equal(t, ErrCodeCredentialsRefreshDisabled, sum.ProbeErrorCode)
	require.Equal(t, "token_refresh_needed", sum.ProbeErrorReason)

	require.Len(t, sink.warnings, 1)
	require.Equal(t, ifAbsentFallbackWarningCode, sink.warnings[0].Code)
	require.Equal(t, ErrCodeCredentialsRefreshDisabled, sink.warnings[0].Details["probe_error_code"])
	require.Equal(t, "token_refresh_needed", sink.warnings[0].Details["probe_error_reason"])

	require.Len(t, sink.summaries, 1)
	require.Equal(t, ErrCodeCredentialsRefreshDisabled, sink.summaries[0].ProbeErrorCode)
	require.Equal(t, "token_refresh_needed", sink.summaries[0].ProbeErrorReason)
}
