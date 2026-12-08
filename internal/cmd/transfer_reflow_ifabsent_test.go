package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
)

type cliProbeTestProvider struct {
	putErr         error
	ignoreIfAbsent bool
	created        map[string]bool
}

func newCLIProbeTestProvider() *cliProbeTestProvider {
	return &cliProbeTestProvider{created: map[string]bool{}}
}

func (p *cliProbeTestProvider) List(context.Context, provider.ListOptions) (*provider.ListResult, error) {
	return &provider.ListResult{}, nil
}

func (p *cliProbeTestProvider) Head(context.Context, string) (*provider.ObjectMeta, error) {
	return nil, &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Err: provider.ErrNotFound}
}

func (p *cliProbeTestProvider) Close() error { return nil }

func (p *cliProbeTestProvider) DeleteObject(_ context.Context, key string) error {
	delete(p.created, key)
	return nil
}

func (p *cliProbeTestProvider) PutObjectConditional(_ context.Context, key string, _ io.Reader, _ int64, precond provider.PutPrecondition) (provider.PutResult, error) {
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

func cliProbeProviderErr(sentinel error) error {
	return &provider.ProviderError{
		Op:       "PutObjectConditional",
		Provider: provider.ProviderS3,
		Bucket:   "dest-bucket",
		Key:      ".gonimbus-preflight/probe",
		Err:      errors.Join(sentinel, errors.New("sdk detail")),
	}
}

func emitWarningDetails(t *testing.T, collCfg collisionConfig, dest *reflowDestSpec, cap reflowIfAbsentCapability) (map[string]any, bool) {
	t.Helper()
	var buf bytes.Buffer
	w := output.NewJSONLWriter(&buf, "job-probe-test", "s3")
	t.Cleanup(func() { _ = w.Close() })
	require.NoError(t, emitIfAbsentFallbackWarning(context.Background(), w, collCfg, dest, cap))
	if buf.Len() == 0 {
		return nil, false
	}
	var env struct {
		Type string `json:"type"`
		Data struct {
			Code    string         `json:"code"`
			Message string         `json:"message"`
			Details map[string]any `json:"details"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &env))
	require.Equal(t, reflowpkg.WarningRecordType, env.Type)
	require.Equal(t, ifAbsentFallbackWarning, env.Data.Code)
	return env.Data.Details, true
}

func marshalSummaryMap(t *testing.T, sum reflowpkg.SummaryRecord) map[string]any {
	t.Helper()
	raw, err := json.Marshal(sum)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

func TestCLIIfAbsentProbeCauseCodeAllErrorClasses(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantCode   string
		wantReason string
	}{
		{
			name:       "credentials expired",
			err:        cliProbeProviderErr(provider.ErrCredentialsExpired),
			wantCode:   output.ErrCodeCredentialsExpired,
			wantReason: "credentials_expired",
		},
		{
			name:       "credentials refresh failed",
			err:        cliProbeProviderErr(provider.ErrCredentialsRefreshFailed),
			wantCode:   output.ErrCodeCredentialsRefreshFailed,
			wantReason: "credentials_refresh_failed",
		},
		{
			name:       "credentials refresh disabled",
			err:        cliProbeProviderErr(provider.ErrCredentialsRefreshDisabled),
			wantCode:   output.ErrCodeCredentialsRefreshDisabled,
			wantReason: "token_refresh_needed",
		},
		{
			name:       "access denied",
			err:        cliProbeProviderErr(provider.ErrAccessDenied),
			wantCode:   output.ErrCodeAccessDenied,
			wantReason: "access_denied",
		},
		{
			name:       "invalid credentials",
			err:        cliProbeProviderErr(provider.ErrInvalidCredentials),
			wantCode:   output.ErrCodeAccessDenied,
			wantReason: "invalid_credentials",
		},
		{
			name:       "throttled",
			err:        cliProbeProviderErr(provider.ErrThrottled),
			wantCode:   output.ErrCodeThrottled,
			wantReason: "provider.throttled",
		},
		{
			name:       "provider unavailable",
			err:        cliProbeProviderErr(provider.ErrProviderUnavailable),
			wantCode:   output.ErrCodeProviderUnavailable,
			wantReason: "provider.unavailable",
		},
		{
			name:       "transient network",
			err:        &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: io.ErrUnexpectedEOF},
			wantCode:   output.ErrCodeTransient,
			wantReason: "transient.network",
		},
		{
			name:       "context canceled",
			err:        &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: context.Canceled},
			wantCode:   output.ErrCodeTimeout,
			wantReason: "interrupted.canceled",
		},
		{
			name:       "internal",
			err:        &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New("unexpected failure")},
			wantCode:   output.ErrCodeInternal,
			wantReason: "internal",
		},
	}

	dest := &reflowDestSpec{Provider: string(provider.ProviderS3), Prefix: "landing/"}
	collCfg := collisionConfig{Mode: reflowCollisionSkip}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dst := newCLIProbeTestProvider()
			dst.putErr = tt.err

			cap := detectReflowIfAbsentCapability(context.Background(), dst, dest, collCfg, false)
			require.Equal(t, preflight.IfAbsentProbeInconclusive, cap.ProbeStatus)
			require.Nil(t, cap.Honored)
			require.True(t, cap.FallbackActive)
			require.NotEmpty(t, cap.ProbeError)
			require.Equal(t, tt.wantCode, cap.ProbeErrorCode)
			require.Equal(t, tt.wantReason, cap.ProbeErrorReason)

			details, emitted := emitWarningDetails(t, collCfg, dest, cap)
			require.True(t, emitted)
			require.Equal(t, string(preflight.IfAbsentProbeInconclusive), details["dest_ifabsent_probe_status"])
			require.Equal(t, tt.wantCode, details["probe_error_code"])
			require.Equal(t, tt.wantReason, details["probe_error_reason"])
			require.Equal(t, cap.ProbeError, details["probe_error"])

			summary := newReflowRunStats().summary("s3://dest-bucket/landing/", false, collCfg, cap, reflowpkg.ConcurrencyStats{}, 0, 0)
			wire := marshalSummaryMap(t, summary)
			require.Equal(t, tt.wantCode, wire["probe_error_code"])
			require.Equal(t, tt.wantReason, wire["probe_error_reason"])
		})
	}
}

func TestCLIIfAbsentProbeDryRunAndReadOnlyEmitMutationDisabledReasonWithoutCode(t *testing.T) {
	dest := &reflowDestSpec{Provider: string(provider.ProviderS3), Prefix: "landing/"}
	collCfg := collisionConfig{Mode: reflowCollisionSkip}

	t.Run("dry-run", func(t *testing.T) {
		cap := detectReflowIfAbsentCapability(context.Background(), newCLIProbeTestProvider(), dest, collCfg, true)
		require.Equal(t, preflight.IfAbsentProbeInconclusive, cap.ProbeStatus)
		require.Nil(t, cap.Honored)
		require.True(t, cap.FallbackActive)
		require.Equal(t, "mutation disabled for dry-run or readonly mode", cap.ProbeError)
		require.Empty(t, cap.ProbeErrorCode)
		require.Equal(t, reflowpkg.ProbeErrorReasonMutationDisabled, cap.ProbeErrorReason)

		details, emitted := emitWarningDetails(t, collCfg, dest, cap)
		require.True(t, emitted)
		_, hasCode := details["probe_error_code"]
		require.False(t, hasCode)
		require.Equal(t, reflowpkg.ProbeErrorReasonMutationDisabled, details["probe_error_reason"])

		summary := newReflowRunStats().summary("s3://dest-bucket/landing/", true, collCfg, cap, reflowpkg.ConcurrencyStats{}, 0, 0)
		wire := marshalSummaryMap(t, summary)
		_, hasCode = wire["probe_error_code"]
		require.False(t, hasCode)
		require.Equal(t, reflowpkg.ProbeErrorReasonMutationDisabled, wire["probe_error_reason"])
	})

	t.Run("read-only", func(t *testing.T) {
		prev := readOnly
		readOnly = true
		t.Cleanup(func() { readOnly = prev })

		cap := detectReflowIfAbsentCapability(context.Background(), newCLIProbeTestProvider(), dest, collCfg, false)
		require.Equal(t, preflight.IfAbsentProbeInconclusive, cap.ProbeStatus)
		require.Nil(t, cap.Honored)
		require.True(t, cap.FallbackActive)
		require.Equal(t, "mutation disabled for dry-run or readonly mode", cap.ProbeError)
		require.Empty(t, cap.ProbeErrorCode)
		require.Equal(t, reflowpkg.ProbeErrorReasonMutationDisabled, cap.ProbeErrorReason)

		details, emitted := emitWarningDetails(t, collCfg, dest, cap)
		require.True(t, emitted)
		_, hasCode := details["probe_error_code"]
		require.False(t, hasCode)
		require.Equal(t, reflowpkg.ProbeErrorReasonMutationDisabled, details["probe_error_reason"])

		summary := newReflowRunStats().summary("s3://dest-bucket/landing/", false, collCfg, cap, reflowpkg.ConcurrencyStats{}, 0, 0)
		wire := marshalSummaryMap(t, summary)
		_, hasCode = wire["probe_error_code"]
		require.False(t, hasCode)
		require.Equal(t, reflowpkg.ProbeErrorReasonMutationDisabled, wire["probe_error_reason"])
	})
}

func TestCLIIfAbsentProbeHonoredAndErrorFreeNotHonoredOmitCauseFields(t *testing.T) {
	dest := &reflowDestSpec{Provider: string(provider.ProviderS3), Prefix: "landing/"}
	collCfg := collisionConfig{Mode: reflowCollisionSkip}

	t.Run("honored", func(t *testing.T) {
		dst := newCLIProbeTestProvider()
		cap := detectReflowIfAbsentCapability(context.Background(), dst, dest, collCfg, false)
		require.Equal(t, preflight.IfAbsentProbeHonored, cap.ProbeStatus)
		require.NotNil(t, cap.Honored)
		require.True(t, *cap.Honored)
		require.False(t, cap.FallbackActive)
		require.Empty(t, cap.ProbeError)
		require.Empty(t, cap.ProbeErrorCode)
		require.Empty(t, cap.ProbeErrorReason)

		_, emitted := emitWarningDetails(t, collCfg, dest, cap)
		require.False(t, emitted)

		summary := newReflowRunStats().summary("s3://dest-bucket/landing/", false, collCfg, cap, reflowpkg.ConcurrencyStats{}, 0, 0)
		wire := marshalSummaryMap(t, summary)
		_, hasCode := wire["probe_error_code"]
		_, hasReason := wire["probe_error_reason"]
		require.False(t, hasCode)
		require.False(t, hasReason)
	})

	t.Run("not_honored without error", func(t *testing.T) {
		dst := newCLIProbeTestProvider()
		dst.ignoreIfAbsent = true
		cap := detectReflowIfAbsentCapability(context.Background(), dst, dest, collCfg, false)
		require.Equal(t, preflight.IfAbsentProbeNotHonored, cap.ProbeStatus)
		require.NotNil(t, cap.Honored)
		require.False(t, *cap.Honored)
		require.True(t, cap.FallbackActive)
		require.Empty(t, cap.ProbeError)
		require.Empty(t, cap.ProbeErrorCode)
		require.Empty(t, cap.ProbeErrorReason)

		details, emitted := emitWarningDetails(t, collCfg, dest, cap)
		require.True(t, emitted)
		require.Equal(t, map[string]any{
			"on_collision":                    reflowCollisionSkip,
			"fallback":                        "head_compare",
			"dest_ifabsent_probe_status":      string(preflight.IfAbsentProbeNotHonored),
			"dest_ifabsent_honored":           false,
			"cross_process_atomicity_limited": true,
			"provider":                        string(provider.ProviderS3),
		}, details)

		summary := newReflowRunStats().summary("s3://dest-bucket/landing/", false, collCfg, cap, reflowpkg.ConcurrencyStats{}, 0, 0)
		wire := marshalSummaryMap(t, summary)
		_, hasCode := wire["probe_error_code"]
		_, hasReason := wire["probe_error_reason"]
		require.False(t, hasCode)
		require.False(t, hasReason)
	})
}

func TestIfAbsentProbeCauseMatchesOperationErrorVocabulary(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"credentials expired", cliProbeProviderErr(provider.ErrCredentialsExpired)},
		{"credentials refresh failed", cliProbeProviderErr(provider.ErrCredentialsRefreshFailed)},
		{"credentials refresh disabled", cliProbeProviderErr(provider.ErrCredentialsRefreshDisabled)},
		{"access denied", cliProbeProviderErr(provider.ErrAccessDenied)},
		{"invalid credentials", cliProbeProviderErr(provider.ErrInvalidCredentials)},
		{"throttled", cliProbeProviderErr(provider.ErrThrottled)},
		{"provider unavailable", cliProbeProviderErr(provider.ErrProviderUnavailable)},
		{"transient network", &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: io.ErrUnexpectedEOF}},
		{"context canceled", &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: context.Canceled}},
		{"internal", &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New("unexpected failure")}},
	}

	dest := &reflowDestSpec{Provider: string(provider.ProviderS3), Prefix: "landing/"}
	collCfg := collisionConfig{Mode: reflowCollisionSkip}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dst := newCLIProbeTestProvider()
			dst.putErr = tt.err
			cap := detectReflowIfAbsentCapability(context.Background(), dst, dest, collCfg, false)

			details, emitted := emitWarningDetails(t, collCfg, dest, cap)
			require.True(t, emitted)

			classification := classifyTransferReflowRunErrorWithConfig(tt.err, transferReflowCheckpointConfig{})
			opCause := reflowOperationErrorCause(tt.err, classification)
			require.NotNil(t, opCause)

			require.Equal(t, opCause.Code, details["probe_error_code"], "warning probe_error_code must match operation.error.v1 cause.code")
			require.Equal(t, opCause.Reason, details["probe_error_reason"], "warning probe_error_reason must match operation.error.v1 cause.reason")

			summary := newReflowRunStats().summary("s3://dest-bucket/landing/", false, collCfg, cap, reflowpkg.ConcurrencyStats{}, 0, 0)
			require.Equal(t, opCause.Code, summary.ProbeErrorCode, "summary probe_error_code must match operation.error.v1 cause.code")
			require.Equal(t, opCause.Reason, summary.ProbeErrorReason, "summary probe_error_reason must match operation.error.v1 cause.reason")
		})
	}
}

func TestCLIIfAbsentProbeErrorRedactsSensitiveMaterial(t *testing.T) {
	dest := &reflowDestSpec{Provider: string(provider.ProviderS3), Prefix: "landing/"}
	collCfg := collisionConfig{Mode: reflowCollisionSkip}

	cases := []struct {
		name           string
		err            error
		forbiddenParts []string
		wantCode       string
		wantReason     string
	}{
		{
			name: "bearer token and signed URL",
			err: &provider.ProviderError{
				Op:       "PutObjectConditional",
				Provider: provider.ProviderS3,
				Err: errors.Join(
					provider.ErrAccessDenied,
					errors.New("request failed: Authorization: Bearer SECRET-BEARER-TOKEN https://bucket.example.com/key?X-Amz-Signature=SIGSECRET123&X-Amz-Security-Token=TOKSECRET456"),
				),
			},
			forbiddenParts: []string{"SECRET-BEARER-TOKEN", "SIGSECRET123", "TOKSECRET456"},
			wantCode:       output.ErrCodeAccessDenied,
			wantReason:     "access_denied",
		},
		{
			name: "SSO refresh secrets and local cache path",
			err: &provider.ProviderError{
				Op:       "PutObjectConditional",
				Provider: provider.ProviderS3,
				Err: errors.Join(
					provider.ErrCredentialsRefreshFailed,
					errors.New("refresh_token=FAKE-REFRESH-SECRET access_token=FAKE-ACCESS-SECRET client_secret=FAKE-CLIENT-SECRET /home/someone/.aws/sso/cache/0123456789abcdef.json"),
				),
			},
			forbiddenParts: []string{"FAKE-REFRESH-SECRET", "FAKE-ACCESS-SECRET", "FAKE-CLIENT-SECRET", "/home/someone", ".aws/sso/cache", "0123456789abcdef"},
			wantCode:       output.ErrCodeCredentialsRefreshFailed,
			wantReason:     "credentials_refresh_failed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := newCLIProbeTestProvider()
			dst.putErr = tc.err

			cap := detectReflowIfAbsentCapability(context.Background(), dst, dest, collCfg, false)
			require.Equal(t, tc.wantCode, cap.ProbeErrorCode)
			require.Equal(t, tc.wantReason, cap.ProbeErrorReason)

			details, emitted := emitWarningDetails(t, collCfg, dest, cap)
			require.True(t, emitted)
			probeErr, ok := details["probe_error"].(string)
			require.True(t, ok)
			require.NotEmpty(t, probeErr)
			for _, secret := range tc.forbiddenParts {
				require.NotContains(t, probeErr, secret, "probe_error leaked %q: %s", secret, probeErr)
			}
		})
	}
}

func TestCLIIfAbsentProbeErrorRedactsQuotedOAuthAndAuthHeaderPayloads(t *testing.T) {
	dest := &reflowDestSpec{Provider: string(provider.ProviderS3), Prefix: "landing/"}
	collCfg := collisionConfig{Mode: reflowCollisionSkip}

	// Each case isolates a single payload shape without any other sensitive
	// marker so the test proves the dedicated pattern catches it on its own.
	cases := []struct {
		name   string
		err    error
		secret string
	}{
		{
			name:   "json refresh_token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"refresh_token":"FAKE-REFRESH"}`)},
			secret: "FAKE-REFRESH",
		},
		{
			name:   "json access_token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"access_token":"FAKE-ACCESS"}`)},
			secret: "FAKE-ACCESS",
		},
		{
			name:   "json client_secret",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"client_secret":"FAKE-CLIENT"}`)},
			secret: "FAKE-CLIENT",
		},
		{
			name:   "json authorization bearer",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"Authorization":"Bearer FAKE-BEARER-JSON"}`)},
			secret: "FAKE-BEARER-JSON",
		},
		{
			name:   "go map authorization bearer",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`map[Authorization:[Bearer FAKE-BEARER-MAP]]`)},
			secret: "FAKE-BEARER-MAP",
		},
		{
			name:   "credential sentinel fixed message without regex reliance",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.Join(provider.ErrCredentialsExpired, errors.New("raw opaque blob UNSTRUCTURED-SECRET-BLOB"))},
			secret: "UNSTRUCTURED-SECRET-BLOB",
		},
		{
			name:   "backslash-escaped json refresh_token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{\"refresh_token\":\"FAKE-ESCAPED-REFRESH\"}`)},
			secret: "FAKE-ESCAPED-REFRESH",
		},
		{
			name:   "backslash-escaped json client_secret",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{\"client_secret\":\"FAKE-ESCAPED-SECRET\"}`)},
			secret: "FAKE-ESCAPED-SECRET",
		},
		{
			name:   "escaped newline between refresh_token key and value",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`\"refresh_token\":\n \"FAKE-NL-REFRESH\"`)},
			secret: "FAKE-NL-REFRESH",
		},
		{
			name:   "escaped tab between access_token key and value",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`\"access_token\":\t\"FAKE-TAB-ACCESS\"`)},
			secret: "FAKE-TAB-ACCESS",
		},
		{
			name:   "escaped newline between id_token key and value",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`\"id_token\":\n \"FAKE-NL-ID\"`)},
			secret: "FAKE-NL-ID",
		},
		{
			name:   "escaped tab between client_secret key and value",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`\"client_secret\":\t\"FAKE-TAB-CLIENT\"`)},
			secret: "FAKE-TAB-CLIENT",
		},
		{
			name:   "unicode-escaped refresh_token key",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"refresh\u005ftoken":"FAKE-UNICODE-REFRESH"}`)},
			secret: "FAKE-UNICODE-REFRESH",
		},
		{
			name:   "json authorization bearer with tab separator",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"Authorization":"Bearer\tFAKE-TAB-BEARER"}`)},
			secret: "FAKE-TAB-BEARER",
		},
		{
			name:   "twice-json-encoded unicode refresh_token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`"\"{\\\"refresh\\\\u005ftoken\\\":\\\"FAKE-TWICE-REFRESH\\\"}\""`)},
			secret: "FAKE-TWICE-REFRESH",
		},
		{
			name:   "twice-json-encoded authorization bearer with tab",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`"\"{\\\"Authorization\\\":\\\"Bearer\\\\tFAKE-TWICE-BEARER\\\"}\""`)},
			secret: "FAKE-TWICE-BEARER",
		},
		{
			name:   "json authorization bearer with form-feed separator",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"Authorization":"Bearer\fFAKE-FF-BEARER"}`)},
			secret: "FAKE-FF-BEARER",
		},
		{
			name:   "80 escaped tabs before Bearer",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"Authorization":"` + strings.Repeat(`\t`, 80) + `Bearer FAKE-80TABS-BEARER"}`)},
			secret: "FAKE-80TABS-BEARER",
		},
		{
			name:   "80 literal spaces before Bearer",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"Authorization":"` + strings.Repeat(" ", 80) + `Bearer FAKE-80SPACES-BEARER"}`)},
			secret: "FAKE-80SPACES-BEARER",
		},
		{
			name:   "unicode-escaped equals in token key-value",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"error":"token\u003dFAKE-UEQ-TOKEN"}`)},
			secret: "FAKE-UEQ-TOKEN",
		},
		{
			name:   "unicode-escaped sessiontoken key-value",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`session\u0074oken=FAKE-USESS-TOKEN`)},
			secret: "FAKE-USESS-TOKEN",
		},
		{
			name:   "unicode-escaped colon in x-amz-signature",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`x-amz-signature\u003aFAKE-UAMZ-SIG`)},
			secret: "FAKE-UAMZ-SIG",
		},
		{
			name:   "token key-value with semicolon suffix",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`token="prefix;FAKE-SEMI-TOKEN"`)},
			secret: "FAKE-SEMI-TOKEN",
		},
		{
			name:   "80 escaped backspaces before Bearer",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"Authorization":"` + strings.Repeat(`\b`, 80) + `Bearer FAKE-80BS-BEARER"}`)},
			secret: "FAKE-80BS-BEARER",
		},
		{
			name:   "quoted json token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"token":"FAKE-JSON-TOKEN"}`)},
			secret: "FAKE-JSON-TOKEN",
		},
		{
			name:   "quoted json x-amz-security-token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"x-amz-security-token":"FAKE-AMZ-SECTOK"}`)},
			secret: "FAKE-AMZ-SECTOK",
		},
		{
			name:   "escaped json x-amz-security-token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{\"x-amz-security-token\":\"FAKE-ESC-AMZ-SECTOK\"}`)},
			secret: "FAKE-ESC-AMZ-SECTOK",
		},
		{
			name:   "unicode-escaped unix credential cache path",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`open /home/someone/\u002eaws/sso/cache/FAKE-UNIX-CACHE.json: denied`)},
			secret: "FAKE-UNIX-CACHE",
		},
		{
			name:   "unicode-escaped windows credential cache path",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`open C:\\Users\\someone\\\u002eaws\\sso\\cache\\FAKE-WIN-CACHE.json: denied`)},
			secret: "FAKE-WIN-CACHE",
		},
		{
			name:   "json array value for x-amz-security-token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"x-amz-security-token":["FAKE-ARRAY-SECRET"]}`)},
			secret: "FAKE-ARRAY-SECRET",
		},
		{
			name:   "json object value for token",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"token":{"nested":"FAKE-OBJECT-SECRET"}}`)},
			secret: "FAKE-OBJECT-SECRET",
		},
		{
			name:   "json numeric value for sig",
			err:    &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: errors.New(`{"sig":123456}`)},
			secret: "123456",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := newCLIProbeTestProvider()
			dst.putErr = tc.err

			cap := detectReflowIfAbsentCapability(context.Background(), dst, dest, collCfg, false)
			details, emitted := emitWarningDetails(t, collCfg, dest, cap)
			require.True(t, emitted)
			probeErr, ok := details["probe_error"].(string)
			require.True(t, ok)
			require.NotEmpty(t, probeErr)
			require.NotContains(t, probeErr, tc.secret, "probe_error leaked %q: %s", tc.secret, probeErr)
		})
	}

	for _, field := range []string{"refresh_token", "access_token", "id_token", "client_secret"} {
		t.Run("over-2048-byte json "+field+" spanning truncation boundary", func(t *testing.T) {
			const secret = "FAKE-LONG-SECRET-TOKEN-VALUE"
			// Calibrate against the full ProviderError.Error() string (which
			// prepends "s3 PutObjectConditional: ") so the secret begins before
			// byte 2048 and its tail and closing quote sit after byte 2048.
			overhead := len("s3 PutObjectConditional: ") + len(`{"pad":"`) + len(`","`) + len(field) + len(`":"`)
			padLen := 2030 - overhead
			err := &provider.ProviderError{
				Op:       "PutObjectConditional",
				Provider: provider.ProviderS3,
				Err:      errors.New(`{"pad":"` + strings.Repeat("a", padLen) + `","` + field + `":"` + secret + `"}`),
			}
			full := err.Error()
			idx := strings.Index(full, secret)
			require.Greater(t, idx, 0)
			require.Less(t, idx, 2048, "secret must start before byte 2048")
			require.Greater(t, idx+len(secret), 2048, "secret and closing quote must span past byte 2048")

			dst := newCLIProbeTestProvider()
			dst.putErr = err
			cap := detectReflowIfAbsentCapability(context.Background(), dst, dest, collCfg, false)
			details, emitted := emitWarningDetails(t, collCfg, dest, cap)
			require.True(t, emitted)
			probeErr, ok := details["probe_error"].(string)
			require.True(t, ok)
			require.NotEmpty(t, probeErr)
			require.NotContains(t, probeErr, "FAKE-LONG", "probe_error leaked secret fragment: %s", probeErr)
		})
	}
}

func TestIfAbsentProbeEmittedOperationErrorParityForInvalidCredentialsAndCanceled(t *testing.T) {
	dest := &reflowDestSpec{Provider: string(provider.ProviderS3), Prefix: "landing/"}
	collCfg := collisionConfig{Mode: reflowCollisionSkip}

	cases := []struct {
		name       string
		err        error
		wantCode   string
		wantReason string
	}{
		{
			name:       "invalid credentials",
			err:        cliProbeProviderErr(provider.ErrInvalidCredentials),
			wantCode:   output.ErrCodeAccessDenied,
			wantReason: "invalid_credentials",
		},
		{
			name:       "context canceled",
			err:        &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: context.Canceled},
			wantCode:   output.ErrCodeTimeout,
			wantReason: "interrupted.canceled",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := newCLIProbeTestProvider()
			dst.putErr = tc.err
			cap := detectReflowIfAbsentCapability(context.Background(), dst, dest, collCfg, false)
			details, emitted := emitWarningDetails(t, collCfg, dest, cap)
			require.True(t, emitted)
			require.Equal(t, tc.wantCode, details["probe_error_code"])
			require.Equal(t, tc.wantReason, details["probe_error_reason"])

			// 1. Aggregate terminal operation.error.v1 via reflowRunErrors.observeCodeWithReason + terminal + emit.
			var aggOut bytes.Buffer
			aggTerm := &reflowTerminalState{runID: "run-agg", started: true}
			code := reflowErrCode(tc.err)
			aggTerm.runErrs.observeCodeWithReason(code, reflowReasonForErr(tc.err, code), time.Now().UTC())
			class, cause, at, ok := aggTerm.runErrs.terminal()
			require.True(t, ok)
			require.NoError(t, aggTerm.emit(&aggOut, class, cause, nil, at, false))
			var aggRec opcheckpoint.ErrorRecord
			require.NoError(t, json.Unmarshal(aggOut.Bytes(), &aggRec))
			require.Equal(t, details["probe_error_code"], aggRec.Data.Cause.Code)
			require.Equal(t, details["probe_error_reason"], aggRec.Data.Cause.Reason)

			// 2. Fallback terminal operation.error.v1 via emitFallback.
			var fbOut bytes.Buffer
			fbTerm := &reflowTerminalState{runID: "run-fb", started: true}
			fbTerm.emitFallback(&fbOut, tc.err)
			var fbRec opcheckpoint.ErrorRecord
			require.NoError(t, json.Unmarshal(fbOut.Bytes(), &fbRec))
			require.Equal(t, details["probe_error_code"], fbRec.Data.Cause.Code)
			require.Equal(t, details["probe_error_reason"], fbRec.Data.Cause.Reason)
		})
	}
}
