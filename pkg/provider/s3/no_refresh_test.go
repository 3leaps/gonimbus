package s3

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials/ssocreds"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/provider"
)

// ssoFixture is a hermetic AWS SSO setup: a shared config profile bound to an
// sso-session, a cached token file, and local stand-ins for the token (OIDC),
// SSO portal and S3 endpoints that count their calls.
type ssoFixture struct {
	tokenPath  string
	oidcCalls  atomic.Int64
	ssoCalls   atomic.Int64
	s3Calls    atomic.Int64
	s3Endpoint string
}

func newSSOFixture(t *testing.T, tokenExpiresAt time.Time) *ssoFixture {
	t.Helper()
	f := &ssoFixture{}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"} {
		t.Setenv(name, "")
	}
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	oidc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		f.oidcCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"accessToken": "refreshed-access", "expiresIn": 3600, "refreshToken": "refreshed-refresh", "tokenType": "Bearer"})
	}))
	t.Cleanup(oidc.Close)
	sso := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		f.ssoCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"roleCredentials": map[string]any{
			"accessKeyId": "AKIDFIXTURE", "secretAccessKey": "fixture-secret", "sessionToken": "fixture-session",
			"expiration": time.Now().Add(time.Hour).UnixMilli(),
		}})
	}))
	t.Cleanup(sso.Close)
	s3srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		f.s3Calls.Add(1)
		w.Header().Set("ETag", `"fixture-etag"`)
		w.Header().Set("Content-Length", "7")
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(s3srv.Close)
	f.s3Endpoint = s3srv.URL
	t.Setenv("AWS_ENDPOINT_URL_SSO_OIDC", oidc.URL)
	t.Setenv("AWS_ENDPOINT_URL_SSO", sso.URL)

	configPath := filepath.Join(home, "aws-config")
	require.NoError(t, os.WriteFile(configPath, []byte(`[profile fixture]
sso_session = fixture-session
sso_account_id = 111111111111
sso_role_name = FixtureRole
region = us-east-1

[sso-session fixture-session]
sso_start_url = https://fixture.invalid/start
sso_region = us-east-1
`), 0o600))
	credsPath := filepath.Join(home, "aws-credentials")
	require.NoError(t, os.WriteFile(credsPath, nil, 0o600))
	t.Setenv("AWS_CONFIG_FILE", configPath)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credsPath)

	tokenPath, err := ssocreds.StandardCachedTokenFilepath("fixture-session")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(tokenPath), 0o700))
	cached, err := json.Marshal(map[string]any{
		"accessToken":  "cached-access",
		"expiresAt":    tokenExpiresAt.UTC().Format(time.RFC3339),
		"refreshToken": "cached-refresh",
		"clientId":     "fixture-client",
		"clientSecret": "fixture-client-secret",
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(tokenPath, cached, 0o600))
	// Backdate the file so a rewrite is visible in its mtime.
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(tokenPath, old, old))
	f.tokenPath = tokenPath
	return f
}

func (f *ssoFixture) head(t *testing.T, noRefresh bool) error {
	t.Helper()
	p, err := New(context.Background(), Config{
		Bucket:              "fixture-bucket",
		Region:              "us-east-1",
		Endpoint:            f.s3Endpoint,
		Profile:             "fixture",
		ForcePathStyle:      true,
		NoCredentialRefresh: noRefresh,
	})
	require.NoError(t, err)
	_, err = p.Head(context.Background(), "fixture.txt")
	return err
}

func TestNoCredentialRefresh_ExpiredTokenFailsClosedWithoutTouchingCache(t *testing.T) {
	f := newSSOFixture(t, time.Now().Add(-time.Hour))
	before, err := os.ReadFile(f.tokenPath)
	require.NoError(t, err)
	beforeInfo, err := os.Stat(f.tokenPath)
	require.NoError(t, err)

	err = f.head(t, true)
	require.Error(t, err)
	require.True(t, provider.IsCredentialsRefreshDisabled(err), "got %v", err)
	require.True(t, provider.IsCredentialsRefreshFailed(err))
	require.Zero(t, f.oidcCalls.Load(), "no token endpoint call")
	require.Zero(t, f.ssoCalls.Load())
	require.Zero(t, f.s3Calls.Load())

	after, err := os.ReadFile(f.tokenPath)
	require.NoError(t, err)
	afterInfo, err := os.Stat(f.tokenPath)
	require.NoError(t, err)
	require.Equal(t, before, after, "token cache bytes unchanged")
	require.Equal(t, beforeInfo.ModTime(), afterInfo.ModTime(), "token cache mtime unchanged")
}

func TestNoCredentialRefresh_ExpiredTokenWithoutRefreshTokenIsExpired(t *testing.T) {
	f := newSSOFixture(t, time.Now().Add(-time.Hour))
	// A cache without refresh material cannot be refreshed in any mode, so the
	// failure is reported as expired rather than as a refused refresh.
	cached, err := json.Marshal(map[string]any{
		"accessToken": "cached-access",
		"expiresAt":   time.Now().Add(-time.Hour).UTC().Format(time.RFC3339),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(f.tokenPath, cached, 0o600))
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(f.tokenPath, old, old))
	beforeInfo, err := os.Stat(f.tokenPath)
	require.NoError(t, err)

	err = f.head(t, true)
	require.Error(t, err)
	require.True(t, provider.IsCredentialsExpired(err), "got %v", err)
	require.False(t, provider.IsCredentialsRefreshDisabled(err))
	require.Zero(t, f.oidcCalls.Load())
	require.Zero(t, f.ssoCalls.Load())
	require.Zero(t, f.s3Calls.Load())
	after, err := os.ReadFile(f.tokenPath)
	require.NoError(t, err)
	require.Equal(t, cached, after)
	afterInfo, err := os.Stat(f.tokenPath)
	require.NoError(t, err)
	require.Equal(t, beforeInfo.ModTime(), afterInfo.ModTime())
}

func TestNoCredentialRefresh_UnexpiredTokenStillWorks(t *testing.T) {
	f := newSSOFixture(t, time.Now().Add(time.Hour))
	require.NoError(t, f.head(t, true))
	require.Zero(t, f.oidcCalls.Load())
	require.Equal(t, int64(1), f.ssoCalls.Load())
	require.Equal(t, int64(1), f.s3Calls.Load())
}

func TestNoCredentialRefresh_OffRefreshesExpiredToken(t *testing.T) {
	f := newSSOFixture(t, time.Now().Add(-time.Hour))
	require.NoError(t, f.head(t, false))
	require.Equal(t, int64(1), f.oidcCalls.Load(), "with the mode off the SDK refreshes as before")
	require.Equal(t, int64(1), f.s3Calls.Load())
}

func TestNoCredentialRefresh_NearExpiryTokenIsUsedWithoutRefreshInBothModes(t *testing.T) {
	// The S3 credential path refreshes a cached SSO token only once it has
	// expired, so a token with minutes left is used as-is with the mode on or
	// off, and the refusal applies only at expiry.
	for _, noRefresh := range []bool{true, false} {
		f := newSSOFixture(t, time.Now().Add(2*time.Minute))
		before, err := os.ReadFile(f.tokenPath)
		require.NoError(t, err)
		beforeInfo, err := os.Stat(f.tokenPath)
		require.NoError(t, err)

		require.NoError(t, f.head(t, noRefresh), "noRefresh=%v", noRefresh)
		require.Zero(t, f.oidcCalls.Load(), "noRefresh=%v: no token endpoint call", noRefresh)
		require.Equal(t, int64(1), f.ssoCalls.Load())
		require.Equal(t, int64(1), f.s3Calls.Load())

		after, err := os.ReadFile(f.tokenPath)
		require.NoError(t, err)
		afterInfo, err := os.Stat(f.tokenPath)
		require.NoError(t, err)
		require.Equal(t, before, after)
		require.Equal(t, beforeInfo.ModTime(), afterInfo.ModTime())
	}
}
