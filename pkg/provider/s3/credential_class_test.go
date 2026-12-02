package s3

import (
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/credentials/ssocreds"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/provider"
)

// credentialClass reports which credential sentinel a wrapped error carries,
// checking the specific sentinels before the generic refresh failure.
func credentialClass(err error) string {
	switch {
	case provider.IsCredentialsRefreshDisabled(err):
		return "disabled"
	case provider.IsCredentialsExpired(err):
		return "expired"
	case provider.IsCredentialsRefreshFailed(err):
		return "refresh_failed"
	case provider.IsAccessDenied(err):
		return "denied"
	case provider.IsInvalidCredentials(err):
		return "invalid"
	default:
		return "none"
	}
}

func TestWrapError_CredentialFailuresAreDistinct(t *testing.T) {
	p := &Provider{bucket: "test-bucket"}
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "legacy SSO token expired",
			err:  fmt.Errorf("failed to refresh cached credentials, %w", &ssocreds.InvalidTokenError{}),
			want: "expired",
		},
		{
			name: "SSO token expired without refresh token",
			err:  fmt.Errorf("failed to refresh cached credentials, %w", errors.New("refresh cached SSO token failed, cached SSO token is expired, or not present, and cannot be refreshed")),
			want: "expired",
		},
		{
			name: "SSO token refresh call failed",
			err:  fmt.Errorf("failed to refresh cached credentials, %w", errors.New("refresh cached SSO token failed, unable to refresh SSO token, InvalidGrantException")),
			want: "refresh_failed",
		},
		{
			name: "refresh disabled",
			err:  fmt.Errorf("failed to refresh cached credentials, %w", fmt.Errorf("refresh cached SSO token failed, unable to refresh SSO token, %w", provider.ErrCredentialsRefreshDisabled)),
			want: "disabled",
		},
		{name: "server ExpiredToken", err: &mockAPIError{code: "ExpiredToken", message: "The provided token has expired."}, want: "expired"},
		{name: "server ExpiredTokenException", err: &mockAPIError{code: "ExpiredTokenException", message: "expired"}, want: "expired"},
		{name: "server TokenRefreshRequired", err: &mockAPIError{code: "TokenRefreshRequired", message: "refresh"}, want: "expired"},
		{name: "access denied", err: &mockAPIError{code: "AccessDenied", message: "denied"}, want: "denied"},
		{name: "invalid key", err: &mockAPIError{code: "InvalidAccessKeyId", message: "bad"}, want: "invalid"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wrapped := p.wrapError("GetObject", "key", tt.err)
			require.Equal(t, tt.want, credentialClass(wrapped))
			if tt.want == "expired" || tt.want == "disabled" {
				// Still a refresh failure for callers that only know the
				// generic sentinel.
				require.True(t, provider.IsCredentialsRefreshFailed(wrapped))
			}
		})
	}
}
