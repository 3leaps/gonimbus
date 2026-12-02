package cmd

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/provider"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
)

func credentialTestErr(sentinel error) error {
	return &provider.ProviderError{Op: "GetObject", Provider: provider.ProviderS3, Bucket: "b", Key: "k", Err: errors.Join(sentinel, errors.New("sdk detail"))}
}

func TestCredentialCauseCodesAreDistinctAndStable(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		code   string
		reason string
		class  opcheckpoint.ErrorClass
	}{
		{"expired", credentialTestErr(provider.ErrCredentialsExpired), "CREDENTIALS_EXPIRED", "credentials_expired", opcheckpoint.ErrorClassCredentialsRefreshFailed},
		{"refresh failed", credentialTestErr(provider.ErrCredentialsRefreshFailed), "CREDENTIALS_REFRESH_FAILED", "credentials_refresh_failed", opcheckpoint.ErrorClassCredentialsRefreshFailed},
		{"refresh disabled", credentialTestErr(provider.ErrCredentialsRefreshDisabled), "CREDENTIALS_REFRESH_DISABLED", "token_refresh_needed", opcheckpoint.ErrorClassCredentialsRefreshFailed},
		{"denied", &provider.ProviderError{Op: "GetObject", Provider: provider.ProviderS3, Err: provider.ErrAccessDenied}, "ACCESS_DENIED", "access_denied", opcheckpoint.ErrorClassAuthDenied},
		{"invalid credentials", &provider.ProviderError{Op: "GetObject", Provider: provider.ProviderS3, Err: provider.ErrInvalidCredentials}, "ACCESS_DENIED", "invalid_credentials", opcheckpoint.ErrorClassAuthDenied},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The codes are a public contract: pin the literal strings.
			require.Equal(t, tt.code, reflowErrCode(tt.err))
			require.Equal(t, tt.code, contentProbeErrCode(tt.err))
			classification := classifyTransferReflowRunErrorWithConfig(tt.err, transferReflowCheckpointConfig{})
			require.Equal(t, tt.class, classification.Class)
			cause := reflowOperationErrorCause(tt.err, classification)
			require.Equal(t, tt.code, cause.Code)
			require.Equal(t, tt.reason, reflowReasonForErr(tt.err, tt.code))
		})
	}
	require.Equal(t, "CREDENTIALS_EXPIRED", output.ErrCodeCredentialsExpired)
	require.Equal(t, "CREDENTIALS_REFRESH_FAILED", output.ErrCodeCredentialsRefreshFailed)
	require.Equal(t, "CREDENTIALS_REFRESH_DISABLED", output.ErrCodeCredentialsRefreshDisabled)
}

func TestCredentialCauseMessageRedactsTokenMaterial(t *testing.T) {
	inner := fmt.Errorf("failed to refresh cached credentials, refresh cached SSO token failed, unable to refresh SSO token, operation error SSO OIDC: CreateToken, access_token=FAKE-ACCESS-SECRET refresh_token=FAKE-REFRESH-SECRET client_secret=FAKE-CLIENT-SECRET, failed to read cached SSO token file /home/someone/.aws/sso/cache/0123456789abcdef.json")
	err := credentialTestErr(errors.Join(provider.ErrCredentialsRefreshFailed, inner))
	msg := reflowpkg.SanitizeOperationCauseMessage(err)
	for _, secret := range []string{"FAKE-ACCESS-SECRET", "FAKE-REFRESH-SECRET", "FAKE-CLIENT-SECRET", "/home/someone", ".aws/sso/cache", "0123456789abcdef"} {
		require.False(t, strings.Contains(msg, secret), "cause message leaked %q: %s", secret, msg)
	}
}

func TestOperationCauseMessageOmitsBucketAndKey(t *testing.T) {
	err := &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Bucket: "source-bucket", Key: "private-area/secret-name.xml",
		Err: errors.Join(provider.ErrCredentialsRefreshFailed, errors.New("sdk detail"))}
	cause := reflowOperationErrorCause(err, classifyTransferReflowRunErrorWithConfig(err, transferReflowCheckpointConfig{}))
	require.NotContains(t, cause.Message, "source-bucket")
	require.NotContains(t, cause.Message, "private-area")
	require.Contains(t, cause.Message, "s3 Head")
}
