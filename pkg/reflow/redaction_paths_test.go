package reflow

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSanitizeOperationCauseMessageRedactsLocalCredentialPaths(t *testing.T) {
	cases := []string{
		"failed to read cached SSO token file /home/someone/.aws/sso/cache/0123abcd.json",
		`failed to read cached SSO token file C:\Users\someone Else\.aws\sso\cache\0123abcd.json`,
		"open /Users/someone/.config/gcloud/application_default_credentials.json: no such file",
		// Credential material forces the root-message branch.
		"aws_session_token=FAKE-SECRET, failed to read /home/someone/.aws/credentials",
		`open C:\Users\someone Else\AppData\Roaming\gcloud\application_default_credentials.json: denied`,
		"failed to read cached SSO token file /Users/someone Else/.aws/sso/cache/0123abcd.json: eof",
		"open /home/someone/keys/custom-creds.json: permission denied",
	}
	for _, raw := range cases {
		msg := SanitizeOperationCauseMessage(errors.New(raw))
		for _, leak := range []string{"someone", "Else", ".aws", "gcloud", "0123abcd", "FAKE-SECRET", "custom-creds"} {
			require.False(t, strings.Contains(msg, leak), "leaked %q from %q: %s", leak, raw, msg)
		}
	}
	// The separator after a redacted path is kept.
	require.Contains(t, SanitizeOperationCauseMessage(errors.New("open /home/someone/.aws/config: no such file")), "<local-credential-path>: no such file")
	// Ordinary messages are untouched.
	require.Equal(t, "connection reset by peer", SanitizeOperationCauseMessage(errors.New("connection reset by peer")))
}
