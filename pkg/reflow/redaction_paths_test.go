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
		`failed to read cached SSO token file C:\Users\someone\.aws\sso\cache\0123abcd.json`,
		"open /Users/someone/.config/gcloud/application_default_credentials.json: no such file",
		// Credential material forces the root-message branch.
		"aws_session_token=FAKE-SECRET, failed to read /home/someone/.aws/credentials",
	}
	for _, raw := range cases {
		msg := SanitizeOperationCauseMessage(errors.New(raw))
		for _, leak := range []string{"someone", ".aws", "gcloud", "0123abcd", "FAKE-SECRET"} {
			require.False(t, strings.Contains(msg, leak), "leaked %q from %q: %s", leak, raw, msg)
		}
	}
	// Ordinary messages are untouched.
	require.Equal(t, "connection reset by peer", SanitizeOperationCauseMessage(errors.New("connection reset by peer")))
}
