package opcheckpoint

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFrozenV1CanonicalJSON_PreservesHTMLEscapedFingerprint locks the non-JCS
// v1 checkpoint fingerprint contract (HTML-escaping '<', '>', and '&' via
// stdlib encoding/json.Marshal) so future refactors never replace it in-place
// with RFC 8785 JCS and break --resume across release upgrades.
func TestFrozenV1CanonicalJSON_PreservesHTMLEscapedFingerprint(t *testing.T) {
	input := map[string]any{
		"uri":    "s3://example-bucket/prefix?tag=a&b=1",
		"filter": "size<100&tier>0",
	}
	var buf bytes.Buffer
	writeCanonicalJSON(&buf, input)
	require.Equal(
		t,
		`{"filter":"size\u003c100\u0026tier\u003e0","uri":"s3://example-bucket/prefix?tag=a\u0026b=1"}`,
		buf.String(),
	)

	fp, err := FingerprintConfig(input)
	require.NoError(t, err)
	require.Equal(t, "0e71a8ba257e9efecc87f5ba40c11b1b0bcbc19442f483cd0bab0b276844bbc8", fp)
}
