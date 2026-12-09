package cloudtest

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSanitizeRealS3Log_OverlappingBucketProfileAndPrefix(t *testing.T) {
	cfg := RealS3Config{
		Bucket:   "fixture-bucket",
		Profile:  "test",
		Prefix:   "fixture-bucket-private-root",
		Endpoint: "https://fixture-endpoint.invalid:8443",
	}
	prefix := "fixture-bucket-private-root/testcontentprobepatternkeyshapes-reals3-123/"

	raw := `list s3://fixture-bucket/fixture-bucket-private-root/testcontentprobepatternkeyshapes-reals3-123/a.dat with profile=test`
	got := SanitizeRealS3Log(raw, cfg, prefix)

	require.NotContains(t, got, "fixture-bucket")
	require.NotContains(t, got, "private-root")
	require.NotContains(t, got, "testcontentprobepatternkeyshapes")
	require.NotContains(t, got, "profile=test")
	require.Contains(t, got, "<bucket>")
	require.Contains(t, got, "<prefix>/a.dat")
	require.Contains(t, got, "profile=<profile>")
}

func TestSanitizeRealS3Error_EndpointHostAndDNSErrors(t *testing.T) {
	cfg := RealS3Config{
		Bucket:   "my-bucket",
		Endpoint: "https://fixture-endpoint.invalid:8443",
	}
	err := errors.New(`Get "https://fixture-endpoint.invalid:8443/my-bucket": dial tcp: lookup fixture-endpoint.invalid: no such host`)
	got := SanitizeRealS3Error(err, cfg, "root/run-1/")

	require.NotContains(t, got, "fixture-endpoint.invalid")
	require.NotContains(t, got, "my-bucket")
	require.Contains(t, got, "<endpoint>")
	require.Contains(t, got, "<bucket>")
}

func TestSanitizeRealS3Error_RedactsCredentialMaterial(t *testing.T) {
	cfg := RealS3Config{
		Bucket: "my-bucket",
	}
	err := errors.New(`refresh failed: access_token=secret-tok-123 client_secret=shh`)
	got := SanitizeRealS3Error(err, cfg, "root/run-1/")

	require.NotContains(t, got, "secret-tok-123")
	require.NotContains(t, got, "shh")
}

func TestSanitizeRealS3Log_BoundaryTruncationWhitespaceAndEncoding(t *testing.T) {
	cfg := RealS3Config{
		Bucket: "my-bucket",
		Prefix: "fixture&private  root",
	}
	prefix := "fixture&private  root/run-1/"

	// Truncation boundary (2048 bytes) and double-space prefix root.
	longRaw := strings.Repeat("x", 2040) + "my-bucket " + prefix + "a.dat"
	gotLong := SanitizeRealS3Log(longRaw, cfg, prefix)
	require.NotContains(t, gotLong, "my-bucket")
	require.NotContains(t, gotLong, "my-buck")
	require.NotContains(t, gotLong, "fixture&private")

	// JSON-escaped (\u0026) and URL-escaped forms in serialized stdout / HTTP errors.
	jsonRaw := `{"uri":"s3://my-bucket/fixture\u0026private  root/run-1/a.dat"}`
	gotJSON := SanitizeRealS3Log(jsonRaw, cfg, prefix)
	require.NotContains(t, gotJSON, "fixture\\u0026private")
	require.NotContains(t, gotJSON, "my-bucket")

	urlRaw := `GET /my-bucket/fixture%26private%20%20root%2Frun-1%2F`
	gotURL := SanitizeRealS3Log(urlRaw, cfg, prefix)
	require.NotContains(t, gotURL, "fixture%26private")
	require.NotContains(t, gotURL, "my-bucket")
}
