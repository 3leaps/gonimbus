package indexstore

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFrozenComputeIndexSetID_PreservesStructFieldOrderAndHTMLEscaping locks
// the non-JCS on-disk identity.json and index_set_id contract so it is never
// accidentally replaced with RFC 8785 JCS lexicographical key ordering.
func TestFrozenComputeIndexSetID_PreservesStructFieldOrderAndHTMLEscaping(t *testing.T) {
	params := IndexSetParams{
		BaseURI:         "s3://example-bucket/a&b/",
		Provider:        "s3",
		StorageProvider: "aws_s3",
		CloudProvider:   "aws",
		RegionKind:      "aws",
		Region:          "us-east-1",
		BuildParams: BuildParams{
			SourceType:      "crawl",
			SchemaVersion:   SchemaVersion,
			GonimbusVersion: "0.6.4",
			Includes:        []string{"**"},
		},
	}

	got, err := ComputeIndexSetID(params)
	require.NoError(t, err)
	// Struct field order places "provider" before "build" (whereas JCS lexicographical order would place "build" before "provider")
	// and HTML-escapes '&' to \u0026.
	require.True(t, strings.Index(got.CanonicalJSON, `"provider":`) < strings.Index(got.CanonicalJSON, `"build":`))
	require.Contains(t, got.CanonicalJSON, `\u0026`)
	require.Equal(t, "idx_1166cbc096ea63a679ff6ce6eb848d300ef35780ff604da3879c8807097d0515", got.IndexSetID)
	require.Equal(t, "idx_1166cbc096ea63a6", got.DirName)
}
