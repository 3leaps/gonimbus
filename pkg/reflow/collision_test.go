package reflow

import (
	"testing"

	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/stretchr/testify/require"
)

func TestIsDuplicateCollisionRejectsMultipartETagShortcut(t *testing.T) {
	meta := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{ETag: `"abc123-2"`, Size: 12, SizeKnown: true, ETagContentDigest: provider.ETagDigestS3MD5}}

	require.False(t, isDuplicateCollision("s3", "s3", `"abc123-2"`, 12, true, meta))
}

func TestIsDuplicateCollisionRequiresProvenS3DigestEvidence(t *testing.T) {
	unproven := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{ETag: `"abc123"`, Size: 12, SizeKnown: true}}
	require.False(t, isDuplicateCollision("s3", "s3", `"abc123"`, 12, true, unproven), "missing ETagContentDigest must fail closed")

	provenS3 := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{ETag: `"abc123"`, Size: 12, SizeKnown: true, ETagContentDigest: provider.ETagDigestS3MD5}}
	require.True(t, isDuplicateCollision("s3", "s3", `"abc123"`, 12, true, provenS3))
	require.False(t, isDuplicateCollision("s3", "s3", `"abc123"`, 0, false, provenS3), "omitted source size must not wildcard-match")
	require.False(t, isDuplicateCollision("gcs", "gcs", `"abc123"`, 12, true, provenS3), "GCS resource ETags are never cross-object content digests")
}
