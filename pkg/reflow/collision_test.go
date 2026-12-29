package reflow

import (
	"testing"

	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/stretchr/testify/require"
)

func TestMatchVerifiedDuplicateETag_RejectsMultipartUnqualifiedAndDisqualified(t *testing.T) {
	const hex32 = "0123456789abcdef0123456789abcdef"

	mpMeta := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{ETag: `"` + hex32 + `-2"`, Size: 12, SizeKnown: true}}
	matched, basis := MatchVerifiedDuplicateETag(SourceMetadataEvidence{
		Provider:         "s3",
		Bucket:           "src-bucket",
		ETag:             `"` + hex32 + `-2"`,
		ProvenETagDigest: provider.ETagDigestS3MD5,
		Size:             12,
		SizeKnown:        true,
	}, "s3", "dst-bucket", S3ETagSemanticsMD5, mpMeta)
	require.False(t, matched)
	require.Empty(t, basis)

	unprovenDst := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{ETag: hex32, Size: 12, SizeKnown: true}}
	matched, basis = MatchVerifiedDuplicateETag(SourceMetadataEvidence{
		Provider:         "s3",
		Bucket:           "src-bucket",
		ETag:             hex32,
		ProvenETagDigest: provider.ETagDigestS3MD5,
		Size:             12,
		SizeKnown:        true,
	}, "s3", "dst-bucket", S3ETagSemanticsAuto, unprovenDst)
	require.False(t, matched, "custom-endpoint destination without proven digest must fail closed under auto")
	require.Empty(t, basis)

	matched, basis = MatchVerifiedDuplicateETag(SourceMetadataEvidence{
		Provider:  "s3",
		Bucket:    "src-bucket",
		ETag:      hex32,
		Size:      12,
		SizeKnown: true,
	}, "s3", "dst-bucket", S3ETagSemanticsMD5, unprovenDst)
	require.True(t, matched, "explicit --s3-etag-semantics=md5 qualifies uncontradicted 32-hex S3 ETags")
	require.Equal(t, ETagBasisAssertedS3MD5, basis)

	provenDst := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{ETag: hex32, Size: 12, SizeKnown: true, ETagContentDigest: provider.ETagDigestS3MD5}}
	matched, basis = MatchVerifiedDuplicateETag(SourceMetadataEvidence{
		Provider:         "s3",
		Bucket:           "src-bucket",
		ETag:             hex32,
		ProvenETagDigest: provider.ETagDigestS3MD5,
		Size:             12,
		SizeKnown:        true,
	}, "s3", "dst-bucket", S3ETagSemanticsAuto, provenDst)
	require.True(t, matched)
	require.Equal(t, ETagBasisProvenS3MD5, basis)

	disqualifiedSrc := SourceMetadataEvidence{
		Provider:         "s3",
		Bucket:           "src-bucket",
		ETag:             hex32,
		ETagDisqualified: true,
		Size:             12,
		SizeKnown:        true,
	}
	matched, _ = MatchVerifiedDuplicateETag(disqualifiedSrc, "s3", "dst-bucket", S3ETagSemanticsMD5, provenDst)
	require.False(t, matched, "HEAD-disqualified source must override --s3-etag-semantics=md5")

	matched, _ = MatchVerifiedDuplicateETag(SourceMetadataEvidence{
		Provider:  "s3",
		Bucket:    "src-bucket--x-s3",
		ETag:      hex32,
		Size:      12,
		SizeKnown: true,
	}, "s3", "dst-bucket", S3ETagSemanticsMD5, provenDst)
	require.False(t, matched, "S3 Express directory bucket must never qualify as MD5")

	matched, _ = MatchVerifiedDuplicateETag(SourceMetadataEvidence{
		Provider:         "s3",
		Bucket:           "src-bucket",
		ETag:             hex32,
		ProvenETagDigest: provider.ETagDigestS3MD5,
		Size:             0,
		SizeKnown:        false,
	}, "s3", "dst-bucket", S3ETagSemanticsMD5, provenDst)
	require.False(t, matched, "omitted source size must not wildcard-match")

	matched, _ = MatchVerifiedDuplicateETag(SourceMetadataEvidence{
		Provider:         "gcs",
		Bucket:           "src-bucket",
		ETag:             hex32,
		ProvenETagDigest: provider.ETagDigestS3MD5,
		Size:             12,
		SizeKnown:        true,
	}, "gcs", "dst-bucket", S3ETagSemanticsMD5, provenDst)
	require.False(t, matched, "GCS resource ETags are never cross-object content digests")
}
