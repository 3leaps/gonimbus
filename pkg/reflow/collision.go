package reflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/transfer"
)

const (
	collisionDuplicate     = "duplicate"
	collisionConflict      = "conflict"
	collisionOverwritten   = "overwritten"
	collisionSrcOlder      = "skipped_src_older"
	collisionConcurrentMut = "skipped_concurrent_mutation"

	decisionIfAbsentHead = "ifabsent_then_head"
	decisionOverwrite    = "unconditional_overwrite"
	decisionHeadCompare  = "head_compare_then_conditional_overwrite"
	decisionHeadFallback = "head_compare_fallback"

	// DecisionHeadPrecheck marks collision outcomes resolved via pre-copy
	// destination HEAD against listed/input metadata (--dest-precheck head).
	DecisionHeadPrecheck = "head_precheck"
	// SourceBasisListedMetadata states that precheck comparison used the
	// listed/input metadata without reading the source object.
	SourceBasisListedMetadata = "listed_metadata"

	// ETagBasisProvenS3MD5 records that both source and destination ETags carried
	// independent adapter-proven plaintext MD5 evidence (native non-directory S3
	// HEAD/GET without KMS or SSE-C encryption).
	ETagBasisProvenS3MD5 = "proven_s3_md5"
	// ETagBasisAssertedS3MD5 records that single-part 32-hex ETag equivalence
	// relied on explicit operator --s3-etag-semantics=md5 qualification for an S3
	// LIST/JSONL source and/or custom S3-compatible endpoint, uncontradicted by
	// any HEAD metadata.
	ETagBasisAssertedS3MD5 = "asserted_s3_md5"

	// WarningCodeDestPrecheckUnqualifiedETag is emitted at most once per run when
	// --dest-precheck=head encounters S3 32-hex single-part candidate ETags that
	// lack --s3-etag-semantics=md5 qualification and therefore fall through to
	// the standard conditional-write and stream-comparison path.
	WarningCodeDestPrecheckUnqualifiedETag = "REFLOW_DEST_PRECHECK_UNQUALIFIED_ETAG"

	reasonSrcNewer         = "src_newer"
	reasonSrcOlder         = "src_older"
	reasonEqualSizeDiffers = "equal_time_size_differs"
	reasonConcurrentMut    = "concurrent_mutation"
)

func newCollisionInfo(kind string, destMeta *provider.ObjectMeta, decisionPath string) *CollisionInfo {
	info := &CollisionInfo{Kind: kind, DecisionPath: decisionPath}
	if destMeta != nil {
		info.DestETagObserved = SafeReceiptHandle(destMeta.ETag)
		if destMeta.SizeKnown || destMeta.Size > 0 {
			size := destMeta.Size
			info.DestSizeObserved = &size
		}
	}
	return info
}

// normalizeStrongPrecheckETag validates and normalizes an ETag for strong
// metadata-only duplicate comparison (--dest-precheck head). It rejects:
//   - empty or whitespace-only values (including quoted whitespace "\"   \"")
//   - RFC 9110 weak entity-tags (W/"..." or w/"...", including post-cleanETag W/"...)
//   - unbalanced or nested quotes ("\"", "\"\"", "\"\"\"\"")
//   - multipart ETags (-<digits>)
//   - values rejected or altered by SafeReceiptHandle (control chars, invalid UTF-8,
//     credential/query needles, or leading/trailing inner whitespace).
func normalizeStrongPrecheckETag(etag string) (string, bool) {
	trimmed := strings.TrimSpace(etag)
	if trimmed == "" || SafeReceiptHandle(trimmed) == "" {
		return "", false
	}
	if len(trimmed) >= 2 && (trimmed[:2] == "W/" || trimmed[:2] == "w/") {
		return "", false
	}
	inner := trimmed
	if strings.Contains(trimmed, "\"") {
		if len(trimmed) < 2 || trimmed[0] != '"' || trimmed[len(trimmed)-1] != '"' {
			return "", false
		}
		inner = trimmed[1 : len(trimmed)-1]
	}
	if inner == "" || strings.Contains(inner, "\"") || strings.TrimSpace(inner) != inner {
		return "", false
	}
	if len(inner) >= 2 && (inner[:2] == "W/" || inner[:2] == "w/") {
		return "", false
	}
	if isMultipartETag(inner) {
		return "", false
	}
	if SafeReceiptHandle(inner) != inner {
		return "", false
	}
	return inner, true
}

// UnqualifiedPrecheckETagWarning builds the deduplicated per-run warning when
// --dest-precheck=head bypasses unqualified S3 single-part candidate ETags.
func UnqualifiedPrecheckETagWarning() Warning {
	return Warning{
		Code:    WarningCodeDestPrecheckUnqualifiedETag,
		Message: "--dest-precheck=head bypassed unqualified S3 single-part ETags; pass --s3-etag-semantics=md5 to assert plaintext MD5 semantics on eligible S3 sources and endpoints",
	}
}

// IsS3DirectoryBucketName reports whether bucket uses an AWS S3 Express One
// Zone directory-bucket or table-bucket suffix whose ETags are never MD5.
func IsS3DirectoryBucketName(bucket string) bool {
	b := strings.ToLower(strings.TrimSpace(bucket))
	return strings.HasSuffix(b, "--x-s3") || strings.HasSuffix(b, "--table-s3")
}

// SourceMetadataEvidence bundles the source-side metadata and adapter evidence
// evaluated by precheck and post-PUT duplicate comparison across both engines.
type SourceMetadataEvidence struct {
	Provider              string
	Bucket                string
	ETag                  string
	ProvenETagDigest      string
	ETagDisqualified      bool
	Size                  int64
	SizeKnown             bool
	SourceChangedObserved bool
	HasNativeVersionPin   bool
}

// NewPrecheckCollisionInfo builds the collision block for a head_precheck
// decision, recording both the observed destination size/ETag and the compared
// listed source size/ETag (including 0-byte sizes) with explicit
// listed_metadata source basis and separate etag_basis evidence.
func NewPrecheckCollisionInfo(kind, listedETag string, listedSize int64, etagBasis string, destMeta *provider.ObjectMeta) *CollisionInfo {
	info := newCollisionInfo(kind, destMeta, DecisionHeadPrecheck)
	srcSize := listedSize
	if norm, ok := normalizeStrongPrecheckETag(listedETag); ok {
		info.SrcETagCompared = norm
	} else {
		info.SrcETagCompared = SafeReceiptHandle(NormalizeETagForCompare(listedETag))
	}
	info.SrcSizeCompared = &srcSize
	info.SourceBasis = SourceBasisListedMetadata
	info.ETagBasis = etagBasis
	return info
}

// QualifyPrecheckCandidate reports whether src is eligible to issue a pre-copy
// destination HEAD under --dest-precheck=head, and whether an otherwise
// syntactically valid S3 32-hex single-part candidate was bypassed solely
// because --s3-etag-semantics=md5 was not asserted.
func QualifyPrecheckCandidate(src SourceMetadataEvidence, destProvider, destBucket, s3ETagSemantics string) (eligible bool, unqualifiedCandidate bool) {
	if src.SourceChangedObserved || src.HasNativeVersionPin || !src.SizeKnown || src.Size < 0 {
		return false, false
	}
	if !collisionETagsComparable(src.Provider, destProvider) {
		return false, false
	}
	if src.ETagDisqualified || IsS3DirectoryBucketName(src.Bucket) || IsS3DirectoryBucketName(destBucket) {
		return false, false
	}
	if !provider.IsS3SinglePartHex32ETag(src.ETag) {
		return false, false
	}
	if _, ok := normalizeStrongPrecheckETag(src.ETag); !ok {
		return false, false
	}
	if src.ProvenETagDigest == provider.ETagDigestS3MD5 || strings.TrimSpace(s3ETagSemantics) == S3ETagSemanticsMD5 {
		return true, false
	}
	return false, true
}

// MatchPrecheckDestination reports whether destination HEAD metadata proves or
// qualifies duplicate equality against src, returning the resulting etag_basis
// ("proven_s3_md5" or "asserted_s3_md5") or reporting when an uncontradicted
// custom-endpoint 32-hex destination was bypassed because --s3-etag-semantics=md5
// was not asserted.
func MatchPrecheckDestination(src SourceMetadataEvidence, destProvider, destBucket, s3ETagSemantics string, destMeta *provider.ObjectMeta) (matched bool, etagBasis string, unqualifiedDestCandidate bool) {
	eligible, unqualSrc := QualifyPrecheckCandidate(src, destProvider, destBucket, s3ETagSemantics)
	if !eligible {
		return false, "", unqualSrc
	}
	if destMeta == nil || !destMeta.SizeKnown || destMeta.Size < 0 || src.Size != destMeta.Size {
		return false, "", false
	}
	if destMeta.ETagDigestDisqualified || IsS3DirectoryBucketName(destBucket) || !provider.IsS3SinglePartHex32ETag(destMeta.ETag) {
		return false, "", false
	}
	normSrc, okSrc := normalizeStrongPrecheckETag(src.ETag)
	normDst, okDst := normalizeStrongPrecheckETag(destMeta.ETag)
	if !okSrc || !okDst || normSrc != normDst {
		return false, "", false
	}
	srcProven := src.ProvenETagDigest == provider.ETagDigestS3MD5
	dstProven := destMeta.ETagContentDigest == provider.ETagDigestS3MD5
	asserted := strings.TrimSpace(s3ETagSemantics) == S3ETagSemanticsMD5
	switch {
	case srcProven && dstProven:
		return true, ETagBasisProvenS3MD5, false
	case asserted:
		return true, ETagBasisAssertedS3MD5, false
	default:
		return false, "", true
	}
}

// MatchVerifiedDuplicateETag evaluates whether post-PUT duplicate detection may
// conclude equality from metadata alone without reading object bodies. Any
// unqualified or HEAD-contradicted source or destination returns false so the
// caller verifies byte equality via objectBodiesEqual.
func MatchVerifiedDuplicateETag(src SourceMetadataEvidence, destProvider, destBucket, s3ETagSemantics string, destMeta *provider.ObjectMeta) (matched bool, etagBasis string) {
	matched, etagBasis, _ = MatchPrecheckDestination(SourceMetadataEvidence{
		Provider:         src.Provider,
		Bucket:           src.Bucket,
		ETag:             src.ETag,
		ProvenETagDigest: src.ProvenETagDigest,
		ETagDisqualified: src.ETagDisqualified,
		Size:             src.Size,
		SizeKnown:        src.SizeKnown,
	}, destProvider, destBucket, s3ETagSemantics, destMeta)
	return matched, etagBasis
}

// newSourceNewerCollisionInfo extends newCollisionInfo with the source and
// destination LastModified timestamps and the decision reason that drove an
// overwrite-if-source-newer outcome. It mirrors the CLI pool constructor of the
// same name so both execution paths emit byte-identical collision metadata.
func newSourceNewerCollisionInfo(kind string, destMeta *provider.ObjectMeta, srcLastModified time.Time, decisionPath, decisionReason string) *CollisionInfo {
	info := newCollisionInfo(kind, destMeta, decisionPath)
	if !srcLastModified.IsZero() {
		t := srcLastModified.UTC()
		info.SrcLastModified = &t
	}
	if destMeta != nil && !destMeta.LastModified.IsZero() {
		t := destMeta.LastModified.UTC()
		info.DestLastModifiedObserved = &t
	}
	info.DecisionReason = decisionReason
	return info
}

func recordWithCollision(rec Record, collision *CollisionInfo) Record {
	if collision == nil {
		return rec
	}
	rec.Collision = collision
	return rec
}

func isConditionalExists(err error) bool {
	if provider.IsSourceChanged(err) {
		return false
	}
	return provider.IsAlreadyExists(err) || provider.IsPreconditionFailed(err)
}

// IsWeakCollisionETag reports whether etag carries an RFC 9110 weak validator
// prefix (W/ or w/), before or after outer quote unwrapping. Weak validators
// must never prove byte-for-byte duplicate identity without reading bodies.
func IsWeakCollisionETag(etag string) bool {
	trimmed := strings.TrimSpace(etag)
	if len(trimmed) >= 2 && (trimmed[:2] == "W/" || trimmed[:2] == "w/") {
		return true
	}
	unquoted := strings.Trim(trimmed, `"`)
	return len(unquoted) >= 2 && (unquoted[:2] == "W/" || unquoted[:2] == "w/")
}

// IsOverwriteInformationalDuplicate classifies collision.kind ("duplicate" vs
// "conflict") on --on-collision=overwrite, where the payload is uploaded and
// overwritten unconditionally regardless of classification. It refuses any
// HEAD-disqualified, directory-bucket, non-S3, weak, multipart, or size-unknown
// pair.
func IsOverwriteInformationalDuplicate(src SourceMetadataEvidence, destProvider, destBucket string, destMeta *provider.ObjectMeta) bool {
	if !collisionETagsComparable(src.Provider, destProvider) || destMeta == nil || !src.SizeKnown || !destMeta.SizeKnown || src.Size < 0 || destMeta.Size < 0 {
		return false
	}
	if src.ETagDisqualified || destMeta.ETagDigestDisqualified || IsS3DirectoryBucketName(src.Bucket) || IsS3DirectoryBucketName(destBucket) {
		return false
	}
	if src.ETag == "" || destMeta.ETag == "" || src.ETag != destMeta.ETag {
		return false
	}
	if IsWeakCollisionETag(src.ETag) || IsWeakCollisionETag(destMeta.ETag) {
		return false
	}
	if isMultipartETag(src.ETag) || isMultipartETag(destMeta.ETag) {
		return false
	}
	return src.Size == destMeta.Size
}

func collisionETagsComparable(sourceProvider, destProvider string) bool {
	sourceProvider = strings.TrimSpace(sourceProvider)
	if sourceProvider == "" {
		sourceProvider = string(provider.ProviderS3)
	}
	destProvider = strings.TrimSpace(destProvider)
	return sourceProvider == string(provider.ProviderS3) && destProvider == string(provider.ProviderS3)
}

func isMultipartETag(etag string) bool {
	etag = strings.Trim(strings.TrimSpace(etag), `"`)
	if etag == "" {
		return false
	}
	idx := strings.LastIndex(etag, "-")
	if idx <= 0 || idx == len(etag)-1 {
		return false
	}
	for _, r := range etag[idx+1:] {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func isDuplicateCollisionForReflow(ctx context.Context, src provider.Provider, dst provider.Provider, srcKey, dstKey string, srcEvidence SourceMetadataEvidence, destProvider, destBucket, s3ETagSemantics string, destMeta *provider.ObjectMeta, revision *provider.SourceRevision, expectedSourceETag string) (bool, string, error) {
	if revision == nil || revision.Kind != provider.RevisionNative {
		if matched, basis := MatchVerifiedDuplicateETag(srcEvidence, destProvider, destBucket, s3ETagSemantics, destMeta); matched {
			return true, basis, nil
		}
	}
	if destMeta == nil {
		return false, "", nil
	}
	if revision == nil || revision.Kind != provider.RevisionNative {
		if srcEvidence.SizeKnown && destMeta.SizeKnown && srcEvidence.Size != destMeta.Size {
			return false, "", nil
		}
	} else if srcEvidence.SizeKnown && srcEvidence.Size > 0 && destMeta.SizeKnown && srcEvidence.Size != destMeta.Size {
		return false, "", nil
	}
	if revision == nil && !canCompareObjectBodies(src, dst) {
		return false, "", nil
	}
	if revision != nil {
		if _, dstOK := dst.(provider.ObjectGetter); !dstOK {
			return false, "", nil
		}
	}
	equal, err := objectBodiesEqual(ctx, src, dst, srcKey, dstKey, revision, expectedSourceETag)
	return equal, "", err
}

func canCompareObjectBodies(src provider.Provider, dst provider.Provider) bool {
	_, srcOK := src.(provider.ObjectGetter)
	_, dstOK := dst.(provider.ObjectGetter)
	return srcOK && dstOK
}

func objectBodiesEqual(ctx context.Context, src provider.Provider, dst provider.Provider, srcKey, dstKey string, revision *provider.SourceRevision, expectedSourceETag string) (bool, error) {
	dstGetter, ok := dst.(provider.ObjectGetter)
	if !ok {
		return false, fmt.Errorf("destination provider does not support GetObject")
	}

	var srcBody io.ReadCloser
	var err error
	if revision != nil {
		if err := revision.Validate(); err != nil {
			return false, err
		}
		revGetter, ok := src.(provider.RevisionGetter)
		if !ok {
			return false, provider.ErrReplayUnverifiable
		}
		var meta provider.ObjectMeta
		srcBody, meta, err = revGetter.GetObjectRevision(ctx, srcKey, *revision)
		if err == nil && expectedSourceETag != "" && NormalizeETagForCompare(meta.ETag) != NormalizeETagForCompare(expectedSourceETag) {
			_ = srcBody.Close()
			return false, &transfer.SourceETagMismatchError{
				Key:             srcKey,
				ExpectedETag:    NormalizeETagForCompare(expectedSourceETag),
				ObservedETag:    meta.ETag,
				ObservedVersion: meta.Version,
			}
		}
	} else {
		srcGetter, ok := src.(provider.ObjectGetter)
		if !ok {
			return false, fmt.Errorf("source provider does not support GetObject")
		}
		srcBody, _, err = srcGetter.GetObject(ctx, srcKey)
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = srcBody.Close() }()

	dstBody, _, err := dstGetter.GetObject(ctx, dstKey)
	if err != nil {
		return false, err
	}
	defer func() { _ = dstBody.Close() }()

	srcHash := sha256.New()
	if _, err := io.Copy(srcHash, srcBody); err != nil {
		return false, err
	}
	dstHash := sha256.New()
	if _, err := io.Copy(dstHash, dstBody); err != nil {
		return false, err
	}
	return bytes.Equal(srcHash.Sum(nil), dstHash.Sum(nil)), nil
}
