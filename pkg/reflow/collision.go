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

// NewPrecheckCollisionInfo builds the collision block for a head_precheck
// decision, recording both the observed destination size/ETag and the compared
// listed source size/ETag (including 0-byte sizes) with explicit
// listed_metadata basis.
func NewPrecheckCollisionInfo(kind, listedETag string, listedSize int64, destMeta *provider.ObjectMeta) *CollisionInfo {
	info := newCollisionInfo(kind, destMeta, DecisionHeadPrecheck)
	srcSize := listedSize
	if norm, ok := normalizeStrongPrecheckETag(listedETag); ok {
		info.SrcETagCompared = norm
	} else {
		info.SrcETagCompared = SafeReceiptHandle(NormalizeETagForCompare(listedETag))
	}
	info.SrcSizeCompared = &srcSize
	info.SourceBasis = SourceBasisListedMetadata
	return info
}

// CanPrecheckDestinationMetadata reports whether an input item carries
// trustworthy, provider-backed comparable listed/input metadata eligible for
// --dest-precheck head. Unknown sizes, empty, weak, malformed, multipart, or
// non-MD5 ETags, missing content-digest evidence, non-S3 provider pairs, native
// version pins, and items where a mandatory source HEAD already saw the source
// change must take the standard copy/collision path instead.
func CanPrecheckDestinationMetadata(sourceProvider, destProvider, listedETag, listedETagDigest string, listedSize int64, listedSizeKnown, sourceChangedObserved, hasNativeVersionPin bool) bool {
	if sourceChangedObserved || hasNativeVersionPin || !listedSizeKnown || listedSize < 0 {
		return false
	}
	if !collisionETagsComparable(sourceProvider, destProvider) {
		return false
	}
	if listedETagDigest != provider.ETagDigestS3MD5 || !provider.IsS3PlaintextMD5ETag(listedETag) {
		return false
	}
	_, ok := normalizeStrongPrecheckETag(listedETag)
	return ok
}

// IsPrecheckDuplicateMatch reports whether destination HEAD metadata proves
// equality against the listed source size and S3 single-part plaintext MD5
// ETag. Both sizes must carry positive adapter presence (listedSizeKnown and
// destMeta.SizeKnown, >= 0, 0 matching only 0), and both sides must carry
// provider-backed ETagDigestS3MD5 evidence (excluding GCS opaque generation
// ETags and S3 SSE-KMS / SSE-C tokens).
func IsPrecheckDuplicateMatch(sourceProvider, destProvider, listedETag, listedETagDigest string, listedSize int64, listedSizeKnown bool, destMeta *provider.ObjectMeta) bool {
	if destMeta == nil || !destMeta.SizeKnown || destMeta.Size < 0 || !listedSizeKnown || listedSize < 0 || listedSize != destMeta.Size {
		return false
	}
	if !collisionETagsComparable(sourceProvider, destProvider) {
		return false
	}
	if listedETagDigest != provider.ETagDigestS3MD5 || destMeta.ETagContentDigest != provider.ETagDigestS3MD5 {
		return false
	}
	if !provider.IsS3PlaintextMD5ETag(listedETag) || !provider.IsS3PlaintextMD5ETag(destMeta.ETag) {
		return false
	}
	normSrc, okSrc := normalizeStrongPrecheckETag(listedETag)
	normDst, okDst := normalizeStrongPrecheckETag(destMeta.ETag)
	if !okSrc || !okDst || normSrc != normDst {
		return false
	}
	return true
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

func isDuplicateCollision(sourceProvider, destProvider, sourceETag string, sourceSize int64, sourceSizeKnown bool, destMeta *provider.ObjectMeta) bool {
	if !collisionETagsComparable(sourceProvider, destProvider) || destMeta == nil || !sourceSizeKnown || !destMeta.SizeKnown || sourceSize < 0 || destMeta.Size < 0 || destMeta.ETagContentDigest != provider.ETagDigestS3MD5 || sourceETag == "" || destMeta.ETag == "" || sourceETag != destMeta.ETag {
		return false
	}
	if IsWeakCollisionETag(sourceETag) || IsWeakCollisionETag(destMeta.ETag) {
		return false
	}
	if isMultipartETag(sourceETag) || isMultipartETag(destMeta.ETag) {
		return false
	}
	return sourceSize == destMeta.Size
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

func isDuplicateCollisionForReflow(ctx context.Context, src provider.Provider, dst provider.Provider, srcKey, dstKey, sourceProvider, destProvider, sourceETag string, sourceSize int64, sourceSizeKnown bool, destMeta *provider.ObjectMeta, revision *provider.SourceRevision, expectedSourceETag string) (bool, error) {
	if (revision == nil || revision.Kind != provider.RevisionNative) && isDuplicateCollision(sourceProvider, destProvider, sourceETag, sourceSize, sourceSizeKnown, destMeta) {
		return true, nil
	}
	if destMeta == nil {
		return false, nil
	}
	if revision == nil || revision.Kind != provider.RevisionNative {
		if sourceSizeKnown && destMeta.SizeKnown && sourceSize != destMeta.Size {
			return false, nil
		}
	} else if sourceSizeKnown && sourceSize > 0 && destMeta.SizeKnown && sourceSize != destMeta.Size {
		return false, nil
	}
	if revision == nil && !canCompareObjectBodies(src, dst) {
		return false, nil
	}
	if revision != nil {
		if _, dstOK := dst.(provider.ObjectGetter); !dstOK {
			return false, nil
		}
	}
	return objectBodiesEqual(ctx, src, dst, srcKey, dstKey, revision, expectedSourceETag)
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
