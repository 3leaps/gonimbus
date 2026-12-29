// Package provider defines abstractions for cloud object storage operations.
//
// Providers implement a minimal surface area focused on listing and metadata
// retrieval. Authentication uses SDK default credential chains - providers
// should not implement custom auth logic.
//
// API stability: Stable. Breaking changes to exported symbols or documented
// behavior follow the Library API protocol in docs/api-stability.md.
package provider

import (
	"context"
	"strings"
	"time"
)

const (
	// ETagDigestS3MD5 indicates an ETag proven by the S3 provider adapter to be a
	// deterministic 32-hex-digit single-part plaintext MD5 content digest
	// (unencrypted or SSE-S3 AES256, with no KMS or SSE-C encryption headers).
	ETagDigestS3MD5 = "s3-md5"
)

// IsS3PlaintextMD5ETag reports whether etag is a syntactically strong (non-weak,
// non-multipart) 32-hex-character S3 single-part MD5 token, optionally wrapped
// in a single pair of ASCII double quotes.
func IsS3PlaintextMD5ETag(etag string) bool {
	trimmed := strings.TrimSpace(etag)
	if trimmed == "" {
		return false
	}
	if len(trimmed) >= 2 && (trimmed[:2] == "W/" || trimmed[:2] == "w/") {
		return false
	}
	inner := trimmed
	if strings.Contains(trimmed, "\"") {
		if len(trimmed) < 2 || trimmed[0] != '"' || trimmed[len(trimmed)-1] != '"' {
			return false
		}
		inner = trimmed[1 : len(trimmed)-1]
	}
	if len(inner) != 32 {
		return false
	}
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

// InferDeclaredETagContentDigest returns the declared content-digest scheme for
// an input record (such as JSONL reflow-input) when the source provider is S3
// and the declared ETag is a strong 32-hex single-part MD5 token. Opaque,
// non-S3, weak, multipart, or non-MD5 tokens return empty.
func InferDeclaredETagContentDigest(providerID, etag string) string {
	p := strings.TrimSpace(providerID)
	if p == "" {
		p = string(ProviderS3)
	}
	if p != string(ProviderS3) || !IsS3PlaintextMD5ETag(etag) {
		return ""
	}
	return ETagDigestS3MD5
}

// Provider abstracts cloud storage listing operations.
//
// Implementations should:
//   - Use SDK default credential chains (AWS default config, GCP ADC)
//   - Support pagination via continuation tokens
//   - Be safe for concurrent use
type Provider interface {
	// List returns a page of objects with the given prefix.
	// Use ContinuationToken from ListResult for subsequent pages.
	List(ctx context.Context, opts ListOptions) (*ListResult, error)

	// Head returns metadata for a single object.
	// Returns ErrNotFound if the object does not exist.
	Head(ctx context.Context, key string) (*ObjectMeta, error)

	// Close releases any resources held by the provider.
	Close() error
}

// ListOptions configures a List operation.
type ListOptions struct {
	// Prefix filters results to keys starting with this value.
	// Empty string lists all objects.
	Prefix string

	// ContinuationToken resumes listing from a previous ListResult.
	// Empty string starts from the beginning.
	ContinuationToken string

	// MaxKeys limits the number of objects returned per page.
	// Zero uses provider default (typically 1000).
	MaxKeys int
}

// ListResult contains a page of objects from a List operation.
type ListResult struct {
	// Objects contains the object summaries for this page.
	Objects []ObjectSummary

	// ContinuationToken is used to retrieve the next page.
	// Empty string indicates no more pages.
	ContinuationToken string

	// IsTruncated indicates whether more results are available.
	IsTruncated bool
}

// ObjectSummary contains basic metadata returned from List operations.
type ObjectSummary struct {
	// Key is the full object key (path) in the bucket.
	Key string

	// Size is the object size in bytes.
	Size int64

	// SizeKnown reports whether the provider response explicitly supplied the
	// object's byte length, distinguishing a measured 0-byte object from an
	// omitted Size or Content-Length field.
	SizeKnown bool

	// ETag is the entity tag, typically an MD5 hash of the object.
	ETag string

	// ETagContentDigest names the cross-object plaintext content-digest scheme
	// proven by the provider adapter for ETag (for example ETagDigestS3MD5), or
	// empty when ETag is opaque, encrypted without plaintext MD5 equivalence,
	// weak, multipart, or unverified.
	ETagContentDigest string

	// Revision is a provider-native immutable version or generation returned by
	// LIST, when available. It is opaque outside the provider adapter.
	Revision string

	// LastModified is when the object was last modified.
	LastModified time.Time

	// StorageClass is the provider-native storage class returned by LIST, when
	// available. Providers may leave it empty when unsupported or omitted.
	StorageClass string
}

// ObjectMeta contains full metadata for a single object.
// Returned by Head operations.
type ObjectMeta struct {
	ObjectSummary

	// Version is the provider-specific version handle, when available.
	// For S3 this is the VersionId. Providers without native object versions
	// may leave it empty.
	Version string

	// ContentType is the MIME type of the object.
	ContentType string

	// Metadata contains user-defined metadata key-value pairs.
	Metadata map[string]string

	// StorageClass is the provider-native object storage class. Providers may
	// leave it empty when the concept is unsupported or unknown.
	StorageClass string

	// ArchiveStatus is the provider-native archive access status observed via
	// HEAD, when supplied. For S3 this is typically ARCHIVE_ACCESS or
	// DEEP_ARCHIVE_ACCESS.
	ArchiveStatus string

	// RestoreState is the normalized restore state observed via HEAD. Supported
	// values are ongoing, completed, expired, and unknown.
	RestoreState string

	// RestoreExpiry is the provider-reported restore expiry timestamp, when
	// available.
	RestoreExpiry *time.Time

	// ServerSideEncryption is the provider-reported server-side encryption mode
	// observed via HEAD/GET (for example AES256, aws:kms, aws:kms:dsse), when
	// supplied.
	ServerSideEncryption string
}

// ProviderType identifies a cloud storage provider.
type ProviderType string

const (
	// ProviderS3 represents AWS S3 or S3-compatible storage.
	ProviderS3 ProviderType = "s3"

	// ProviderGCS represents Google Cloud Storage (future).
	ProviderGCS ProviderType = "gcs"

	// ProviderFile represents local filesystem storage.
	ProviderFile ProviderType = "file"
)

// String returns the string representation of the provider type.
func (p ProviderType) String() string {
	return string(p)
}
