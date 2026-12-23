package provider

import (
	"errors"
	"fmt"
)

// Sentinel errors for provider operations.
var (
	// ErrNotFound indicates the requested object does not exist.
	ErrNotFound = errors.New("object not found")

	// ErrAccessDenied indicates insufficient permissions.
	ErrAccessDenied = errors.New("access denied")

	// ErrAnonymousReadOnly indicates an anonymous provider was asked to perform
	// a mutating operation. It is joined with ErrAccessDenied by providers that
	// support unsigned read-only construction.
	ErrAnonymousReadOnly = errors.New("anonymous provider is read-only")

	// ErrBucketNotFound indicates the bucket does not exist.
	ErrBucketNotFound = errors.New("bucket not found")

	// ErrInvalidCredentials indicates authentication failed.
	ErrInvalidCredentials = errors.New("invalid credentials")

	// ErrCredentialsRefreshFailed indicates a provider credential cache or
	// token provider could not refresh credentials for the operation.
	ErrCredentialsRefreshFailed = errors.New("credentials refresh failed")

	// ErrCredentialsExpired indicates the credentials or cached token had
	// expired and no refresh was attempted or possible. It matches
	// ErrCredentialsRefreshFailed under errors.Is.
	ErrCredentialsExpired error = &credentialRefreshSentinel{msg: "credentials expired"}

	// ErrCredentialsRefreshDisabled indicates the credentials needed a refresh
	// but refreshing was disabled for this run. It matches
	// ErrCredentialsRefreshFailed under errors.Is.
	ErrCredentialsRefreshDisabled error = &credentialRefreshSentinel{msg: "credentials refresh disabled"}

	// ErrProviderUnavailable indicates the provider service is unavailable.
	ErrProviderUnavailable = errors.New("provider unavailable")

	// ErrThrottled indicates the request was rate limited by the provider.
	ErrThrottled = errors.New("request throttled")

	// ErrAlreadyExists indicates an atomic create was refused because the object exists.
	ErrAlreadyExists = errors.New("object already exists")

	// ErrPreconditionFailed indicates an atomic write predicate did not hold.
	ErrPreconditionFailed = errors.New("write precondition failed")

	// ErrConditionalRequestConflict indicates the store rejected a conditional
	// write with HTTP 409 (ConditionalRequestConflict) due to a concurrent
	// conflicting operation. Callers must never treat this as ErrAlreadyExists.
	ErrConditionalRequestConflict = errors.New("conditional request conflict")

	// ErrUnsupportedPrecondition indicates a provider does not support the
	// requested atomic write predicate. This is distinct from
	// ErrPreconditionFailed, which means the provider supports the predicate but
	// the predicate evaluated false.
	ErrUnsupportedPrecondition = errors.New("unsupported write precondition")

	// ErrIncompleteListing indicates a listing page reported more results but
	// gave no way to fetch them (truncated without a continuation token, or a
	// token that repeats). Callers must treat the listing as failed, never as
	// complete: a crawl plan that stops here would attest unobserved keys.
	ErrIncompleteListing = errors.New("incomplete listing")
)

// ProviderError wraps provider-specific errors with context.
type ProviderError struct {
	// Op is the operation that failed (e.g., "List", "Head").
	Op string

	// Provider is the provider type (e.g., "s3").
	Provider ProviderType

	// Bucket is the bucket name, if applicable.
	Bucket string

	// Key is the object key, if applicable.
	Key string

	// Err is the underlying error.
	Err error
}

// Error implements the error interface.
func (e *ProviderError) Error() string {
	if e.Key != "" {
		return fmt.Sprintf("%s %s: %s/%s: %v", e.Provider, e.Op, e.Bucket, e.Key, e.Err)
	}
	if e.Bucket != "" {
		return fmt.Sprintf("%s %s: %s: %v", e.Provider, e.Op, e.Bucket, e.Err)
	}
	return fmt.Sprintf("%s %s: %v", e.Provider, e.Op, e.Err)
}

// Unwrap returns the underlying error for errors.Is/As support.
func (e *ProviderError) Unwrap() error {
	return e.Err
}

// IsNotFound returns true if the error indicates an object was not found.
func IsNotFound(err error) bool {
	return errors.Is(err, ErrNotFound)
}

// IsAccessDenied returns true if the error indicates insufficient permissions.
func IsAccessDenied(err error) bool {
	return errors.Is(err, ErrAccessDenied)
}

// IsAnonymousReadOnly returns true if the error indicates an anonymous provider
// rejected a mutating operation.
func IsAnonymousReadOnly(err error) bool {
	return errors.Is(err, ErrAnonymousReadOnly)
}

// IsBucketNotFound returns true if the error indicates the bucket does not exist.
func IsBucketNotFound(err error) bool {
	return errors.Is(err, ErrBucketNotFound)
}

// IsInvalidCredentials returns true if the error indicates authentication failed.
func IsInvalidCredentials(err error) bool {
	return errors.Is(err, ErrInvalidCredentials)
}

// credentialRefreshSentinel is a distinct credential failure that is also a
// refresh failure, so existing IsCredentialsRefreshFailed callers keep working.
type credentialRefreshSentinel struct{ msg string }

func (e *credentialRefreshSentinel) Error() string { return e.msg }

func (e *credentialRefreshSentinel) Is(target error) bool {
	return target == ErrCredentialsRefreshFailed
}

// IsCredentialsExpired returns true if the error indicates expired credentials
// that were not refreshed.
func IsCredentialsExpired(err error) bool {
	return errors.Is(err, ErrCredentialsExpired)
}

// IsCredentialsRefreshDisabled returns true if the error indicates a needed
// credential refresh was refused because refreshing was disabled.
func IsCredentialsRefreshDisabled(err error) bool {
	return errors.Is(err, ErrCredentialsRefreshDisabled)
}

// IsCredentialsRefreshFailed returns true if the error indicates a provider-side
// credential refresh failure.
func IsCredentialsRefreshFailed(err error) bool {
	return errors.Is(err, ErrCredentialsRefreshFailed)
}

// IsProviderUnavailable returns true if the error indicates the provider service is unavailable.
func IsProviderUnavailable(err error) bool {
	return errors.Is(err, ErrProviderUnavailable)
}

// IsThrottled returns true if the error indicates the request was rate limited.
func IsThrottled(err error) bool {
	return errors.Is(err, ErrThrottled)
}

// IsAlreadyExists returns true if the error indicates the target already exists.
func IsAlreadyExists(err error) bool {
	return errors.Is(err, ErrAlreadyExists)
}

// IsPreconditionFailed returns true if the error indicates a write precondition failed.
func IsPreconditionFailed(err error) bool {
	return errors.Is(err, ErrPreconditionFailed)
}

// IsConditionalRequestConflict returns true if the error indicates a conditional
// write encountered an HTTP 409 ConditionalRequestConflict.
func IsConditionalRequestConflict(err error) bool {
	return errors.Is(err, ErrConditionalRequestConflict)
}

// IsUnsupportedPrecondition returns true if the provider explicitly rejected a
// write precondition it cannot honor atomically.
func IsUnsupportedPrecondition(err error) bool {
	return errors.Is(err, ErrUnsupportedPrecondition)
}
