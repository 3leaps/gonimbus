package reflow

import (
	"context"
	"errors"

	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/transfer"
)

const (
	ErrCodeAccessDenied               = "ACCESS_DENIED"
	ErrCodeNotFound                   = "NOT_FOUND"
	ErrCodeTimeout                    = "TIMEOUT"
	ErrCodeThrottled                  = "THROTTLED"
	ErrCodeProviderUnavailable        = "PROVIDER_UNAVAILABLE"
	ErrCodeTransient                  = "TRANSIENT"
	ErrCodeAlreadyExists              = "ALREADY_EXISTS"
	ErrCodeConditionalRequestConflict = "CONDITIONAL_REQUEST_CONFLICT"
	ErrCodeCreateOnlyUnverified       = "CREATE_ONLY_UNVERIFIED"
	ErrCodeInternal                   = "INTERNAL"

	// Credential failure codes. They share the error class
	// credentials_refresh_failed and are distinct and stable.
	ErrCodeCredentialsExpired         = "CREDENTIALS_EXPIRED"
	ErrCodeCredentialsRefreshFailed   = "CREDENTIALS_REFRESH_FAILED"
	ErrCodeCredentialsRefreshDisabled = "CREDENTIALS_REFRESH_DISABLED"
)

// ErrSourceTokenMissing reports that source-read binding was required but the
// input record supplied no expected source token (source_etag or source_version_id).
var ErrSourceTokenMissing = errors.New("source revision token is required")

// CreateOnlyUnverifiedError reports a pre-write refusal when
// --require-create-only / Config.RequireCreateOnly cannot verify If-Absent
// create-only capability for the destination or a distinct sidecar root.
type CreateOnlyUnverifiedError struct {
	Root     string // "destination" or "sidecar"
	Provider string
	Code     string // closed code (preserves typed credential/auth/transport causes when present)
	Reason   string // closed reason
	Err      error
}

func (e *CreateOnlyUnverifiedError) Error() string {
	if e == nil {
		return "create-only publication capability could not be verified"
	}
	root := e.Root
	if root == "" {
		root = "destination"
	}
	if e.Reason != "" {
		return "create-only publication refused (" + root + "): " + e.Reason
	}
	return "create-only publication refused (" + root + ")"
}

func (e *CreateOnlyUnverifiedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ReplayUnverifiableError reports a run-level preflight refusal when required
// source-read binding cannot be enforced by the source provider.
type ReplayUnverifiableError struct {
	Provider string
	Err      error
}

func (e *ReplayUnverifiableError) Error() string {
	if e == nil {
		return provider.ErrReplayUnverifiable.Error()
	}
	if e.Provider != "" {
		return "source provider " + e.Provider + " does not support pinned revision reads: " + provider.ErrReplayUnverifiable.Error()
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return provider.ErrReplayUnverifiable.Error()
}

func (e *ReplayUnverifiableError) Unwrap() error {
	if e == nil || e.Err == nil {
		return provider.ErrReplayUnverifiable
	}
	return e.Err
}

// collisionResolveError carries a specific failed-terminal classification
// (error code + record reason) for a collision-resolution outcome the generic
// error mapping cannot derive — for example the overwrite-if-source-newer guard
// that refuses when the destination has no LastModified to compare against. It
// mirrors the corresponding CLI-pool failed terminal.
type collisionResolveError struct {
	code   string
	reason string
	msg    string
}

func (e *collisionResolveError) Error() string { return e.msg }

// ClassifyError returns the closed reflow error code and reason for err.
// It is the single classifier shared across error records, operation error
// causes, and IfAbsent probe diagnostics.
func ClassifyError(err error) (code, reason string) {
	code = reflowErrCode(err)
	return code, reflowReasonForErr(err, code)
}

// ErrorCode returns the closed reflow error code for err.
func ErrorCode(err error) string {
	return reflowErrCode(err)
}

// ErrorReason returns the closed reflow reason for err given its classified code.
func ErrorReason(err error, code string) string {
	return reflowReasonForErr(err, code)
}

// ErrorReasonForCode returns the default closed reflow reason for a classified code.
func ErrorReasonForCode(code string) string {
	return reflowReasonForErrCode(code)
}

func reflowErrCode(err error) string {
	var budgetErr *MetadataBudgetError
	var collisionErr *collisionResolveError
	var createOnlyErr *CreateOnlyUnverifiedError
	switch {
	case errors.As(err, &createOnlyErr):
		if createOnlyErr.Code != "" {
			return createOnlyErr.Code
		}
		return ErrCodeCreateOnlyUnverified
	case errors.As(err, &collisionErr):
		return collisionErr.code
	case errors.As(err, &budgetErr):
		return ErrCodeInvalidInput
	case errors.Is(err, ErrSourceTokenMissing), provider.IsSourceChanged(err), provider.IsReplayUnverifiable(err):
		return ErrCodeInvalidInput
	case provider.IsConditionalRequestConflict(err):
		return ErrCodeConditionalRequestConflict
	case provider.IsNotFound(err):
		return ErrCodeNotFound
	case provider.IsAccessDenied(err), provider.IsInvalidCredentials(err):
		return ErrCodeAccessDenied
	// The specific credential sentinels also match the generic refresh
	// failure under errors.Is, so they are checked first.
	case provider.IsCredentialsRefreshDisabled(err):
		return ErrCodeCredentialsRefreshDisabled
	case provider.IsCredentialsExpired(err):
		return ErrCodeCredentialsExpired
	case provider.IsCredentialsRefreshFailed(err):
		return ErrCodeCredentialsRefreshFailed
	case provider.IsThrottled(err):
		return ErrCodeThrottled
	case provider.IsProviderUnavailable(err):
		return ErrCodeProviderUnavailable
	case transfer.IsTransientNetworkError(err):
		return ErrCodeTransient
	case errors.Is(err, context.Canceled):
		return ErrCodeTimeout
	default:
		return ErrCodeInternal
	}
}

func reflowReasonForErr(err error, code string) string {
	var createOnlyErr *CreateOnlyUnverifiedError
	if errors.As(err, &createOnlyErr) && createOnlyErr.Reason != "" {
		return createOnlyErr.Reason
	}
	switch {
	case errors.Is(err, ErrSourceTokenMissing):
		return "source_token_missing"
	case provider.IsSourceChanged(err):
		return "source_changed"
	case provider.IsReplayUnverifiable(err):
		return "replay_unverifiable"
	case provider.IsConditionalRequestConflict(err):
		return "conditional_request_conflict"
	case code == ErrCodeAccessDenied && provider.IsInvalidCredentials(err) && !provider.IsAccessDenied(err):
		return "invalid_credentials"
	case code == ErrCodeTimeout && errors.Is(err, context.Canceled):
		return "interrupted.canceled"
	default:
		return reflowReasonForErrCode(code)
	}
}

func reflowReasonForErrCode(code string) string {
	switch code {
	case ErrCodeAccessDenied:
		return "access_denied"
	case ErrCodeNotFound:
		return "not_found"
	case ErrCodeTimeout:
		return "timeout"
	case ErrCodeThrottled:
		return "provider.throttled"
	case ErrCodeProviderUnavailable:
		return "provider.unavailable"
	case ErrCodeTransient:
		return "transient.network"
	case ErrCodeAlreadyExists:
		return "already_exists"
	case ErrCodeConditionalRequestConflict:
		return "conditional_request_conflict"
	case ErrCodeCreateOnlyUnverified:
		return "create_only_unverified"
	case ErrCodeInvalidInput:
		return "invalid_input"
	case ErrCodeCredentialsExpired:
		return "credentials_expired"
	case ErrCodeCredentialsRefreshFailed:
		return "credentials_refresh_failed"
	case ErrCodeCredentialsRefreshDisabled:
		return "token_refresh_needed"
	default:
		return "internal"
	}
}
