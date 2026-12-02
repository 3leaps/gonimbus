package cmd

import (
	"context"
	"errors"
	"strings"

	"github.com/fulmenhq/gofulmen/foundry"
	"go.uber.org/zap"

	"github.com/3leaps/gonimbus/internal/observability"
	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/provider"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
	"github.com/3leaps/gonimbus/pkg/transfer"
)

func emitReflowConfigError(ctx context.Context, w output.Writer, msg string, err error, details map[string]any) error {
	if details == nil {
		details = map[string]any{}
	}
	details["mode"] = "transfer_reflow"
	if werr := w.WriteError(ctx, &output.ErrorRecord{Code: output.ErrCodeInvalidInput, Message: reflowpkg.FormatErrorMessage(msg, err), Details: details}); werr != nil {
		observability.CLILogger.Debug("Failed to emit reflow config error record", zap.Error(werr))
	}
	return exitError(foundry.ExitInvalidArgument, msg, err)
}

func emitReflowError(ctx context.Context, w output.Writer, key, msg string, err error, details map[string]any) error {
	code := reflowErrCode(err)
	if details == nil {
		details = map[string]any{}
	}
	if _, ok := details["reason"]; !ok {
		details["reason"] = reflowReasonForErr(err, code)
	}
	return emitReflowErrorWithCode(ctx, w, code, key, msg, err, details)
}

func emitReflowInputError(ctx context.Context, w output.Writer, key, msg string, err error, details map[string]any) error {
	return emitReflowErrorWithCode(ctx, w, output.ErrCodeInvalidInput, key, msg, err, details)
}

func invalidReflowInputDetails(line string) map[string]any {
	trimmed := strings.TrimSpace(line)
	if strings.HasPrefix(trimmed, "{") {
		env := reflowpkg.InspectRecordEnvelope(trimmed)
		if env.UnmarshalErr == nil {
			return map[string]any{"record_type": env.SanitizedType}
		}
		return map[string]any{}
	}
	return map[string]any{"input": line}
}

func emitReflowErrorWithCode(ctx context.Context, w output.Writer, code string, key, msg string, err error, details map[string]any) error {
	if details == nil {
		details = map[string]any{}
	}
	var collision any
	if v, ok := details["collision"]; ok {
		collision = v
		delete(details, "collision")
	}
	details["mode"] = "transfer_reflow"
	if _, ok := details["reason"]; !ok {
		details["reason"] = reflowReasonForErrCode(code)
	}
	if werr := w.WriteError(ctx, &output.ErrorRecord{Code: code, Message: reflowpkg.FormatErrorMessage(msg, err), Key: key, Details: details, Collision: collision}); werr != nil {
		observability.CLILogger.Debug("Failed to emit reflow error record", zap.Error(werr))
	}
	return nil
}

func reflowErrCode(err error) string {
	var budgetErr *metadataBudgetError
	switch {
	case errors.As(err, &budgetErr):
		return output.ErrCodeInvalidInput
	case errors.Is(err, reflowpkg.ErrSourceTokenMissing), provider.IsSourceChanged(err), provider.IsReplayUnverifiable(err):
		return output.ErrCodeInvalidInput
	case provider.IsNotFound(err):
		return output.ErrCodeNotFound
	case provider.IsAccessDenied(err), provider.IsInvalidCredentials(err):
		return output.ErrCodeAccessDenied
	case credentialErrCode(err) != "":
		return credentialErrCode(err)
	case provider.IsThrottled(err):
		return output.ErrCodeThrottled
	case provider.IsProviderUnavailable(err):
		return output.ErrCodeProviderUnavailable
	case transfer.IsTransientNetworkError(err):
		return output.ErrCodeTransient
	default:
		return output.ErrCodeInternal
	}
}

func reflowReasonForErr(err error, code string) string {
	switch {
	case errors.Is(err, reflowpkg.ErrSourceTokenMissing):
		return "source_token_missing"
	case provider.IsSourceChanged(err):
		return "source_changed"
	case provider.IsReplayUnverifiable(err):
		return "replay_unverifiable"
	case code == output.ErrCodeAccessDenied && provider.IsInvalidCredentials(err) && !provider.IsAccessDenied(err):
		return "invalid_credentials"
	default:
		return reflowReasonForErrCode(code)
	}
}

func reflowReasonForErrCode(code string) string {
	switch code {
	case output.ErrCodeAccessDenied:
		return "access_denied"
	case output.ErrCodeNotFound:
		return "not_found"
	case output.ErrCodeTimeout:
		return "timeout"
	case output.ErrCodeThrottled:
		return "provider.throttled"
	case output.ErrCodeProviderUnavailable:
		return "provider.unavailable"
	case output.ErrCodeTransient:
		return "transient.network"
	case output.ErrCodeAlreadyExists:
		return "already_exists"
	case output.ErrCodeInvalidInput:
		return "invalid_input"
	case output.ErrCodeCredentialsExpired:
		return "credentials_expired"
	case output.ErrCodeCredentialsRefreshFailed:
		return "credentials_refresh_failed"
	case output.ErrCodeCredentialsRefreshDisabled:
		return "token_refresh_needed"
	default:
		return "internal"
	}
}

// credentialErrCode returns the stable credential failure code for err, or ""
// when err is not a credential failure. The specific sentinels also match the
// generic refresh failure under errors.Is, so they are checked first.
func credentialErrCode(err error) string {
	switch {
	case provider.IsCredentialsRefreshDisabled(err):
		return output.ErrCodeCredentialsRefreshDisabled
	case provider.IsCredentialsExpired(err):
		return output.ErrCodeCredentialsExpired
	case provider.IsCredentialsRefreshFailed(err):
		return output.ErrCodeCredentialsRefreshFailed
	default:
		return ""
	}
}
