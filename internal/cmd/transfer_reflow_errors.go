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
	if errors.As(err, &budgetErr) {
		return output.ErrCodeInvalidInput
	}
	return reflowpkg.ErrorCode(err)
}

func reflowReasonForErr(err error, code string) string {
	return reflowpkg.ErrorReason(err, code)
}

func reflowReasonForErrCode(code string) string {
	return reflowpkg.ErrorReasonForCode(code)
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
