package cmd

import (
	"context"
	"fmt"
	"strings"

	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
)

type reflowIfAbsentCapability struct {
	ProbeStatus         preflight.IfAbsentProbeStatus
	Honored             *bool
	FallbackActive      bool
	ProbeError          string
	ProbeErrorCode      string
	ProbeErrorReason    string
	CleanupStatus       preflight.IfAbsentProbeCleanupStatus
	CleanupKey          string
	CleanupErrorCode    string
	CleanupErrorReason  string
	CreateOnlyRequested bool
	CreateOnlyVerified  *bool
}

func reflowIfAbsentCapabilityFromEngine(cap reflowpkg.IfAbsentCapability) reflowIfAbsentCapability {
	return reflowIfAbsentCapability{
		ProbeStatus:         cap.ProbeStatus,
		Honored:             cap.Honored,
		FallbackActive:      cap.FallbackActive,
		ProbeError:          cap.ProbeError,
		ProbeErrorCode:      cap.ProbeErrorCode,
		ProbeErrorReason:    cap.ProbeErrorReason,
		CleanupStatus:       cap.CleanupStatus,
		CleanupKey:          cap.CleanupKey,
		CleanupErrorCode:    cap.CleanupErrorCode,
		CleanupErrorReason:  cap.CleanupErrorReason,
		CreateOnlyRequested: cap.CreateOnlyRequested,
		CreateOnlyVerified:  cap.CreateOnlyVerified,
	}
}

func runObjectStoreReflowDryRunPreflight(ctx context.Context, w output.Writer, dst provider.Provider, dest *reflowDestSpec) error {
	probePrefix := strings.TrimPrefix(dest.Prefix, "/")
	if probePrefix != "" && !strings.HasSuffix(probePrefix, "/") {
		probePrefix += "/"
	}
	probePrefix += ".gonimbus-preflight/"

	if IsReadOnly() {
		rec := &output.PreflightRecord{
			Mode:          string(preflight.ModeWriteProbe),
			ProbeStrategy: string(preflight.ProbePutDelete),
			ProbePrefix:   probePrefix,
			Results: []output.PreflightCheckResult{{
				Capability: preflight.CapTargetWrite,
				Allowed:    false,
				Method:     "PutObjectConditional(IfAbsent,0 bytes)+DeleteObject",
				ErrorCode:  "READONLY",
				Detail:     fmt.Sprintf("readonly mode enabled: refusing destination %s write probe", strings.ToUpper(dest.Provider)),
			}},
		}
		return w.WritePreflight(ctx, rec)
	}

	rec, err := preflight.WriteProbe(ctx, dst, preflight.Spec{
		Mode:          preflight.ModeWriteProbe,
		ProbeStrategy: preflight.ProbePutDelete,
		ProbePrefix:   probePrefix,
	})
	if writeErr := w.WritePreflight(ctx, rec); writeErr != nil {
		return writeErr
	}
	return err
}

func collisionModeDependsOnIfAbsent(mode string) bool {
	switch mode {
	case reflowCollisionSkip, reflowCollisionFail, reflowCollisionQuar, reflowCollisionSrcNew:
		return true
	default:
		return false
	}
}

func isObjectStoreProvider(providerName string) bool {
	return providerName == string(provider.ProviderS3) || providerName == string(provider.ProviderGCS)
}

func reflowProbePrefix(dest *reflowDestSpec) string {
	probePrefix := ""
	if dest != nil {
		probePrefix = strings.TrimPrefix(dest.Prefix, "/")
	}
	if probePrefix != "" && !strings.HasSuffix(probePrefix, "/") {
		probePrefix += "/"
	}
	return probePrefix + ".gonimbus-preflight/"
}

func detectReflowIfAbsentCapability(ctx context.Context, dst provider.Provider, dest *reflowDestSpec, collCfg collisionConfig, dryRun bool) reflowIfAbsentCapability {
	if dest == nil || !isObjectStoreProvider(dest.Provider) || !collisionModeDependsOnIfAbsent(collCfg.Mode) {
		return reflowIfAbsentCapability{}
	}
	if dryRun || IsReadOnly() {
		return reflowIfAbsentCapability{
			ProbeStatus:      preflight.IfAbsentProbeInconclusive,
			FallbackActive:   true,
			ProbeError:       "mutation disabled for dry-run or readonly mode",
			ProbeErrorReason: reflowpkg.ProbeErrorReasonMutationDisabled,
		}
	}
	result := preflight.ProbeIfAbsentSemantics(ctx, dst, preflight.Spec{
		Mode:        preflight.ModeWriteProbe,
		ProbePrefix: reflowProbePrefix(dest),
	})
	capability := reflowIfAbsentCapability{
		ProbeStatus:   result.Status,
		Honored:       result.Honored(),
		ProbeError:    "",
		CleanupStatus: result.CleanupStatus,
	}
	if result.Err != nil {
		capability.ProbeError = reflowpkg.SanitizeOperationCauseMessage(result.Err)
		capability.ProbeErrorCode, capability.ProbeErrorReason = reflowpkg.ClassifyError(result.Err)
	}
	if result.CleanupStatus == preflight.IfAbsentProbeCleanupFailed {
		capability.CleanupKey = result.CleanupKey
		if result.CleanupErr != nil {
			capability.CleanupErrorCode, capability.CleanupErrorReason = reflowpkg.ClassifyError(result.CleanupErr)
		}
	}
	capability.FallbackActive = result.Status != preflight.IfAbsentProbeHonored
	return capability
}

func emitIfAbsentFallbackWarning(ctx context.Context, w *output.JSONLWriter, collCfg collisionConfig, dest *reflowDestSpec, capability reflowIfAbsentCapability) error {
	if !capability.FallbackActive {
		return nil
	}
	details := map[string]any{
		"on_collision":                    collCfg.Mode,
		"fallback":                        "head_compare",
		"dest_ifabsent_probe_status":      string(capability.ProbeStatus),
		"dest_ifabsent_honored":           capability.Honored,
		"cross_process_atomicity_limited": true,
	}
	if dest != nil {
		details["provider"] = dest.Provider
	}
	if capability.ProbeError != "" {
		details["probe_error"] = capability.ProbeError
	}
	if capability.ProbeErrorCode != "" {
		details["probe_error_code"] = capability.ProbeErrorCode
	}
	if capability.ProbeErrorReason != "" {
		details["probe_error_reason"] = capability.ProbeErrorReason
	}
	return w.WriteAny(ctx, reflowpkg.WarningRecordType, reflowpkg.Warning{
		Code:    ifAbsentFallbackWarning,
		Message: "destination IfAbsent support was not verified; using head-compare fallback for non-overwrite collision handling",
		Details: details,
	})
}

func emitIfAbsentProbeCleanupWarning(ctx context.Context, w *output.JSONLWriter, collCfg collisionConfig, dest *reflowDestSpec, capability reflowIfAbsentCapability) error {
	return emitIfAbsentProbeCleanupWarningForRoot(ctx, w, collCfg, dest, capability, "")
}

func emitIfAbsentProbeCleanupWarningForRoot(ctx context.Context, w *output.JSONLWriter, collCfg collisionConfig, dest *reflowDestSpec, capability reflowIfAbsentCapability, root string) error {
	if capability.CleanupStatus != preflight.IfAbsentProbeCleanupFailed {
		return nil
	}
	details := map[string]any{
		"on_collision":               collCfg.Mode,
		"dest_ifabsent_probe_status": string(capability.ProbeStatus),
		"dest_ifabsent_honored":      capability.Honored,
		"probe_cleanup_status":       string(capability.CleanupStatus),
		"probe_cleanup_key":          capability.CleanupKey,
	}
	if root != "" {
		details["root"] = root
	}
	if dest != nil && dest.Provider != "" {
		details["provider"] = dest.Provider
	}
	if capability.CleanupErrorCode != "" {
		details["probe_cleanup_error_code"] = capability.CleanupErrorCode
	}
	if capability.CleanupErrorReason != "" {
		details["probe_cleanup_error_reason"] = capability.CleanupErrorReason
	}
	return w.WriteAny(ctx, reflowpkg.WarningRecordType, reflowpkg.Warning{
		Code:    reflowpkg.IfAbsentProbeCleanupFailedWarningCode,
		Message: "IfAbsent probe cleanup failed; zero-byte probe object may remain under .gonimbus-preflight/",
		Details: details,
	})
}
