package reflow

import (
	"context"
	"strings"

	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
)

// Collision mode values. These are the resolved --on-collision strings the
// engine acts on.
const (
	CollisionSkipIfDuplicate        = "skip-if-duplicate"
	CollisionFail                   = "fail"
	CollisionOverwrite              = "overwrite"
	CollisionQuarantine             = "quarantine"
	CollisionOverwriteIfSourceNewer = "overwrite-if-source-newer"
)

// ifAbsentFallbackWarningCode is the warning code emitted when a destination's
// IfAbsent support is unverified and the engine falls back to head-compare.
const ifAbsentFallbackWarningCode = "REFLOW_IFABSENT_FALLBACK_ACTIVE"

// IfAbsentProbeCleanupFailedWarningCode is the closed warning code emitted when
// the IfAbsent semantics probe created a zero-byte probe object whose cleanup
// DeleteObject failed.
const IfAbsentProbeCleanupFailedWarningCode = "REFLOW_IFABSENT_PROBE_CLEANUP_FAILED"

// ProbeErrorReasonMutationDisabled is the closed probe_error_reason reported
// when the IfAbsent semantics probe did not run because writes are disabled
// (dry-run or read-only mode). No probe_error_code is emitted for this case.
const ProbeErrorReasonMutationDisabled = "mutation_disabled"

// IfAbsentCapability records what the engine knows about a destination's
// conditional-create (If-None-Match: *) support for the run, and whether the
// head-compare fallback is active. Experimental.
type IfAbsentCapability struct {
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

func isObjectStoreProviderID(providerID string) bool {
	return providerID == string(provider.ProviderS3) || providerID == string(provider.ProviderGCS)
}

// collisionModeDependsOnIfAbsent reports whether a collision mode relies on the
// destination honoring conditional create.
func collisionModeDependsOnIfAbsent(mode string) bool {
	switch mode {
	case CollisionSkipIfDuplicate, CollisionFail, CollisionQuarantine, CollisionOverwriteIfSourceNewer:
		return true
	default:
		return false
	}
}

// dryRunIfAbsentCapability is the capability the engine reports for a dry run:
// mutation is disabled, so the IfAbsent semantics cannot be probed and the
// head-compare fallback is reported as active for collision modes that depend on
// it. It performs no provider I/O, mirroring the CLI's dry-run/readonly branch.
func dryRunIfAbsentCapability(providerID, mode string) IfAbsentCapability {
	if !isObjectStoreProviderID(providerID) || !collisionModeDependsOnIfAbsent(mode) {
		return IfAbsentCapability{}
	}
	return IfAbsentCapability{
		ProbeStatus:      preflight.IfAbsentProbeInconclusive,
		FallbackActive:   true,
		ProbeError:       "mutation disabled for dry-run or readonly mode",
		ProbeErrorReason: ProbeErrorReasonMutationDisabled,
	}
}

func liveIfAbsentCapability(ctx context.Context, dst provider.Provider, layout DestLayout, mode string, readOnly bool) IfAbsentCapability {
	if !isObjectStoreProviderID(layout.ProviderID) || !collisionModeDependsOnIfAbsent(mode) {
		return IfAbsentCapability{}
	}
	if readOnly {
		return IfAbsentCapability{
			ProbeStatus:      preflight.IfAbsentProbeInconclusive,
			FallbackActive:   true,
			ProbeError:       "mutation disabled for dry-run or readonly mode",
			ProbeErrorReason: ProbeErrorReasonMutationDisabled,
		}
	}
	result := preflight.ProbeIfAbsentSemantics(ctx, dst, preflight.Spec{
		Mode:        preflight.ModeWriteProbe,
		ProbePrefix: reflowProbePrefix(layout),
	})
	capability := IfAbsentCapability{
		ProbeStatus:   result.Status,
		Honored:       result.Honored(),
		CleanupStatus: result.CleanupStatus,
	}
	if result.Err != nil {
		capability.ProbeError = SanitizeOperationCauseMessage(result.Err)
		capability.ProbeErrorCode, capability.ProbeErrorReason = ClassifyError(result.Err)
	}
	if result.CleanupStatus == preflight.IfAbsentProbeCleanupFailed {
		capability.CleanupKey = result.CleanupKey
		if result.CleanupErr != nil {
			capability.CleanupErrorCode, capability.CleanupErrorReason = ClassifyError(result.CleanupErr)
		}
	}
	capability.FallbackActive = result.Status != preflight.IfAbsentProbeHonored
	return capability
}

func reflowProbePrefix(layout DestLayout) string {
	prefix := strings.TrimPrefix(layout.Prefix, "/")
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return prefix + ".gonimbus-preflight/"
}

// fallbackWarning builds the IfAbsent head-compare fallback warning, or nil when
// the fallback is not active. Details are sanitized by the Runner before
// delivery.
func fallbackWarning(providerID, mode string, capability IfAbsentCapability) *Warning {
	if !capability.FallbackActive {
		return nil
	}
	details := map[string]any{
		"on_collision":                    mode,
		"fallback":                        "head_compare",
		"dest_ifabsent_probe_status":      string(capability.ProbeStatus),
		"dest_ifabsent_honored":           capability.Honored,
		"cross_process_atomicity_limited": true,
	}
	if providerID != "" {
		details["provider"] = providerID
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
	return &Warning{
		Code:    ifAbsentFallbackWarningCode,
		Message: "destination IfAbsent support was not verified; using head-compare fallback for non-overwrite collision handling",
		Details: details,
	}
}

// probeCleanupWarning builds the closed-code warning for a failed IfAbsent
// probe cleanup, or nil when cleanup succeeded or was not attempted. It reports
// only closed classification fields and the leftover key relative to the probe
// prefix — never a bucket name, endpoint, or absolute key.
func probeCleanupWarning(providerID, mode string, capability IfAbsentCapability) *Warning {
	if capability.CleanupStatus != preflight.IfAbsentProbeCleanupFailed {
		return nil
	}
	details := map[string]any{
		"on_collision":               mode,
		"dest_ifabsent_probe_status": string(capability.ProbeStatus),
		"dest_ifabsent_honored":      capability.Honored,
		"probe_cleanup_status":       string(capability.CleanupStatus),
		"probe_cleanup_key":          capability.CleanupKey,
	}
	if providerID != "" {
		details["provider"] = providerID
	}
	if capability.CleanupErrorCode != "" {
		details["probe_cleanup_error_code"] = capability.CleanupErrorCode
	}
	if capability.CleanupErrorReason != "" {
		details["probe_cleanup_error_reason"] = capability.CleanupErrorReason
	}
	return &Warning{
		Code:    IfAbsentProbeCleanupFailedWarningCode,
		Message: "IfAbsent probe cleanup failed; zero-byte probe object may remain under .gonimbus-preflight/",
		Details: details,
	}
}

// CanonicalObjectStoreKeyPrefix normalizes an object-store key prefix into the
// canonical form shared by create-only prefix validation, preflight probing,
// distinct-root comparison, and key publication: consecutive slashes are
// collapsed, leading slashes are removed, and a single trailing slash is
// ensured when non-empty. Empty or slash-only prefixes normalize to "".
func CanonicalObjectStoreKeyPrefix(prefix string) string {
	for strings.Contains(prefix, "//") {
		prefix = strings.ReplaceAll(prefix, "//", "/")
	}
	prefix = strings.Trim(prefix, "/")
	if prefix == "" {
		return ""
	}
	return prefix + "/"
}

// IsCanonicalObjectStoreKeyPrefix reports whether prefix is already in canonical
// object-store key-prefix form ("" or a slash-delimited prefix with no leading
// slash, no consecutive slashes, and a single trailing slash).
func IsCanonicalObjectStoreKeyPrefix(prefix string) bool {
	return prefix == CanonicalObjectStoreKeyPrefix(prefix)
}

// ProbePrefixForKeyPrefix returns the reserved If-Absent preflight probe prefix
// for an arbitrary destination or sidecar key prefix. When prefix is empty, the
// probe writes under ".gonimbus-preflight/" at the root.
func ProbePrefixForKeyPrefix(prefix string) string {
	return CanonicalObjectStoreKeyPrefix(prefix) + ".gonimbus-preflight/"
}

// ProbeIfAbsentForRoot runs the live If-Absent semantics probe against prov
// under probePrefix and converts the outcome into an IfAbsentCapability plus
// the raw probe error (if any). Unlike liveIfAbsentCapability, this runs on any
// provider kind (including file://) when create-only verification is requested.
func ProbeIfAbsentForRoot(ctx context.Context, prov provider.Provider, probePrefix string) (IfAbsentCapability, error) {
	result := preflight.ProbeIfAbsentSemantics(ctx, prov, preflight.Spec{
		Mode:        preflight.ModeWriteProbe,
		ProbePrefix: probePrefix,
	})
	capability := IfAbsentCapability{
		ProbeStatus:   result.Status,
		Honored:       result.Honored(),
		CleanupStatus: result.CleanupStatus,
	}
	if result.Err != nil {
		capability.ProbeError = SanitizeOperationCauseMessage(result.Err)
		capability.ProbeErrorCode, capability.ProbeErrorReason = ClassifyError(result.Err)
	}
	if result.CleanupStatus == preflight.IfAbsentProbeCleanupFailed {
		capability.CleanupKey = result.CleanupKey
		if result.CleanupErr != nil {
			capability.CleanupErrorCode, capability.CleanupErrorReason = ClassifyError(result.CleanupErr)
		}
	}
	capability.FallbackActive = result.Status != preflight.IfAbsentProbeHonored
	return capability, result.Err
}

// BuildCreateOnlyRefusalError converts an unverified probe result for root
// ("destination" or "sidecar") into a typed CreateOnlyUnverifiedError,
// preserving closed credential/auth/transport causes when present.
func BuildCreateOnlyRefusalError(root, providerID string, capability IfAbsentCapability, rawErr error) *CreateOnlyUnverifiedError {
	if capability.ProbeErrorCode != "" && capability.ProbeErrorCode != ErrCodeInternal {
		return &CreateOnlyUnverifiedError{
			Root:     root,
			Provider: providerID,
			Code:     capability.ProbeErrorCode,
			Reason:   capability.ProbeErrorReason,
			Err:      rawErr,
		}
	}
	if capability.ProbeStatus == preflight.IfAbsentProbeNotHonored {
		return &CreateOnlyUnverifiedError{
			Root:     root,
			Provider: providerID,
			Code:     ErrCodeCreateOnlyUnverified,
			Reason:   "create_only_not_honored",
		}
	}
	return &CreateOnlyUnverifiedError{
		Root:     root,
		Provider: providerID,
		Code:     ErrCodeCreateOnlyUnverified,
		Reason:   "create_only_unverified",
		Err:      rawErr,
	}
}

// BoolPtr allocates a bool pointer for optional JSON summary/run evidence fields.
func BoolPtr(v bool) *bool { return &v }
