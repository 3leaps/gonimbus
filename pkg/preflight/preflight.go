package preflight

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/provider"
)

// Mode defines how aggressive preflight checks are.
type Mode string

const (
	ModePlanOnly   Mode = "plan-only"
	ModeReadSafe   Mode = "read-safe"
	ModeWriteProbe Mode = "write-probe"
)

// ProbeStrategy selects a provider-specific write probe strategy.
type ProbeStrategy string

const (
	ProbeMultipartAbort ProbeStrategy = "multipart-abort"
	ProbePutDelete      ProbeStrategy = "put-delete"
)

type IfAbsentProbeStatus string

const (
	IfAbsentProbeHonored      IfAbsentProbeStatus = "honored"
	IfAbsentProbeNotHonored   IfAbsentProbeStatus = "not_honored"
	IfAbsentProbeInconclusive IfAbsentProbeStatus = "inconclusive"
)

type IfAbsentProbeCleanupStatus string

const (
	IfAbsentProbeCleanupNotAttempted IfAbsentProbeCleanupStatus = "not_attempted"
	IfAbsentProbeCleanupSucceeded    IfAbsentProbeCleanupStatus = "succeeded"
	IfAbsentProbeCleanupFailed       IfAbsentProbeCleanupStatus = "failed"
	IfAbsentProbeCleanupUnsupported  IfAbsentProbeCleanupStatus = "unsupported"
)

type IfAbsentSemanticsResult struct {
	Status        IfAbsentProbeStatus
	ProbeKey      string
	Err           error
	CleanupStatus IfAbsentProbeCleanupStatus
	// CleanupKey is the leftover probe key relative to the probe prefix
	// (for example "ifabsent-<uuid>"), set only when CleanupStatus is
	// IfAbsentProbeCleanupFailed.
	CleanupKey string
	CleanupErr error
}

func (r IfAbsentSemanticsResult) Honored() *bool {
	switch r.Status {
	case IfAbsentProbeHonored:
		v := true
		return &v
	case IfAbsentProbeNotHonored:
		v := false
		return &v
	default:
		return nil
	}
}

// Spec controls how preflight checks are executed.
type Spec struct {
	Mode          Mode
	ProbeStrategy ProbeStrategy
	ProbePrefix   string
}

// Capability names are stable strings used in JSONL output.
const (
	CapSourceList = "source.list"
	CapSourceHead = "source.head"

	CapTargetWrite  = "target.write"
	CapTargetDelete = "target.delete"
)

// Crawl runs a minimal read-safe preflight for crawl jobs.
//
// For v0.1.x, this validates that listing is permitted under at least one derived prefix.
func Crawl(ctx context.Context, prov provider.Provider, prefixes []string, spec Spec) (*output.PreflightRecord, error) {
	rec := &output.PreflightRecord{
		Mode:          string(spec.Mode),
		ProbeStrategy: string(spec.ProbeStrategy),
		ProbePrefix:   spec.ProbePrefix,
		Results:       []output.PreflightCheckResult{},
	}

	if spec.Mode == ModePlanOnly {
		return rec, nil
	}

	prefix := ""
	if len(prefixes) > 0 {
		prefix = prefixes[0]
	}

	_, err := prov.List(ctx, provider.ListOptions{Prefix: prefix, MaxKeys: 1})
	if err != nil {
		code := normalizeErrorCode(err)
		rec.Results = append(rec.Results, output.PreflightCheckResult{
			Capability: CapSourceList,
			Allowed:    false,
			Method:     fmt.Sprintf("List(prefix=%q,maxKeys=1)", prefix),
			ErrorCode:  code,
			Detail:     err.Error(),
		})
		return rec, err
	}

	rec.Results = append(rec.Results, output.PreflightCheckResult{
		Capability: CapSourceList,
		Allowed:    true,
		Method:     fmt.Sprintf("List(prefix=%q,maxKeys=1)", prefix),
	})

	return rec, nil
}

func ProbeIfAbsentSemantics(ctx context.Context, prov provider.Provider, spec Spec) (result IfAbsentSemanticsResult) {
	probePrefix := normalizedProbePrefix(spec.ProbePrefix)
	relativeKey := "ifabsent-" + uuid.NewString()
	key := probePrefix + relativeKey
	result = IfAbsentSemanticsResult{
		Status:        IfAbsentProbeInconclusive,
		ProbeKey:      key,
		CleanupStatus: IfAbsentProbeCleanupNotAttempted,
	}

	putter, ok := prov.(provider.ConditionalPutter)
	if !ok {
		result.Err = fmt.Errorf("provider does not support conditional put-object probes")
		return
	}
	deleter, ok := prov.(provider.ObjectDeleter)
	if !ok {
		result.CleanupStatus = IfAbsentProbeCleanupUnsupported
		result.Err = fmt.Errorf("provider does not support delete-object probe cleanup")
		return
	}

	created := false
	defer func() {
		if !created {
			return
		}
		if err := deleter.DeleteObject(ctx, key); err != nil {
			result.CleanupStatus = IfAbsentProbeCleanupFailed
			result.CleanupKey = relativeKey
			result.CleanupErr = err
			return
		}
		result.CleanupStatus = IfAbsentProbeCleanupSucceeded
	}()

	if _, err := putter.PutObjectConditional(ctx, key, strings.NewReader(""), 0, provider.PutPrecondition{IfAbsent: true}); err != nil {
		result.Err = err
		return
	}
	created = true

	if _, err := putter.PutObjectConditional(ctx, key, strings.NewReader(""), 0, provider.PutPrecondition{IfAbsent: true}); err != nil {
		if provider.IsAlreadyExists(err) || provider.IsPreconditionFailed(err) {
			result.Status = IfAbsentProbeHonored
			result.Err = nil
			return
		}
		result.Err = err
		return
	}

	result.Status = IfAbsentProbeNotHonored
	return
}

func normalizedProbePrefix(prefix string) string {
	if prefix == "" {
		prefix = "_gonimbus/probe/"
	}
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return prefix
}

// WriteProbe validates that the provider appears to support writing to the
// configured probe prefix.
//
// This is provider-specific and intentionally minimal-side-effect.
func WriteProbe(ctx context.Context, prov provider.Provider, spec Spec) (*output.PreflightRecord, error) {
	rec := &output.PreflightRecord{
		Mode:          string(spec.Mode),
		ProbeStrategy: string(spec.ProbeStrategy),
		ProbePrefix:   spec.ProbePrefix,
		Results:       []output.PreflightCheckResult{},
	}

	if spec.Mode != ModeWriteProbe {
		return rec, nil
	}

	probePrefix := normalizedProbePrefix(spec.ProbePrefix)

	key := probePrefix + "preflight-" + uuid.NewString()

	switch spec.ProbeStrategy {
	case ProbeMultipartAbort:
		mu, ok := prov.(provider.MultipartUploader)
		if !ok {
			return rec, fmt.Errorf("provider does not support multipart write probes")
		}
		uploadID, err := mu.CreateMultipartUpload(ctx, key)
		if err != nil {
			rec.Results = append(rec.Results, output.PreflightCheckResult{
				Capability: CapTargetWrite,
				Allowed:    false,
				Method:     "CreateMultipartUpload+Abort",
				ErrorCode:  normalizeErrorCode(err),
				Detail:     err.Error(),
			})
			return rec, err
		}
		if err := mu.AbortMultipartUpload(ctx, key, uploadID); err != nil {
			rec.Results = append(rec.Results, output.PreflightCheckResult{
				Capability: CapTargetWrite,
				Allowed:    false,
				Method:     "CreateMultipartUpload+Abort",
				ErrorCode:  normalizeErrorCode(err),
				Detail:     err.Error(),
			})
			return rec, err
		}
		rec.Results = append(rec.Results, output.PreflightCheckResult{
			Capability: CapTargetWrite,
			Allowed:    true,
			Method:     "CreateMultipartUpload+Abort",
		})
		return rec, nil
	case ProbePutDelete:
		deleter, ok := prov.(provider.ObjectDeleter)
		if !ok {
			return rec, fmt.Errorf("provider does not support delete-object write probes")
		}

		putter, ok := prov.(provider.ConditionalPutter)
		if !ok {
			return rec, fmt.Errorf("provider does not support conditional put-object write probes")
		}

		method := "PutObjectConditional(IfAbsent,0 bytes)"
		if _, err := putter.PutObjectConditional(ctx, key, strings.NewReader(""), 0, provider.PutPrecondition{IfAbsent: true}); err != nil {
			rec.Results = append(rec.Results, output.PreflightCheckResult{
				Capability: CapTargetWrite,
				Allowed:    false,
				Method:     method,
				ErrorCode:  normalizeErrorCode(err),
				Detail:     err.Error(),
			})
			return rec, err
		}

		if err := deleter.DeleteObject(ctx, key); err != nil {
			rec.Results = append(rec.Results, output.PreflightCheckResult{
				Capability: CapTargetDelete,
				Allowed:    false,
				Method:     "DeleteObject(probe)",
				ErrorCode:  normalizeErrorCode(err),
				Detail:     err.Error(),
			})
			return rec, err
		}

		rec.Results = append(rec.Results, output.PreflightCheckResult{
			Capability: CapTargetWrite,
			Allowed:    true,
			Method:     method,
		})
		rec.Results = append(rec.Results, output.PreflightCheckResult{
			Capability: CapTargetDelete,
			Allowed:    true,
			Method:     "DeleteObject(probe)",
		})
		return rec, nil
	default:
		return rec, fmt.Errorf("unsupported probe strategy: %s", spec.ProbeStrategy)
	}
}

func normalizeErrorCode(err error) string {
	switch {
	case provider.IsAccessDenied(err):
		return output.ErrCodeAccessDenied
	case provider.IsBucketNotFound(err), provider.IsNotFound(err):
		return output.ErrCodeNotFound
	case provider.IsThrottled(err):
		return output.ErrCodeThrottled
	case provider.IsInvalidCredentials(err):
		return output.ErrCodeAccessDenied
	case provider.IsProviderUnavailable(err):
		return output.ErrCodeInternal
	default:
		return output.ErrCodeInternal
	}
}
