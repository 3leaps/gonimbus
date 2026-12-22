package preflight_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
)

type denyMultipartProvider struct{}

func (p *denyMultipartProvider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	return &provider.ListResult{Objects: nil, IsTruncated: false, ContinuationToken: ""}, nil
}

func (p *denyMultipartProvider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	return nil, provider.ErrNotFound
}

func (p *denyMultipartProvider) Close() error {
	return nil
}

func (p *denyMultipartProvider) CreateMultipartUpload(ctx context.Context, key string) (string, error) {
	return "", provider.ErrAccessDenied
}

func (p *denyMultipartProvider) UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (provider.PartETag, error) {
	return provider.PartETag{}, provider.ErrAccessDenied
}

func (p *denyMultipartProvider) CompleteMultipartUpload(ctx context.Context, key, uploadID string, parts []provider.PartETag) (provider.PutResult, error) {
	return provider.PutResult{}, provider.ErrAccessDenied
}

func (p *denyMultipartProvider) AbortMultipartUpload(ctx context.Context, key, uploadID string) error {
	return nil
}

func TestWriteProbe_MultipartAbort_Denied_Unit(t *testing.T) {
	ctx := context.Background()
	p := &denyMultipartProvider{}

	rec, err := preflight.WriteProbe(ctx, p, preflight.Spec{
		Mode:          preflight.ModeWriteProbe,
		ProbeStrategy: preflight.ProbeMultipartAbort,
		ProbePrefix:   "_gonimbus/probe/",
	})
	require.Error(t, err)
	require.NotNil(t, rec)

	var sawDenied bool
	for _, r := range rec.Results {
		if r.Capability == preflight.CapTargetWrite {
			sawDenied = true
			assert.False(t, r.Allowed)
			assert.Equal(t, "CreateMultipartUpload+Abort", r.Method)
			assert.Equal(t, "ACCESS_DENIED", r.ErrorCode)
		}
	}
	assert.True(t, sawDenied)
}

type conditionalProbeProvider struct {
	denyMultipartProvider
	mu             sync.Mutex
	putKeys        []string
	deleteKeys     []string
	preconds       []provider.PutPrecondition
	objects        map[string]bool
	ignoreIfAbsent bool
	failDelete     bool
	deleteErr      error
	firstPutErr    error
	secondPutErr   error
}

func (p *conditionalProbeProvider) PutObjectConditional(ctx context.Context, key string, body io.Reader, contentLength int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.objects == nil {
		p.objects = map[string]bool{}
	}
	p.putKeys = append(p.putKeys, key)
	p.preconds = append(p.preconds, precond)
	if !p.objects[key] && p.firstPutErr != nil {
		return provider.PutResult{}, p.firstPutErr
	}
	if p.objects[key] && p.secondPutErr != nil {
		return provider.PutResult{}, p.secondPutErr
	}
	if precond.IfAbsent && p.objects[key] && !p.ignoreIfAbsent {
		return provider.PutResult{}, provider.ErrAlreadyExists
	}
	p.objects[key] = true
	return provider.PutResult{ETag: "etag"}, nil
}

type noDeleterConditionalProvider struct {
	denyMultipartProvider
	putCalls int
}

func (p *noDeleterConditionalProvider) PutObjectConditional(ctx context.Context, key string, body io.Reader, contentLength int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	p.putCalls++
	return provider.PutResult{ETag: "etag"}, nil
}

func TestProbeIfAbsentSemantics_DetectsHonoredAndCleansUp(t *testing.T) {
	ctx := context.Background()
	p := &conditionalProbeProvider{}

	result := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: ".gonimbus-preflight/"})
	require.Equal(t, preflight.IfAbsentProbeHonored, result.Status)
	require.NoError(t, result.Err)
	require.Equal(t, preflight.IfAbsentProbeCleanupSucceeded, result.CleanupStatus)
	require.Empty(t, result.CleanupKey)
	require.NoError(t, result.CleanupErr)
	require.Len(t, p.putKeys, 2)
	require.Equal(t, p.putKeys[0], p.putKeys[1])
	require.Equal(t, []string{p.putKeys[0]}, p.deleteKeys)
	require.False(t, p.objects[p.putKeys[0]])
	require.True(t, *result.Honored())
}

func TestProbeIfAbsentSemantics_DetectsNotHonoredAndCleansUp(t *testing.T) {
	ctx := context.Background()
	p := &conditionalProbeProvider{ignoreIfAbsent: true}

	result := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: ".gonimbus-preflight/"})
	require.Equal(t, preflight.IfAbsentProbeNotHonored, result.Status)
	require.NoError(t, result.Err)
	require.Equal(t, preflight.IfAbsentProbeCleanupSucceeded, result.CleanupStatus)
	require.Empty(t, result.CleanupKey)
	require.NoError(t, result.CleanupErr)
	require.Len(t, p.putKeys, 2)
	require.Equal(t, p.putKeys[0], p.putKeys[1])
	require.Equal(t, []string{p.putKeys[0]}, p.deleteKeys)
	require.False(t, p.objects[p.putKeys[0]])
	require.False(t, *result.Honored())
}

func TestProbeIfAbsentSemantics_HonoredSurvivesCleanupFailure(t *testing.T) {
	ctx := context.Background()
	p := &conditionalProbeProvider{failDelete: true}

	result := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: "landing/.gonimbus-preflight/"})
	require.Equal(t, preflight.IfAbsentProbeHonored, result.Status)
	require.NoError(t, result.Err)
	require.NotNil(t, result.Honored())
	require.True(t, *result.Honored())
	require.Equal(t, preflight.IfAbsentProbeCleanupFailed, result.CleanupStatus)
	require.ErrorIs(t, result.CleanupErr, provider.ErrAccessDenied)
	require.True(t, strings.HasPrefix(result.CleanupKey, "ifabsent-"), "CleanupKey must be relative to probe prefix: %q", result.CleanupKey)
	require.NotContains(t, result.CleanupKey, "/", "CleanupKey must not contain prefix separators: %q", result.CleanupKey)
	require.Equal(t, "landing/.gonimbus-preflight/"+result.CleanupKey, result.ProbeKey)
	require.Len(t, p.putKeys, 2)
	require.Equal(t, p.putKeys[0], p.putKeys[1])
	require.Equal(t, []string{p.putKeys[0]}, p.deleteKeys)
	require.True(t, p.objects[p.putKeys[0]])
}

func TestProbeIfAbsentSemantics_NotHonoredSurvivesCleanupFailure(t *testing.T) {
	ctx := context.Background()
	p := &conditionalProbeProvider{ignoreIfAbsent: true, failDelete: true}

	result := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: "landing/.gonimbus-preflight/"})
	require.Equal(t, preflight.IfAbsentProbeNotHonored, result.Status)
	require.NoError(t, result.Err)
	require.NotNil(t, result.Honored())
	require.False(t, *result.Honored())
	require.Equal(t, preflight.IfAbsentProbeCleanupFailed, result.CleanupStatus)
	require.ErrorIs(t, result.CleanupErr, provider.ErrAccessDenied)
	require.True(t, strings.HasPrefix(result.CleanupKey, "ifabsent-"))
	require.NotContains(t, result.CleanupKey, "/")
	require.Equal(t, []string{p.putKeys[0]}, p.deleteKeys)
	require.True(t, p.objects[p.putKeys[0]])
}

func TestProbeIfAbsentSemantics_FirstPutFailureAndNonPreconditionSecondPut(t *testing.T) {
	ctx := context.Background()

	t.Run("first put fails without cleanup attempt", func(t *testing.T) {
		p := &conditionalProbeProvider{firstPutErr: provider.ErrAccessDenied}
		result := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: ".gonimbus-preflight/"})
		require.Equal(t, preflight.IfAbsentProbeInconclusive, result.Status)
		require.Nil(t, result.Honored())
		require.ErrorIs(t, result.Err, provider.ErrAccessDenied)
		require.Equal(t, preflight.IfAbsentProbeCleanupNotAttempted, result.CleanupStatus)
		require.Empty(t, result.CleanupKey)
		require.NoError(t, result.CleanupErr)
		require.Empty(t, p.deleteKeys)
	})

	t.Run("second put non-precondition 409 conflict stays inconclusive and cleans up", func(t *testing.T) {
		conflict409 := errors.New("operation error S3: PutObject, https response error StatusCode: 409, ConditionalRequestConflict")
		p := &conditionalProbeProvider{secondPutErr: conflict409}
		result := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: ".gonimbus-preflight/"})
		require.Equal(t, preflight.IfAbsentProbeInconclusive, result.Status)
		require.Nil(t, result.Honored())
		require.ErrorIs(t, result.Err, conflict409)
		require.Equal(t, preflight.IfAbsentProbeCleanupSucceeded, result.CleanupStatus)
		require.Empty(t, result.CleanupKey)
		require.NoError(t, result.CleanupErr)
		require.Equal(t, []string{p.putKeys[0]}, p.deleteKeys)
		require.False(t, p.objects[p.putKeys[0]])
	})

	t.Run("second put non-precondition error keeps original cause when cleanup also fails", func(t *testing.T) {
		secondErr := provider.ErrProviderUnavailable
		p := &conditionalProbeProvider{secondPutErr: secondErr, failDelete: true}
		result := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: ".gonimbus-preflight/"})
		require.Equal(t, preflight.IfAbsentProbeInconclusive, result.Status)
		require.Nil(t, result.Honored())
		require.ErrorIs(t, result.Err, secondErr, "original second-PUT error must not be overwritten by cleanup failure")
		require.Equal(t, preflight.IfAbsentProbeCleanupFailed, result.CleanupStatus)
		require.ErrorIs(t, result.CleanupErr, provider.ErrAccessDenied)
		require.True(t, strings.HasPrefix(result.CleanupKey, "ifabsent-"))
		require.Equal(t, []string{p.putKeys[0]}, p.deleteKeys)
	})
}

func TestProbeIfAbsentSemantics_NoObjectDeleterIsDistinctFromDeleteDenied(t *testing.T) {
	ctx := context.Background()
	p := &noDeleterConditionalProvider{}

	result := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: ".gonimbus-preflight/"})
	require.Equal(t, preflight.IfAbsentProbeInconclusive, result.Status)
	require.Nil(t, result.Honored())
	require.Error(t, result.Err)
	require.Equal(t, preflight.IfAbsentProbeCleanupUnsupported, result.CleanupStatus)
	require.Empty(t, result.CleanupKey)
	require.NoError(t, result.CleanupErr)
	require.Zero(t, p.putCalls, "provider without ObjectDeleter must not create an un-deletable probe object")
}

func TestProbeIfAbsentSemantics_ConcurrentProbesIsolateKeys(t *testing.T) {
	ctx := context.Background()
	p := &conditionalProbeProvider{}

	const workers = 16
	results := make([]preflight.IfAbsentSemanticsResult, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		i := i
		go func() {
			defer wg.Done()
			results[i] = preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{ProbePrefix: "landing/.gonimbus-preflight/"})
		}()
	}
	wg.Wait()

	seenKeys := make(map[string]struct{}, workers)
	for _, res := range results {
		require.Equal(t, preflight.IfAbsentProbeHonored, res.Status)
		require.NoError(t, res.Err)
		require.Equal(t, preflight.IfAbsentProbeCleanupSucceeded, res.CleanupStatus)
		require.Empty(t, res.CleanupKey)
		require.NotContains(t, seenKeys, res.ProbeKey, "each concurrent probe must use a unique key")
		seenKeys[res.ProbeKey] = struct{}{}
	}
	require.Len(t, p.deleteKeys, workers)
	require.Empty(t, p.objects, "every probe must clean up only its own key leaving zero leftovers")
}

func (p *conditionalProbeProvider) DeleteObject(ctx context.Context, key string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deleteKeys = append(p.deleteKeys, key)
	if p.deleteErr != nil {
		return p.deleteErr
	}
	if p.failDelete {
		return provider.ErrAccessDenied
	}
	delete(p.objects, key)
	return nil
}

func TestWriteProbe_PutDelete_UsesConditionalCreateAndCleansUp(t *testing.T) {
	ctx := context.Background()
	p := &conditionalProbeProvider{}

	rec, err := preflight.WriteProbe(ctx, p, preflight.Spec{
		Mode:          preflight.ModeWriteProbe,
		ProbeStrategy: preflight.ProbePutDelete,
		ProbePrefix:   ".gonimbus-preflight/",
	})
	require.NoError(t, err)
	require.NotNil(t, rec)
	require.Len(t, p.putKeys, 1)
	require.True(t, strings.HasPrefix(p.putKeys[0], ".gonimbus-preflight/preflight-"))
	require.Equal(t, p.putKeys, p.deleteKeys)
	require.Len(t, p.preconds, 1)
	require.True(t, p.preconds[0].IfAbsent)
	require.False(t, p.objects[p.putKeys[0]])

	var sawPut bool
	for _, result := range rec.Results {
		if result.Capability == preflight.CapTargetWrite {
			sawPut = true
			assert.True(t, result.Allowed)
			assert.Equal(t, "PutObjectConditional(IfAbsent,0 bytes)", result.Method)
		}
	}
	assert.True(t, sawPut)
}
