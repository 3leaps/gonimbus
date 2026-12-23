package reflow

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
)

type createOnlyFakeProvider struct {
	mu                   sync.Mutex
	objects              map[string][]byte
	unconditionalPuts    []string
	conditionalPuts      []string
	headCalls            []string
	ignoreIfAbsent       bool
	ignoreIfAbsentPrefix string
	ignoreIfAbsentFn     func(key string) bool
	putErr               error
	putErrPrefix         string
	deleteErr            error
	getErrByKey          map[string]error
	condPutOutcomesByKey map[string][]error
	// lostReplyOnKey, when true for a key, stores the conditional PUT payload
	// on the first call AND returns ErrConditionalRequestConflict (simulating a
	// lost success response so the retry hits ErrAlreadyExists and triggers
	// exact byte-compare against the frozen payload).
	lostReplyOnKey   map[string]bool
	declareIfAbsent  bool
	declareMultipart bool
}

func newCreateOnlyFakeProvider() *createOnlyFakeProvider {
	return &createOnlyFakeProvider{
		objects:              map[string][]byte{},
		getErrByKey:          map[string]error{},
		condPutOutcomesByKey: map[string][]error{},
		declareIfAbsent:      true,
		declareMultipart:     true,
	}
}

func (p *createOnlyFakeProvider) List(context.Context, provider.ListOptions) (*provider.ListResult, error) {
	return &provider.ListResult{}, nil
}

func (p *createOnlyFakeProvider) Head(_ context.Context, key string) (*provider.ObjectMeta, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.headCalls = append(p.headCalls, key)
	data, ok := p.objects[key]
	if !ok {
		return nil, &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Key: key, Err: provider.ErrNotFound}
	}
	return &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Key: key, Size: int64(len(data)), ETag: "etag-" + key}}, nil
}

func (p *createOnlyFakeProvider) Close() error { return nil }

func (p *createOnlyFakeProvider) ConditionalWriteCapabilities() provider.ConditionalWriteCapabilities {
	return provider.ConditionalWriteCapabilities{
		IfAbsent:                       p.declareIfAbsent,
		IfMatchETag:                    true,
		ConditionalMultipartCompletion: p.declareMultipart,
	}
}

func (p *createOnlyFakeProvider) DeleteObject(_ context.Context, key string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.deleteErr != nil {
		return p.deleteErr
	}
	delete(p.objects, key)
	return nil
}

func (p *createOnlyFakeProvider) GetObject(_ context.Context, key string) (io.ReadCloser, int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err, ok := p.getErrByKey[key]; ok {
		return nil, 0, err
	}
	data, ok := p.objects[key]
	if !ok {
		return nil, 0, &provider.ProviderError{Op: "GetObject", Provider: provider.ProviderS3, Key: key, Err: provider.ErrNotFound}
	}
	cp := append([]byte(nil), data...)
	return io.NopCloser(bytes.NewReader(cp)), int64(len(cp)), nil
}

func (p *createOnlyFakeProvider) PutObject(_ context.Context, key string, r io.Reader, _ int64) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.unconditionalPuts = append(p.unconditionalPuts, key)
	p.objects[key] = data
	return nil
}

func (p *createOnlyFakeProvider) PutObjectConditional(_ context.Context, key string, r io.Reader, _ int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return provider.PutResult{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conditionalPuts = append(p.conditionalPuts, key)
	if outcomes := p.condPutOutcomesByKey[key]; len(outcomes) > 0 {
		next := outcomes[0]
		p.condPutOutcomesByKey[key] = outcomes[1:]
		if next != nil {
			return provider.PutResult{}, next
		}
	}
	if p.lostReplyOnKey[key] {
		delete(p.lostReplyOnKey, key)
		p.objects[key] = data
		return provider.PutResult{}, &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: key, Err: provider.ErrConditionalRequestConflict}
	}
	if p.putErr != nil && (p.putErrPrefix == "" || strings.HasPrefix(key, p.putErrPrefix)) {
		return provider.PutResult{}, p.putErr
	}
	ignore := p.ignoreIfAbsent || (p.ignoreIfAbsentPrefix != "" && strings.HasPrefix(key, p.ignoreIfAbsentPrefix)) || (p.ignoreIfAbsentFn != nil && p.ignoreIfAbsentFn(key))
	if precond.IfAbsent && !ignore {
		if _, exists := p.objects[key]; exists {
			return provider.PutResult{}, &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: key, Err: provider.ErrAlreadyExists}
		}
	}
	p.objects[key] = data
	return provider.PutResult{ETag: "etag-" + key}, nil
}

// multipartOnlyNoCondProvider implements MultipartUploader without
// ConditionalMultipartCompleter so RequireCreateOnlyCapability must refuse it.
type multipartOnlyNoCondProvider struct {
	*createOnlyFakeProvider
}

func (p *multipartOnlyNoCondProvider) CreateMultipartUpload(context.Context, string) (string, error) {
	return "up-1", nil
}
func (p *multipartOnlyNoCondProvider) UploadPart(context.Context, string, string, int32, io.Reader, int64) (provider.PartETag, error) {
	return provider.PartETag{PartNumber: 1, ETag: "p1"}, nil
}
func (p *multipartOnlyNoCondProvider) CompleteMultipartUpload(context.Context, string, string, []provider.PartETag) (provider.PutResult, error) {
	return provider.PutResult{ETag: "e1"}, nil
}
func (p *multipartOnlyNoCondProvider) AbortMultipartUpload(context.Context, string, string) error {
	return nil
}

func TestRunnerRequireCreateOnly_HonoredZeroUnconditionalPuts(t *testing.T) {
	dst := newCreateOnlyFakeProvider()
	src := newCopyMemoryProvider()
	src.putFixture("a/file.txt", "hello", "etag-1")

	sink := &collectSink{}
	cfg := dryRunConfig(sink)
	cfg.Destination.Provider = dst
	cfg.DryRun = false
	cfg.RequireCreateOnly = true
	cfg.Provenance = ProvenancePlan{
		Mode:         ProvenanceModeSidecar,
		Suffix:       ".gnb.json",
		OnWriteError: ProvenanceOnWriteErrorWarn,
		Placement: ProvenancePlacementPlan{
			Mode: ProvenancePlacementMirror,
			SidecarRoot: &ProvenanceSidecarRoot{
				Provider:         string(provider.ProviderS3),
				Bucket:           "dest-bucket",
				Prefix:           "prov/",
				BaseURI:          "s3://dest-bucket/prov/",
				SameBucketAsDest: true,
			},
		},
		RunID:       "run-create-only",
		ToolVersion: "gonimbus test",
	}

	runner, err := NewRunner(cfg)
	require.NoError(t, err)

	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`
	sum, err := runner.Run(context.Background(), copySource(src, inputLine))
	require.NoError(t, err)

	require.Empty(t, dst.unconditionalPuts, "zero unconditional PUTs allowed under RequireCreateOnly")
	require.Equal(t, []byte("hello"), dst.objects["data/a/file.txt"])
	require.NotEmpty(t, dst.objects["prov/a/file.txt.gnb.json"])

	// Both dest and distinct sidecar prefixes must have been probed before writing.
	var sawDestProbe, sawSidecarProbe bool
	for _, k := range dst.conditionalPuts {
		if strings.HasPrefix(k, "data/.gonimbus-preflight/") {
			sawDestProbe = true
		}
		if strings.HasPrefix(k, "prov/.gonimbus-preflight/") {
			sawSidecarProbe = true
		}
	}
	require.True(t, sawDestProbe, "expected destination prefix probe")
	require.True(t, sawSidecarProbe, "expected distinct sidecar prefix probe")

	require.Len(t, sink.runs, 1)
	require.True(t, sink.runs[0].CreateOnlyRequested)
	require.NotNil(t, sink.runs[0].CreateOnlyVerified)
	require.True(t, *sink.runs[0].CreateOnlyVerified)

	require.True(t, sum.CreateOnlyRequested)
	require.NotNil(t, sum.CreateOnlyVerified)
	require.True(t, *sum.CreateOnlyVerified)
	require.False(t, sum.FallbackActive)
}

func TestRunnerRequireCreateOnly_RefusesBeforeAnyWrite(t *testing.T) {
	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`

	t.Run("not honored refuses and preserves cleanup warning visibility", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.ignoreIfAbsent = true
		dst.deleteErr = &provider.ProviderError{Op: "DeleteObject", Provider: provider.ProviderS3, Err: provider.ErrAccessDenied}
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, ErrCodeCreateOnlyUnverified, coErr.Code)
		require.Equal(t, "create_only_not_honored", coErr.Reason)
		require.Empty(t, dst.unconditionalPuts)
		_, wroteUser := dst.objects["data/a/file.txt"]
		require.False(t, wroteUser, "must not write any user key on refusal")
		// Cleanup warning must remain visible even when strict pre-write refusal fires.
		require.Len(t, sink.warnings, 1)
		require.Equal(t, IfAbsentProbeCleanupFailedWarningCode, sink.warnings[0].Code)
	})

	t.Run("probe credential error preserves typed credential code", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.putErr = &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Err: provider.ErrCredentialsExpired}
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, ErrCodeCredentialsExpired, coErr.Code)
		require.Equal(t, "credentials_expired", coErr.Reason)
		_, wroteUser := dst.objects["data/a/file.txt"]
		require.False(t, wroteUser)
	})

	t.Run("distinct sidecar prefix not honored refuses before any user write", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.ignoreIfAbsentPrefix = "prov/.gonimbus-preflight/"
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true
		cfg.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorWarn,
			Placement: ProvenancePlacementPlan{
				Mode: ProvenancePlacementMirror,
				SidecarRoot: &ProvenanceSidecarRoot{
					Provider:         string(provider.ProviderS3),
					Bucket:           "dest-bucket",
					Prefix:           "prov/",
					BaseURI:          "s3://dest-bucket/prov/",
					SameBucketAsDest: true,
				},
			},
			RunID:       "run-sidecar-refuse",
			ToolVersion: "gonimbus test",
		}

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "sidecar", coErr.Root)
		require.Equal(t, "create_only_not_honored", coErr.Reason)
		_, wroteUser := dst.objects["data/a/file.txt"]
		require.False(t, wroteUser, "must refuse before writing any user key when sidecar prefix is not honored")
	})

	t.Run("multipart provider without conditional completion refused before write", func(t *testing.T) {
		base := newCreateOnlyFakeProvider()
		base.declareMultipart = false
		dst := &multipartOnlyNoCondProvider{createOnlyFakeProvider: base}
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "create_only_unsupported", coErr.Reason)
		_, wroteUser := base.objects["data/a/file.txt"]
		require.False(t, wroteUser)
	})
}

func TestRunnerRequireCreateOnly_DryRunReportsUnverified(t *testing.T) {
	dst := newCreateOnlyFakeProvider()
	sink := &collectSink{}
	cfg := dryRunConfig(sink)
	cfg.Destination.Provider = dst
	cfg.DryRun = true
	cfg.RequireCreateOnly = true

	runner, err := NewRunner(cfg)
	require.NoError(t, err)

	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`
	sum, err := runner.Run(context.Background(), copySource(newCopyMemoryProvider(), inputLine))
	require.NoError(t, err)

	require.Empty(t, dst.conditionalPuts, "dry-run must not run write probe")
	require.Len(t, sink.runs, 1)
	require.True(t, sink.runs[0].CreateOnlyRequested)
	require.NotNil(t, sink.runs[0].CreateOnlyVerified)
	require.False(t, *sink.runs[0].CreateOnlyVerified)

	require.True(t, sum.CreateOnlyRequested)
	require.NotNil(t, sum.CreateOnlyVerified)
	require.False(t, *sum.CreateOnlyVerified)
	require.Equal(t, string(preflight.IfAbsentProbeInconclusive), sum.DestIfAbsentProbeStatus)
	require.Equal(t, ProbeErrorReasonMutationDisabled, sum.ProbeErrorReason)

	raw, err := json.Marshal(sum)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"create_only_requested":true`)
	require.Contains(t, string(raw), `"create_only_verified":false`)
}

func TestRunnerRequireCreateOnly_SidecarConflictAndIdenticalCompare(t *testing.T) {
	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`

	t.Run("lost reply with identical frozen sidecar completes with no replacement", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.lostReplyOnKey = map[string]bool{"data/a/file.txt.gnb.json": true}
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true
		cfg.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorFail,
			Placement:    ProvenancePlacementPlan{Mode: ProvenancePlacementSibling},
			RunID:        "run-sidecar",
			ToolVersion:  "gonimbus test",
		}
		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		sum, err := runner.Run(context.Background(), copySource(src, inputLine))
		require.NoError(t, err)
		require.Equal(t, int64(1), sum.Statuses["complete"])
		require.Zero(t, sum.Errors)
		require.NotEmpty(t, dst.objects["data/a/file.txt.gnb.json"])
		require.Empty(t, dst.unconditionalPuts)
	})

	for _, policy := range []string{ProvenanceOnWriteErrorWarn, ProvenanceOnWriteErrorFail} {
		t.Run("different existing sidecar fails closed under "+policy, func(t *testing.T) {
			dst := newCreateOnlyFakeProvider()
			priorSidecar := []byte(`{"schema":"gonimbus.provenance.v1","prior":true}` + "\n")
			dst.objects["data/a/file.txt.gnb.json"] = append([]byte(nil), priorSidecar...)
			src := newCopyMemoryProvider()
			src.putFixture("a/file.txt", "hello", "etag-1")

			sink := &collectSink{}
			cfg := dryRunConfig(sink)
			cfg.Destination.Provider = dst
			cfg.DryRun = false
			cfg.RequireCreateOnly = true
			cfg.Provenance = ProvenancePlan{
				Mode:         ProvenanceModeSidecar,
				Suffix:       ".gnb.json",
				OnWriteError: policy,
				Placement:    ProvenancePlacementPlan{Mode: ProvenancePlacementSibling},
				RunID:        "run-sidecar",
				ToolVersion:  "gonimbus test",
			}
			runner, err := NewRunner(cfg)
			require.NoError(t, err)

			sum, err := runner.Run(context.Background(), copySource(src, inputLine))
			require.Error(t, err)
			require.Equal(t, int64(1), sum.Statuses["failed"])
			require.Equal(t, int64(1), sum.Errors)
			require.Equal(t, []byte("hello"), dst.objects["data/a/file.txt"], "landed object must remain intact")
			require.Equal(t, priorSidecar, dst.objects["data/a/file.txt.gnb.json"], "existing sidecar must not be replaced")

			var failedRec *Record
			for i := range sink.records {
				if sink.records[i].Status == "failed" {
					failedRec = &sink.records[i]
				}
			}
			require.NotNil(t, failedRec)
			require.Equal(t, ProvenanceSidecarConflictReason, failedRec.Reason)
		})

		t.Run("unreadable existing sidecar fails closed under "+policy, func(t *testing.T) {
			dst := newCreateOnlyFakeProvider()
			dst.objects["data/a/file.txt.gnb.json"] = []byte("existing\n")
			dst.getErrByKey["data/a/file.txt.gnb.json"] = provider.ErrAccessDenied
			src := newCopyMemoryProvider()
			src.putFixture("a/file.txt", "hello", "etag-1")

			sink := &collectSink{}
			cfg := dryRunConfig(sink)
			cfg.Destination.Provider = dst
			cfg.DryRun = false
			cfg.RequireCreateOnly = true
			cfg.Provenance = ProvenancePlan{
				Mode:         ProvenanceModeSidecar,
				Suffix:       ".gnb.json",
				OnWriteError: policy,
				Placement:    ProvenancePlacementPlan{Mode: ProvenancePlacementSibling},
				RunID:        "run-sidecar",
				ToolVersion:  "gonimbus test",
			}
			runner, err := NewRunner(cfg)
			require.NoError(t, err)

			sum, err := runner.Run(context.Background(), copySource(src, inputLine))
			require.Error(t, err)
			require.Equal(t, int64(1), sum.Statuses["failed"])
			var failedRec *Record
			for i := range sink.records {
				if sink.records[i].Status == "failed" {
					failedRec = &sink.records[i]
				}
			}
			require.NotNil(t, failedRec)
			require.Equal(t, ProvenanceSidecarCompareFailedReason, failedRec.Reason)
		})
	}
}

func TestWriteProvenanceSidecarCreateOnly_FrozenBytesAcross409Retry(t *testing.T) {
	conflict409 := &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: "data/a.gnb.json", Err: provider.ErrConditionalRequestConflict}
	var seenBodies [][]byte
	attempts := 0
	putFn := func(_ context.Context, _ string, r io.Reader, _ int64) error {
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		seenBodies = append(seenBodies, b)
		attempts++
		if attempts == 1 {
			return conflict409
		}
		return nil
	}
	ref, failReason, emitErr := WriteProvenanceSidecarCreateOnly(
		context.Background(),
		putFn,
		nil,
		"run-1",
		"gonimbus test",
		time.Now().UTC().Format(time.RFC3339),
		provenanceMode,
		ProvenanceOnWriteErrorWarn,
		"data/a.gnb.json",
		"s3://dest-bucket/data/a.gnb.json",
		"s3://dest-bucket/data/a",
		ProvenanceSidecarInput{SourceURI: "s3://src/a", DestURI: "s3://dest-bucket/data/a", Action: "landed"},
		noopProvenanceEmitter{},
	)
	require.NoError(t, emitErr)
	require.Empty(t, failReason)
	require.True(t, ref.Written)
	require.Len(t, seenBodies, 2)
	require.Equal(t, seenBodies[0], seenBodies[1], "retry must reuse frozen sidecar bytes")
}

type noopProvenanceEmitter struct{}

func (noopProvenanceEmitter) EmitProvenanceWarning(context.Context, Warning) error { return nil }
func (noopProvenanceEmitter) EmitProvenanceError(context.Context, string, string, error, map[string]any) error {
	return nil
}

func TestRequireCreateOnlyCollisionModeRefusals(t *testing.T) {
	require.NoError(t, RequireCreateOnlyCollisionMode(CollisionSkipIfDuplicate))
	require.NoError(t, RequireCreateOnlyCollisionMode(CollisionFail))
	require.Error(t, RequireCreateOnlyCollisionMode(CollisionOverwrite))
	require.Error(t, RequireCreateOnlyCollisionMode(CollisionOverwriteIfSourceNewer))
	require.Error(t, RequireCreateOnlyCollisionMode(CollisionQuarantine))
}

func TestClassifyConditionalRequestConflictError(t *testing.T) {
	err := &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: "k", Err: provider.ErrConditionalRequestConflict}
	code, reason := ClassifyError(err)
	require.Equal(t, ErrCodeConditionalRequestConflict, code)
	require.Equal(t, "conditional_request_conflict", reason)
	require.False(t, provider.IsAlreadyExists(err))
}

func TestRunnerRequireCreateOnly_RefusesFileDestinationAndStripsProviderBucketKey(t *testing.T) {
	t.Run("file destination refused before any write", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination = Destination{Provider: dst, ProviderID: string(provider.ProviderFile), BaseURI: "file:///tmp/out/"}
		cfg.DryRun = false
		cfg.RequireCreateOnly = true

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`
		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "create_only_unsupported", coErr.Reason)
		require.Empty(t, dst.conditionalPuts)
		require.Empty(t, dst.unconditionalPuts)
	})

	t.Run("CreateOnlyUnverifiedError never echoes ProviderError bucket or key", func(t *testing.T) {
		raw := &provider.ProviderError{
			Op:       "PutObjectConditional",
			Provider: provider.ProviderS3,
			Bucket:   "synthetic-secret-bucket",
			Key:      "data/.gonimbus-preflight/ifabsent-xyz",
			Err:      provider.ErrAccessDenied,
		}
		coErr := &CreateOnlyUnverifiedError{
			Root:     "destination",
			Provider: string(provider.ProviderS3),
			Code:     ErrCodeAccessDenied,
			Reason:   "access_denied",
			Err:      raw,
		}
		require.NotContains(t, coErr.Error(), "synthetic-secret-bucket")
		require.NotContains(t, coErr.Error(), "ifabsent-xyz")
		require.ErrorIs(t, coErr, provider.ErrAccessDenied)
	})
}

func TestRunnerOptOut_SidecarErrorPreservesLegacyInternalCode(t *testing.T) {
	dst := newCopyMemoryProvider()
	dst.putObjectErrByKey["data/a/file.txt.gnb.json"] = &provider.ProviderError{
		Op:       "PutObject",
		Provider: provider.ProviderS3,
		Key:      "data/a/file.txt.gnb.json",
		Err:      provider.ErrAccessDenied,
	}
	src := newCopyMemoryProvider()
	src.putFixture("a/file.txt", "hello", "etag-1")

	sink := &collectSink{}
	cfg := dryRunConfig(sink)
	cfg.Destination.Provider = dst
	cfg.DryRun = false
	cfg.RequireCreateOnly = false
	cfg.Provenance = ProvenancePlan{
		Mode:         ProvenanceModeSidecar,
		Suffix:       ".gnb.json",
		OnWriteError: ProvenanceOnWriteErrorFail,
		Placement:    ProvenancePlacementPlan{Mode: ProvenancePlacementSibling},
		RunID:        "run-legacy-err",
		ToolVersion:  "gonimbus test",
	}

	runner, err := NewRunner(cfg)
	require.NoError(t, err)

	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`
	_, err = runner.Run(context.Background(), copySource(src, inputLine))
	require.Error(t, err)
	require.NotEmpty(t, sink.errs)
	require.Equal(t, ErrCodeInternal, sink.errs[0].Code, "opt-out sidecar fail policy must preserve legacy INTERNAL error code")
}

func TestCanonicalObjectStoreKeyPrefix(t *testing.T) {
	cases := []struct {
		in        string
		want      string
		canonical bool
	}{
		{"", "", true},
		{"/", "", false},
		{"///", "", false},
		{"prov", "prov/", false},
		{"prov/", "prov/", true},
		{"/prov", "prov/", false},
		{"/prov/", "prov/", false},
		{"prov//", "prov/", false},
		{"prov///", "prov/", false},
		{"a//b", "a/b/", false},
		{"/a///b//", "a/b/", false},
		{"a/b/", "a/b/", true},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, CanonicalObjectStoreKeyPrefix(tc.in), "input=%q", tc.in)
		require.Equal(t, tc.canonical, IsCanonicalObjectStoreKeyPrefix(tc.in), "canonical input=%q", tc.in)
		require.Equal(t, tc.want+".gonimbus-preflight/", ProbePrefixForKeyPrefix(tc.in), "probe input=%q", tc.in)
	}
}

func TestRunnerRequireCreateOnly_NonCanonicalPrefixesRefusedAndOptOutPreserved(t *testing.T) {
	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`

	t.Run("missing trailing slash on mirrored sidecar prefix refuses before probe or write", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		// Store honors IfAbsent ONLY under prov/, ignoring it at concatenated "prova/...".
		dst.ignoreIfAbsentFn = func(key string) bool {
			return !strings.HasPrefix(key, "data/") && !strings.HasPrefix(key, "prov/")
		}
		dst.objects["prov/a/file.txt.gnb.json"] = []byte(`{"existing":"protected"}`)
		dst.objects["prova/file.txt.gnb.json"] = []byte(`{"existing":"protected-concat"}`)

		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true
		cfg.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorWarn,
			Placement: ProvenancePlacementPlan{
				Mode: ProvenancePlacementMirror,
				SidecarRoot: &ProvenanceSidecarRoot{
					Provider:         string(provider.ProviderS3),
					Bucket:           "dest-bucket",
					Prefix:           "prov",
					BaseURI:          "s3://dest-bucket/prov/",
					SameBucketAsDest: true,
				},
			},
			RunID:       "run-noncanon-noslash",
			ToolVersion: "gonimbus test",
		}

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "sidecar", coErr.Root)
		require.Equal(t, ErrCodeCreateOnlyUnverified, coErr.Code)
		require.Equal(t, "create_only_noncanonical_prefix", coErr.Reason)
		require.Empty(t, dst.conditionalPuts, "non-canonical sidecar prefix must refuse before any probe")
		require.Empty(t, dst.unconditionalPuts)
		require.Equal(t, []byte(`{"existing":"protected"}`), dst.objects["prov/a/file.txt.gnb.json"])
		require.Equal(t, []byte(`{"existing":"protected-concat"}`), dst.objects["prova/file.txt.gnb.json"])
	})

	t.Run("double-slash sidecar prefix refuses before probe or write", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.ignoreIfAbsentFn = func(key string) bool {
			return !strings.HasPrefix(key, "data/") && !strings.HasPrefix(key, "prov//")
		}
		dst.objects["prov/a/file.txt.gnb.json"] = []byte(`{"existing":"protected"}`)

		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true
		cfg.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorWarn,
			Placement: ProvenancePlacementPlan{
				Mode: ProvenancePlacementMirror,
				SidecarRoot: &ProvenanceSidecarRoot{
					Provider:         string(provider.ProviderS3),
					Bucket:           "dest-bucket",
					Prefix:           "prov//",
					BaseURI:          "s3://dest-bucket/prov//",
					SameBucketAsDest: true,
				},
			},
			RunID:       "run-noncanon-doubleslash",
			ToolVersion: "gonimbus test",
		}

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "sidecar", coErr.Root)
		require.Equal(t, ErrCodeCreateOnlyUnverified, coErr.Code)
		require.Equal(t, "create_only_noncanonical_prefix", coErr.Reason)
		require.Empty(t, dst.conditionalPuts, "non-canonical sidecar prefix must refuse before any probe")
		_, wroteUser := dst.objects["data/a/file.txt"]
		require.False(t, wroteUser)
		require.Equal(t, []byte(`{"existing":"protected"}`), dst.objects["prov/a/file.txt.gnb.json"])
	})

	t.Run("double-slash destination prefix refuses before probe or write", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.ignoreIfAbsentFn = func(key string) bool {
			return !strings.HasPrefix(key, "data//")
		}
		dst.objects["data/a/file.txt"] = []byte("existing-dest")

		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.BaseURI = "s3://dest-bucket/data//"
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "destination", coErr.Root)
		require.Equal(t, ErrCodeCreateOnlyUnverified, coErr.Code)
		require.Equal(t, "create_only_noncanonical_prefix", coErr.Reason)
		require.Empty(t, dst.conditionalPuts, "non-canonical dest prefix must refuse before any probe")
		require.Equal(t, []byte("existing-dest"), dst.objects["data/a/file.txt"])
	})

	t.Run("opt-out preserves legacy key mapping for triple-slash prefixes and relative keys", func(t *testing.T) {
		layout := DestLayout{ProviderID: string(provider.ProviderS3), Bucket: "dest-bucket", Prefix: "data///"}
		require.Equal(t, "data//item.txt", layout.DestKey("item.txt"))
		layoutClean := DestLayout{ProviderID: string(provider.ProviderS3), Bucket: "dest-bucket", Prefix: "data/"}
		require.Equal(t, "data/a//b.txt", layoutClean.DestKey("a///b.txt"))

		plan := ProvenancePlan{
			Mode:   ProvenanceModeSidecar,
			Suffix: ".gnb.json",
			Placement: ProvenancePlacementPlan{
				Mode: ProvenancePlacementMirror,
				SidecarRoot: &ProvenanceSidecarRoot{
					Provider: string(provider.ProviderS3),
					Bucket:   "dest-bucket",
					Prefix:   "prov///",
				},
			},
		}
		require.Equal(t, "prov//item.txt.gnb.json", plan.sidecarKeyFor("item.txt", "data/item.txt"))
	})
}

type failingReadCloser struct {
	data     []byte
	offset   int
	readErr  error
	closeErr error
}

func (f *failingReadCloser) Read(p []byte) (int, error) {
	if f.offset < len(f.data) {
		n := copy(p, f.data[f.offset:])
		f.offset += n
		return n, nil
	}
	if f.readErr != nil {
		return 0, f.readErr
	}
	return 0, io.EOF
}

func (f *failingReadCloser) Close() error {
	return f.closeErr
}

type recordingProvenanceEmitter struct {
	warnings []Warning
	errs     []error
	reasons  []string
}

func (e *recordingProvenanceEmitter) EmitProvenanceWarning(_ context.Context, w Warning) error {
	e.warnings = append(e.warnings, w)
	return nil
}

func (e *recordingProvenanceEmitter) EmitProvenanceError(_ context.Context, _, _ string, cause error, details map[string]any) error {
	e.errs = append(e.errs, cause)
	if r, ok := details["reason"].(string); ok {
		e.reasons = append(e.reasons, r)
	}
	return nil
}

type multipartDeclaredCapProvider struct {
	*createOnlyFakeProvider
}

func (p *multipartDeclaredCapProvider) CreateMultipartUpload(context.Context, string) (string, error) {
	return "up-1", nil
}
func (p *multipartDeclaredCapProvider) UploadPart(context.Context, string, string, int32, io.Reader, int64) (provider.PartETag, error) {
	return provider.PartETag{PartNumber: 1, ETag: "p1"}, nil
}
func (p *multipartDeclaredCapProvider) CompleteMultipartUpload(context.Context, string, string, []provider.PartETag) (provider.PutResult, error) {
	return provider.PutResult{ETag: "e1"}, nil
}
func (p *multipartDeclaredCapProvider) AbortMultipartUpload(context.Context, string, string) error {
	return nil
}

type multipartWithConditionalCompleter struct {
	*multipartDeclaredCapProvider
}

func (p *multipartWithConditionalCompleter) CompleteMultipartUploadConditional(context.Context, string, string, []provider.PartETag, provider.PutPrecondition) (provider.PutResult, error) {
	return provider.PutResult{ETag: "e1"}, nil
}

// noObjectGetterCreateOnlyProvider supports conditional IfAbsent PUTs and
// deletes, but intentionally omits provider.ObjectGetter.
type noObjectGetterCreateOnlyProvider struct {
	inner *createOnlyFakeProvider
}

func (p *noObjectGetterCreateOnlyProvider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	return p.inner.List(ctx, opts)
}
func (p *noObjectGetterCreateOnlyProvider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	return p.inner.Head(ctx, key)
}
func (p *noObjectGetterCreateOnlyProvider) Close() error { return p.inner.Close() }
func (p *noObjectGetterCreateOnlyProvider) PutObject(ctx context.Context, key string, r io.Reader, size int64) error {
	return p.inner.PutObject(ctx, key, r, size)
}
func (p *noObjectGetterCreateOnlyProvider) PutObjectConditional(ctx context.Context, key string, r io.Reader, size int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	return p.inner.PutObjectConditional(ctx, key, r, size, precond)
}
func (p *noObjectGetterCreateOnlyProvider) DeleteObject(ctx context.Context, key string) error {
	return p.inner.DeleteObject(ctx, key)
}
func (p *noObjectGetterCreateOnlyProvider) ConditionalWriteCapabilities() provider.ConditionalWriteCapabilities {
	return p.inner.ConditionalWriteCapabilities()
}

func TestWriteProvenanceSidecarCreateOnly_409ExhaustionAndCompareBoundaries(t *testing.T) {
	ts := time.Now().UTC().Format(time.RFC3339)
	in := ProvenanceSidecarInput{SourceURI: "s3://src/a", DestURI: "s3://dest-bucket/data/a", Action: "landed"}
	expectedPayload, err := json.Marshal(BuildProvenanceSidecar("run-1", "gonimbus test", ts, in))
	require.NoError(t, err)
	expectedPayload = append(expectedPayload, '\n')

	for _, policy := range []string{ProvenanceOnWriteErrorWarn, ProvenanceOnWriteErrorFail} {
		t.Run("409 exhaustion fails closed under "+policy, func(t *testing.T) {
			conflict409 := &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: "data/a.gnb.json", Err: provider.ErrConditionalRequestConflict}
			attempts := 0
			putFn := func(_ context.Context, _ string, _ io.Reader, _ int64) error {
				attempts++
				return conflict409
			}
			em := &recordingProvenanceEmitter{}
			ref, failReason, emitErr := WriteProvenanceSidecarCreateOnly(
				context.Background(),
				putFn,
				nil,
				"run-1",
				"gonimbus test",
				ts,
				provenanceMode,
				policy,
				"data/a.gnb.json",
				"s3://dest-bucket/data/a.gnb.json",
				"s3://dest-bucket/data/a",
				in,
				em,
			)
			require.NoError(t, emitErr)
			require.Equal(t, 3, attempts)
			require.False(t, ref.Written)
			require.Equal(t, ProvenanceSidecarConditionalConflictReason, failReason)
			require.Empty(t, em.warnings, "409 exhaustion must never warn-to-success")
			require.Len(t, em.errs, 1)
			code, reason := ClassifyError(em.errs[0])
			require.Equal(t, ErrCodeConditionalRequestConflict, code)
			require.Equal(t, "conditional_request_conflict", reason)
			require.Equal(t, []string{ProvenanceSidecarConditionalConflictReason}, em.reasons)
		})
	}

	alreadyExists := &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: "data/a.gnb.json", Err: provider.ErrAlreadyExists}
	putExists := func(context.Context, string, io.Reader, int64) error { return alreadyExists }

	t.Run("existing sidecar longer by 1 byte fails with provenance.sidecar_conflict", func(t *testing.T) {
		longer := append(append([]byte(nil), expectedPayload...), 'x')
		getFn := func(context.Context, string) (io.ReadCloser, int64, error) {
			return io.NopCloser(bytes.NewReader(longer)), int64(len(longer)), nil
		}
		em := &recordingProvenanceEmitter{}
		ref, failReason, emitErr := WriteProvenanceSidecarCreateOnly(context.Background(), putExists, getFn, "run-1", "gonimbus test", ts, provenanceMode, ProvenanceOnWriteErrorWarn, "data/a.gnb.json", "s3://dest-bucket/data/a.gnb.json", "s3://dest-bucket/data/a", in, em)
		require.NoError(t, emitErr)
		require.False(t, ref.Written)
		require.Equal(t, ProvenanceSidecarConflictReason, failReason)
	})

	t.Run("existing sidecar strict prefix shorter by 1 byte fails with provenance.sidecar_conflict", func(t *testing.T) {
		shorter := append([]byte(nil), expectedPayload[:len(expectedPayload)-1]...)
		getFn := func(context.Context, string) (io.ReadCloser, int64, error) {
			return io.NopCloser(bytes.NewReader(shorter)), int64(len(shorter)), nil
		}
		em := &recordingProvenanceEmitter{}
		ref, failReason, emitErr := WriteProvenanceSidecarCreateOnly(context.Background(), putExists, getFn, "run-1", "gonimbus test", ts, provenanceMode, ProvenanceOnWriteErrorWarn, "data/a.gnb.json", "s3://dest-bucket/data/a.gnb.json", "s3://dest-bucket/data/a", in, em)
		require.NoError(t, emitErr)
		require.False(t, ref.Written)
		require.Equal(t, ProvenanceSidecarConflictReason, failReason)
	})

	t.Run("body Read error fails closed with provenance.sidecar_compare_failed", func(t *testing.T) {
		getFn := func(context.Context, string) (io.ReadCloser, int64, error) {
			return &failingReadCloser{data: expectedPayload[:4], readErr: io.ErrUnexpectedEOF}, int64(len(expectedPayload)), nil
		}
		em := &recordingProvenanceEmitter{}
		ref, failReason, emitErr := WriteProvenanceSidecarCreateOnly(context.Background(), putExists, getFn, "run-1", "gonimbus test", ts, provenanceMode, ProvenanceOnWriteErrorWarn, "data/a.gnb.json", "s3://dest-bucket/data/a.gnb.json", "s3://dest-bucket/data/a", in, em)
		require.NoError(t, emitErr)
		require.False(t, ref.Written)
		require.Equal(t, ProvenanceSidecarCompareFailedReason, failReason)
	})

	t.Run("body Close error fails closed with provenance.sidecar_compare_failed", func(t *testing.T) {
		getFn := func(context.Context, string) (io.ReadCloser, int64, error) {
			return &failingReadCloser{data: expectedPayload, closeErr: io.ErrClosedPipe}, int64(len(expectedPayload)), nil
		}
		em := &recordingProvenanceEmitter{}
		ref, failReason, emitErr := WriteProvenanceSidecarCreateOnly(context.Background(), putExists, getFn, "run-1", "gonimbus test", ts, provenanceMode, ProvenanceOnWriteErrorWarn, "data/a.gnb.json", "s3://dest-bucket/data/a.gnb.json", "s3://dest-bucket/data/a", in, em)
		require.NoError(t, emitErr)
		require.False(t, ref.Written)
		require.Equal(t, ProvenanceSidecarCompareFailedReason, failReason)
	})
}

func TestRunnerRequireCreateOnly_LibraryGatesAndMultipartCapabilities(t *testing.T) {
	inputLine := `{"type":"gonimbus.reflow.input.v1","data":{"source_uri":"s3://source-bucket/a/file.txt","source_key":"a/file.txt","dest_rel_key":"a/file.txt","source_size_bytes":5}}`

	for _, mode := range []string{CollisionOverwrite, CollisionOverwriteIfSourceNewer, CollisionQuarantine} {
		t.Run("Runner rejects incompatible collision mode "+mode, func(t *testing.T) {
			dst := newCreateOnlyFakeProvider()
			src := newCopyMemoryProvider()
			src.putFixture("a/file.txt", "hello", "etag-1")

			sink := &collectSink{}
			cfg := dryRunConfig(sink)
			cfg.Destination.Provider = dst
			cfg.DryRun = false
			cfg.RequireCreateOnly = true
			cfg.Collision.Mode = mode
			if mode == CollisionQuarantine {
				cfg.Collision.QuarantinePrefix = "_conflict"
			}

			runner, err := NewRunner(cfg)
			require.NoError(t, err)

			_, err = runner.Run(context.Background(), copySource(src, inputLine))
			require.Error(t, err)
			require.Empty(t, dst.conditionalPuts, "incompatible collision mode must refuse before probing")
			require.Empty(t, dst.unconditionalPuts)
		})
	}

	t.Run("multipart provider with ConditionalMultipartCompletion=false refuses on destination", func(t *testing.T) {
		base := newCreateOnlyFakeProvider()
		base.declareMultipart = false
		dst := &multipartWithConditionalCompleter{multipartDeclaredCapProvider: &multipartDeclaredCapProvider{createOnlyFakeProvider: base}}
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "destination", coErr.Root)
		require.Equal(t, "create_only_unsupported", coErr.Reason)
		var capErr *MissingConditionalCapabilityError
		require.ErrorAs(t, err, &capErr)
		require.Contains(t, capErr.Error(), "required by --require-create-only")
		require.NotContains(t, capErr.Error(), "--on-collision=require-create-only")
		require.Empty(t, base.conditionalPuts)
	})

	t.Run("multipart provider lacking ConditionalMultipartCompleter refuses on destination", func(t *testing.T) {
		base := newCreateOnlyFakeProvider()
		base.declareMultipart = true
		dst := &multipartDeclaredCapProvider{createOnlyFakeProvider: base}
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "destination", coErr.Root)
		require.Equal(t, "create_only_unsupported", coErr.Reason)
		require.Empty(t, base.conditionalPuts)
	})

	t.Run("declared IfAbsent=false refuses on destination before probing", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.declareIfAbsent = false
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "destination", coErr.Root)
		require.Equal(t, "create_only_unsupported", coErr.Reason)
		require.Empty(t, dst.conditionalPuts)
	})

	t.Run("sidecar root declared capability refusals including multipart completion", func(t *testing.T) {
		noIfAbsent := newCreateOnlyFakeProvider()
		noIfAbsent.declareIfAbsent = false
		err := RequireCreateOnlyCapability(noIfAbsent, true)
		require.Error(t, err)
		var capErr *MissingConditionalCapabilityError
		require.ErrorAs(t, err, &capErr)
		require.Equal(t, "ConditionalPutter.IfAbsent", capErr.MissingCapability)

		mpNoDecl := newCreateOnlyFakeProvider()
		mpNoDecl.declareMultipart = false
		mpSidecar := &multipartWithConditionalCompleter{multipartDeclaredCapProvider: &multipartDeclaredCapProvider{createOnlyFakeProvider: mpNoDecl}}
		err = RequireCreateOnlyCapability(mpSidecar, true)
		require.Error(t, err)
		require.ErrorAs(t, err, &capErr)
		require.Equal(t, "ConditionalMultipartCompleter.IfAbsent", capErr.MissingCapability)

		mpNoImpl := &multipartDeclaredCapProvider{createOnlyFakeProvider: newCreateOnlyFakeProvider()}
		err = RequireCreateOnlyCapability(mpNoImpl, true)
		require.Error(t, err)
		require.ErrorAs(t, err, &capErr)
		require.Equal(t, "ConditionalMultipartCompleter.IfAbsent", capErr.MissingCapability)

		// Provider without ObjectGetter passes when sidecars are disabled, but is
		// refused when sidecar conflict comparison is required.
		noGet := &noObjectGetterCreateOnlyProvider{inner: newCreateOnlyFakeProvider()}
		require.NoError(t, RequireCreateOnlyCapability(noGet, false))
		err = RequireCreateOnlyCapability(noGet, true)
		require.Error(t, err)
		require.ErrorAs(t, err, &capErr)
		require.Equal(t, "ObjectGetter", capErr.MissingCapability)
	})

	t.Run("sidecar root probe cleanup failure emits warning with root=sidecar before refusal", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.ignoreIfAbsentPrefix = "prov/.gonimbus-preflight/"
		dst.deleteErr = &provider.ProviderError{Op: "DeleteObject", Provider: provider.ProviderS3, Err: provider.ErrAccessDenied}
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true
		cfg.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorWarn,
			Placement: ProvenancePlacementPlan{
				Mode: ProvenancePlacementMirror,
				SidecarRoot: &ProvenanceSidecarRoot{
					Provider:         string(provider.ProviderS3),
					Bucket:           "dest-bucket",
					Prefix:           "prov/",
					BaseURI:          "s3://dest-bucket/prov/",
					SameBucketAsDest: true,
				},
			},
			RunID:       "run-sidecar-cleanup-warn",
			ToolVersion: "gonimbus test",
		}

		runner, err := NewRunner(cfg)
		require.NoError(t, err)

		_, err = runner.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr)
		require.Equal(t, "sidecar", coErr.Root)
		require.Equal(t, "create_only_not_honored", coErr.Reason)
		var sawSidecarCleanup bool
		for _, w := range sink.warnings {
			if w.Code == IfAbsentProbeCleanupFailedWarningCode && w.Details["root"] == "sidecar" {
				sawSidecarCleanup = true
			}
		}
		require.True(t, sawSidecarCleanup, "expected sidecar cleanup warning carrying root=sidecar")
	})

	t.Run("declared IfAbsent without ConditionalPutter is refused", func(t *testing.T) {
		p := &declaredIfAbsentNoPutterProvider{inner: newCreateOnlyFakeProvider()}
		err := RequireCreateOnlyCapability(p, false)
		require.Error(t, err)
		var capErr *MissingConditionalCapabilityError
		require.ErrorAs(t, err, &capErr)
		require.Equal(t, "ConditionalPutter.IfAbsent", capErr.MissingCapability)
	})

	t.Run("run-level ObjectGetter gates refuse destination sibling sidecar and distinct sidecar roots", func(t *testing.T) {
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		// Sibling sidecar on destination lacking ObjectGetter -> refused on root=destination
		// before any probe or user write.
		dstNoGet := &noObjectGetterCreateOnlyProvider{inner: newCreateOnlyFakeProvider()}
		sink1 := &collectSink{}
		cfg1 := dryRunConfig(sink1)
		cfg1.Destination.Provider = dstNoGet
		cfg1.DryRun = false
		cfg1.RequireCreateOnly = true
		cfg1.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorWarn,
			RunID:        "run-dst-noget",
			ToolVersion:  "gonimbus test",
		}
		r1, err := NewRunner(cfg1)
		require.NoError(t, err)
		_, err = r1.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr1 *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr1)
		require.Equal(t, "destination", coErr1.Root)
		require.Equal(t, "create_only_unsupported", coErr1.Reason)
		require.Empty(t, dstNoGet.inner.conditionalPuts, "destination ObjectGetter gate must fail before live probe or write")

		// Distinct mirrored sidecar root lacking ObjectGetter -> destination probe
		// succeeds, sidecar root refused with root=sidecar and zero user writes.
		dstNoGetMirror := &noObjectGetterCreateOnlyProvider{inner: newCreateOnlyFakeProvider()}
		sink2 := &collectSink{}
		cfg2 := dryRunConfig(sink2)
		cfg2.Destination.Provider = dstNoGetMirror
		cfg2.DryRun = false
		cfg2.RequireCreateOnly = true
		cfg2.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorWarn,
			Placement: ProvenancePlacementPlan{
				Mode: ProvenancePlacementMirror,
				SidecarRoot: &ProvenanceSidecarRoot{
					Provider:         string(provider.ProviderS3),
					Bucket:           "dest-bucket",
					Prefix:           "prov/",
					BaseURI:          "s3://dest-bucket/prov/",
					SameBucketAsDest: true,
				},
			},
			RunID:       "run-sidecar-noget",
			ToolVersion: "gonimbus test",
		}
		r2, err := NewRunner(cfg2)
		require.NoError(t, err)
		_, err = r2.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		var coErr2 *CreateOnlyUnverifiedError
		require.ErrorAs(t, err, &coErr2)
		require.Equal(t, "sidecar", coErr2.Root)
		require.Equal(t, "create_only_unsupported", coErr2.Reason)
		_, wroteUser := dstNoGetMirror.inner.objects["data/a/file.txt"]
		require.False(t, wroteUser, "sidecar root ObjectGetter gate must prevent any user-key write")
	})

	t.Run("sidecar conditional conflict exhaustion persists CONDITIONAL_REQUEST_CONFLICT in checkpoint", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		c409 := &provider.ProviderError{
			Op:       "PutObjectConditional",
			Provider: provider.ProviderS3,
			Err:      provider.ErrConditionalRequestConflict,
		}
		dst.condPutOutcomesByKey["data/a/file.txt.gnb.json"] = []error{c409, c409, c409, c409, c409, c409}
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		ckpt := &recordingErrorCodeCheckpoint{}
		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true
		cfg.Checkpoint = ckpt
		cfg.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorWarn,
			RunID:        "run-sidecar-409-ckpt",
			ToolVersion:  "gonimbus test",
		}

		r, err := NewRunner(cfg)
		require.NoError(t, err)
		res, err := r.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		require.Equal(t, int64(1), res.Errors)
		require.Len(t, ckpt.items, 1)
		require.Equal(t, "failed", ckpt.items[0].Status)
		require.Equal(t, ProvenanceSidecarConditionalConflictReason, ckpt.items[0].Reason)
		require.Equal(t, ErrCodeConditionalRequestConflict, ckpt.items[0].ErrorCode)
	})

	t.Run("sidecar conflict persists ALREADY_EXISTS in checkpoint", func(t *testing.T) {
		dst := newCreateOnlyFakeProvider()
		dst.objects["data/a/file.txt.gnb.json"] = []byte(`{"schema":"other"}` + "\n")
		src := newCopyMemoryProvider()
		src.putFixture("a/file.txt", "hello", "etag-1")

		ckpt := &recordingErrorCodeCheckpoint{}
		sink := &collectSink{}
		cfg := dryRunConfig(sink)
		cfg.Destination.Provider = dst
		cfg.DryRun = false
		cfg.RequireCreateOnly = true
		cfg.Checkpoint = ckpt
		cfg.Provenance = ProvenancePlan{
			Mode:         ProvenanceModeSidecar,
			Suffix:       ".gnb.json",
			OnWriteError: ProvenanceOnWriteErrorWarn,
			RunID:        "run-sidecar-conflict-ckpt",
			ToolVersion:  "gonimbus test",
		}

		r, err := NewRunner(cfg)
		require.NoError(t, err)
		res, err := r.Run(context.Background(), copySource(src, inputLine))
		require.Error(t, err)
		require.Equal(t, int64(1), res.Errors)
		require.Len(t, ckpt.items, 1)
		require.Equal(t, "failed", ckpt.items[0].Status)
		require.Equal(t, ProvenanceSidecarConflictReason, ckpt.items[0].Reason)
		require.Equal(t, ErrCodeAlreadyExists, ckpt.items[0].ErrorCode)
	})
}

type declaredIfAbsentNoPutterProvider struct {
	inner *createOnlyFakeProvider
}

func (p *declaredIfAbsentNoPutterProvider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	return p.inner.List(ctx, opts)
}
func (p *declaredIfAbsentNoPutterProvider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	return p.inner.Head(ctx, key)
}
func (p *declaredIfAbsentNoPutterProvider) Close() error { return p.inner.Close() }
func (p *declaredIfAbsentNoPutterProvider) ConditionalWriteCapabilities() provider.ConditionalWriteCapabilities {
	return provider.ConditionalWriteCapabilities{IfAbsent: true}
}

type recordingErrorCodeCheckpoint struct {
	items []CheckpointItem
}

func (c *recordingErrorCodeCheckpoint) ItemDone(context.Context, string, string) (bool, string, error) {
	return false, "", nil
}
func (c *recordingErrorCodeCheckpoint) UpsertItem(_ context.Context, item CheckpointItem) error {
	c.items = append(c.items, item)
	return nil
}
func (c *recordingErrorCodeCheckpoint) DestKeyObserved(context.Context, string) (bool, error) {
	return false, nil
}
func (c *recordingErrorCodeCheckpoint) MarkDestKeyObserved(context.Context, string) error {
	return nil
}
func (c *recordingErrorCodeCheckpoint) NoteDestKeySource(context.Context, string, string, string, int64) error {
	return nil
}
func (c *recordingErrorCodeCheckpoint) NoteCollision(context.Context, CheckpointCollision) error {
	return nil
}
func (c *recordingErrorCodeCheckpoint) Close() error { return nil }
