package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/providerdispatch"
	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/provider"
	providerfile "github.com/3leaps/gonimbus/pkg/provider/file"
	"github.com/3leaps/gonimbus/pkg/provider/gcs"
	"github.com/3leaps/gonimbus/pkg/provider/s3"
	reflowpkg "github.com/3leaps/gonimbus/pkg/reflow"
	"github.com/3leaps/gonimbus/pkg/reflowstate"
	"github.com/3leaps/gonimbus/pkg/transfer"
)

type countingReadCloser struct {
	io.ReadCloser
	bytesRead *atomic.Int64
}

func (r *countingReadCloser) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		r.bytesRead.Add(int64(n))
	}
	return n, err
}

// precheckObservedProvider wraps reflowMemoryProvider to count body GET calls,
// body bytes read, and per-key HEAD invocations (with optional HEAD fault/race
// injection) while preserving every conditional-write and revision-read
// capability interface.
type precheckObservedProvider struct {
	*reflowMemoryProvider

	obsMu          sync.Mutex
	getKeys        []string
	revGetKeys     []string
	headByKeyCount map[string]int
	onHeadHook     func(key string, callForKey int) (*provider.ObjectMeta, error, bool)

	bodyBytesRead atomic.Int64
}

func newPrecheckObservedProvider() *precheckObservedProvider {
	return &precheckObservedProvider{
		reflowMemoryProvider: newReflowMemoryProvider(),
		headByKeyCount:       map[string]int{},
	}
}

func (p *precheckObservedProvider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	p.obsMu.Lock()
	p.headByKeyCount[key]++
	callForKey := p.headByKeyCount[key]
	hook := p.onHeadHook
	p.obsMu.Unlock()

	if hook != nil {
		if meta, err, handled := hook(key, callForKey); handled {
			p.mu.Lock()
			p.headCalls = append(p.headCalls, key)
			p.mu.Unlock()
			return meta, err
		}
	}
	return p.reflowMemoryProvider.Head(ctx, key)
}

func (p *precheckObservedProvider) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	p.obsMu.Lock()
	p.getKeys = append(p.getKeys, key)
	p.obsMu.Unlock()

	rc, size, err := p.reflowMemoryProvider.GetObject(ctx, key)
	if err != nil {
		return nil, 0, err
	}
	return &countingReadCloser{ReadCloser: rc, bytesRead: &p.bodyBytesRead}, size, nil
}

func (p *precheckObservedProvider) GetObjectRevision(ctx context.Context, key string, rev provider.SourceRevision) (io.ReadCloser, provider.ObjectMeta, error) {
	p.obsMu.Lock()
	p.revGetKeys = append(p.revGetKeys, key)
	p.obsMu.Unlock()

	rc, meta, err := p.reflowMemoryProvider.GetObjectRevision(ctx, key, rev)
	if err != nil {
		return nil, provider.ObjectMeta{}, err
	}
	return &countingReadCloser{ReadCloser: rc, bytesRead: &p.bodyBytesRead}, meta, nil
}

func (p *precheckObservedProvider) totalGetCalls() int {
	p.obsMu.Lock()
	defer p.obsMu.Unlock()
	return len(p.getKeys) + len(p.revGetKeys)
}

func (p *precheckObservedProvider) headCountForKey(key string) int {
	p.obsMu.Lock()
	defer p.obsMu.Unlock()
	return p.headByKeyCount[key]
}

func (p *precheckObservedProvider) nonProbeConditionalPuts() []string {
	var out []string
	for _, k := range p.conditionalPutCallsSnapshot() {
		if strings.Contains(k, ".gonimbus-preflight/") {
			continue
		}
		out = append(out, k)
	}
	return out
}

type precheckDualEnv struct {
	src            *precheckObservedProvider
	dst            *precheckObservedProvider
	checkpointPath string
}

func newPrecheckDualEnv(t *testing.T) *precheckDualEnv {
	t.Helper()
	withTransferReflowTestState(t)
	env := &precheckDualEnv{
		src:            newPrecheckObservedProvider(),
		dst:            newPrecheckObservedProvider(),
		checkpointPath: filepath.Join(t.TempDir(), "state.db"),
	}
	reflowResourceProbeForRun = reflowpkg.ResourceProbe{
		MemoryLimitBytes: func() (int64, string, error) {
			return transfer.DefaultRetryBufferMaxMemoryBytes * 64, "test_override", nil
		},
		FDSoftLimit: func() (int64, error) { return 100000, nil },
	}
	useTransferReflowProviderFactories(t, providerdispatch.Factories{
		S3: func(_ context.Context, cfg s3.Config) (provider.Provider, error) {
			switch cfg.Bucket {
			case "source-bucket":
				return env.src, nil
			case "dest-bucket":
				return env.dst, nil
			default:
				return nil, fmt.Errorf("unexpected bucket %q", cfg.Bucket)
			}
		},
		GCS: func(_ context.Context, cfg gcs.Config) (provider.Provider, error) {
			switch cfg.Bucket {
			case "source-bucket":
				return env.src, nil
			case "dest-bucket":
				return env.dst, nil
			default:
				return nil, fmt.Errorf("unexpected gcs bucket %q", cfg.Bucket)
			}
		},
	})
	return env
}

func (e *precheckDualEnv) runPath(t *testing.T, execPath string, stdinLines string, extraArgs ...string) (string, error) {
	t.Helper()
	args := []string{
		"--stdin",
		"--dest", "s3://dest-bucket/data/",
		"--parallel", "4",
		"--checkpoint", e.checkpointPath,
	}
	args = append(args, extraArgs...)
	if execPath == reflowpkg.ExecutionPathCLIPool {
		args = append(args, poolRoute...)
	}
	return runTransferReflowRawStdin(t, stdinLines, args...)
}

func int64Val(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

func expectedSkipModeConflictReason(execPath string) string {
	if execPath == reflowpkg.ExecutionPathCLIPool {
		return "collision.conflict"
	}
	return "collision.exists.conflict"
}

func validateAllReflowRecordsAgainstSchema(t *testing.T, stdout string) {
	t.Helper()
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var env testRecordEnvelope
		require.NoError(t, json.Unmarshal([]byte(line), &env))
		if env.Type != reflowpkg.RecordType {
			continue
		}
		validateAgainstGonimbusSchema(t, "reflow.v1.schema.json", env.Data)
		count++
	}
	require.Positive(t, count, "expected at least one gonimbus.reflow.v1 record to validate")
}

// Scenario 1: 95%-duplicate batch (19 duplicates + 1 new object), verifying
// body GETs/PUTs/bytes equal only the 1 new object, exact precheck summary
// counters, --require-create-only preservation, and schema validity for both
// reflow.v1.schema.json and provenance.v1.schema.json across engine and cli-pool.
func TestTransferReflowDestPrecheck_Batch95PercentDuplicateAndSchemas(t *testing.T) {
	const (
		totalObjects = 20
		dupObjects   = 19
		dupBody      = "duplicate-object-payload-012345"
		newBody      = "brand-new-payload"
	)
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
		t.Run(execPath, func(t *testing.T) {
			env := newPrecheckDualEnv(t)
			var lines []string
			for i := 0; i < totalObjects; i++ {
				key := fmt.Sprintf("batch/item-%02d.xml", i)
				etag := fmt.Sprintf("%032x", i+1)
				if i < dupObjects {
					env.src.putFixture(key, dupBody, etag, modTime)
					env.dst.putFixture("data/"+key, dupBody, etag, modTime)
					lines = append(lines, reflowInputLine(key, etag, int64(len(dupBody)), "", ""))
				} else {
					env.src.putFixture(key, newBody, etag, modTime)
					lines = append(lines, reflowInputLine(key, etag, int64(len(newBody)), "", ""))
				}
			}

			stdout, err := env.runPath(t, execPath, strings.Join(lines, "\n")+"\n",
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
				"--require-create-only",
				"--provenance", "sidecar",
				"--provenance-sidecar-root", "s3://dest-bucket/prov/",
			)
			require.NoError(t, err)
			require.Equal(t, execPath, executionPathOf(t, stdout))

			validateAllReflowRecordsAgainstSchema(t, stdout)

			// Source body reads and destination data writes occurred ONLY for item-19.
			require.Equal(t, 1, env.src.totalGetCalls(), "only the 1 non-duplicate object may be read from source")
			require.Equal(t, int64(len(newBody)), env.src.bodyBytesRead.Load())
			require.Empty(t, env.src.headCallsSnapshot(), "precheck must not issue source HEADs")
			require.Empty(t, env.dst.putCallsSnapshot(), "zero unconditional PUTs under --require-create-only")

			var dataCondPuts []string
			for _, k := range env.dst.nonProbeConditionalPuts() {
				if strings.HasPrefix(k, "data/") {
					dataCondPuts = append(dataCondPuts, k)
				}
			}
			require.Equal(t, []string{"data/batch/item-19.xml"}, dataCondPuts)

			// Validate RunRecord & SummaryRecord precheck fields.
			runs := decodeJSONLines[reflowpkg.RunRecord](t, stdout, reflowpkg.RunRecordType)
			require.Len(t, runs, 1)
			require.Equal(t, "head", runs[0].DestPrecheck)
			require.Equal(t, "md5", runs[0].S3ETagSemantics)
			require.True(t, runs[0].CreateOnlyRequested)
			require.NotNil(t, runs[0].CreateOnlyVerified)
			require.True(t, *runs[0].CreateOnlyVerified)

			summaries := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Len(t, summaries, 1)
			sum := summaries[0]
			require.Equal(t, "head", sum.DestPrecheck)
			require.Equal(t, "md5", sum.S3ETagSemantics)
			require.Equal(t, int64(totalObjects), int64Val(sum.Prechecks))
			require.Equal(t, int64(dupObjects), int64Val(sum.PrecheckSkips))
			require.Equal(t, int64(dupObjects*len(dupBody)), int64Val(sum.PrecheckBytesAvoided))
			require.Equal(t, int64(dupObjects), sum.Statuses["skipped"])
			require.Equal(t, int64(1), sum.Statuses["complete"])
			require.Equal(t, int64(dupObjects), sum.Collisions["duplicate"])

			// Validate skipped item collision provenance & sidecars against provenance.v1.schema.json.
			records := parseTypedReflowRecords(t, stdout)
			skippedChecked := 0
			for _, rec := range records {
				if rec.Status != "skipped" {
					continue
				}
				skippedChecked++
				require.Equal(t, "collision.duplicate", rec.Reason)
				require.NotNil(t, rec.Collision)
				require.Equal(t, "duplicate", rec.Collision.Kind)
				require.Equal(t, "head_precheck", rec.Collision.DecisionPath)
				require.Equal(t, "listed_metadata", rec.Collision.SourceBasis)
				require.Equal(t, "asserted_s3_md5", rec.Collision.ETagBasis)
				require.NotEmpty(t, rec.Collision.SrcETagCompared)
				require.NotNil(t, rec.Collision.SrcSizeCompared)
				require.Equal(t, int64(len(dupBody)), *rec.Collision.SrcSizeCompared)
				require.Equal(t, rec.Collision.SrcETagCompared, rec.Collision.DestETagObserved)
				require.NotNil(t, rec.Collision.DestSizeObserved)
				require.Equal(t, int64(len(dupBody)), *rec.Collision.DestSizeObserved)
				require.Nil(t, rec.SourceMatch)
			}
			require.Equal(t, dupObjects, skippedChecked)

			for i := 0; i < totalObjects; i++ {
				sidecarKey := fmt.Sprintf("prov/batch/item-%02d.xml.gnb.json", i)
				rawSidecar := env.dst.mustObject(sidecarKey)
				validateAgainstGonimbusSchema(t, "provenance.v1.schema.json", rawSidecar)
			}
		})
	}
}

// Scenario 2: Same key with different content across all collision policies, plus
// --on-collision=fail on a duplicate failing fast via head_precheck without body IO.
func TestTransferReflowDestPrecheck_CollisionPoliciesParity(t *testing.T) {
	const (
		srcKey   = "source/file.xml"
		destKey  = "data/source/file.xml"
		srcBody  = "payload"
		srcETag  = "11111111111111111111111111111111"
		diffBody = "different-dest-payload"
		diffETag = "22222222222222222222222222222222"
	)
	srcTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	t.Run("different content skip-if-duplicate fails as conflict", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, srcBody, srcETag, srcTime)
			env.dst.putFixture(destKey, diffBody, diffETag, srcTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5",
			)
			require.Error(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, expectedSkipModeConflictReason(execPath), rec.Reason)
			require.Equal(t, diffBody, string(env.dst.mustObject(destKey)))
		}
	})

	t.Run("different content fail policy fails as conflict", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, srcBody, srcETag, srcTime)
			env.dst.putFixture(destKey, diffBody, diffETag, srcTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5", "--on-collision", "fail",
			)
			require.Error(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, "collision.exists.conflict", rec.Reason)
		}
	})

	t.Run("duplicate under fail policy fails fast via head_precheck with zero source reads", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, srcBody, srcETag, srcTime)
			env.dst.putFixture(destKey, srcBody, srcETag, srcTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5", "--on-collision", "fail",
			)
			require.Error(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)
			require.Zero(t, env.src.totalGetCalls())

			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, "collision.exists.duplicate", rec.Reason)
			require.NotNil(t, rec.Collision)
			require.Equal(t, "duplicate", rec.Collision.Kind)
			require.Equal(t, "head_precheck", rec.Collision.DecisionPath)
			require.Equal(t, "listed_metadata", rec.Collision.SourceBasis)

			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Len(t, sums, 1)
			require.Equal(t, int64(1), int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips), "fail policy must not increment precheck_skips")
		}
	})

	t.Run("different content quarantine routes conflict to quarantine prefix", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, srcBody, srcETag, srcTime)
			env.dst.putFixture(destKey, diffBody, diffETag, srcTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
				"--on-collision", "quarantine",
				"--collision-quarantine-prefix", "_conflicts",
			)
			require.NoError(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "quarantined", rec.Status)
			require.Equal(t, diffBody, string(env.dst.mustObject(destKey)))
		}
	})

	t.Run("different content overwrite-if-source-newer replaces older dest and skips duplicate via head_precheck", func(t *testing.T) {
		olderTime := time.Date(2026, 1, 14, 20, 53, 44, 0, time.UTC)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			// Subcase A: differing older destination -> replaced via If-Match.
			envReplace := newPrecheckDualEnv(t)
			envReplace.src.putFixture(srcKey, srcBody, srcETag, srcTime)
			envReplace.dst.putFixture(destKey, diffBody, diffETag, olderTime)
			stdout, err := envReplace.runPath(t, execPath,
				reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5", "--on-collision", "overwrite-if-source-newer",
			)
			require.NoError(t, err)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "complete", rec.Status)
			require.Equal(t, srcBody, string(envReplace.dst.mustObject(destKey)))

			// Subcase B: duplicate destination (even if older) -> skipped via head_precheck with 0 GETs.
			envDup := newPrecheckDualEnv(t)
			envDup.src.putFixture(srcKey, srcBody, srcETag, srcTime)
			envDup.dst.putFixture(destKey, srcBody, srcETag, olderTime)
			stdoutDup, errDup := envDup.runPath(t, execPath,
				reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5", "--on-collision", "overwrite-if-source-newer",
			)
			require.NoError(t, errDup)
			require.Zero(t, envDup.src.totalGetCalls())
			recDup := soleTerminalReflowRecord(t, stdoutDup)
			require.Equal(t, "skipped", recDup.Status)
			require.Equal(t, "collision.duplicate", recDup.Reason)
			require.Equal(t, "head_precheck", recDup.Collision.DecisionPath)
		}
	})

	t.Run("overwrite mode skips precheck and overwrites directly", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, srcBody, srcETag, srcTime)
			env.dst.putFixture(destKey, srcBody, srcETag, srcTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5", "--on-collision", "overwrite", "--overwrite",
			)
			require.NoError(t, err)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "complete", rec.Status)
			require.Equal(t, 1, env.dst.headCountForKey(destKey), "overwrite must not double-HEAD destination")
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})
}

// Scenario 3: Concurrent writer landing destination key between precheck HEAD
// (NotFound) and conditional PUT -> refused by If-Absent and resolved via
// ifabsent_then_head (both duplicate and conflicting writers, under --require-create-only).
func TestTransferReflowDestPrecheck_ConcurrentWriterBetweenPrecheckAndPut(t *testing.T) {
	const (
		srcKey  = "source/race.xml"
		destKey = "data/source/race.xml"
		srcBody = "payload"
		srcETag = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	for _, tc := range []struct {
		name       string
		writerBody string
		writerETag string
		wantStatus string
		wantReason string
		wantErr    bool
	}{
		{
			name:       "concurrent identical writer resolves as ifabsent_then_head duplicate skip",
			writerBody: srcBody,
			writerETag: srcETag,
			wantStatus: "skipped",
			wantReason: "collision.duplicate",
			wantErr:    false,
		},
		{
			name:       "concurrent differing writer fails closed via If-Absent without clobbering",
			writerBody: "other-writer-payload",
			writerETag: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			wantStatus: "failed",
			wantReason: "collision.conflict",
			wantErr:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
				env := newPrecheckDualEnv(t)
				env.src.putFixture(srcKey, srcBody, srcETag, modTime)

				// Precheck HEAD (call 1) observes NotFound; immediately afterward, a
				// concurrent writer lands destKey before PutObjectConditional runs.
				env.dst.onHeadHook = func(key string, callForKey int) (*provider.ObjectMeta, error, bool) {
					if key == destKey && callForKey == 1 {
						notFound := &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Key: key, Err: provider.ErrNotFound}
						env.dst.putFixture(destKey, tc.writerBody, tc.writerETag, modTime)
						return nil, notFound, true
					}
					return nil, nil, false
				}

				stdout, err := env.runPath(t, execPath,
					reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
					"--dest-precheck", "head",
					"--s3-etag-semantics", "md5",
					"--require-create-only",
				)
				if tc.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				validateAllReflowRecordsAgainstSchema(t, stdout)
				rec := soleTerminalReflowRecord(t, stdout)
				require.Equal(t, tc.wantStatus, rec.Status)
				wantReason := tc.wantReason
				if wantReason == "collision.conflict" {
					wantReason = expectedSkipModeConflictReason(execPath)
				}
				require.Equal(t, wantReason, rec.Reason)
				require.NotNil(t, rec.Collision)
				require.Equal(t, "ifabsent_then_head", rec.Collision.DecisionPath)
				require.Equal(t, tc.writerBody, string(env.dst.mustObject(destKey)))

				sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
				require.Equal(t, int64(1), int64Val(sums[0].Prechecks))
				require.Zero(t, int64Val(sums[0].PrecheckSkips))
			}
		})
	}
}

// Scenario 4: Precheck HEAD returning AccessDenied, Throttled, or Timeout ->
// non-retryable fails immediately, retryable uses probe retry budget, and persistent
// errors fail the item/run (never turning into a skip).
func TestTransferReflowDestPrecheck_HeadErrorsFailClosedWithBoundedRetries(t *testing.T) {
	const (
		srcKey  = "source/err.xml"
		destKey = "data/source/err.xml"
		srcBody = "payload"
		srcETag = "cccccccccccccccccccccccccccccccc"
	)
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	for _, tc := range []struct {
		name             string
		injectErr        error
		wantHeadAttempts int
	}{
		{
			name:             "access denied fails immediately without retry",
			injectErr:        &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Key: destKey, Err: provider.ErrAccessDenied},
			wantHeadAttempts: 1,
		},
		{
			name:             "persistent throttled retries bounded times then fails",
			injectErr:        &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Key: destKey, Err: provider.ErrThrottled},
			wantHeadAttempts: 3, // reflowprobe.MaxAttempts (1 initial + 2 throttle retries)
		},
		{
			name:             "timeout fails closed without turning into skip",
			injectErr:        &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Key: destKey, Err: context.DeadlineExceeded},
			wantHeadAttempts: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
				env := newPrecheckDualEnv(t)
				env.src.putFixture(srcKey, srcBody, srcETag, modTime)
				env.dst.putFixture(destKey, srcBody, srcETag, modTime)
				env.dst.onHeadHook = func(key string, _ int) (*provider.ObjectMeta, error, bool) {
					if key == destKey {
						return nil, tc.injectErr, true
					}
					return nil, nil, false
				}

				stdout, err := env.runPath(t, execPath,
					reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
					"--dest-precheck", "head",
					"--s3-etag-semantics", "md5",
				)
				require.Error(t, err)
				require.Equal(t, tc.wantHeadAttempts, env.dst.headCountForKey(destKey))
				require.Zero(t, env.src.totalGetCalls())

				for _, rec := range parseTypedReflowRecords(t, stdout) {
					require.NotEqual(t, "skipped", rec.Status, "failed precheck HEAD must never become a skip")
				}
				sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
				for _, sum := range sums {
					require.Zero(t, int64Val(sum.PrecheckSkips))
					require.Zero(t, sum.Statuses["skipped"])
				}
			}
		})
	}

	t.Run("transient throttled on first precheck HEAD recovers on retry and skips duplicate", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, srcBody, srcETag, modTime)
			env.dst.putFixture(destKey, srcBody, srcETag, modTime)
			env.dst.onHeadHook = func(key string, callForKey int) (*provider.ObjectMeta, error, bool) {
				if key == destKey && callForKey == 1 {
					return nil, &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Key: destKey, Err: provider.ErrThrottled}, true
				}
				return nil, nil, false
			}

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, srcETag, int64(len(srcBody)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5",
			)
			require.NoError(t, err)
			require.Equal(t, 2, env.dst.headCountForKey(destKey))
			require.Zero(t, env.src.totalGetCalls())
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "skipped", rec.Status)
			require.Equal(t, "head_precheck", rec.Collision.DecisionPath)
		}
	})
}

// Scenario 5: Size edge cases — unknown source size bypasses precheck; 0-byte vs
// non-zero is not equal; 0-byte vs 0-byte with equal single-part ETags skips via
// head_precheck with zero source HEAD/GET calls and src_size_compared=0.
func TestTransferReflowDestPrecheck_SizeEdgeCases(t *testing.T) {
	const emptyMD5 = "d41d8cd98f00b204e9800998ecf8427e"
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	t.Run("unknown source size omits precheck and uses standard path", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture("source/unk.xml", "payload", "11111111111111111111111111111111", modTime)
			env.dst.putFixture("data/source/unk.xml", "payload", "11111111111111111111111111111111", modTime)

			input := reflowInputLineFull("source/unk.xml", "source/unk.xml", "11111111111111111111111111111111", nil, "2026-01-15T20:53:44Z") + "\n"
			stdout, err := env.runPath(t, execPath, input, "--dest-precheck", "head", "--s3-etag-semantics", "md5")
			require.NoError(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)

			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "skipped", rec.Status)
			require.Equal(t, "ifabsent_then_head", rec.Collision.DecisionPath)
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})

	t.Run("zero-byte source vs non-zero destination is never a precheck skip", func(t *testing.T) {
		// Direct predicate proof even if a broken store returned emptyMD5 on a 4-byte object:
		forgedFourByteMeta := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Key: "data/source/zero.xml", Size: 4, SizeKnown: true, ETag: emptyMD5, ETagContentDigest: provider.ETagDigestS3MD5}}
		matched, _, _ := reflowpkg.MatchPrecheckDestination(reflowpkg.SourceMetadataEvidence{
			Provider:         "s3",
			Bucket:           "source-bucket",
			ETag:             emptyMD5,
			ProvenETagDigest: provider.ETagDigestS3MD5,
			Size:             0,
			SizeKnown:        true,
		}, "s3", "dest-bucket", reflowpkg.S3ETagSemanticsMD5, forgedFourByteMeta)
		require.False(t, matched)

		const fourByteETag = "8d777f385d3dfec8815d20f7496026dc"
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture("source/zero.xml", "", emptyMD5, modTime)
			env.dst.putFixture("data/source/zero.xml", "data", fourByteETag, modTime)

			zero := int64(0)
			input := reflowInputLineFull("source/zero.xml", "source/zero.xml", emptyMD5, &zero, "2026-01-15T20:53:44Z") + "\n"
			stdout, err := env.runPath(t, execPath, input, "--dest-precheck", "head", "--s3-etag-semantics", "md5")
			require.Error(t, err)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, expectedSkipModeConflictReason(execPath), rec.Reason)
		}
	})

	t.Run("zero-byte source vs zero-byte destination with equal single-part ETags skips via head_precheck with zero source calls", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture("source/empty.xml", "", emptyMD5, modTime)
			env.dst.putFixture("data/source/empty.xml", "", emptyMD5, modTime)

			zero := int64(0)
			input := reflowInputLineFull("source/empty.xml", "source/empty.xml", emptyMD5, &zero, "2026-01-15T20:53:44Z") + "\n"
			stdout, err := env.runPath(t, execPath, input, "--dest-precheck", "head", "--s3-etag-semantics", "md5")
			require.NoError(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)

			require.Empty(t, env.src.headCallsSnapshot(), "known 0-byte object must not trigger optional source size-recovery HEAD")
			require.Zero(t, env.src.totalGetCalls())

			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "skipped", rec.Status)
			require.Equal(t, "collision.duplicate", rec.Reason)
			require.NotNil(t, rec.Collision)
			require.Equal(t, "head_precheck", rec.Collision.DecisionPath)
			require.Equal(t, "listed_metadata", rec.Collision.SourceBasis)
			require.NotNil(t, rec.Collision.SrcSizeCompared)
			require.Zero(t, *rec.Collision.SrcSizeCompared)
			require.NotNil(t, rec.Collision.DestSizeObserved)
			require.Zero(t, *rec.Collision.DestSizeObserved)

			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Equal(t, int64(1), int64Val(sums[0].Prechecks))
			require.Equal(t, int64(1), int64Val(sums[0].PrecheckSkips))
			require.Zero(t, int64Val(sums[0].PrecheckBytesAvoided))
		}
	})
}

// Scenario 6: Multipart (-2) or SSE-KMS encrypted (equal size, non-matching 32-hex
// ETag, identical plaintext body) destination objects fall back to the standard
// path so body-equal duplicates are still recognized rather than falsely failed.
func TestTransferReflowDestPrecheck_MultipartAndSSEKMSFallbackToStandardPath(t *testing.T) {
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	t.Run("multipart ETag bypasses precheck and resolves on standard path", func(t *testing.T) {
		const mpETag = "0123456789abcdef0123456789abcdef-2"
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture("source/mp.bin", "payload", mpETag, modTime)
			env.dst.putFixture("data/source/mp.bin", "payload", mpETag, modTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine("source/mp.bin", mpETag, int64(len("payload")), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5",
			)
			require.NoError(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "skipped", rec.Status)
			require.Equal(t, "ifabsent_then_head", rec.Collision.DecisionPath)

			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sums[0].Prechecks), "multipart source ETag is ineligible for precheck")
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})

	t.Run("SSE-KMS equal-size differing-32-hex-ETag identical-body falls back to body comparison and skips as duplicate", func(t *testing.T) {
		const (
			body       = "identical-plaintext-under-sse-kms"
			srcKMSETag = "11111111111111111111111111111111"
			dstKMSETag = "99999999999999999999999999999999"
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture("source/kms.bin", body, srcKMSETag, modTime)
			env.dst.putFixture("data/source/kms.bin", body, dstKMSETag, modTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine("source/kms.bin", srcKMSETag, int64(len(body)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5",
			)
			require.NoError(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "skipped", rec.Status)
			require.Equal(t, "collision.duplicate", rec.Reason)
			require.Equal(t, "ifabsent_then_head", rec.Collision.DecisionPath)
			require.GreaterOrEqual(t, env.src.totalGetCalls(), 1, "SSE-KMS non-matching ETag must fall back to body comparison")

			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Equal(t, int64(1), int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})
}

// Scenarios 7, 8 & 9: Listed-metadata provenance vs post-probe source mutations.
func TestTransferReflowDestPrecheck_PostProbeSourceReplacementProvenance(t *testing.T) {
	const (
		srcKey      = "source/mutable.xml"
		destKey     = "data/source/mutable.xml"
		origBody    = "payload"
		origETag    = "11111111111111111111111111111111"
		mutatedBody = "mutated-after-probe-payload"
		mutatedETag = "22222222222222222222222222222222"
	)
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	t.Run("scenario 7: source replaced after probe while destination matches listed metadata skips with listed_metadata basis and omits source_match", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			// Live source was replaced AFTER the probe listed (7, origETag), while
			// destination already holds the listed object (7, origETag).
			env.src.putFixture(srcKey, mutatedBody, mutatedETag, modTime)
			env.dst.putFixture(destKey, origBody, origETag, modTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, origETag, int64(len(origBody)), "", "")+"\n",
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
				"--require-source-match",
			)
			require.NoError(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)
			require.Zero(t, env.src.totalGetCalls(), "precheck skip must not read source")
			require.Empty(t, env.src.headCallsSnapshot())

			typed := parseTypedReflowRecords(t, stdout)
			var skipped *reflowpkg.Record
			for i := range typed {
				if typed[i].Status == "skipped" {
					skipped = &typed[i]
				}
			}
			require.NotNil(t, skipped)
			require.Nil(t, skipped.SourceMatch, "source_match must be omitted when source was not read")
			require.NotNil(t, skipped.Collision)
			require.Equal(t, "head_precheck", skipped.Collision.DecisionPath)
			require.Equal(t, "listed_metadata", skipped.Collision.SourceBasis)
			require.Equal(t, origETag, skipped.Collision.SrcETagCompared)
		}
	})

	t.Run("scenario 8: subsequent run listing replaced metadata against old destination does not precheck-skip", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, mutatedBody, mutatedETag, modTime)
			env.dst.putFixture(destKey, origBody, origETag, modTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, mutatedETag, int64(len(mutatedBody)), "", "")+"\n",
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
			)
			require.Error(t, err)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, expectedSkipModeConflictReason(execPath), rec.Reason)

			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Equal(t, int64(1), int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})

	t.Run("scenario 9a: source replaced after probe while destination is absent or different under --require-source-match fails with source_changed", func(t *testing.T) {
		for _, destPresent := range []bool{false, true} {
			for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
				env := newPrecheckDualEnv(t)
				env.src.putFixture(srcKey, mutatedBody, mutatedETag, modTime)
				if destPresent {
					env.dst.putFixture(destKey, "unrelated-dest", "33333333333333333333333333333333", modTime)
				}

				stdout, err := env.runPath(t, execPath,
					reflowInputLine(srcKey, origETag, int64(len(origBody)), "", "")+"\n",
					"--dest-precheck", "head",
					"--require-source-match",
				)
				require.Error(t, err)
				validateAllReflowRecordsAgainstSchema(t, stdout)
				rec := soleTerminalReflowRecord(t, stdout)
				require.Equal(t, "failed", rec.Status)
				require.Equal(t, "source_changed", rec.Reason)
			}
		}
	})

	t.Run("scenario 9b: mandatory source HEAD under --metadata-policy preserve detects mutated live source and bypasses stale precheck skip", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, mutatedBody, mutatedETag, modTime)
			env.dst.putFixture(destKey, origBody, origETag, modTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, origETag, int64(len(origBody)), "", "")+"\n",
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
				"--metadata-policy", "preserve",
			)
			require.Error(t, err)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, expectedSkipModeConflictReason(execPath), rec.Reason)
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sums[0].Prechecks), "observed live source drift on mandatory source HEAD must bypass precheck")
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})
}

// Scenario 10: Checkpoint --resume and --resume-run compatibility, fingerprint
// enforcement when toggling --dest-precheck, and default 'none' wire omission.
func TestTransferReflowDestPrecheck_CheckpointResumeAndDefaultOmission(t *testing.T) {
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	t.Run("default none omits precheck fields from run and summary records", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture("source/a.xml", "payload", "11111111111111111111111111111111", modTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine("source/a.xml", "11111111111111111111111111111111", int64(len("payload")), "", "")+"\n",
			)
			require.NoError(t, err)
			runRaw := string(requireRecord(t, stdout, reflowpkg.RunRecordType, "").Data)
			sumRaw := string(requireRecord(t, stdout, reflowpkg.SummaryRecordType, "").Data)
			require.NotContains(t, runRaw, "dest_precheck")
			require.NotContains(t, sumRaw, "dest_precheck")
			require.NotContains(t, sumRaw, "prechecks")
			require.NotContains(t, sumRaw, "precheck_skips")
			require.NotContains(t, sumRaw, "precheck_bytes_avoided")
		}
	})

	t.Run("checkpoint --resume preserves precheck-skipped items without re-HEADing", func(t *testing.T) {
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			const (
				dupKey  = "source/dup.xml"
				newKey  = "source/new.xml"
				dupETag = "11111111111111111111111111111111"
				newETag = "22222222222222222222222222222222"
			)
			env.src.putFixture(dupKey, "payload", dupETag, modTime)
			env.dst.putFixture("data/"+dupKey, "payload", dupETag, modTime)
			env.src.putFixture(newKey, "fresh", newETag, modTime)
			// Fail newKey on Run 1 so Run 2 has pending work to resume while dupKey is already checkpointed.
			env.src.getErrByKey = map[string]error{
				newKey: &provider.ProviderError{Op: "GetObject", Provider: provider.ProviderS3, Key: newKey, Err: provider.ErrAccessDenied},
			}

			stdin := strings.Join([]string{
				reflowInputLine(dupKey, dupETag, int64(len("payload")), "", ""),
				reflowInputLine(newKey, newETag, int64(len("fresh")), "", ""),
			}, "\n") + "\n"

			_, err1 := env.runPath(t, execPath, stdin, "--dest-precheck", "head", "--s3-etag-semantics", "md5")
			require.Error(t, err1)
			require.Equal(t, 1, env.dst.headCountForKey("data/"+dupKey))

			// Fix transient permission error before resuming so Run 2 proves already-checkpointed
			// precheck-skipped items stay terminal without re-HEADing while pending items finish.
			env.src.getErrByKey = nil
			stdout2, err2 := env.runPath(t, execPath, stdin, "--dest-precheck", "head", "--s3-etag-semantics", "md5", "--resume")
			require.NoError(t, err2)
			validateAllReflowRecordsAgainstSchema(t, stdout2)
			require.Equal(t, 1, env.dst.headCountForKey("data/"+dupKey), "already-checkpointed precheck skip must not be re-HEADed on resume")
			require.Equal(t, "fresh", string(env.dst.mustObject("data/"+newKey)))
		}
	})

	t.Run("--resume-run enforces DestPrecheck fingerprint identity and preserves legacy omitempty fingerprint", func(t *testing.T) {
		baseCfg := transferReflowCheckpointConfig{
			SourceURI:               "s3://source-bucket/source/",
			Dest:                    "s3://dest-bucket/data/",
			RewriteFrom:             "{dir}/{file}",
			RewriteTo:               "{dir}/{file}",
			Parallel:                2,
			CheckpointPath:          filepath.Join(t.TempDir(), "fp.db"),
			OnCollision:             reflowCollisionSkip,
			Provenance:              provenanceModeNone,
			ProvenanceSuffix:        provenanceSuffix,
			ProvenanceOnWriteError:  provenanceErrorWarn,
			MetadataPolicy:          metadataPolicyClear,
			MetadataOnMissingSource: metadataMissingSkip,
			MetadataSidecarSuffix:   providerfile.DefaultMetadataSidecarSuffix,
			Symlinks:                reflowSymlinkSkip,
			Hidden:                  reflowHiddenSkip,
			OnSourceFailure:         reflowSourceFailSkip,
		}
		fpDefault, err := checkpointFingerprint(baseCfg)
		require.NoError(t, err)
		cfgExplicitNone := baseCfg
		cfgExplicitNone.DestPrecheck = reflowpkg.DestPrecheckRecordValue("none")
		fpExplicitNone, err := checkpointFingerprint(cfgExplicitNone)
		require.NoError(t, err)
		require.Equal(t, fpDefault, fpExplicitNone, "default --dest-precheck none must preserve legacy omitempty checkpoint fingerprint")

		rawNoneJSON, err := json.Marshal(cfgExplicitNone)
		require.NoError(t, err)
		require.NotContains(t, string(rawNoneJSON), "dest_precheck")

		cfgHead := baseCfg
		cfgHead.DestPrecheck = reflowpkg.DestPrecheckHead
		fpHead, err := checkpointFingerprint(cfgHead)
		require.NoError(t, err)
		require.NotEqual(t, fpDefault, fpHead, "enabling --dest-precheck head must bind into operation checkpoint fingerprint")

		// Persist state store with fpDefault ("none") while operation envelope claims DestPrecheck="head":
		// --resume-run must fail closed before any provider work with ErrIdentityMismatch.
		env := newPrecheckDualEnv(t)
		cfgHead.CheckpointPath = env.checkpointPath
		fpHeadForEnv, err := checkpointFingerprint(cfgHead)
		require.NoError(t, err)
		cfgNoneForEnv := cfgHead
		cfgNoneForEnv.DestPrecheck = ""
		fpNoneForEnv, err := checkpointFingerprint(cfgNoneForEnv)
		require.NoError(t, err)

		ctx := context.Background()
		state, err := newReflowStateStore(ctx, reflowstate.Config{Path: env.checkpointPath})
		require.NoError(t, err)
		require.NoError(t, state.SetOperationCheckpointIdentity(ctx, operationTransferReflow, fpNoneForEnv))
		require.NoError(t, state.Close())

		payload, err := json.Marshal(transferReflowCheckpointPayload{Config: cfgHead})
		require.NoError(t, err)
		opStore, err := openDefaultOperationCheckpointStore(ctx)
		require.NoError(t, err)
		const mismatchRunID = "run_dest_precheck_mismatch"
		require.NoError(t, opStore.WriteCheckpoint(ctx, opcheckpoint.Envelope{
			SchemaVersion:     opcheckpoint.SchemaVersion,
			Operation:         operationTransferReflow,
			RunID:             mismatchRunID,
			ConfigFingerprint: fpHeadForEnv,
			Status:            opcheckpoint.StatusFailedResumable,
			CreatedAt:         time.Now().UTC(),
			Payload:           payload,
		}))

		_, mismatchErr := runTransferReflowRawStdin(t, "", "--resume-run", mismatchRunID)
		require.Error(t, mismatchErr)
		require.ErrorIs(t, mismatchErr, opcheckpoint.ErrIdentityMismatch)
		require.Empty(t, env.dst.headCallsSnapshot(), "fingerprint mismatch must refuse before any destination HEAD")
		require.Zero(t, env.src.totalGetCalls())
	})

	t.Run("--resume-run restores dest-precheck head from persisted run config", func(t *testing.T) {
		env := newPrecheckDualEnv(t)
		const (
			dupKey  = "source/rdup.xml"
			dupETag = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			runID   = "run_dest_precheck_probe"
		)
		env.src.enableListing(10)
		env.src.putFixture(dupKey, "payload", dupETag, modTime)
		env.dst.putFixture("data/"+dupKey, "payload", dupETag, modTime)

		ctx := context.Background()
		cfg := transferReflowCheckpointConfig{
			SourceURI:               "s3://source-bucket/source/",
			Dest:                    "s3://dest-bucket/data/",
			RewriteFrom:             "{dir}/{file}",
			RewriteTo:               "{dir}/{file}",
			Parallel:                2,
			CheckpointPath:          env.checkpointPath,
			OnCollision:             reflowCollisionSkip,
			DestPrecheck:            reflowpkg.DestPrecheckHead,
			S3ETagSemantics:         reflowpkg.S3ETagSemanticsMD5,
			Provenance:              provenanceModeNone,
			ProvenanceSuffix:        provenanceSuffix,
			ProvenanceOnWriteError:  provenanceErrorWarn,
			MetadataPolicy:          metadataPolicyClear,
			MetadataOnMissingSource: metadataMissingSkip,
			MetadataSidecarSuffix:   providerfile.DefaultMetadataSidecarSuffix,
			Symlinks:                reflowSymlinkSkip,
			Hidden:                  reflowHiddenSkip,
			OnSourceFailure:         reflowSourceFailSkip,
		}
		state, err := newReflowStateStore(ctx, reflowstate.Config{Path: env.checkpointPath})
		require.NoError(t, err)
		fingerprint, err := checkpointFingerprint(cfg)
		require.NoError(t, err)
		require.NoError(t, state.SetOperationCheckpointIdentity(ctx, operationTransferReflow, fingerprint))
		require.NoError(t, state.Close())

		payload, err := json.Marshal(transferReflowCheckpointPayload{Config: cfg})
		require.NoError(t, err)
		opStore, err := openDefaultOperationCheckpointStore(ctx)
		require.NoError(t, err)
		require.NoError(t, opStore.WriteCheckpoint(ctx, opcheckpoint.Envelope{
			SchemaVersion:     opcheckpoint.SchemaVersion,
			Operation:         operationTransferReflow,
			RunID:             runID,
			ConfigFingerprint: fingerprint,
			Status:            opcheckpoint.StatusFailedResumable,
			CreatedAt:         time.Now().UTC(),
			Payload:           payload,
		}))

		out2, err2 := runTransferReflowRawStdin(t, "", "--resume-run", runID)
		require.NoError(t, err2)
		validateAllReflowRecordsAgainstSchema(t, out2)
		require.Zero(t, env.src.totalGetCalls(), "--resume-run must restore --dest-precheck head and skip rdup.xml without source GET")
		runs2 := decodeJSONLines[reflowpkg.RunRecord](t, out2, reflowpkg.RunRecordType)
		require.Len(t, runs2, 1)
		require.Equal(t, "head", runs2[0].DestPrecheck)
		rec := soleTerminalReflowRecord(t, out2)
		require.Equal(t, "skipped", rec.Status)
		require.Equal(t, "head_precheck", rec.Collision.DecisionPath)
	})
}

func TestTransferReflowDestPrecheck_WeakMalformedETagsFallbackZeroGrowthVersionPinAndSanitization(t *testing.T) {
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	t.Run("weak and malformed or non-receipt-safe ETags never precheck-skip", func(t *testing.T) {
		badETags := []string{
			`W/"0123456789abcdef0123456789abcdef"`,
			`w/"0123456789abcdef0123456789abcdef"`,
			`W/"0123456789abcdef0123456789abcdef`, // post-s3.cleanETag shape
			`W/""`,
			`""`,
			`"   "`,
			`""""`,
			`"`,
			"etag\x00ctrl",
		}
		for _, tag := range badETags {
			dstMeta := &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Key: "data/k", Size: 7, SizeKnown: true, ETag: tag, ETagContentDigest: provider.ETagDigestS3MD5}}
			srcEv := reflowpkg.SourceMetadataEvidence{
				Provider:         "s3",
				Bucket:           "source-bucket",
				ETag:             tag,
				ProvenETagDigest: provider.ETagDigestS3MD5,
				Size:             7,
				SizeKnown:        true,
			}
			eligible, _ := reflowpkg.QualifyPrecheckCandidate(srcEv, "s3", "dest-bucket", reflowpkg.S3ETagSemanticsMD5)
			require.False(t, eligible, "must reject %q", tag)
			matched, _, _ := reflowpkg.MatchPrecheckDestination(srcEv, "s3", "dest-bucket", reflowpkg.S3ETagSemanticsMD5, dstMeta)
			require.False(t, matched, "must reject %q", tag)
		}

		// End-to-end dual-path check with identical weak ETags and differing payload bodies:
		// weak ETag must NOT skip as duplicate; it must fall through to If-Absent + body check and fail as conflict!
		const weakTag = `W/"0123456789abcdef0123456789abcdef"`
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture("source/weak.xml", "payload", weakTag, modTime)
			env.dst.putFixture("data/source/weak.xml", "differ!", weakTag, modTime)

			stdout, err := env.runPath(t, execPath,
				reflowInputLine("source/weak.xml", weakTag, int64(len("payload")), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5",
			)
			require.Error(t, err, "differing equal-size bodies with identical weak ETags must not skip")
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, expectedSkipModeConflictReason(execPath), rec.Reason)
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})

	t.Run("listed 0-byte object that grew after listing recovers live source metadata when precheck falls through", func(t *testing.T) {
		const (
			emptyMD5 = "d41d8cd98f00b204e9800998ecf8427e"
			liveBody = "payload"
			liveETag = "11111111111111111111111111111111"
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			// Source was listed at 0 bytes (emptyMD5), then grew to 7 bytes (liveETag),
			// and destination already holds that 7-byte live object.
			env.src.putFixture("source/grew.xml", liveBody, liveETag, modTime)
			env.dst.putFixture("data/source/grew.xml", liveBody, liveETag, modTime)

			zero := int64(0)
			input := reflowInputLineFull("source/grew.xml", "source/grew.xml", emptyMD5, &zero, "2026-01-15T20:53:44Z") + "\n"
			stdout, err := env.runPath(t, execPath, input, "--dest-precheck", "head", "--s3-etag-semantics", "md5")
			require.NoError(t, err, "deferred optional 0-byte source HEAD must recover live metadata on fallback")
			validateAllReflowRecordsAgainstSchema(t, stdout)

			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "skipped", rec.Status)
			require.Equal(t, "collision.duplicate", rec.Reason)
			require.Equal(t, "ifabsent_then_head", rec.Collision.DecisionPath)
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Equal(t, int64(1), int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})

	t.Run("native source_version_id pin bypasses precheck and uses pinned revision read", func(t *testing.T) {
		const (
			srcKey  = "source/ver.xml"
			destKey = "data/source/ver.xml"
			etag    = "11111111111111111111111111111111"
			verID   = "v-pinned-001"
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, "payload", etag, modTime)
			env.src.mu.Lock()
			srcMeta := env.src.meta[srcKey]
			srcMeta.Revision = verID
			env.src.meta[srcKey] = srcMeta
			env.src.mu.Unlock()
			env.dst.putFixture(destKey, "payload", etag, modTime)

			rawInput, mErr := json.Marshal(map[string]any{
				"type": "gonimbus.reflow.input.v1",
				"data": map[string]any{
					"source_uri":        "s3://source-bucket/" + srcKey,
					"source_key":        srcKey,
					"source_etag":       etag,
					"source_version_id": verID,
					"source_size_bytes": len("payload"),
					"dest_rel_key":      srcKey,
				},
			})
			require.NoError(t, mErr)

			stdout, err := env.runPath(t, execPath, string(rawInput)+"\n", "--dest-precheck", "head", "--s3-etag-semantics", "md5")
			require.NoError(t, err)
			validateAllReflowRecordsAgainstSchema(t, stdout)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "skipped", rec.Status)
			require.Equal(t, "ifabsent_then_head", rec.Collision.DecisionPath)
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})

	t.Run("sidecar write failure under provenance-on-write-error=fail suppresses precheck_skips and bytes avoided", func(t *testing.T) {
		const (
			srcKey  = "source/scfail.xml"
			destKey = "data/source/scfail.xml"
			etag    = "11111111111111111111111111111111"
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, "payload", etag, modTime)
			env.dst.putFixture(destKey, "payload", etag, modTime)
			env.dst.failSidecars = true

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, etag, int64(len("payload")), "", "")+"\n",
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
				"--provenance", "sidecar",
				"--provenance-on-write-error", "fail",
			)
			require.Error(t, err)
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, "provenance.write_failed", rec.Reason)

			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Equal(t, int64(1), int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
			require.Zero(t, int64Val(sums[0].PrecheckBytesAvoided))
		}
	})

	t.Run("precheck HEAD error carrying credentials and paths is sanitized in stdout and checkpoint DB", func(t *testing.T) {
		const (
			srcKey    = "source/secret.xml"
			destKey   = "data/source/secret.xml"
			etag      = "11111111111111111111111111111111"
			secretTok = "super-secret-bearer-token-value"
			secretSig = "deadbeefcafebabe9999"
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			env.src.putFixture(srcKey, "payload", etag, modTime)
			env.dst.onHeadHook = func(key string, _ int) (*provider.ObjectMeta, error, bool) {
				if key == destKey {
					raw := fmt.Errorf("HEAD https://s3.example.com/dest-bucket/%s?X-Amz-Signature=%s&X-Amz-Security-Token=tok123 failed: Authorization: Bearer %s", key, secretSig, secretTok)
					return nil, &provider.ProviderError{Op: "Head", Provider: provider.ProviderS3, Key: key, Err: errors.Join(provider.ErrAccessDenied, raw)}, true
				}
				return nil, nil, false
			}

			stdout, err := env.runPath(t, execPath,
				reflowInputLine(srcKey, etag, int64(len("payload")), "", "")+"\n",
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
			)
			require.Error(t, err)
			require.NotContains(t, stdout, secretTok)
			require.NotContains(t, stdout, secretSig)

			cpMsg := readCheckpointErrorMessage(t, env.checkpointPath)
			require.NotContains(t, cpMsg, secretTok)
			require.NotContains(t, cpMsg, secretSig)
		}
	})

	t.Run("equal-token SSE-KMS destination objects refuse ETag shortcut and verify bodies", func(t *testing.T) {
		const (
			sameKMSETag = "11111111111111111111111111111111"
			bodyA       = "identical-len-a"
			bodyB       = "different-len-b"
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			// 1. Equal 32-hex ETag + SSE-KMS + DIFFERENT body -> must NOT skip as duplicate; must detect conflict!
			envConflict := newPrecheckDualEnv(t)
			envConflict.src.putFixture("source/kms-conflict.bin", bodyA, sameKMSETag, modTime)
			envConflict.dst.putFixtureWithMeta("data/source/kms-conflict.bin", bodyB, sameKMSETag, modTime, provider.ObjectMeta{
				ServerSideEncryption: "aws:kms",
			})

			stdoutConflict, errConflict := envConflict.runPath(t, execPath,
				reflowInputLine("source/kms-conflict.bin", sameKMSETag, int64(len(bodyA)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5",
			)
			require.Error(t, errConflict, "equal SSE-KMS token on differing bodies must never skip")
			recConflict := soleTerminalReflowRecord(t, stdoutConflict)
			require.Equal(t, "failed", recConflict.Status)
			require.Equal(t, expectedSkipModeConflictReason(execPath), recConflict.Reason)
			sumsConflict := decodeJSONLines[reflowpkg.SummaryRecord](t, stdoutConflict, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sumsConflict[0].PrecheckSkips))

			// 2. Equal 32-hex ETag + SSE-KMS + IDENTICAL body -> refuses head_precheck, verifies via body read!
			envDup := newPrecheckDualEnv(t)
			envDup.src.putFixture("source/kms-dup.bin", bodyA, sameKMSETag, modTime)
			envDup.dst.putFixtureWithMeta("data/source/kms-dup.bin", bodyA, sameKMSETag, modTime, provider.ObjectMeta{
				ServerSideEncryption: "aws:kms",
			})

			stdoutDup, errDup := envDup.runPath(t, execPath,
				reflowInputLine("source/kms-dup.bin", sameKMSETag, int64(len(bodyA)), "", "")+"\n",
				"--dest-precheck", "head", "--s3-etag-semantics", "md5",
			)
			require.NoError(t, errDup)
			recDup := soleTerminalReflowRecord(t, stdoutDup)
			require.Equal(t, "skipped", recDup.Status)
			require.Equal(t, "collision.duplicate", recDup.Reason)
			require.Equal(t, "ifabsent_then_head", recDup.Collision.DecisionPath)
			require.GreaterOrEqual(t, envDup.src.totalGetCalls(), 1, "SSE-KMS must verify body bytes even when ETag strings match")
			sumsDup := decodeJSONLines[reflowpkg.SummaryRecord](t, stdoutDup, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sumsDup[0].PrecheckSkips))
		}
	})

	t.Run("GCS opaque resource ETags never short-circuit across objects", func(t *testing.T) {
		const gcsOpaqueOrHexETag = "11111111111111111111111111111111"
		gcsMeta := &provider.ObjectMeta{
			ObjectSummary: provider.ObjectSummary{
				Key:       "data/source/gcs.bin",
				Size:      7,
				SizeKnown: true,
				ETag:      gcsOpaqueOrHexETag,
			},
			ETagDigestDisqualified: true,
		}
		srcEv := reflowpkg.SourceMetadataEvidence{
			Provider:         "gcs",
			Bucket:           "source-bucket",
			ETag:             gcsOpaqueOrHexETag,
			ETagDisqualified: true,
			Size:             7,
			SizeKnown:        true,
		}
		eligible, _ := reflowpkg.QualifyPrecheckCandidate(srcEv, "gcs", "dest-bucket", reflowpkg.S3ETagSemanticsMD5)
		require.False(t, eligible)
		matched, _, _ := reflowpkg.MatchPrecheckDestination(srcEv, "gcs", "dest-bucket", reflowpkg.S3ETagSemanticsMD5, gcsMeta)
		require.False(t, matched)
	})

	t.Run("omitted size on positional LIST or destination HEAD is never treated as measured zero", func(t *testing.T) {
		const emptyMD5 = "d41d8cd98f00b204e9800998ecf8427e"
		zero := int64(0)

		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			// 1. Measured 0-byte source vs destination HEAD with omitted Content-Length (Size=0, SizeKnown=false):
			// must NOT precheck-skip and must NOT record an unmeasured 0 as dest_size_observed on conflict!
			envHeadOmitted := newPrecheckDualEnv(t)
			envHeadOmitted.src.putFixture("source/zero.bin", "", emptyMD5, modTime)
			envHeadOmitted.dst.putFixture("data/source/zero.bin", "non-empty", "99999999999999999999999999999999", modTime)
			envHeadOmitted.dst.onHeadHook = func(key string, _ int) (*provider.ObjectMeta, error, bool) {
				if key == "data/source/zero.bin" {
					return &provider.ObjectMeta{
						ObjectSummary: provider.ObjectSummary{
							Key:               key,
							Size:              0,
							SizeKnown:         false, // omitted Content-Length
							ETag:              emptyMD5,
							ETagContentDigest: provider.ETagDigestS3MD5,
						},
					}, nil, true
				}
				return nil, nil, false
			}

			input := reflowInputLineFull("source/zero.bin", "source/zero.bin", emptyMD5, &zero, "2026-01-15T20:53:44Z") + "\n"
			stdout, err := envHeadOmitted.runPath(t, execPath, input, "--dest-precheck", "head", "--s3-etag-semantics", "md5")
			require.Error(t, err, "omitted destination Content-Length must fall back to guarded path and detect body mismatch")
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.NotNil(t, rec.Collision)
			require.Nil(t, rec.Collision.DestSizeObserved, "omitted destination Content-Length must not be recorded as observed zero")
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Equal(t, int64(1), int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))

			// 2. Positional LIST with omitted Size (Size=0, SizeKnown=false) against 0-byte destination:
			// must NOT enter zero-byte head_precheck!
			envListOmitted := newPrecheckDualEnv(t)
			envListOmitted.src.listPageSize = 10
			envListOmitted.src.objects["source/listed-omitted.bin"] = []byte("actual-body")
			envListOmitted.src.meta["source/listed-omitted.bin"] = provider.ObjectMeta{
				ObjectSummary: provider.ObjectSummary{
					Key:               "source/listed-omitted.bin",
					Size:              0,
					SizeKnown:         false, // omitted LIST <Size>
					ETag:              emptyMD5,
					ETagContentDigest: provider.ETagDigestS3MD5,
					LastModified:      modTime,
				},
			}
			// Make optional source HEAD fail so listed metadata remains decisive:
			envListOmitted.src.onHeadHook = func(key string, _ int) (*provider.ObjectMeta, error, bool) {
				if key == "source/listed-omitted.bin" {
					return nil, errors.New("optional head unavailable"), true
				}
				return nil, nil, false
			}
			envListOmitted.dst.putFixture("data/listed-omitted.bin", "", emptyMD5, modTime)

			posArgs := []string{
				"s3://source-bucket/source/",
				"--dest", "s3://dest-bucket/data/",
				"--rewrite-from", "source/{name}",
				"--rewrite-to", "{name}",
				"--checkpoint", filepath.Join(t.TempDir(), "pos.db"),
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
			}
			if execPath == reflowpkg.ExecutionPathCLIPool {
				posArgs = append(posArgs, poolRoute...)
			}
			stdoutList, errList := runTransferReflowRawStdin(t, "", posArgs...)
			require.Error(t, errList, "omitted LIST size on non-empty body against 0-byte dest must not precheck-skip as 0==0")
			sumsList := decodeJSONLines[reflowpkg.SummaryRecord](t, stdoutList, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sumsList[0].Prechecks), "omitted LIST size must be ineligible for head_precheck")
			require.Zero(t, int64Val(sumsList[0].PrecheckSkips))
		}
	})
}

func TestTransferReflowDestPrecheck_S3ETagSemanticsQualificationAndDisqualification(t *testing.T) {
	modTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

	t.Run("default auto on unqualified 32-hex S3 batch warns once per run and verifies bodies", func(t *testing.T) {
		const (
			sameETag = "11111111111111111111111111111111"
			dupBody  = "identical-body-payload"
			bodyA    = "source-plaintext-alpha"
			bodyB    = "target-plaintext-bravo" // same byte length (22) + same 32-hex token, different body!
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			env := newPrecheckDualEnv(t)
			var lines []string
			// 4 identical duplicates + 1 equal-token equal-size differing-body conflict:
			for i := 0; i < 4; i++ {
				k := fmt.Sprintf("source/dup-%d.bin", i)
				tag := fmt.Sprintf("%032x", i+10)
				env.src.putFixture(k, dupBody, tag, modTime)
				env.dst.putFixture("data/"+k, dupBody, tag, modTime)
				lines = append(lines, reflowInputLine(k, tag, int64(len(dupBody)), "", ""))
			}
			env.src.putFixture("source/nonmd5-conflict.bin", bodyA, sameETag, modTime)
			env.dst.putFixture("data/source/nonmd5-conflict.bin", bodyB, sameETag, modTime)
			lines = append(lines, reflowInputLine("source/nonmd5-conflict.bin", sameETag, int64(len(bodyA)), "", ""))

			stdout, err := env.runPath(t, execPath, strings.Join(lines, "\n")+"\n",
				"--dest-precheck", "head",
			)
			require.Error(t, err, "under --s3-etag-semantics=auto, unqualified 32-hex ETag on differing bodies must verify streams and fail closed")
			validateAllReflowRecordsAgainstSchema(t, stdout)

			// Deduplicated warning: emitted EXACTLY ONCE across the 5-item parallel batch.
			warnings := decodeJSONLines[reflowpkg.Warning](t, stdout, reflowpkg.WarningRecordType)
			unqualWarnings := 0
			for _, w := range warnings {
				if w.Code == reflowpkg.WarningCodeDestPrecheckUnqualifiedETag {
					unqualWarnings++
					require.Contains(t, w.Message, "--s3-etag-semantics=md5")
				}
			}
			require.Equal(t, 1, unqualWarnings, "unqualified precheck ETag warning must be deduplicated once per run")

			runs := decodeJSONLines[reflowpkg.RunRecord](t, stdout, reflowpkg.RunRecordType)
			require.Len(t, runs, 1)
			require.Empty(t, runs[0].S3ETagSemantics, "default auto must be omitted on wire")

			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Len(t, sums, 1)
			require.Empty(t, sums[0].S3ETagSemantics)
			require.Zero(t, int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
			require.Equal(t, int64(4), sums[0].Statuses["skipped"])
			require.Equal(t, int64(1), sums[0].Statuses["failed"])

			for _, rec := range parseTypedReflowRecords(t, stdout) {
				if rec.Status == "skipped" {
					require.Equal(t, "ifabsent_then_head", rec.Collision.DecisionPath)
					require.Empty(t, rec.Collision.ETagBasis, "stream-verified duplicates must omit etag_basis")
				}
				if rec.Status == "failed" {
					require.Equal(t, "source/nonmd5-conflict.bin", rec.SourceKey)
					require.Equal(t, expectedSkipModeConflictReason(execPath), rec.Reason)
				}
			}
		}
	})

	t.Run("mandatory source HEAD observing aws:kms overrides --s3-etag-semantics=md5 on both precheck and fallback", func(t *testing.T) {
		const (
			sameKMSETag = "44444444444444444444444444444444"
			bodyA       = "kms-source-plaintext-1"
			bodyB       = "kms-target-plaintext-2"
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			// Source HEAD reports aws:kms (ETagDigestDisqualified=true), while destination HEAD reports plain AES256!
			// Even with --s3-etag-semantics=md5 and identical 32-hex tokens + equal size, mandatory source HEAD
			// contradicts the assertion, bypasses precheck, reads bodies, and fails on differing plaintext!
			envConflict := newPrecheckDualEnv(t)
			envConflict.src.putFixtureWithMeta("source/src-kms.bin", bodyA, sameKMSETag, modTime, provider.ObjectMeta{
				ServerSideEncryption: "aws:kms",
			})
			envConflict.dst.putFixture("data/source/src-kms.bin", bodyB, sameKMSETag, modTime)

			stdout, err := envConflict.runPath(t, execPath,
				reflowInputLine("source/src-kms.bin", sameKMSETag, int64(len(bodyA)), "", "")+"\n",
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
				"--metadata-policy", "preserve",
			)
			require.Error(t, err, "source HEAD aws:kms must override --s3-etag-semantics=md5 and catch differing bodies")
			require.NotContains(t, stdout, reflowpkg.WarningCodeDestPrecheckUnqualifiedETag, "positively disqualified KMS object must not emit unqualified hint")
			rec := soleTerminalReflowRecord(t, stdout)
			require.Equal(t, "failed", rec.Status)
			require.Equal(t, expectedSkipModeConflictReason(execPath), rec.Reason)
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})

	t.Run("S3 Express directory bucket suffix (--x-s3) overrides --s3-etag-semantics=md5", func(t *testing.T) {
		const (
			sameETag = "55555555555555555555555555555555"
			bodyA    = "express-one-zone-a"
			bodyB    = "express-one-zone-b"
		)
		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			withTransferReflowTestState(t)
			src := newPrecheckObservedProvider()
			dst := newPrecheckObservedProvider()
			src.putFixture("source/exp.bin", bodyA, sameETag, modTime)
			dst.putFixture("data/source/exp.bin", bodyB, sameETag, modTime)
			useTransferReflowProviderFactories(t, providerdispatch.Factories{
				S3: func(_ context.Context, cfg s3.Config) (provider.Provider, error) {
					switch cfg.Bucket {
					case "source-bucket--x-s3":
						return src, nil
					case "dest-bucket":
						return dst, nil
					default:
						return nil, fmt.Errorf("unexpected bucket %q", cfg.Bucket)
					}
				},
			})
			rawLine, mErr := json.Marshal(map[string]any{
				"type": "gonimbus.reflow.input.v1",
				"data": map[string]any{
					"source_uri":        "s3://source-bucket--x-s3/source/exp.bin",
					"source_key":        "source/exp.bin",
					"source_etag":       sameETag,
					"source_size_bytes": len(bodyA),
					"dest_rel_key":      "source/exp.bin",
				},
			})
			require.NoError(t, mErr)
			args := []string{
				"--stdin",
				"--dest", "s3://dest-bucket/data/",
				"--checkpoint", filepath.Join(t.TempDir(), "exp.db"),
				"--dest-precheck", "head",
				"--s3-etag-semantics", "md5",
			}
			if execPath == reflowpkg.ExecutionPathCLIPool {
				args = append(args, poolRoute...)
			}
			stdout, err := runTransferReflowRawStdin(t, string(rawLine)+"\n", args...)
			require.Error(t, err, "--x-s3 directory bucket random ETags must never qualify even under --s3-etag-semantics=md5")
			require.NotContains(t, stdout, reflowpkg.WarningCodeDestPrecheckUnqualifiedETag)
			sums := decodeJSONLines[reflowpkg.SummaryRecord](t, stdout, reflowpkg.SummaryRecordType)
			require.Zero(t, int64Val(sums[0].Prechecks))
			require.Zero(t, int64Val(sums[0].PrecheckSkips))
		}
	})

	t.Run("overwrite-if-source-newer refuses equal-timestamp tie when destination Content-Length is omitted and redacts key", func(t *testing.T) {
		const (
			secretDestRel = "private-tenant/secret-key.xml"
			equalTS       = "2026-01-15T20:53:44Z"
			newerTS       = "2026-01-16T20:53:44Z"
		)
		equalTime := time.Date(2026, 1, 15, 20, 53, 44, 0, time.UTC)

		for _, execPath := range []string{reflowpkg.ExecutionPathEngine, reflowpkg.ExecutionPathCLIPool} {
			// 1. Equal timestamp + omitted destination Content-Length (SizeKnown=false) -> fails closed with collision.dest_size_unavailable!
			envTie := newPrecheckDualEnv(t)
			envTie.src.putFixture("source/in.xml", "new-body", "11111111111111111111111111111111", equalTime)
			envTie.dst.putFixture("data/"+secretDestRel, "old", "22222222222222222222222222222222", equalTime)
			envTie.dst.onHeadHook = func(key string, _ int) (*provider.ObjectMeta, error, bool) {
				if key == "data/"+secretDestRel {
					return &provider.ObjectMeta{
						ObjectSummary: provider.ObjectSummary{
							Key:          key,
							Size:         0,
							SizeKnown:    false,
							ETag:         "22222222222222222222222222222222",
							LastModified: equalTime,
						},
					}, nil, true
				}
				return nil, nil, false
			}

			sz := int64(len("new-body"))
			tieLine := reflowInputLineFull("source/in.xml", secretDestRel, "11111111111111111111111111111111", &sz, equalTS) + "\n"
			stdoutTie, errTie := envTie.runPath(t, execPath, tieLine, "--on-collision", "overwrite-if-source-newer")
			require.Error(t, errTie)
			recTie := soleTerminalReflowRecord(t, stdoutTie)
			require.Equal(t, "failed", recTie.Status)
			require.Equal(t, "collision.dest_size_unavailable", recTie.Reason)
			require.Equal(t, "old", string(envTie.dst.mustObject("data/"+secretDestRel)), "equal-timestamp unknown dest size must never overwrite")

			errEvent := requireRecord(t, stdoutTie, reflowpkg.ErrorEventType, "")
			var ev struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			}
			require.NoError(t, json.Unmarshal(errEvent.Data, &ev))
			require.Equal(t, "INVALID_INPUT", ev.Code)
			require.NotContains(t, ev.Message, secretDestRel, "rewritten destination key must not leak into free-text error message")
			for _, msg := range dumpReflowItemErrorMessages(t, envTie.checkpointPath) {
				require.NotContains(t, msg, secretDestRel)
			}

			// 2. Strictly newer source timestamp + omitted destination Content-Length -> still overwrites cleanly!
			envNewer := newPrecheckDualEnv(t)
			newerTime := time.Date(2026, 1, 16, 20, 53, 44, 0, time.UTC)
			envNewer.src.putFixture("source/in.xml", "new-body", "11111111111111111111111111111111", newerTime)
			envNewer.dst.putFixture("data/"+secretDestRel, "old", "22222222222222222222222222222222", equalTime)
			envNewer.dst.onHeadHook = func(key string, _ int) (*provider.ObjectMeta, error, bool) {
				if key == "data/"+secretDestRel {
					return &provider.ObjectMeta{
						ObjectSummary: provider.ObjectSummary{
							Key:          key,
							Size:         0,
							SizeKnown:    false,
							ETag:         "22222222222222222222222222222222",
							LastModified: equalTime,
						},
					}, nil, true
				}
				return nil, nil, false
			}
			newerLine := reflowInputLineFull("source/in.xml", secretDestRel, "11111111111111111111111111111111", &sz, newerTS) + "\n"
			stdoutNewer, errNewer := envNewer.runPath(t, execPath, newerLine, "--on-collision", "overwrite-if-source-newer")
			require.NoError(t, errNewer)
			recNewer := soleTerminalReflowRecord(t, stdoutNewer)
			require.Equal(t, "complete", recNewer.Status)
			require.Equal(t, "new-body", string(envNewer.dst.mustObject("data/"+secretDestRel)))
		}
	})

	t.Run("--resume-run binds S3ETagSemantics into checkpoint fingerprint", func(t *testing.T) {
		baseCfg := transferReflowCheckpointConfig{
			SourceURI:               "s3://source-bucket/source/",
			Dest:                    "s3://dest-bucket/data/",
			RewriteFrom:             "{dir}/{file}",
			RewriteTo:               "{dir}/{file}",
			Parallel:                2,
			CheckpointPath:          filepath.Join(t.TempDir(), "s3sem.db"),
			OnCollision:             reflowCollisionSkip,
			DestPrecheck:            reflowpkg.DestPrecheckHead,
			Provenance:              provenanceModeNone,
			ProvenanceSuffix:        provenanceSuffix,
			ProvenanceOnWriteError:  provenanceErrorWarn,
			MetadataPolicy:          metadataPolicyClear,
			MetadataOnMissingSource: metadataMissingSkip,
			MetadataSidecarSuffix:   providerfile.DefaultMetadataSidecarSuffix,
			Symlinks:                reflowSymlinkSkip,
			Hidden:                  reflowHiddenSkip,
			OnSourceFailure:         reflowSourceFailSkip,
		}
		fpAuto, err := checkpointFingerprint(baseCfg)
		require.NoError(t, err)
		cfgExplicitAuto := baseCfg
		cfgExplicitAuto.S3ETagSemantics = reflowpkg.S3ETagSemanticsRecordValue("auto")
		fpExplicitAuto, err := checkpointFingerprint(cfgExplicitAuto)
		require.NoError(t, err)
		require.Equal(t, fpAuto, fpExplicitAuto)

		cfgMD5 := baseCfg
		cfgMD5.S3ETagSemantics = reflowpkg.S3ETagSemanticsMD5
		fpMD5, err := checkpointFingerprint(cfgMD5)
		require.NoError(t, err)
		require.NotEqual(t, fpAuto, fpMD5)

		env := newPrecheckDualEnv(t)
		cfgMD5.CheckpointPath = env.checkpointPath
		fpMD5Env, err := checkpointFingerprint(cfgMD5)
		require.NoError(t, err)
		cfgAutoEnv := cfgMD5
		cfgAutoEnv.S3ETagSemantics = ""
		fpAutoEnv, err := checkpointFingerprint(cfgAutoEnv)
		require.NoError(t, err)

		ctx := context.Background()
		state, err := newReflowStateStore(ctx, reflowstate.Config{Path: env.checkpointPath})
		require.NoError(t, err)
		require.NoError(t, state.SetOperationCheckpointIdentity(ctx, operationTransferReflow, fpAutoEnv))
		require.NoError(t, state.Close())

		payload, err := json.Marshal(transferReflowCheckpointPayload{Config: cfgMD5})
		require.NoError(t, err)
		opStore, err := openDefaultOperationCheckpointStore(ctx)
		require.NoError(t, err)
		const mismatchRunID = "run_s3_etag_semantics_mismatch"
		require.NoError(t, opStore.WriteCheckpoint(ctx, opcheckpoint.Envelope{
			SchemaVersion:     opcheckpoint.SchemaVersion,
			Operation:         operationTransferReflow,
			RunID:             mismatchRunID,
			ConfigFingerprint: fpMD5Env,
			Status:            opcheckpoint.StatusFailedResumable,
			CreatedAt:         time.Now().UTC(),
			Payload:           payload,
		}))

		_, mismatchErr := runTransferReflowRawStdin(t, "", "--resume-run", mismatchRunID)
		require.Error(t, mismatchErr)
		require.ErrorIs(t, mismatchErr, opcheckpoint.ErrIdentityMismatch)
		require.Empty(t, env.dst.headCallsSnapshot())
	})
}
