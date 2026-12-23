package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/providerdispatch"
	"github.com/3leaps/gonimbus/pkg/crawler"
	"github.com/3leaps/gonimbus/pkg/indexbuild"
	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/uri"
)

type diagScopeFakeProvider struct {
	prefixes    map[string][]*provider.ListCommonPrefixesResult
	prefixErrBy map[string]error
	objects     []provider.ObjectSummary
	listErrBy   map[string]error
	onPrefix    func()
	onList      func(prefix string)
	prefixIdx   map[string]int
}

func (p *diagScopeFakeProvider) ListCommonPrefixes(_ context.Context, opts provider.ListCommonPrefixesOptions) (*provider.ListCommonPrefixesResult, error) {
	if p.onPrefix != nil {
		p.onPrefix()
	}
	if err, ok := p.prefixErrBy[opts.Prefix]; ok {
		return nil, err
	}
	if p.prefixIdx == nil {
		p.prefixIdx = map[string]int{}
	}
	idx := p.prefixIdx[opts.Prefix]
	p.prefixIdx[opts.Prefix]++
	seq := p.prefixes[opts.Prefix]
	if idx < len(seq) {
		return seq[idx], nil
	}
	return &provider.ListCommonPrefixesResult{}, nil
}

func (p *diagScopeFakeProvider) List(_ context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	if p.onList != nil {
		p.onList(opts.Prefix)
	}
	if err, ok := p.listErrBy[opts.Prefix]; ok {
		return nil, err
	}
	var matched []provider.ObjectSummary
	for _, obj := range p.objects {
		if strings.HasPrefix(obj.Key, opts.Prefix) {
			matched = append(matched, obj)
		}
	}
	return &provider.ListResult{Objects: matched}, nil
}

func (p *diagScopeFakeProvider) Head(context.Context, string) (*provider.ObjectMeta, error) {
	return nil, provider.ErrNotFound
}

func (p *diagScopeFakeProvider) Close() error { return nil }

func writeDiscoverScopeManifest(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "discover-manifest.yaml")
	content := `version: "1.0"
connection:
  provider: s3
  bucket: synthetic-diag-bucket
  base_uri: s3://synthetic-diag-bucket/data/
identity:
  storage_provider: aws_s3
build:
  source: crawl
  scope:
    type: date_partitions
    discover:
      segments:
        - index: 0
    date:
      segment_index: 1
      format: "2006-01-02"
      range:
        after: "2026-04-01"
        before: "2026-04-02"
  match:
    includes: ["**"]
  crawl:
    concurrency: 2
`
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func TestIndexBuildReceiptDiagnostics_DiscoveryVsCrawlIsolationAndFormats(t *testing.T) {
	resetAppDataRootTestState(t)
	dataRoot := filepath.Join(t.TempDir(), "gonimbus-data")
	t.Setenv("GONIMBUS_DATA_DIR", dataRoot)

	base := time.Date(2026, 4, 1, 16, 0, 0, 0, time.UTC)
	objects := []provider.ObjectSummary{
		{Key: "data/site-a/2026-04-01/a.parquet", Size: 10, ETag: `"ea"`, LastModified: base, StorageClass: "STANDARD"},
		{Key: "data/site-b/2026-04-01/b.parquet", Size: 20, ETag: `"eb"`, LastModified: base, StorageClass: "STANDARD"},
	}
	manifestPath := writeDiscoverScopeManifest(t)

	runBuild := func(t *testing.T, format string, discoveryDelayMS, crawlDelayMS int64) (indexBuildResultRecord, string) {
		t.Helper()
		var mono atomic.Int64
		oldClock := indexBuildMonotonicNow
		indexBuildMonotonicNow = func() time.Duration {
			return time.Duration(mono.Add(int64(2 * time.Millisecond)))
		}
		t.Cleanup(func() { indexBuildMonotonicNow = oldClock })

		oldSource := newIndexBuildEngineSource
		newIndexBuildEngineSource = func(context.Context, *uri.ObjectURI, providerdispatch.SourceOptions) (provider.Provider, error) {
			return &diagScopeFakeProvider{
				prefixes: map[string][]*provider.ListCommonPrefixesResult{
					"data/": {
						{Prefixes: []string{"data/site-a/"}, IsTruncated: true, ContinuationToken: "p1"},
						{Prefixes: []string{"data/site-b/"}, IsTruncated: false},
					},
				},
				objects: objects,
				onPrefix: func() {
					mono.Add(discoveryDelayMS * int64(time.Millisecond))
				},
				onList: func(_ string) {
					mono.Add(crawlDelayMS * int64(time.Millisecond))
				},
			}, nil
		}
		t.Cleanup(func() { newIndexBuildEngineSource = oldSource })

		restore := withIndexBuildExperimentalEngineTestState(t)
		t.Cleanup(restore)
		indexBuildJobPath = manifestPath
		indexBuildFormat = format
		indexBuildJSON = true

		cmd := &cobra.Command{Use: "build"}
		cmd.SetContext(context.Background())
		var out strings.Builder
		cmd.SetOut(&out)
		require.NoError(t, runIndexBuild(cmd, nil))

		// For --format both, stdout has the compare report line followed by the build_result.v1 line.
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		receiptLine := lines[len(lines)-1]
		var rec indexBuildResultRecord
		require.NoError(t, json.Unmarshal([]byte(receiptLine), &rec))
		return rec, receiptLine
	}

	// Acceptance case 5: injected delay in prefix discovery lands ONLY in
	// prepare_discovery_ms and discovery.latency_ms without inflating crawler calls.
	recDisc, rawDisc := runBuild(t, "durable", 250, 10)
	require.Equal(t, "success", recDisc.Status)
	require.NotNil(t, recDisc.Diagnostics)
	require.NotNil(t, recDisc.Diagnostics.Phases.PrepareSetupMS)
	require.NotNil(t, recDisc.Diagnostics.Phases.PrepareDiscoveryMS)
	require.NotNil(t, recDisc.Diagnostics.Phases.CrawlMS)
	require.NotNil(t, recDisc.Diagnostics.Phases.JournalSealMS)
	require.NotNil(t, recDisc.Diagnostics.Phases.CompactAndPublishMS)
	require.Nil(t, recDisc.Diagnostics.Phases.VerifyMS, "durable build must omit verify_ms")
	require.NotNil(t, recDisc.Diagnostics.Phases.FinalizeMS)

	require.GreaterOrEqual(t, *recDisc.Diagnostics.Phases.PrepareDiscoveryMS, int64(500), "2x250ms discovery delay must land in prepare_discovery_ms")
	require.Less(t, *recDisc.Diagnostics.Phases.CrawlMS, int64(250), "discovery delay must not leak into crawl_ms")
	require.NotNil(t, recDisc.Diagnostics.Discovery)
	require.Equal(t, int64(2), recDisc.Diagnostics.Discovery.Calls)
	require.NotNil(t, recDisc.Diagnostics.Discovery.LatencyMS)
	require.GreaterOrEqual(t, recDisc.Diagnostics.Discovery.LatencyMS.Max, int64(250))
	require.NotNil(t, recDisc.Diagnostics.List)
	require.Equal(t, int64(2), recDisc.Diagnostics.List.Calls, "discovery ListCommonPrefixes calls must not inflate crawler list.calls")

	// Phase sum reconciles to elapsed_ms within rounding (at most 1ms per phase).
	sumDurable := *recDisc.Diagnostics.Phases.PrepareSetupMS +
		*recDisc.Diagnostics.Phases.PrepareDiscoveryMS +
		*recDisc.Diagnostics.Phases.CrawlMS +
		*recDisc.Diagnostics.Phases.JournalSealMS +
		*recDisc.Diagnostics.Phases.CompactAndPublishMS +
		*recDisc.Diagnostics.Phases.FinalizeMS
	require.InDelta(t, float64(recDisc.Diagnostics.ElapsedMS), float64(sumDurable), 6.0)

	// Now inject extra delay in crawler List only: elapsed_ms and crawl_ms rise,
	// while prepare_discovery_ms and discovery.calls remain unchanged.
	recCrawl, _ := runBuild(t, "durable", 250, 350)
	require.Greater(t, *recCrawl.Diagnostics.Phases.CrawlMS, *recDisc.Diagnostics.Phases.CrawlMS+300)
	require.InDelta(t, float64(*recDisc.Diagnostics.Phases.PrepareDiscoveryMS), float64(*recCrawl.Diagnostics.Phases.PrepareDiscoveryMS), 10.0)
	require.Equal(t, int64(2), recCrawl.Diagnostics.Discovery.Calls)
	require.Equal(t, int64(2), recCrawl.Diagnostics.List.Calls)
	require.GreaterOrEqual(t, recCrawl.Diagnostics.List.LatencyMS.Max, int64(350))

	// Acceptance case 6: old receipt reader (without Diagnostics field) parses cleanly,
	// receipt stays a single stdout line under 1 MiB with schema_version 1.0.0 and
	// no reserved verification key on durable/sqlite, and diagnostics JSON carries
	// zero bucket/prefix/key/provider strings.
	require.Equal(t, "1.0.0", recDisc.SchemaVersion)
	require.NotContains(t, rawDisc, "\n")
	require.Less(t, len(rawDisc), 1<<20)
	var rawFields map[string]any
	require.NoError(t, json.Unmarshal([]byte(rawDisc), &rawFields))
	require.Contains(t, rawFields, "diagnostics")
	require.NotContains(t, rawFields, "verification")

	// Pin zero-valued counters on the wire ("zero means measured and none"):
	// raw JSON keys must be present even when throttled_calls is 0.
	diagMap, ok := rawFields["diagnostics"].(map[string]any)
	require.True(t, ok)
	listMap, ok := diagMap["list"].(map[string]any)
	require.True(t, ok)
	require.Contains(t, listMap, "calls")
	require.Contains(t, listMap, "throttled_calls")
	require.Contains(t, listMap, "peak_in_flight")
	require.Contains(t, listMap, "in_flight_ms")
	discMap, ok := diagMap["discovery"].(map[string]any)
	require.True(t, ok)
	require.Contains(t, discMap, "calls")
	require.Contains(t, discMap, "throttled_calls")

	type legacyReceipt struct {
		Type          string `json:"type"`
		SchemaVersion string `json:"schema_version"`
		Status        string `json:"status"`
		IndexSetID    string `json:"index_set_id"`
		RunID         string `json:"run_id"`
	}
	var oldRec legacyReceipt
	require.NoError(t, json.Unmarshal([]byte(rawDisc), &oldRec))
	require.Equal(t, indexBuildResultType, oldRec.Type)
	require.Equal(t, "1.0.0", oldRec.SchemaVersion)
	require.Equal(t, "success", oldRec.Status)

	diagBytes, err := json.Marshal(recDisc.Diagnostics)
	require.NoError(t, err)
	diagText := string(diagBytes)
	require.NotContains(t, diagText, "synthetic-diag-bucket")
	require.NotContains(t, diagText, "site-a")
	require.NotContains(t, diagText, "s3://")

	// Published durable manifest must remain untouched (no timing or diagnostics fields).
	manifestCount := 0
	require.NoError(t, filepath.WalkDir(dataRoot, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || d.Name() != "manifest.json" {
			return nil
		}
		manifestCount++
		b, readErr := os.ReadFile(path)
		require.NoError(t, readErr)
		text := string(b)
		require.NotContains(t, text, `"diagnostics"`)
		require.NotContains(t, text, `"elapsed_ms"`)
		require.NotContains(t, text, `"prepare_discovery_ms"`)
		return nil
	}))
	require.GreaterOrEqual(t, manifestCount, 1, "expected at least one published durable manifest.json")

	// Acceptance case 3: --format both includes verify_ms and reconciles to elapsed_ms.
	recBoth, _ := runBuild(t, "both", 50, 20)
	require.Equal(t, "success", recBoth.Status)
	require.NotNil(t, recBoth.Diagnostics)
	require.NotNil(t, recBoth.Diagnostics.Phases.VerifyMS, "both format must report verify_ms")
	sumBoth := *recBoth.Diagnostics.Phases.PrepareSetupMS +
		*recBoth.Diagnostics.Phases.PrepareDiscoveryMS +
		*recBoth.Diagnostics.Phases.CrawlMS +
		*recBoth.Diagnostics.Phases.JournalSealMS +
		*recBoth.Diagnostics.Phases.CompactAndPublishMS +
		*recBoth.Diagnostics.Phases.VerifyMS +
		*recBoth.Diagnostics.Phases.FinalizeMS
	require.InDelta(t, float64(recBoth.Diagnostics.ElapsedMS), float64(sumBoth), 7.0)

	// Acceptance case 3 & 5: --format sqlite omits durable/verify phases,
	// reconciles, isolates injected discovery vs crawl delays, and reports
	// concurrency_limit.
	recSQLite, _ := runBuild(t, "sqlite", 250, 120)
	require.Equal(t, "success", recSQLite.Status)
	require.NotNil(t, recSQLite.Diagnostics)
	require.Nil(t, recSQLite.Diagnostics.Phases.JournalSealMS)
	require.Nil(t, recSQLite.Diagnostics.Phases.CompactAndPublishMS)
	require.Nil(t, recSQLite.Diagnostics.Phases.VerifyMS)
	require.GreaterOrEqual(t, *recSQLite.Diagnostics.Phases.PrepareDiscoveryMS, int64(500), "SQLite discovery delay must land in prepare_discovery_ms")
	require.Less(t, *recSQLite.Diagnostics.Phases.PrepareSetupMS, int64(250), "SQLite discovery delay must not leak into prepare_setup_ms")
	require.GreaterOrEqual(t, *recSQLite.Diagnostics.Phases.CrawlMS, int64(200), "SQLite crawl delay must land in crawl_ms")
	sumSQLite := *recSQLite.Diagnostics.Phases.PrepareSetupMS +
		*recSQLite.Diagnostics.Phases.PrepareDiscoveryMS +
		*recSQLite.Diagnostics.Phases.CrawlMS +
		*recSQLite.Diagnostics.Phases.FinalizeMS
	require.InDelta(t, float64(recSQLite.Diagnostics.ElapsedMS), float64(sumSQLite), 4.0)
	require.Equal(t, int64(2), recSQLite.Diagnostics.Discovery.Calls)
	require.Equal(t, int64(2), recSQLite.Diagnostics.List.Calls)
	require.NotNil(t, recSQLite.Diagnostics.List.ConcurrencyLimit)
	require.Equal(t, 2, *recSQLite.Diagnostics.List.ConcurrencyLimit)
}

func TestIndexBuildReceiptDiagnostics_SQLitePartialThrottleAndDurableFailureUnchanged(t *testing.T) {
	resetAppDataRootTestState(t)
	dataRoot := filepath.Join(t.TempDir(), "gonimbus-data")
	t.Setenv("GONIMBUS_DATA_DIR", dataRoot)

	base := time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)
	manifestPath := writeScopedPrefixManifest(t, []string{"site-a/", "site-b/"})

	// SQLite partial run with one throttled prefix: preserves exit 0 + partial
	// receipt and reports list.throttled_calls == 1 with zero added retries.
	oldSource := newIndexBuildEngineSource
	newIndexBuildEngineSource = func(context.Context, *uri.ObjectURI, providerdispatch.SourceOptions) (provider.Provider, error) {
		return &diagScopeFakeProvider{
			objects: []provider.ObjectSummary{
				{Key: "data/site-a/ok.txt", Size: 10, ETag: `"e1"`, LastModified: base, StorageClass: "STANDARD"},
			},
			listErrBy: map[string]error{
				"data/site-b/": &provider.ProviderError{Op: "List", Provider: provider.ProviderS3, Err: provider.ErrThrottled},
			},
		}, nil
	}
	t.Cleanup(func() { newIndexBuildEngineSource = oldSource })

	restore := withIndexBuildExperimentalEngineTestState(t)
	t.Cleanup(restore)
	indexBuildJobPath = manifestPath
	indexBuildFormat = "sqlite"
	indexBuildJSON = true

	cmdSQLite := &cobra.Command{Use: "build"}
	cmdSQLite.SetContext(context.Background())
	var outSQLite strings.Builder
	cmdSQLite.SetOut(&outSQLite)
	require.NoError(t, runIndexBuild(cmdSQLite, nil))

	var partialRec indexBuildResultRecord
	require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(outSQLite.String())), &partialRec))
	require.Equal(t, "partial", partialRec.Status)
	require.NotNil(t, partialRec.Diagnostics)
	require.Nil(t, partialRec.Diagnostics.Discovery, "prefix_list scope must omit discovery stats")
	require.NotNil(t, partialRec.Diagnostics.List)
	require.Equal(t, int64(2), partialRec.Diagnostics.List.Calls)
	require.Equal(t, int64(1), partialRec.Diagnostics.List.ThrottledCalls)

	// Durable build with the same returned throttle still fails publication and emits no receipt.
	restore()
	indexBuildJobPath = manifestPath
	indexBuildFormat = "durable"
	indexBuildJSON = true
	cmdDur := &cobra.Command{Use: "build"}
	cmdDur.SetContext(context.Background())
	var outDur strings.Builder
	cmdDur.SetOut(&outDur)
	require.Error(t, runIndexBuild(cmdDur, nil))
	require.Empty(t, strings.TrimSpace(outDur.String()), "failed durable build must emit no receipt")
}

func TestIndexBuildTimeline_BackwardClockStepNeverNegative(t *testing.T) {
	// Even if a synthetic clock steps backward, clampedDuration keeps elapsed_ms
	// and all phases non-negative. In production, DefaultMonotonicNow uses
	// time.Since(origin) which is backed by Go's monotonic clock and immune to
	// wall-clock steps.
	ticks := []time.Duration{
		500 * time.Millisecond, // start
		300 * time.Millisecond, // discovery start (stepped backward)
		200 * time.Millisecond, // discovery end
		100 * time.Millisecond, // crawl start
		50 * time.Millisecond,  // crawl end
		10 * time.Millisecond,  // finalize
	}
	idx := 0
	clock := func() time.Duration {
		if idx >= len(ticks) {
			return ticks[len(ticks)-1]
		}
		v := ticks[idx]
		idx++
		return v
	}

	tl := newIndexBuildTimeline(clock)
	tl.beginDiscovery(false)
	tl.endDiscovery()
	tl.beginSQLiteCrawl()
	tl.endSQLiteCrawl(tl.discoveryStats.Snapshot())
	rec := tl.finalize("sqlite")
	require.NotNil(t, rec)
	require.GreaterOrEqual(t, rec.ElapsedMS, int64(0))
	require.GreaterOrEqual(t, *rec.Phases.PrepareSetupMS, int64(0))
	require.GreaterOrEqual(t, *rec.Phases.PrepareDiscoveryMS, int64(0))
	require.GreaterOrEqual(t, *rec.Phases.CrawlMS, int64(0))
	require.GreaterOrEqual(t, *rec.Phases.FinalizeMS, int64(0))
}

func TestIndexBuildReceiptDiagnostics_NoDiagnosticsOptOutAndNonJSONBypass(t *testing.T) {
	base := time.Date(2026, 4, 1, 16, 0, 0, 0, time.UTC)
	objects := []provider.ObjectSummary{
		{Key: "data/site-a/2026-04-01/a.parquet", Size: 10, ETag: `"ea"`, LastModified: base, StorageClass: "STANDARD"},
	}
	manifestPath := writeDiscoverScopeManifest(t)

	modes := []struct {
		name          string
		jsonOut       bool
		noDiagnostics bool
	}{
		{name: "json_no_diagnostics", jsonOut: true, noDiagnostics: true},
		{name: "human_no_json", jsonOut: false, noDiagnostics: false},
	}

	for _, mode := range modes {
		for _, format := range []string{"durable", "both", "sqlite"} {
			t.Run(mode.name+"/"+format, func(t *testing.T) {
				resetAppDataRootTestState(t)
				t.Setenv("GONIMBUS_DATA_DIR", filepath.Join(t.TempDir(), "gonimbus-data"))
				var monoReads atomic.Int64
				oldClock := indexBuildMonotonicNow
				indexBuildMonotonicNow = func() time.Duration {
					monoReads.Add(1)
					return time.Second
				}
				t.Cleanup(func() { indexBuildMonotonicNow = oldClock })

				var engineCalled atomic.Bool
				var engineCollectFlag atomic.Bool
				var engineNonNilDiag atomic.Bool
				oldEngine := runIndexBuildEngine
				runIndexBuildEngine = func(ctx context.Context, cfg indexbuild.Config) (indexbuild.Summary, error) {
					engineCalled.Store(true)
					if cfg.CollectDiagnostics {
						engineCollectFlag.Store(true)
					}
					sum, err := oldEngine(ctx, cfg)
					if sum.Diagnostics != nil {
						engineNonNilDiag.Store(true)
					}
					return sum, err
				}
				t.Cleanup(func() { runIndexBuildEngine = oldEngine })

				oldSource := newIndexBuildEngineSource
				newIndexBuildEngineSource = func(context.Context, *uri.ObjectURI, providerdispatch.SourceOptions) (provider.Provider, error) {
					return &diagScopeFakeProvider{
						prefixes: map[string][]*provider.ListCommonPrefixesResult{
							"data/": {{Prefixes: []string{"data/site-a/"}, IsTruncated: false}},
						},
						objects: objects,
					}, nil
				}
				t.Cleanup(func() { newIndexBuildEngineSource = oldSource })

				restore := withIndexBuildExperimentalEngineTestState(t)
				t.Cleanup(restore)
				indexBuildJobPath = manifestPath
				indexBuildFormat = format
				indexBuildJSON = mode.jsonOut
				indexBuildNoDiagnostics = mode.noDiagnostics

				cmd := &cobra.Command{Use: "build"}
				cmd.SetContext(context.Background())
				var out strings.Builder
				cmd.SetOut(&out)
				require.NoError(t, runIndexBuild(cmd, nil))

				require.Equal(t, int64(0), monoReads.Load(), "disabled diagnostics must never read monotonic clock")
				if format == "durable" || format == "both" {
					require.True(t, engineCalled.Load())
					require.False(t, engineCollectFlag.Load(), "engine CollectDiagnostics must be false when diagnostics are disabled")
					require.False(t, engineNonNilDiag.Load(), "engine Summary.Diagnostics must be nil when diagnostics are disabled")
				}

				if mode.jsonOut {
					lines := strings.Split(strings.TrimSpace(out.String()), "\n")
					if format != "both" {
						require.Len(t, lines, 1, "durable and sqlite receipts must be a single stdout line")
					}
					receiptLine := lines[len(lines)-1]
					var rawFields map[string]any
					require.NoError(t, json.Unmarshal([]byte(receiptLine), &rawFields))
					require.NotContains(t, rawFields, "diagnostics", "--no-diagnostics must omit diagnostics from receipt")
					require.Equal(t, "1.0.0", rawFields["schema_version"])
					require.Equal(t, "success", rawFields["status"])
					if format != "both" {
						require.NotContains(t, rawFields, "verification")
					}
				} else if format != "both" {
					require.Empty(t, strings.TrimSpace(out.String()), "non-JSON build must not emit receipt on stdout")
				}
			})
		}
	}
}

func TestIndexBuildReceiptDiagnostics_DatePartitionsSegmentZeroOmitsDiscovery(t *testing.T) {
	resetAppDataRootTestState(t)
	dataRoot := filepath.Join(t.TempDir(), "gonimbus-data")
	t.Setenv("GONIMBUS_DATA_DIR", dataRoot)

	// date_partitions with date.segment_index=0 requires the PrefixLister
	// capability in scope.RequiresPrefixLister, yet scope.Compile performs zero
	// ListCommonPrefixes calls. The receipt must omit discovery rather than
	// emitting discovery.calls=0.
	manifestPath := filepath.Join(t.TempDir(), "date-seg0-manifest.yaml")
	content := `version: "1.0"
connection:
  provider: s3
  bucket: synthetic-diag-bucket
  base_uri: s3://synthetic-diag-bucket/data/
identity:
  storage_provider: aws_s3
build:
  source: crawl
  scope:
    type: date_partitions
    date:
      segment_index: 0
      format: "2006-01-02"
      range:
        after: "2026-04-01"
        before: "2026-04-02"
  match:
    includes: ["**"]
  crawl:
    concurrency: 1
`
	require.NoError(t, os.WriteFile(manifestPath, []byte(content), 0o600))

	base := time.Date(2026, 4, 1, 16, 0, 0, 0, time.UTC)
	objects := []provider.ObjectSummary{
		{Key: "data/2026-04-01/a.parquet", Size: 10, ETag: `"ea"`, LastModified: base, StorageClass: "STANDARD"},
	}

	for _, format := range []string{"durable", "both", "sqlite"} {
		t.Run(format, func(t *testing.T) {
			var prefixCalls atomic.Int64
			oldSource := newIndexBuildEngineSource
			newIndexBuildEngineSource = func(context.Context, *uri.ObjectURI, providerdispatch.SourceOptions) (provider.Provider, error) {
				return &diagScopeFakeProvider{
					objects: objects,
					onPrefix: func() {
						prefixCalls.Add(1)
					},
				}, nil
			}
			t.Cleanup(func() { newIndexBuildEngineSource = oldSource })

			restore := withIndexBuildExperimentalEngineTestState(t)
			t.Cleanup(restore)
			indexBuildJobPath = manifestPath
			indexBuildFormat = format
			indexBuildJSON = true

			cmd := &cobra.Command{Use: "build"}
			cmd.SetContext(context.Background())
			var out strings.Builder
			cmd.SetOut(&out)
			require.NoError(t, runIndexBuild(cmd, nil))

			require.Equal(t, int64(0), prefixCalls.Load(), "segment_index=0 date_partitions must not invoke ListCommonPrefixes")
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			receiptLine := lines[len(lines)-1]
			var rec indexBuildResultRecord
			require.NoError(t, json.Unmarshal([]byte(receiptLine), &rec))
			require.Equal(t, "success", rec.Status)
			require.NotNil(t, rec.Diagnostics)
			require.Nil(t, rec.Diagnostics.Discovery, "discovery must be omitted when zero ListCommonPrefixes calls occurred")
			require.NotContains(t, receiptLine, `"discovery"`)
			require.NotNil(t, rec.Diagnostics.List)
			require.Equal(t, int64(1), rec.Diagnostics.List.Calls)
		})
	}
}

func TestIndexBuildReceiptDiagnostics_DiscoveryErrorPassThroughAndThrottleCount(t *testing.T) {
	manifestPath := writeDiscoverScopeManifest(t)
	discErr := errors.New("synthetic prefix listing failure")

	for _, noDiag := range []bool{false, true} {
		name := "diagnostics_on"
		if noDiag {
			name = "diagnostics_off"
		}
		t.Run(name, func(t *testing.T) {
			resetAppDataRootTestState(t)
			t.Setenv("GONIMBUS_DATA_DIR", filepath.Join(t.TempDir(), "gonimbus-data"))

			oldSource := newIndexBuildEngineSource
			newIndexBuildEngineSource = func(context.Context, *uri.ObjectURI, providerdispatch.SourceOptions) (provider.Provider, error) {
				return &diagScopeFakeProvider{
					prefixErrBy: map[string]error{"data/": discErr},
				}, nil
			}
			t.Cleanup(func() { newIndexBuildEngineSource = oldSource })

			restore := withIndexBuildExperimentalEngineTestState(t)
			t.Cleanup(restore)
			indexBuildJobPath = manifestPath
			indexBuildFormat = "durable"
			indexBuildJSON = true
			indexBuildNoDiagnostics = noDiag

			cmd := &cobra.Command{Use: "build"}
			cmd.SetContext(context.Background())
			var out strings.Builder
			cmd.SetOut(&out)
			err := runIndexBuild(cmd, nil)
			require.Error(t, err, "ListCommonPrefixes error must fail build identically with diagnostics on or off")
			require.ErrorIs(t, err, discErr)
			require.Empty(t, strings.TrimSpace(out.String()))
		})
	}

	// Pin observingPrefixLister throttle counting and error pass-through directly.
	throttledErr := &provider.ProviderError{Op: "ListCommonPrefixes", Provider: provider.ProviderS3, Err: provider.ErrThrottled}
	col := crawler.NewListStatsCollector(0, nil)
	wrapped := &observingPrefixLister{
		inner: &diagScopeFakeProvider{prefixErrBy: map[string]error{"data/": throttledErr}},
		stats: col,
	}
	_, err := wrapped.ListCommonPrefixes(context.Background(), provider.ListCommonPrefixesOptions{Prefix: "data/"})
	require.ErrorIs(t, err, throttledErr)
	rec := toDiscoveryStatsRecord(col)
	require.NotNil(t, rec)
	require.Equal(t, int64(1), rec.Calls)
	require.Equal(t, int64(1), rec.ThrottledCalls)
	require.NotNil(t, rec.LatencyMS)
}

func TestIndexBuildReceiptDiagnostics_SQLitePreservesConcurrencyAndRateLimit(t *testing.T) {
	base := time.Date(2026, 4, 1, 16, 0, 0, 0, time.UTC)

	t.Run("concurrency_preserved", func(t *testing.T) {
		resetAppDataRootTestState(t)
		t.Setenv("GONIMBUS_DATA_DIR", filepath.Join(t.TempDir(), "gonimbus-data"))

		manifestPath := filepath.Join(t.TempDir(), "sqlite-conc.yaml")
		require.NoError(t, os.WriteFile(manifestPath, []byte(`version: "1.0"
connection:
  provider: s3
  bucket: synthetic-diag-bucket
  base_uri: s3://synthetic-diag-bucket/data/
identity:
  storage_provider: aws_s3
build:
  source: crawl
  scope:
    type: prefix_list
    prefixes:
      - "site-a/"
      - "site-b/"
  match:
    includes: ["**"]
  crawl:
    concurrency: 2
`), 0o600))

		// Barrier requires both prefixes to be in flight simultaneously.
		// If diagnostics-on collapsed budget concurrency to 1, this barrier times out.
		bothStarted := make(chan struct{})
		var inFlight atomic.Int32
		var reachedTwo atomic.Bool
		var release sync.Once
		oldSource := newIndexBuildEngineSource
		newIndexBuildEngineSource = func(context.Context, *uri.ObjectURI, providerdispatch.SourceOptions) (provider.Provider, error) {
			return &diagScopeFakeProvider{
				objects: []provider.ObjectSummary{
					{Key: "data/site-a/a.txt", Size: 10, ETag: `"ea"`, LastModified: base, StorageClass: "STANDARD"},
					{Key: "data/site-b/b.txt", Size: 20, ETag: `"eb"`, LastModified: base, StorageClass: "STANDARD"},
				},
				onList: func(_ string) {
					if inFlight.Add(1) == 2 {
						reachedTwo.Store(true)
						release.Do(func() { close(bothStarted) })
					}
					select {
					case <-bothStarted:
					case <-time.After(1 * time.Second):
					}
					inFlight.Add(-1)
				},
			}, nil
		}
		t.Cleanup(func() { newIndexBuildEngineSource = oldSource })

		restore := withIndexBuildExperimentalEngineTestState(t)
		t.Cleanup(restore)
		indexBuildJobPath = manifestPath
		indexBuildFormat = "sqlite"
		indexBuildJSON = true

		cmd := &cobra.Command{Use: "build"}
		cmd.SetContext(context.Background())
		var out strings.Builder
		cmd.SetOut(&out)
		require.NoError(t, runIndexBuild(cmd, nil))

		require.True(t, reachedTwo.Load(), "SQLite build with concurrency=2 and diagnostics on must overlap two List calls")
		var rec indexBuildResultRecord
		require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(out.String())), &rec))
		require.NotNil(t, rec.Diagnostics)
		require.NotNil(t, rec.Diagnostics.List)
		require.NotNil(t, rec.Diagnostics.List.ConcurrencyLimit)
		require.Equal(t, 2, *rec.Diagnostics.List.ConcurrencyLimit)
		require.Equal(t, 2, rec.Diagnostics.List.PeakInFlight)
	})

	t.Run("rate_limit_preserved", func(t *testing.T) {
		resetAppDataRootTestState(t)
		t.Setenv("GONIMBUS_DATA_DIR", filepath.Join(t.TempDir(), "gonimbus-data"))

		manifestPath := filepath.Join(t.TempDir(), "sqlite-rl.yaml")
		require.NoError(t, os.WriteFile(manifestPath, []byte(`version: "1.0"
connection:
  provider: s3
  bucket: synthetic-diag-bucket
  base_uri: s3://synthetic-diag-bucket/data/
identity:
  storage_provider: aws_s3
build:
  source: crawl
  scope:
    type: prefix_list
    prefixes:
      - "site-a/"
      - "site-b/"
  match:
    includes: ["**"]
  crawl:
    concurrency: 1
    rate_limit: 20
`), 0o600))

		var mu sync.Mutex
		var callTimes []time.Time
		oldSource := newIndexBuildEngineSource
		newIndexBuildEngineSource = func(context.Context, *uri.ObjectURI, providerdispatch.SourceOptions) (provider.Provider, error) {
			return &diagScopeFakeProvider{
				objects: []provider.ObjectSummary{
					{Key: "data/site-a/a.txt", Size: 10, ETag: `"ea"`, LastModified: base, StorageClass: "STANDARD"},
					{Key: "data/site-b/b.txt", Size: 20, ETag: `"eb"`, LastModified: base, StorageClass: "STANDARD"},
				},
				onList: func(_ string) {
					mu.Lock()
					callTimes = append(callTimes, time.Now())
					mu.Unlock()
				},
			}, nil
		}
		t.Cleanup(func() { newIndexBuildEngineSource = oldSource })

		restore := withIndexBuildExperimentalEngineTestState(t)
		t.Cleanup(restore)
		indexBuildJobPath = manifestPath
		indexBuildFormat = "sqlite"
		indexBuildJSON = true

		cmd := &cobra.Command{Use: "build"}
		cmd.SetContext(context.Background())
		var out strings.Builder
		cmd.SetOut(&out)
		require.NoError(t, runIndexBuild(cmd, nil))
		require.Len(t, callTimes, 2, "expected 2 sequential List calls")
		require.GreaterOrEqual(t, callTimes[1].Sub(callTimes[0]), 35*time.Millisecond, "SQLite build with rate_limit=20 and diagnostics on must space List calls")
	})
}

func TestIndexBuildReceiptDiagnostics_ZeroCountersOnWireAndExactPhaseAttribution(t *testing.T) {
	// Pin zero-valued counters on the JSON wire ("zero means measured and none"):
	// calls, throttled_calls, peak_in_flight, and in_flight_ms must remain
	// present as explicit keys even when all four are 0.
	zeroList := toListStatsRecord(&crawler.ListStats{})
	rawListBytes, err := json.Marshal(zeroList)
	require.NoError(t, err)
	var zeroMap map[string]any
	require.NoError(t, json.Unmarshal(rawListBytes, &zeroMap))
	for _, key := range []string{"calls", "throttled_calls", "peak_in_flight", "in_flight_ms"} {
		val, present := zeroMap[key]
		require.True(t, present, "zero-valued key %q must be present on wire (never omitempty)", key)
		require.Equal(t, float64(0), val)
	}
	require.NotContains(t, zeroMap, "latency_ms", "zero calls must omit latency_ms")
	require.NotContains(t, zeroMap, "concurrency_limit", "nil concurrency_limit must be omitted")

	// Exact command-level phase attribution with large distinct offsets for
	// setup, discovery, crawl, journal_seal, compact_and_publish, verify, and
	// finalize, directly asserting elapsed_ms against the injected monotonic clock.
	var now atomic.Int64
	clock := func() time.Duration { return time.Duration(now.Load()) }
	now.Store(int64(100 * time.Millisecond)) // tStart = 100ms
	tl := newIndexBuildTimeline(clock)

	now.Store(int64(250 * time.Millisecond)) // setup part 1 = 150ms
	tl.beginDiscovery(false)
	now.Store(int64(550 * time.Millisecond)) // discovery = 300ms
	tl.endDiscovery()

	// Engine marks: setup part 2 = [550..700] = 150ms (total setup = 300ms),
	// crawl = [700..1200] = 500ms, journal_seal = [1200..1550] = 350ms,
	// compact_and_publish = [1550..2150] = 600ms.
	tl.recordEngineDiagnostics(&indexbuild.BuildDiagnostics{
		Elapsed: 1450 * time.Millisecond,
		Marks: indexbuild.PhaseMarks{
			Start:        600 * time.Millisecond,
			CrawlStart:   700 * time.Millisecond,
			CrawlEnd:     1200 * time.Millisecond,
			SealEnd:      1550 * time.Millisecond,
			PublishStart: 1550 * time.Millisecond,
			End:          2150 * time.Millisecond,
		},
		List: &crawler.ListStats{Calls: 0},
	})

	now.Store(int64(2650 * time.Millisecond)) // verify = [2150..2650] = 500ms
	tl.recordVerifyEnd()

	now.Store(int64(2950 * time.Millisecond)) // finalize = [2650..2950] = 300ms; elapsed = [100..2950] = 2850ms
	recBoth := tl.finalize("both")
	require.NotNil(t, recBoth)
	require.Equal(t, int64(2850), recBoth.ElapsedMS)
	require.Equal(t, int64(300), *recBoth.Phases.PrepareSetupMS)
	require.Equal(t, int64(300), *recBoth.Phases.PrepareDiscoveryMS)
	require.Equal(t, int64(500), *recBoth.Phases.CrawlMS)
	require.Equal(t, int64(350), *recBoth.Phases.JournalSealMS)
	require.Equal(t, int64(600), *recBoth.Phases.CompactAndPublishMS)
	require.Equal(t, int64(500), *recBoth.Phases.VerifyMS)
	require.Equal(t, int64(300), *recBoth.Phases.FinalizeMS)

	// On durable format, [2150..2950] = 800ms belongs to finalize_ms and verify_ms is nil.
	recDurable := tl.finalize("durable")
	require.NotNil(t, recDurable)
	require.Equal(t, int64(2850), recDurable.ElapsedMS)
	require.Nil(t, recDurable.Phases.VerifyMS)
	require.Equal(t, int64(350), *recDurable.Phases.JournalSealMS)
	require.Equal(t, int64(600), *recDurable.Phases.CompactAndPublishMS)
	require.Equal(t, int64(800), *recDurable.Phases.FinalizeMS)
}
