package indexreader

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/indexsubstrate"
	"github.com/3leaps/gonimbus/pkg/indexstore"
)

func TestDurableQuery_WithinSegmentPrefixPruningStatsAndByteIdenticalOutput(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	rows := []indexsubstrate.CurrentObjectRow{
		durableRow("part-a/01.json", 10, "e1", base),
		durableRow("part-a/02.json", 20, "e2", base.Add(time.Minute)),
		durableRow("part-b/01.json", 30, "e3", base.Add(2*time.Minute)),
		durableRow("part-b/02.json", 40, "e4", base.Add(3*time.Minute)),
		durableRow("part-b/tomb.json", 50, "e5", base.Add(4*time.Minute)),
		durableRow("part-c/caf\u00e9/a.json", 60, "e6", base.Add(5*time.Minute)),
		durableRow("part-c/caf\u00ea/b.json", 70, "e7", base.Add(6*time.Minute)),
		durableRow("part-z/99.json", 80, "e8", base.Add(7*time.Minute)),
	}
	del := base.Add(4 * time.Minute)
	rows[4].DeletedAt = &del

	env := setupDurableTestEnv(t, rows)
	reader, err := ResolveIndexReader(ctx, env.opts, ResolveTarget{IndexSetID: env.indexSetID})
	require.NoError(t, err)
	defer func() { _ = reader.Close() }()

	// 1. Matching prefix inside the single segment: only matching-prefix rows
	// are examined; all other rows are counted in RowsPrefixPruned; segment is
	// still verified once.
	got, stats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "part-b/**",
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, "part-b/01.json", got[0].RelKey)
	require.Equal(t, "part-b/02.json", got[1].RelKey)
	require.EqualValues(t, 3, stats.Examined) // 2 active + 1 tombstone under part-b/
	require.EqualValues(t, 2, stats.Matched)
	require.EqualValues(t, 5, stats.RowsPrefixPruned)
	require.Zero(t, stats.RowsPrefixFallback)
	require.Equal(t, 1, stats.SegmentsWalked)
	require.Equal(t, 1, stats.SegmentsVerified)
	require.Zero(t, stats.SegmentsManifestPruned)

	// Confirm byte-identical JSON serialization against an unfiltered query filtered in-memory.
	all, _, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "**/part-b/**",
	})
	require.NoError(t, err)
	gotJSON, err := json.Marshal(got)
	require.NoError(t, err)
	allJSON, err := json.Marshal(all)
	require.NoError(t, err)
	require.Equal(t, string(allJSON), string(gotJSON))

	// 2. Multi-byte UTF-8 prefix differing only above ASCII.
	utf8Res, utf8Stats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "part-c/caf\u00ea/**",
	})
	require.NoError(t, err)
	require.Len(t, utf8Res, 1)
	require.Equal(t, "part-c/caf\u00ea/b.json", utf8Res[0].RelKey)
	require.EqualValues(t, 1, utf8Stats.Examined)
	require.EqualValues(t, 7, utf8Stats.RowsPrefixPruned)
	require.Zero(t, utf8Stats.RowsPrefixFallback)
	require.Equal(t, 1, utf8Stats.SegmentsVerified)

	// 3. In-range non-matching prefix: 0 examined, all 8 rows pruned, segment still verified.
	emptyRes, emptyStats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "part-b-missing/**",
	})
	require.NoError(t, err)
	require.Empty(t, emptyRes)
	require.Zero(t, emptyStats.Examined)
	require.EqualValues(t, 8, emptyStats.RowsPrefixPruned)
	require.Zero(t, emptyStats.RowsPrefixFallback)
	require.Equal(t, 1, emptyStats.SegmentsWalked)
	require.Equal(t, 1, emptyStats.SegmentsVerified)

	// 4. Limit stops early during prefix query and returns exact first match.
	limRes, limStats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "part-b/**",
		Limit:      1,
	})
	require.NoError(t, err)
	require.Len(t, limRes, 1)
	require.Equal(t, "part-b/01.json", limRes[0].RelKey)
	require.EqualValues(t, 1, limStats.Matched)
	require.Zero(t, limStats.RowsPrefixFallback)
	require.Equal(t, 1, limStats.SegmentsVerified)
}

func TestDurableQuery_PrefixFallbackCounterPropagates(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	rows := []indexsubstrate.CurrentObjectRow{
		durableRow("part-a/01.json", 10, "e1", base),
		durableRow("part-b/01.json", 20, "e2", base.Add(time.Minute)),
		durableRow("part-b/02.json", 30, "e3", base.Add(2*time.Minute)),
		durableRow("part-c/01.json", 40, "e4", base.Add(3*time.Minute)),
	}
	env := setupDurableTestEnv(t, rows)

	runDir := filepath.Join(env.opts.SegmentCacheRoot, env.indexSetID, "runs", "run_test_1")
	manifestPath := filepath.Join(runDir, "manifest.json")
	manifestBytes, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	var manifest indexsubstrate.InternalManifest
	require.NoError(t, json.Unmarshal(manifestBytes, &manifest))
	require.Len(t, manifest.Segments, 1)

	segPath := filepath.Join(runDir, manifest.Segments[0].Path)
	origFile, err := os.Open(segPath)
	require.NoError(t, err)
	origInfo, err := origFile.Stat()
	require.NoError(t, err)
	pf, err := parquet.OpenFile(origFile, origInfo.Size())
	require.NoError(t, err)

	// Read raw parquet rows in sorted order: [part-a/01, part-b/01, part-b/02, part-c/01].
	rawReader := parquet.NewReader(pf)
	rawRows := make([]parquet.Row, 4)
	n, err := rawReader.ReadRows(rawRows)
	if err != nil && err != io.EOF {
		require.NoError(t, err)
	}
	require.Equal(t, 4, n)
	cloned := make([]parquet.Row, n)
	for i := 0; i < n; i++ {
		cloned[i] = rawRows[i].Clone()
	}
	require.NoError(t, rawReader.Close())
	metaOpts := []parquet.WriterOption{pf.Schema()}
	for _, kv := range pf.Metadata().KeyValueMetadata {
		metaOpts = append(metaOpts, parquet.KeyValueMetadata(kv.Key, kv.Value))
	}
	require.NoError(t, origFile.Close())

	// Rewrite the segment in fragmented order: [part-a/01, part-b/01, part-c/01, part-b/02]
	// so querying "part-b/**" triggers the sequential row-group fallback.
	reordered := []parquet.Row{cloned[0], cloned[1], cloned[3], cloned[2]}
	outFile, err := os.Create(segPath)
	require.NoError(t, err)
	w := parquet.NewWriter(outFile, metaOpts...)
	written, err := w.WriteRows(reordered)
	require.NoError(t, err)
	require.Equal(t, 4, written)
	require.NoError(t, w.Close())
	require.NoError(t, outFile.Close())

	// Reseal segment digest + size in manifest and manifest_sha256 in complete.json.
	newInfo, err := os.Stat(segPath)
	require.NoError(t, err)
	newSegSHA, err := hashFileSHA256(segPath)
	require.NoError(t, err)
	manifest.Segments[0].Digest.Hex = newSegSHA
	manifest.Segments[0].SizeBytes = newInfo.Size()
	require.NoError(t, os.Remove(manifestPath))
	require.NoError(t, indexsubstrate.WriteInternalManifestFile(manifestPath, manifest))

	newManifestSHA, err := hashFileSHA256(manifestPath)
	require.NoError(t, err)
	completePath := filepath.Join(runDir, "complete.json")
	completeBytes, err := os.ReadFile(completePath)
	require.NoError(t, err)
	var complete map[string]any
	require.NoError(t, json.Unmarshal(completeBytes, &complete))
	complete["manifest_sha256"] = newManifestSHA
	writeJSON(t, completePath, complete)

	reader, err := ResolveIndexReader(ctx, env.opts, ResolveTarget{IndexSetID: env.indexSetID})
	require.NoError(t, err)
	defer func() { _ = reader.Close() }()

	got, stats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "part-b/**",
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, "part-b/01.json", got[0].RelKey)
	require.Equal(t, "part-b/02.json", got[1].RelKey)
	require.EqualValues(t, 2, stats.Examined)
	require.EqualValues(t, 2, stats.Matched)
	require.EqualValues(t, 2, stats.RowsPrefixPruned)
	require.EqualValues(t, 4, stats.RowsPrefixFallback)

	// Early stop via Limit on a fragmented row group still preserves the
	// decoded fallback row count.
	limGot, limStats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "part-b/**",
		Limit:      1,
	})
	require.NoError(t, err)
	require.Len(t, limGot, 1)
	require.Equal(t, "part-b/01.json", limGot[0].RelKey)
	require.EqualValues(t, 1, limStats.Matched)
	require.EqualValues(t, 4, limStats.RowsPrefixFallback)

	// Unfiltered query does not attempt prefix pruning, so fallback stays zero.
	all, allStats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
	})
	require.NoError(t, err)
	require.Len(t, all, 4)
	require.Zero(t, allStats.RowsPrefixPruned)
	require.Zero(t, allStats.RowsPrefixFallback)
}
