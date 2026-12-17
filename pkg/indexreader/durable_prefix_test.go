package indexreader

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/indexsubstrate"
	"github.com/3leaps/gonimbus/pkg/indexstore"
)

func TestDurableQuery_WithinSegmentPrefixPruningStatsAndByteIdenticalOutput(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	rows := []indexsubstrate.CurrentObjectRow{
		durableRow("alpha/01.json", 10, "e1", base),
		durableRow("alpha/02.json", 20, "e2", base.Add(time.Minute)),
		durableRow("bravo/01.json", 30, "e3", base.Add(2*time.Minute)),
		durableRow("bravo/02.json", 40, "e4", base.Add(3*time.Minute)),
		durableRow("bravo/tomb.json", 50, "e5", base.Add(4*time.Minute)),
		durableRow("charlie/caf\u00e9/a.json", 60, "e6", base.Add(5*time.Minute)),
		durableRow("charlie/caf\u00ea/b.json", 70, "e7", base.Add(6*time.Minute)),
		durableRow("omega/99.json", 80, "e8", base.Add(7*time.Minute)),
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
		Pattern:    "bravo/**",
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, "bravo/01.json", got[0].RelKey)
	require.Equal(t, "bravo/02.json", got[1].RelKey)
	require.EqualValues(t, 3, stats.Examined) // 2 active + 1 tombstone under bravo/
	require.EqualValues(t, 2, stats.Matched)
	require.EqualValues(t, 5, stats.RowsPrefixPruned)
	require.Equal(t, 1, stats.SegmentsWalked)
	require.Equal(t, 1, stats.SegmentsVerified)
	require.Zero(t, stats.SegmentsManifestPruned)

	// Confirm byte-identical JSON serialization against an unfiltered query filtered in-memory.
	all, _, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "**/bravo/**",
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
		Pattern:    "charlie/caf\u00ea/**",
	})
	require.NoError(t, err)
	require.Len(t, utf8Res, 1)
	require.Equal(t, "charlie/caf\u00ea/b.json", utf8Res[0].RelKey)
	require.EqualValues(t, 1, utf8Stats.Examined)
	require.EqualValues(t, 7, utf8Stats.RowsPrefixPruned)
	require.Equal(t, 1, utf8Stats.SegmentsVerified)

	// 3. In-range non-matching prefix: 0 examined, all 8 rows pruned, segment still verified.
	emptyRes, emptyStats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "bravo-missing/**",
	})
	require.NoError(t, err)
	require.Empty(t, emptyRes)
	require.Zero(t, emptyStats.Examined)
	require.EqualValues(t, 8, emptyStats.RowsPrefixPruned)
	require.Equal(t, 1, emptyStats.SegmentsWalked)
	require.Equal(t, 1, emptyStats.SegmentsVerified)

	// 4. Limit stops early during prefix query and returns exact first match.
	limRes, limStats, err := reader.QueryObjects(ctx, indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "bravo/**",
		Limit:      1,
	})
	require.NoError(t, err)
	require.Len(t, limRes, 1)
	require.Equal(t, "bravo/01.json", limRes[0].RelKey)
	require.EqualValues(t, 1, limStats.Matched)
	require.Equal(t, 1, limStats.SegmentsVerified)
}
