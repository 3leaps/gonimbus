package indexsubstrate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/durableindex"
)

func buildMultiRowGroupTestSegment(t *testing.T, dir string, maxRowsPerRG int64, rows []CurrentObjectRow) (SegmentDescriptor, string) {
	t.Helper()
	sorted, err := normalizeAndSortSegmentRows(rows, "idx_prefix_test")
	require.NoError(t, err)
	pqRows := make([]durableParquetRow, 0, len(sorted))
	for _, r := range sorted {
		pqRows = append(pqRows, durableParquetFromCurrentRow(r, "run_prefix_1"))
	}

	var buf bytes.Buffer
	writer := parquet.NewGenericWriter[durableParquetRow](&buf,
		durableParquetSchema,
		parquet.Compression(&parquet.Zstd),
		parquet.DataPageVersion(2),
		parquet.MaxRowsPerRowGroup(maxRowsPerRG),
		parquet.CreatedBy("gonimbus", "indexsubstrate", "v1"),
		parquet.KeyValueMetadata("gonimbus.index_set_id", "idx_prefix_test"),
		parquet.KeyValueMetadata("gonimbus.run_id", "run_prefix_1"),
		parquet.KeyValueMetadata("gonimbus.segment_format", SegmentFormatParquet),
		parquet.KeyValueMetadata("gonimbus.encoding_profile", "parquet-inventory/v0"),
	)
	_, err = writer.Write(pqRows)
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	digestHex := hex.EncodeToString(sum[:])
	desc := segmentDescriptorFromParquet(SegmentWriterConfig{
		Dir:        dir,
		IndexSetID: "idx_prefix_test",
		RunID:      "run_prefix_1",
	}, 0, pqRows, digestHex)
	desc.SizeBytes = int64(len(raw))

	segPath := filepath.Join(dir, desc.Path)
	require.NoError(t, os.WriteFile(segPath, raw, 0o600))
	return desc, segPath
}

func makePrefixCorpusRows() []CurrentObjectRow {
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	sc := "STANDARD"
	ct := "application/octet-stream"
	as := "ARCHIVE"
	keys := []string{
		"part-a/001.txt",
		"part-a/002.txt",
		"part-a/003.txt",
		"part-b/01/a.dat",
		"part-b/01/b.dat",
		"part-b/02/a.dat", // crosses row-group boundary when maxRowsPerRG=5
		"part-b/02/b.dat",
		"part-b/02/c.dat",
		"part-c/tombstone.dat",
		"part-d/caf\u00e9/a.txt", // UTF-8 C3 A9
		"part-d/caf\u00ea/b.txt", // UTF-8 C3 AA (differs only above ASCII)
		"part-d/caf\u00ea/c.txt", // UTF-8 C3 AA
		"part-d/caf\u00eb/d.txt", // UTF-8 C3 AB
		"part-z/last.txt",
	}
	rows := make([]CurrentObjectRow, 0, len(keys))
	for i, k := range keys {
		mod := base.Add(time.Duration(i) * time.Minute)
		row := CurrentObjectRow{
			IndexSetID:       "idx_prefix_test",
			RelKey:           k,
			SizeBytes:        int64(100 + i),
			LastModified:     &mod,
			ETag:             "etag-" + k,
			StorageClass:     &sc,
			FirstSeenRunID:   "run_prefix_1",
			FirstSeenAt:      mod,
			LastChangedRunID: "run_prefix_1",
			LastChangedAt:    mod,
			LastSeenRunID:    "run_prefix_1",
			LastSeenAt:       mod,
		}
		if strings.Contains(k, "tombstone") {
			del := mod
			row.DeletedAt = &del
		} else if i%2 == 0 {
			// Include enrichments on alternating active rows to exercise SeekToRow with list columns.
			row.ContentType = &ct
			row.ArchiveStatus = &as
			row.HeadEnrichedAt = &mod
		}
		rows = append(rows, row)
	}
	return rows
}

func TestWalkSegmentFilePrefixVerified_MatchesFullWalkAcrossCorpus(t *testing.T) {
	dir := t.TempDir()
	corpus := makePrefixCorpusRows()
	// 5 rows per row group across 14 rows => 3 row groups (5, 5, 4), so "part-b/"
	// and "part-d/caf" both span row-group boundaries.
	desc, _ := buildMultiRowGroupTestSegment(t, dir, 5, corpus)

	var fullRows []CurrentObjectRow
	require.NoError(t, WalkSegmentFileVerified(dir, desc, func(row CurrentObjectRow) error {
		fullRows = append(fullRows, row)
		return nil
	}))
	require.Len(t, fullRows, len(corpus))

	prefixes := []string{
		"",                  // empty prefix
		"part-a/001.txt",    // exact match to first key / segment lower bound
		"part-a/",           // proper prefix of lower bound
		"part-b/",           // spans row-group 0 -> row-group 1 boundary
		"part-b/02/a.dat",   // exact match to row-group 1 lower bound
		"part-c/",           // tombstone row
		"part-d/caf\u00ea/", // multi-byte UTF-8 differing only above ASCII
		"part-d/caf",        // spans row-group 1 -> row-group 2 boundary
		"part-z/last.txt",   // exact match to last key / segment upper bound
		"000-before/",       // before first key
		"part-b/99/",        // in-range gap with no matches
		"zzz-after/",        // past last key
	}

	for _, prefix := range prefixes {
		t.Run("prefix="+prefix, func(t *testing.T) {
			var want []CurrentObjectRow
			for _, r := range fullRows {
				if prefix == "" || strings.HasPrefix(r.RelKey, prefix) {
					want = append(want, r)
				}
			}
			var got []CurrentObjectRow
			stats, err := WalkSegmentFilePrefixVerified(context.Background(), dir, desc, prefix, func(row CurrentObjectRow) error {
				got = append(got, row)
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, want, got)
			if prefix == "" {
				require.Zero(t, stats.RowsPrefixPruned)
			} else {
				require.Equal(t, int64(len(fullRows)-len(want)), stats.RowsPrefixPruned)
			}
			require.Zero(t, stats.RowsPrefixFallback)
		})
	}
}

// TestWalkSegmentFilePrefixVerified_TamperedRowGroupStatsStillReturnsHiddenRow
// proves that a digest-valid segment whose Parquet row-group min/max statistics
// are plausible but wrong and hide a matching row still returns that row in order.
func TestWalkSegmentFilePrefixVerified_TamperedRowGroupStatsStillReturnsHiddenRow(t *testing.T) {
	dir := t.TempDir()
	corpus := makePrefixCorpusRows()
	desc, segPath := buildMultiRowGroupTestSegment(t, dir, 5, corpus)

	raw, err := os.ReadFile(segPath)
	require.NoError(t, err)

	// Decode the Parquet FileMetaData footer, tamper with every row group's
	// key column min/max statistics to claim only "part-a/001.txt".."part-a/002.txt"
	// (hiding "part-b/" and "part-d/caf\u00ea/"), re-encode the footer, and update
	// the manifest descriptor's SHA-256 so the segment is digest-valid.
	tampered := tamperKeyColumnRowGroupStats(t, raw, "part-a/001.txt", "part-a/002.txt")
	sum := sha256.Sum256(tampered)
	tamperedDesc := desc
	tamperedDesc.Path = "seg_tampered_stats.parquet"
	tamperedDesc.SizeBytes = int64(len(tampered))
	tamperedDesc.Digest.Hex = hex.EncodeToString(sum[:])
	require.NoError(t, os.WriteFile(filepath.Join(dir, tamperedDesc.Path), tampered, 0o600))

	// Sanity check: confirm the Parquet reader actually sees the tampered bounds.
	f, err := os.Open(filepath.Join(dir, tamperedDesc.Path))
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	pf, err := parquet.OpenFile(f, int64(len(tampered)))
	require.NoError(t, err)
	keyCol, ok := pf.Schema().Lookup("key")
	require.True(t, ok)
	for _, rg := range pf.Metadata().RowGroups {
		st := rg.Columns[keyCol.ColumnIndex].MetaData.Statistics
		require.Equal(t, []byte("part-a/001.txt"), st.MinValue)
		require.Equal(t, []byte("part-a/002.txt"), st.MaxValue)
	}

	// Query for "part-b/" (hidden by tampered stats!) must still return all 5 rows in order.
	var got []string
	_, err = WalkSegmentFilePrefixVerified(context.Background(), dir, tamperedDesc, "part-b/", func(row CurrentObjectRow) error {
		got = append(got, row.RelKey)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{
		"part-b/01/a.dat",
		"part-b/01/b.dat",
		"part-b/02/a.dat",
		"part-b/02/b.dat",
		"part-b/02/c.dat",
	}, got)
}

func tamperKeyColumnRowGroupStats(t *testing.T, raw []byte, fakeMin, fakeMax string) []byte {
	t.Helper()
	require.Greater(t, len(raw), 12)
	footerLen := int(binary.LittleEndian.Uint32(raw[len(raw)-8 : len(raw)-4]))
	footerStart := len(raw) - 8 - footerLen
	require.Greater(t, footerStart, 4)

	pf, err := parquet.OpenFile(bytes.NewReader(raw), int64(len(raw)))
	require.NoError(t, err)
	keyCol, ok := pf.Schema().Lookup("key")
	require.True(t, ok)

	// Clone metadata and overwrite the key column chunk statistics in every row group.
	meta := *pf.Metadata()
	meta.RowGroups = append([]format.RowGroup(nil), meta.RowGroups...)
	for i := range meta.RowGroups {
		rg := meta.RowGroups[i]
		rg.Columns = append([]format.ColumnChunk(nil), rg.Columns...)
		col := rg.Columns[keyCol.ColumnIndex]
		col.MetaData.Statistics.Min = []byte(fakeMin)
		col.MetaData.Statistics.Max = []byte(fakeMax)
		col.MetaData.Statistics.MinValue = []byte(fakeMin)
		col.MetaData.Statistics.MaxValue = []byte(fakeMax)
		rg.Columns[keyCol.ColumnIndex] = col
		meta.RowGroups[i] = rg
	}

	// Re-encode the Thrift compact protocol footer using parquet-go's thrift encoder.
	footerBytes, err := thrift.Marshal(&thrift.CompactProtocol{}, &meta)
	require.NoError(t, err)
	out := make([]byte, 0, footerStart+len(footerBytes)+8)
	out = append(out, raw[:footerStart]...)
	out = append(out, footerBytes...)
	var lenBytes [4]byte
	binary.LittleEndian.PutUint32(lenBytes[:], uint32(len(footerBytes)))
	out = append(out, lenBytes[:]...)
	out = append(out, []byte("PAR1")...)
	return out
}

func TestValidateDurableParquetRowContract_MatchesValidateRows(t *testing.T) {
	validInstant := "2026-06-01T00:00:00.000000000Z"
	laterInstant := "2026-06-02T00:00:00.000000000Z"
	val := "application/json"
	validRow := func() durableParquetRow {
		return durableParquetRow{
			Namespace:    "ns_1",
			Key:          "a/b.json",
			Revision:     &durableParquetRevision{Kind: "etag", Value: "e1"},
			SizeBytes:    42,
			LastModified: &validInstant,
			FirstSeen:    durableParquetStamp{SnapshotID: "run_1", At: validInstant},
			LastSeen:     durableParquetStamp{SnapshotID: "run_1", At: validInstant},
			LastChanged:  durableParquetStamp{SnapshotID: "run_1", At: validInstant},
			Enrichments: []durableParquetEnrichment{{
				Name:            "content_type",
				Value:           &val,
				Operation:       "head_object",
				ObservedAt:      validInstant,
				AgainstRevision: durableParquetRevision{Kind: "etag", Value: "e1"},
			}},
		}
	}

	cases := []struct {
		name   string
		mutate func(*durableParquetRow)
		wantOK bool
	}{
		{name: "valid", mutate: func(*durableParquetRow) {}, wantOK: true},
		{name: "bad_revision_kind", mutate: func(r *durableParquetRow) { r.Revision.Kind = "ETAG" }},
		{name: "bad_last_modified", mutate: func(r *durableParquetRow) { bad := "2026-06-01T00:00:00Z"; r.LastModified = &bad }},
		{name: "bad_enrichment_name", mutate: func(r *durableParquetRow) { r.Enrichments[0].Name = "BadName" }},
		{name: "bad_enrichment_op", mutate: func(r *durableParquetRow) { r.Enrichments[0].Operation = "bad op" }},
		{name: "stamp_conflict", mutate: func(r *durableParquetRow) { r.LastSeen.At = laterInstant }},
		{name: "lineage_order", mutate: func(r *durableParquetRow) {
			r.FirstSeen = durableParquetStamp{SnapshotID: "run_2", At: laterInstant}
		}},
		{name: "tombstone_with_enrichment", mutate: func(r *durableParquetRow) {
			del := r.LastChanged
			r.Deleted = &del
		}},
		// Preserve exact v0.6.1 acceptance parity for rows written with empty stamp fields.
		{name: "empty_first_seen_snapshot_id_compat", mutate: func(r *durableParquetRow) { r.FirstSeen.SnapshotID = "" }, wantOK: true},
		{name: "empty_first_seen_at_compat", mutate: func(r *durableParquetRow) { r.FirstSeen.At = "" }, wantOK: true},
		{name: "empty_last_seen_snapshot_id_compat", mutate: func(r *durableParquetRow) { r.LastSeen.SnapshotID = "" }, wantOK: true},
		{name: "empty_last_changed_snapshot_id_compat", mutate: func(r *durableParquetRow) { r.LastChanged.SnapshotID = "" }, wantOK: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := validRow()
			tc.mutate(&r)
			gotErr := validateDurableParquetRowContract(r)
			if tc.wantOK {
				require.NoError(t, gotErr)
			} else {
				require.Error(t, gotErr)
				refErr := durableindex.ValidateRows([]durableindex.LogicalRow{logicalRowFromDurableParquet(r)}, "")
				require.Error(t, refErr)
			}
		})
	}
}

func writeRawUnsortedParquetSegment(t *testing.T, dir string, name string, maxRowsPerRG int64, keys []string) SegmentDescriptor {
	t.Helper()
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	pqRows := make([]durableParquetRow, 0, len(keys))
	for i, k := range keys {
		mod := base.Add(time.Duration(i) * time.Minute)
		pqRows = append(pqRows, durableParquetFromCurrentRow(CurrentObjectRow{
			IndexSetID:       "idx_prefix_test",
			RelKey:           k,
			SizeBytes:        int64(10 + i),
			LastModified:     &mod,
			ETag:             "etag-" + k,
			FirstSeenRunID:   "run_prefix_1",
			FirstSeenAt:      mod,
			LastChangedRunID: "run_prefix_1",
			LastChangedAt:    mod,
			LastSeenRunID:    "run_prefix_1",
			LastSeenAt:       mod,
		}, "run_prefix_1"))
	}
	var buf bytes.Buffer
	writer := parquet.NewGenericWriter[durableParquetRow](&buf,
		durableParquetSchema,
		parquet.Compression(&parquet.Zstd),
		parquet.DataPageVersion(2),
		parquet.MaxRowsPerRowGroup(maxRowsPerRG),
		parquet.CreatedBy("gonimbus", "indexsubstrate", "v1"),
		parquet.KeyValueMetadata("gonimbus.index_set_id", "idx_prefix_test"),
		parquet.KeyValueMetadata("gonimbus.run_id", "run_prefix_1"),
		parquet.KeyValueMetadata("gonimbus.segment_format", SegmentFormatParquet),
		parquet.KeyValueMetadata("gonimbus.encoding_profile", "parquet-inventory/v0"),
	)
	_, err := writer.Write(pqRows)
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	desc := SegmentDescriptor{
		SegmentID:   name,
		Path:        name + ".parquet",
		Format:      SegmentFormatParquet,
		Compression: "zstd",
		Rows:        len(pqRows),
		SizeBytes:   int64(len(raw)),
		Digest: SegmentDigest{
			Algorithm: "sha256",
			Hex:       hex.EncodeToString(sum[:]),
		},
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, desc.Path), raw, 0o600))
	return desc
}

func TestWalkSegmentFilePrefixVerified_DisorderedKeysStillReturnAllMatches(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name         string
		maxRowsPerRG int64
		keys         []string
		prefix       string
		want         []string
		wantPruned   int64
		wantFallback int64
	}{
		{
			name:         "within_group_late_match",
			maxRowsPerRG: 10,
			keys:         []string{"a/1", "c/1", "b/1"},
			prefix:       "b/",
			want:         []string{"b/1"},
			wantPruned:   2,
			wantFallback: 0,
		},
		{
			name:         "within_group_split_runs",
			maxRowsPerRG: 10,
			keys:         []string{"a/1", "b/1", "c/1", "b/2"},
			prefix:       "b/",
			want:         []string{"b/1", "b/2"},
			wantPruned:   2,
			wantFallback: 4,
		},
		{
			name:         "cross_group_disorder",
			maxRowsPerRG: 2,
			keys:         []string{"a/1", "c/1", "b/1"},
			prefix:       "b/",
			want:         []string{"b/1"},
			wantPruned:   2,
			wantFallback: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			desc := writeRawUnsortedParquetSegment(t, dir, tc.name, tc.maxRowsPerRG, tc.keys)
			var got []string
			stats, err := WalkSegmentFilePrefixVerified(context.Background(), dir, desc, tc.prefix, func(row CurrentObjectRow) error {
				got = append(got, row.RelKey)
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.wantPruned, stats.RowsPrefixPruned)
			require.Equal(t, tc.wantFallback, stats.RowsPrefixFallback)
		})
	}
}

func TestWalkSegmentFilePrefixVerified_ContextCanceledAfterDigestReturnsError(t *testing.T) {
	dir := t.TempDir()
	corpus := makePrefixCorpusRows()
	desc, _ := buildMultiRowGroupTestSegment(t, dir, 5, corpus)

	ctx, cancel := context.WithCancel(context.Background())
	prevHook := afterSegmentDigestVerifiedForTest
	afterSegmentDigestVerifiedForTest = func(string) { cancel() }
	defer func() { afterSegmentDigestVerifiedForTest = prevHook }()

	// In-range non-matching prefix must still surface context.Canceled instead of nil.
	_, err := WalkSegmentFilePrefixVerified(ctx, dir, desc, "part-b/99/", func(CurrentObjectRow) error {
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
}

func TestWalkSegmentFilePrefixVerified_FragmentedRunsLinearFallback(t *testing.T) {
	dir := t.TempDir()
	const pairs = 1000 // 2,000 alternating keys => 1,000 disconnected matching runs
	keys := make([]string, 0, pairs*2)
	want := make([]string, 0, pairs)
	for i := 0; i < pairs; i++ {
		mk := fmt.Sprintf("b/%04d.dat", i)
		keys = append(keys, fmt.Sprintf("a/%04d.dat", i), mk)
		want = append(want, mk)
	}
	desc := writeRawUnsortedParquetSegment(t, dir, "fragmented", int64(len(keys)), keys)

	start := time.Now()
	var got []string
	stats, err := WalkSegmentFilePrefixVerified(context.Background(), dir, desc, "b/", func(row CurrentObjectRow) error {
		got = append(got, row.RelKey)
		return nil
	})
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.EqualValues(t, pairs, stats.RowsPrefixPruned)
	require.EqualValues(t, pairs*2, stats.RowsPrefixFallback)
	require.Less(t, elapsed, 2*time.Second, "fragmented runs must fall back to O(N) sequential decode")
}

func TestWalkSegmentFilePrefixVerified_EmptyStampRowsRemainReadable(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		row  CurrentObjectRow
	}{
		{
			name: "empty_first_seen_run_id",
			row: CurrentObjectRow{
				IndexSetID:       "idx_prefix_test",
				RelKey:           "compat/a.dat",
				SizeBytes:        10,
				ETag:             "e1",
				FirstSeenRunID:   "",
				FirstSeenAt:      now,
				LastChangedRunID: "run_1",
				LastChangedAt:    now,
				LastSeenRunID:    "run_1",
				LastSeenAt:       now,
			},
		},
		{
			name: "empty_last_changed_and_zero_time",
			row: CurrentObjectRow{
				IndexSetID:       "idx_prefix_test",
				RelKey:           "compat/b.dat",
				SizeBytes:        20,
				ETag:             "e2",
				FirstSeenRunID:   "run_1",
				FirstSeenAt:      now,
				LastChangedRunID: "",
				LastChangedAt:    time.Time{},
				LastSeenRunID:    "run_1",
				LastSeenAt:       now,
			},
		},
		{
			name: "zero_first_seen_at",
			row: CurrentObjectRow{
				IndexSetID:       "idx_prefix_test",
				RelKey:           "compat/c.dat",
				SizeBytes:        30,
				ETag:             "e3",
				FirstSeenRunID:   "run_1",
				FirstSeenAt:      time.Time{},
				LastChangedRunID: "run_1",
				LastChangedAt:    now,
				LastSeenRunID:    "run_1",
				LastSeenAt:       now,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			manifest, err := WriteSegmentSet(SegmentWriterConfig{
				Dir:                  dir,
				IndexSetID:           "idx_prefix_test",
				RunID:                "run_1",
				CreatedAt:            now,
				RunStartedAt:         &now,
				TargetRowsPerSegment: 100,
				Coverage: []CoverageAttestation{{
					Scope:    &Scope{Prefix: RelativeRootScopePrefix},
					Basis:    CoverageBasisConfirmed,
					Complete: true,
				}},
			}, []CurrentObjectRow{tc.row})
			require.NoError(t, err)
			require.Len(t, manifest.Segments, 1)

			var got []CurrentObjectRow
			_, err = WalkSegmentFilePrefixVerified(context.Background(), dir, manifest.Segments[0], "compat/", func(r CurrentObjectRow) error {
				got = append(got, r)
				return nil
			})
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, tc.row.RelKey, got[0].RelKey)
		})
	}
}

func TestWalkDurableSegmentByKeyPrefix_OutOfRangeKeyColFallsBack(t *testing.T) {
	dir := t.TempDir()
	corpus := makePrefixCorpusRows()
	_, segPath := buildMultiRowGroupTestSegment(t, dir, 5, corpus)

	file, err := os.Open(segPath)
	require.NoError(t, err)
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	require.NoError(t, err)
	pf, isDurable, err := openParquetSegmentFile(file, info.Size())
	require.NoError(t, err)
	require.True(t, isDurable)

	indexSetID, _ := pf.Lookup("gonimbus.index_set_id")
	var got []CurrentObjectRow
	stats, err := walkDurableSegmentByKeyPrefix(context.Background(), pf, -1, indexSetID, "part-b/", func(row CurrentObjectRow) error {
		got = append(got, row)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, got, len(corpus))
	require.Zero(t, stats.RowsPrefixPruned)
	require.EqualValues(t, len(corpus), stats.RowsPrefixFallback)
}
