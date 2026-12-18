package indexreader

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/3leaps/gonimbus/internal/indexsubstrate"
	"github.com/3leaps/gonimbus/pkg/indexstore"
)

func buildSyntheticDurableBenchEnv(b *testing.B, numA, numB, numC, numFiles int) (durableTestEnv, int) {
	b.Helper()
	root := b.TempDir()
	indexesRoot := filepath.Join(root, "indexes")
	segmentCacheRoot := filepath.Join(root, "segments")
	baseURI := "s3://bench-bucket/data/"
	params := indexstore.IndexSetParams{
		BaseURI:         baseURI,
		Provider:        "s3",
		StorageProvider: "aws_s3",
		CloudProvider:   "aws",
		RegionKind:      "aws",
		Region:          "us-east-1",
		BuildParams: indexstore.BuildParams{
			SourceType:      "crawl",
			SchemaVersion:   indexstore.SchemaVersion,
			GonimbusVersion: "bench",
			Includes:        []string{"**"},
		},
	}
	identity, err := indexstore.ComputeIndexSetID(params)
	if err != nil {
		b.Fatalf("compute index set id: %v", err)
	}
	identityDir := filepath.Join(indexesRoot, identity.DirName)
	if err := os.MkdirAll(identityDir, 0o755); err != nil {
		b.Fatalf("mkdir identity dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(identityDir, "identity.json"), []byte(identity.CanonicalJSON+"\n"), 0o600); err != nil {
		b.Fatalf("write identity.json: %v", err)
	}

	runID := "run_bench_1"
	segmentRoot := filepath.Join(segmentCacheRoot, identity.IndexSetID)
	runDir := filepath.Join(segmentRoot, "runs", runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		b.Fatalf("mkdir run dir: %v", err)
	}

	total := numA * numB * numC * numFiles
	rows := make([]indexsubstrate.CurrentObjectRow, 0, total)
	baseTime := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	storageClass := "STANDARD"
	idx := 0
	for a := 0; a < numA; a++ {
		for bb := 0; bb < numB; bb++ {
			for c := 0; c < numC; c++ {
				for f := 0; f < numFiles; f++ {
					mod := baseTime.Add(time.Duration(idx) * time.Second)
					rows = append(rows, indexsubstrate.CurrentObjectRow{
						IndexSetID:       identity.IndexSetID,
						RelKey:           fmt.Sprintf("part-%02d/sub-%d/day-%02d/item-%03d.dat", a, bb, c+1, f),
						SizeBytes:        int64(1024 + (idx % 65536)),
						LastModified:     &mod,
						ETag:             fmt.Sprintf("%032x", idx+1),
						StorageClass:     &storageClass,
						FirstSeenRunID:   runID,
						FirstSeenAt:      mod,
						LastChangedRunID: runID,
						LastChangedAt:    mod,
						LastSeenRunID:    runID,
						LastSeenAt:       mod,
					})
					idx++
				}
			}
		}
	}

	createdAt := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	manifest, err := indexsubstrate.WriteSegmentSet(indexsubstrate.SegmentWriterConfig{
		Dir:                  runDir,
		IndexSetID:           identity.IndexSetID,
		RunID:                runID,
		CreatedAt:            createdAt,
		RunStartedAt:         &createdAt,
		TargetRowsPerSegment: indexsubstrate.DefaultTargetRowsPerSegment,
		Coverage: []indexsubstrate.CoverageAttestation{{
			Scope:    &indexsubstrate.Scope{Prefix: indexsubstrate.RelativeRootScopePrefix},
			Basis:    indexsubstrate.CoverageBasisConfirmed,
			Complete: true,
		}},
	}, rows)
	if err != nil {
		b.Fatalf("write segment set: %v", err)
	}
	if total <= 100_000 && len(manifest.Segments) != 1 {
		b.Fatalf("expected 1 segment for %d rows, got %d", total, len(manifest.Segments))
	}
	if len(manifest.Segments) == 0 {
		b.Fatalf("expected at least 1 segment for %d rows", total)
	}

	manifestPath := filepath.Join(runDir, "manifest.json")
	if err := indexsubstrate.WriteInternalManifestFile(manifestPath, manifest); err != nil {
		b.Fatalf("write manifest: %v", err)
	}
	manifestSHA, err := hashFileSHA256(manifestPath)
	if err != nil {
		b.Fatalf("hash manifest: %v", err)
	}

	complete := map[string]any{
		"type":                          indexsubstrate.CompleteMarkerTypeV2,
		"index_set_id":                  identity.IndexSetID,
		"run_id":                        runID,
		"snapshot_completed_at":         createdAt.Add(time.Minute).Format(time.RFC3339Nano),
		"snapshot_completion_semantics": indexsubstrate.SnapshotCompletionSemanticsCompleteMarkerCommit,
		"manifest_path":                 manifestPath,
		"manifest_sha256":               manifestSHA,
		"segment_dir":                   runDir,
		"segments":                      len(manifest.Segments),
	}
	completeBytes, err := json.MarshalIndent(complete, "", "  ")
	if err != nil {
		b.Fatalf("marshal complete: %v", err)
	}
	completePath := filepath.Join(runDir, "complete.json")
	if err := os.WriteFile(completePath, append(completeBytes, '\n'), 0o600); err != nil {
		b.Fatalf("write complete.json: %v", err)
	}

	latest := map[string]any{
		"type":          "gonimbus.index.latest.v1",
		"index_set_id":  identity.IndexSetID,
		"run_id":        runID,
		"updated_at":    createdAt.Format(time.RFC3339Nano),
		"complete_path": completePath,
	}
	latestBytes, err := json.MarshalIndent(latest, "", "  ")
	if err != nil {
		b.Fatalf("marshal latest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(segmentRoot, "latest.json"), append(latestBytes, '\n'), 0o600); err != nil {
		b.Fatalf("write latest.json: %v", err)
	}

	return durableTestEnv{
		opts: ResolveOptions{
			IndexesRoot:      indexesRoot,
			SegmentCacheRoot: segmentCacheRoot,
		},
		baseURI:     baseURI,
		indexSetID:  identity.IndexSetID,
		identityDir: identityDir,
		segmentRoot: segmentRoot,
		runID:       runID,
		params:      params,
	}, total
}

func BenchmarkDurableQuery_81k(b *testing.B) {
	ctx := context.Background()
	// 50 * 2 * 30 * 27 = 81,000 rows in a single segment (1 row group).
	env, total := buildSyntheticDurableBenchEnv(b, 50, 2, 30, 27)
	reader, err := ResolveIndexReader(ctx, env.opts, ResolveTarget{IndexSetID: env.indexSetID})
	if err != nil {
		b.Fatalf("resolve reader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	cases := []struct {
		name        string
		pattern     string
		wantMatched int64
	}{
		{
			name:        "PrefixMatch1Pct",
			pattern:     "part-25/sub-1/**",
			wantMatched: 810, // 30 * 27 = 1.0% of 81,000
		},
		{
			name:        "PrefixInsideNoMatch",
			pattern:     "part-25/sub-9/**",
			wantMatched: 0,
		},
		{
			name:        "PrefixOutsideRange",
			pattern:     "zzz-missing/**",
			wantMatched: 0,
		},
		{
			name:        "NoPrefix",
			pattern:     "",
			wantMatched: int64(total),
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			params := indexstore.QueryParams{
				IndexSetID: env.indexSetID,
				Pattern:    tc.pattern,
			}
			b.ReportAllocs()
			b.ResetTimer()
			var lastStats indexstore.QueryStats
			for i := 0; i < b.N; i++ {
				results, stats, err := reader.QueryObjects(ctx, params)
				if err != nil {
					b.Fatalf("QueryObjects: %v", err)
				}
				if int64(len(results)) != tc.wantMatched {
					b.Fatalf("matched=%d want=%d", len(results), tc.wantMatched)
				}
				lastStats = stats
			}
			b.StopTimer()
			b.ReportMetric(float64(lastStats.Examined), "examined/op")
			b.ReportMetric(float64(lastStats.Matched), "matched/op")
			b.ReportMetric(float64(lastStats.RowsPrefixPruned), "pruned/op")
			b.ReportMetric(float64(lastStats.RowsPrefixFallback), "fallback/op")
		})
	}
}

func BenchmarkDurableQuery_500k_PrefixMatch1Pct(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping 500k benchmark in short mode")
	}
	ctx := context.Background()
	// 50 * 2 * 50 * 100 = 500,000 rows in a single segment (1 row group).
	env, _ := buildSyntheticDurableBenchEnv(b, 50, 2, 50, 100)
	reader, err := ResolveIndexReader(ctx, env.opts, ResolveTarget{IndexSetID: env.indexSetID})
	if err != nil {
		b.Fatalf("resolve reader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	params := indexstore.QueryParams{
		IndexSetID: env.indexSetID,
		Pattern:    "part-25/sub-1/**",
	}
	b.ReportAllocs()
	b.ResetTimer()
	var lastStats indexstore.QueryStats
	for i := 0; i < b.N; i++ {
		results, stats, err := reader.QueryObjects(ctx, params)
		if err != nil {
			b.Fatalf("QueryObjects: %v", err)
		}
		if len(results) != 5000 {
			b.Fatalf("matched=%d want=5000", len(results))
		}
		lastStats = stats
	}
	b.StopTimer()
	b.ReportMetric(float64(lastStats.Examined), "examined/op")
	b.ReportMetric(float64(lastStats.Matched), "matched/op")
	b.ReportMetric(float64(lastStats.RowsPrefixPruned), "pruned/op")
	b.ReportMetric(float64(lastStats.RowsPrefixFallback), "fallback/op")
}
