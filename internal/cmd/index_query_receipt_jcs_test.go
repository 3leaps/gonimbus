package cmd

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/3leaps/canonprims/canon"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/indexsubstrate"
	"github.com/3leaps/gonimbus/pkg/indexreader"
	"github.com/3leaps/gonimbus/pkg/indexstore"
)

func TestMarshalJCSSubset_CanonprimsGoldenVectorsAndBoundaries(t *testing.T) {
	// Independent 88-byte golden vector verified against canondocs v0.2.0:
	// {"a":null,"bool":true,"limit":9007199254740991,"name":"q<&>\u2028\u2029","storage_classes":[]}
	const wantGoldenHex = "c369071ddb267ca92dcd84646e3dd11652f4b327ca5764712b5d3fcad0ba04bf"
	const wantGoldenJCS = "{\"a\":null,\"bool\":true,\"limit\":9007199254740991,\"name\":\"q<&>\u2028\u2029\",\"storage_classes\":[]}"

	got, err := marshalJCSSubset(map[string]any{
		"storage_classes": []string(nil), // nil []string must serialize as [], never null
		"name":            "q<&>\u2028\u2029",
		"limit":           int64(9007199254740991),
		"bool":            true,
		"a":               nil,
	})
	require.NoError(t, err)
	require.Equal(t, wantGoldenJCS, string(got))
	sum := sha256.Sum256(got)
	require.Equal(t, wantGoldenHex, hex.EncodeToString(sum[:]))

	// Full gonimbus.index.query_spec.v1 SpecSHA256 goldens (v1 and v2) verified against canondocs v0.2.0 (`canondocs jcs --digest`).
	const wantQuerySpecV1Hex = "83e4ef3d1fa50f1d0652016c4483a58b8636243e8af5236b4e2caf029f5dac25"
	const wantQuerySpecV2Hex = "2443614de97fe884edd34210ad9fb00765563dce0ed14b8c981759624e616fc5"
	meta := indexreader.VerifiedSnapshotMetadata{
		IndexSetID: "idx_" + strings.Repeat("a", 64),
		RunID:      "run_001",
	}
	baseOpts := indexQueryReceiptRunOptions{
		BaseURI:           "s3://example-bucket/data/",
		OutputFormat:      indexQueryReceiptOutputFormat,
		CanonicalByETag:   true,
		IncludeAlternates: true,
		Params: indexstore.QueryParams{
			Pattern:           "雪/**",
			KeyRegex:          "^a&b$",
			MinSize:           10,
			MaxSize:           2048,
			ModifiedAfter:     time.Date(2026, 4, 1, 12, 34, 56, 789000000, time.UTC),
			StorageClasses:    []string{"STANDARD", "GLACIER"},
			Limit:             25,
			CanonicalTieBreak: indexstore.CanonicalTieBreakMinKey,
			SinceRun:          &indexstore.SinceRunFilter{RunID: "run_000"},
		},
	}
	querySummaryV1, err := buildIndexQueryReceiptQuery(meta, baseOpts)
	require.NoError(t, err)
	require.Equal(t, wantQuerySpecV1Hex, querySummaryV1.SpecSHA256)

	v2Opts := baseOpts
	v2Opts.OutputFormat = indexQueryReceiptOutputFormatV2
	querySummaryV2, err := buildIndexQueryReceiptQuery(meta, v2Opts)
	require.NoError(t, err)
	require.Equal(t, wantQuerySpecV2Hex, querySummaryV2.SpecSHA256)

	// Astral Unicode, decomposed accents, and C0 controls (\u0000..\u001f).
	astral, err := marshalJCSSubset(map[string]any{
		"astral":     "𝄞\x00\x1f\b\t\n\f\r\"\\",
		"decomposed": "e\u0301",
		"min_int":    -maxJCSSafeInteger,
		"max_int":    maxJCSSafeInteger,
	})
	require.NoError(t, err)
	require.Equal(t, `{"astral":"𝄞\u0000\u001f\b\t\n\f\r\"\\","decomposed":"é","max_int":9007199254740991,"min_int":-9007199254740991}`, string(astral))

	// Safe-integer ±2^53 boundaries and invalid UTF-8 / non-I-JSON noncharacter / resource limit refusals.
	_, err = marshalJCSSubset(map[string]any{"n": maxJCSSafeInteger + 1})
	require.ErrorContains(t, err, "exceeds the RFC 8785 interoperable range")
	_, err = marshalJCSSubset(map[string]any{"n": -maxJCSSafeInteger - 1})
	require.ErrorContains(t, err, "exceeds the RFC 8785 interoperable range")
	_, err = marshalJCSSubset(map[string]any{"bad_utf8": string([]byte{0xff, 0xfe})})
	require.ErrorContains(t, err, "not valid UTF-8")
	_, err = marshalJCSSubset(map[string]any{"nonchar": "prefix-\uffff"})
	require.ErrorContains(t, err, "RFC 8785 JCS / RFC 7493 I-JSON canonicalization failed")
	_, err = marshalJCSSubset(map[string]any{"nonchar_fdd0": "prefix-\ufdd0"})
	require.ErrorContains(t, err, "RFC 8785 JCS / RFC 7493 I-JSON canonicalization failed")

	// Exceed canon.DefaultLimits().MaxStringBytes -> fails closed via canon.Limits refusal.
	oversizePattern := strings.Repeat("a", canon.DefaultLimits().MaxStringBytes+1)
	_, err = marshalJCSSubset(map[string]any{"huge": oversizePattern})
	require.ErrorContains(t, err, "RFC 8785 JCS / RFC 7493 I-JSON canonicalization failed")
}

func TestIndexQueryReceipt_NoncharacterFilterRefusedBeforePublication(t *testing.T) {
	resetAppDataRootTestState(t)
	dataRoot := t.TempDir()
	t.Setenv("GONIMBUS_DATA_DIR", dataRoot)
	env := seedDurableOnlyAppData(t, dataRoot, []indexsubstrate.CurrentObjectRow{
		durableCLIRow("data/one.json", 10, "e1", time.Date(2025, 4, 1, 0, 0, 0, 0, time.UTC)),
	})

	// Reachability through real CLI --pattern filter: U+FFFF noncharacter is refused
	// before any query rows or receipt record can be emitted.
	stdout, _, err := executeIndexQueryCommand(t,
		"--index-set", env.indexSetID,
		"--run-id", env.runID,
		"--pattern", "data/\uffff*",
		"--output-format", indexQueryReceiptOutputFormat,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "canonicalize query spec")
	require.Empty(t, strings.TrimSpace(stdout))

	// Also verify direct buildIndexQueryReceiptQuery refusal.
	meta := indexreader.VerifiedSnapshotMetadata{
		IndexSetID: "idx_" + strings.Repeat("a", 64),
		RunID:      "run_1",
	}
	_, err = buildIndexQueryReceiptQuery(meta, indexQueryReceiptRunOptions{
		Params: indexstore.QueryParams{KeyRegex: "^foo\ufffebar$"},
	})
	require.ErrorContains(t, err, "canonicalize query spec")
}
