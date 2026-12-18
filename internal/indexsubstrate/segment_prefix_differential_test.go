package indexsubstrate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/durableindex"
)

// referenceV061ValidateDurableParquetRowContract mirrors the v0.6.1 validator
// (including the conditional durableindex.ValidateRows JSON-schema roundtrip)
// for differential parity testing against the direct Go validator.
func referenceV061ValidateDurableParquetRowContract(row durableParquetRow) error {
	if row.Namespace == "" || !durableindex.ValidateIdentifier(row.Namespace) {
		return durableindex.NewRefusal("invalid_shape", "invalid durable parquet row namespace")
	}
	if row.Key == "" {
		return durableindex.NewRefusal("invalid_shape", "durable parquet row key is required")
	}
	if err := durableindex.ValidateTextUTF8(row.Key); err != nil {
		return err
	}
	if row.SizeBytes < 0 || row.SizeBytes > durableindex.MaxExactInteger {
		return durableindex.NewRefusal("invalid_shape", "invalid durable parquet row size_bytes")
	}
	if row.Revision != nil {
		if row.Revision.Kind == "" || row.Revision.Value == "" {
			return durableindex.NewRefusal("invalid_shape", "durable parquet row revision requires non-empty kind and value")
		}
		if err := durableindex.ValidateTextUTF8(row.Revision.Kind); err != nil {
			return err
		}
		if err := durableindex.ValidateTextUTF8(row.Revision.Value); err != nil {
			return err
		}
	}
	if row.StorageClass != nil {
		if err := durableindex.ValidateTextUTF8(*row.StorageClass); err != nil {
			return err
		}
	}
	if row.Deleted != nil {
		if len(row.Enrichments) > 0 {
			return durableindex.NewRefusal("enrichment_target", "tombstone row cannot carry enrichments")
		}
		if row.Deleted.At != row.LastChanged.At || row.Deleted.SnapshotID != row.LastChanged.SnapshotID {
			return durableindex.NewRefusal("lineage_order", "deleted stamp differs from last_changed")
		}
	}
	for j := 1; j < len(row.Enrichments); j++ {
		if strings.Compare(row.Enrichments[j-1].Name, row.Enrichments[j].Name) >= 0 {
			return durableindex.NewRefusal("enrichment_order", "enrichments are unsorted or duplicate")
		}
	}
	for _, e := range row.Enrichments {
		if e.Name == "" || e.Operation == "" {
			return durableindex.NewRefusal("invalid_shape", "enrichment name and operation are required")
		}
		if err := durableindex.ValidateTextUTF8(e.Name); err != nil {
			return err
		}
		if err := durableindex.ValidateTextUTF8(e.Operation); err != nil {
			return err
		}
		if err := durableindex.ValidateTextUTF8(e.AgainstRevision.Kind); err != nil {
			return err
		}
		if err := durableindex.ValidateTextUTF8(e.AgainstRevision.Value); err != nil {
			return err
		}
		if err := durableindex.ValidateInstant(e.ObservedAt); err != nil {
			return err
		}
		if e.Value != nil {
			if !utf8.ValidString(*e.Value) {
				return durableindex.NewRefusal("invalid_unicode", "enrichment value is not valid UTF-8")
			}
			if len(*e.Value) > durableindex.MaxEnrichmentBytes {
				return durableindex.NewRefusal("capacity", "enrichment value exceeds 65536 bytes")
			}
		}
		if row.Revision == nil || row.Revision.Kind != e.AgainstRevision.Kind || row.Revision.Value != e.AgainstRevision.Value {
			return durableindex.NewRefusal("enrichment_revision", "enrichment against_revision does not match active row revision")
		}
	}
	if row.FirstSeen.SnapshotID != "" && row.FirstSeen.At != "" &&
		row.LastSeen.SnapshotID != "" && row.LastSeen.At != "" &&
		row.LastChanged.SnapshotID != "" && row.LastChanged.At != "" {
		if err := durableindex.ValidateRows([]durableindex.LogicalRow{logicalRowFromDurableParquet(row)}, ""); err != nil {
			return err
		}
	}
	return nil
}

func durableParquetFromLogicalRow(r durableindex.LogicalRow) durableParquetRow {
	var rev *durableParquetRevision
	if r.Revision != nil {
		rev = &durableParquetRevision{Kind: r.Revision.Kind, Value: r.Revision.Value}
	}
	var del *durableParquetStamp
	if r.Deleted != nil {
		del = &durableParquetStamp{SnapshotID: r.Deleted.SnapshotID, At: r.Deleted.At}
	}
	enr := make([]durableParquetEnrichment, len(r.Enrichments))
	for i, e := range r.Enrichments {
		enr[i] = durableParquetEnrichment{
			Name:            e.Name,
			Value:           stringPtrCopy(e.Value),
			Operation:       e.Operation,
			ObservedAt:      e.ObservedAt,
			AgainstRevision: durableParquetRevision{Kind: e.AgainstRevision.Kind, Value: e.AgainstRevision.Value},
		}
	}
	return durableParquetRow{
		Namespace:    r.Namespace,
		Key:          r.Key,
		Revision:     rev,
		SizeBytes:    r.SizeBytes,
		LastModified: stringPtrCopy(r.LastModified),
		StorageClass: stringPtrCopy(r.StorageClass),
		FirstSeen:    durableParquetStamp{SnapshotID: r.FirstSeen.SnapshotID, At: r.FirstSeen.At},
		LastSeen:     durableParquetStamp{SnapshotID: r.LastSeen.SnapshotID, At: r.LastSeen.At},
		LastChanged:  durableParquetStamp{SnapshotID: r.LastChanged.SnapshotID, At: r.LastChanged.At},
		Deleted:      del,
		Enrichments:  enr,
	}
}

func refusalCodeOf(err error) string {
	if err == nil {
		return ""
	}
	var ref *durableindex.RefusalError
	if errors.As(err, &ref) {
		return ref.Reason
	}
	return err.Error()
}

func assertValidatorParity(t testing.TB, label string, row durableParquetRow) {
	t.Helper()
	gotErr := validateDurableParquetRowContract(row)
	refErr := referenceV061ValidateDurableParquetRowContract(row)
	require.Equal(t, refErr == nil, gotErr == nil, "%s: accept/refuse mismatch (got=%v ref=%v)", label, gotErr, refErr)
	if gotErr != nil && refErr != nil {
		gotCode := refusalCodeOf(gotErr)
		refCode := refusalCodeOf(refErr)
		// Documented refusal-code refinement: malformed instant text in
		// last_modified or a stamp returns invalid_instant directly where the
		// prior JSON-schema regex check returned invalid_shape.
		if gotCode == "invalid_instant" && refCode == "invalid_shape" {
			return
		}
		require.Equal(t, refCode, gotCode, "%s: refusal code mismatch (got=%v ref=%v)", label, gotErr, refErr)
	}
}

func collectLogicalRowsFromJSONValue(v any, out *[]durableindex.LogicalRow) {
	switch node := v.(type) {
	case map[string]any:
		if _, hasFS := node["first_seen"]; hasFS {
			if _, hasKey := node["key"]; hasKey {
				raw, err := json.Marshal(node)
				if err == nil {
					var lr durableindex.LogicalRow
					if json.Unmarshal(raw, &lr) == nil {
						*out = append(*out, lr)
					}
				}
			}
		}
		for _, child := range node {
			collectLogicalRowsFromJSONValue(child, out)
		}
	case []any:
		for _, child := range node {
			collectLogicalRowsFromJSONValue(child, out)
		}
	}
}

func TestValidateDurableParquetRowContract_UpstreamFixturesDifferential(t *testing.T) {
	baseDir := filepath.Join("..", "contracts", "durableindex", "v0", "upstream", "schemas", "durable-index", "v0")

	// 1. Canonical example index row must be accepted by both validators.
	exBytes, err := os.ReadFile(filepath.Join(baseDir, "examples", "index-row.json"))
	require.NoError(t, err)
	var exRow durableindex.LogicalRow
	require.NoError(t, json.Unmarshal(exBytes, &exRow))
	exPQ := durableParquetFromLogicalRow(exRow)
	require.NoError(t, validateDurableParquetRowContract(exPQ))
	assertValidatorParity(t, "examples/index-row.json", exPQ)

	// 2. Walk every upstream semantic reject fixture and compare both validators
	//    on every LogicalRow embedded in the fixture.
	rejectsDir := filepath.Join(baseDir, "rejects", "semantic")
	testedRows := 0
	refusedRows := 0
	err = filepath.WalkDir(rejectsDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || d.Name() != "case.json" {
			return nil
		}
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		var doc any
		if json.Unmarshal(raw, &doc) != nil {
			return nil
		}
		var rows []durableindex.LogicalRow
		collectLogicalRowsFromJSONValue(doc, &rows)
		rel, _ := filepath.Rel(baseDir, path)
		for idx, lr := range rows {
			pq := durableParquetFromLogicalRow(lr)
			label := fmt.Sprintf("%s#row[%d]", rel, idx)
			assertValidatorParity(t, label, pq)
			testedRows++
			if validateDurableParquetRowContract(pq) != nil {
				refusedRows++
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, testedRows, 20, "expected upstream reject fixtures to supply logical rows")
	require.Greater(t, refusedRows, 5, "expected upstream reject fixtures to exercise row-level refusals")

	// 3. Walk every upstream schema-level index-row reject fixture. Fixtures
	//    that can be represented in Parquet's typed schema must be refused by
	//    both validators with matching refusal codes. JSON-only fixtures that
	//    cannot be represented in durableParquetRow are explicitly allowlisted
	//    below so any newly added upstream row reject fails this test until
	//    covered or explicitly classified.
	jsonOnlySchemaRejects := map[string]string{
		"reject-index-row--extra-property.json":   "JSON-only: Parquet durable schema has fixed columns; unknown JSON properties cannot exist in durableParquetRow",
		"reject-index-row--null-enrichments.json": "JSON-only: JSON null vs empty array for enrichments is not distinguishable in Parquet repeated groups",
	}
	seenAllowlisted := make(map[string]bool, len(jsonOnlySchemaRejects))
	schemaRejectsDir := filepath.Join(baseDir, "rejects", "schema")
	schemaEntries, err := os.ReadDir(schemaRejectsDir)
	require.NoError(t, err)
	testedSchemaRejects := 0
	for _, entry := range schemaEntries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "reject-index-row--") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if _, jsonOnly := jsonOnlySchemaRejects[entry.Name()]; jsonOnly {
			seenAllowlisted[entry.Name()] = true
			continue
		}
		raw, readErr := os.ReadFile(filepath.Join(schemaRejectsDir, entry.Name()))
		require.NoError(t, readErr)
		var lr durableindex.LogicalRow
		require.NoError(t, json.Unmarshal(raw, &lr), "schema reject %s must unmarshal into LogicalRow (or be explicitly classified if JSON-only)", entry.Name())
		pq := durableParquetFromLogicalRow(lr)
		rel := filepath.Join("rejects", "schema", entry.Name())
		assertValidatorParity(t, rel, pq)
		require.Error(t, validateDurableParquetRowContract(pq), "schema reject %s must be refused", rel)
		testedSchemaRejects++
	}
	for name := range jsonOnlySchemaRejects {
		require.True(t, seenAllowlisted[name], "allowlisted JSON-only schema reject %s no longer exists upstream", name)
	}
	require.GreaterOrEqual(t, testedSchemaRejects, 2, "expected representable schema-level row rejects (e.g. empty-revision, negative-size) to be tested")
}

func TestValidateDurableParquetRowContract_DeterministicMutationParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x676f6e696d627573, 0x76302e362e32))
	validT1 := "2026-06-01T00:00:00.000000000Z"
	validT2 := "2026-06-02T00:00:00.000000000Z"
	validT3 := "2026-06-03T00:00:00.000000000Z"

	namespaces := []string{"objects", "ns-1", "BAD_NS", "", "a/b", strings.Repeat("a", 130)}
	keys := []string{"alpha/file.dat", "caf\u00e9/item", "", string([]byte{0xff, 0xfe}), strings.Repeat("k", 4097)}
	revKinds := []string{"opaque-etag", "version-id", "UPPER", "", "bad space", strings.Repeat("r", 65)}
	revVals := []string{"etag-1", "", string([]byte{0xff}), strings.Repeat("v", 4097)}
	sizes := []int64{0, 1, 42, -1, durableindex.MaxExactInteger, durableindex.MaxExactInteger + 1}
	instants := []string{validT1, validT2, validT3, "", "2026-06-01T00:00:00Z", "2026-02-30T00:00:00.000000000Z", "not-a-time"}
	snapIDs := []string{"run_1", "run_2", "run_3", "", "bad/id", strings.Repeat("s", 130)}
	storageClasses := []string{"STANDARD", "", string([]byte{0xff}), strings.Repeat("c", 4097)}
	enrNames := []string{"content_type", "archive_status", "BadName", "", strings.Repeat("n", 129)}
	enrOps := []string{"head_object", "stat", "", "bad op"}

	pick := func(xs []string) string { return xs[rng.IntN(len(xs))] }

	accepted := 0
	refused := 0
	const iterations = 2000
	for i := 0; i < iterations; i++ {
		// Start from a valid base row so both valid and single/multi-field
		// invalid mutations are well-represented.
		row := durableParquetRow{
			Namespace:   "objects",
			Key:         "alpha/file.dat",
			Revision:    &durableParquetRevision{Kind: "opaque-etag", Value: "etag-1"},
			SizeBytes:   42,
			FirstSeen:   durableParquetStamp{SnapshotID: "run_1", At: validT1},
			LastSeen:    durableParquetStamp{SnapshotID: "run_2", At: validT2},
			LastChanged: durableParquetStamp{SnapshotID: "run_2", At: validT2},
		}
		mutations := rng.IntN(4) // 0..3 random field mutations
		for m := 0; m < mutations; m++ {
			switch rng.IntN(10) {
			case 0:
				row.Namespace = pick(namespaces)
			case 1:
				row.Key = pick(keys)
			case 2:
				row.SizeBytes = sizes[rng.IntN(len(sizes))]
			case 3:
				if rng.IntN(4) == 0 {
					row.Revision = nil
				} else {
					row.Revision = &durableParquetRevision{Kind: pick(revKinds), Value: pick(revVals)}
				}
			case 4:
				if rng.IntN(3) == 0 {
					row.LastModified = nil
				} else {
					lm := pick(instants)
					row.LastModified = &lm
				}
			case 5:
				if rng.IntN(3) == 0 {
					row.StorageClass = nil
				} else {
					sc := pick(storageClasses)
					row.StorageClass = &sc
				}
			case 6:
				row.FirstSeen = durableParquetStamp{SnapshotID: pick(snapIDs), At: pick(instants)}
			case 7:
				row.LastSeen = durableParquetStamp{SnapshotID: pick(snapIDs), At: pick(instants)}
				row.LastChanged = durableParquetStamp{SnapshotID: pick(snapIDs), At: pick(instants)}
			case 8:
				if rng.IntN(2) == 0 {
					row.Deleted = nil
				} else if rng.IntN(2) == 0 {
					del := row.LastChanged
					row.Deleted = &del
				} else {
					row.Deleted = &durableParquetStamp{SnapshotID: pick(snapIDs), At: pick(instants)}
				}
			case 9:
				nEnr := rng.IntN(3)
				row.Enrichments = make([]durableParquetEnrichment, 0, nEnr)
				for j := 0; j < nEnr; j++ {
					var val *string
					switch rng.IntN(4) {
					case 0:
						v := "application/octet-stream"
						val = &v
					case 1:
						v := string([]byte{0xff})
						val = &v
					case 2:
						v := strings.Repeat("x", durableindex.MaxEnrichmentBytes+1)
						val = &v
					}
					against := durableParquetRevision{Kind: pick(revKinds), Value: pick(revVals)}
					if row.Revision != nil && rng.IntN(2) == 0 {
						against = *row.Revision
					}
					row.Enrichments = append(row.Enrichments, durableParquetEnrichment{
						Name:            pick(enrNames),
						Value:           val,
						Operation:       pick(enrOps),
						ObservedAt:      pick(instants),
						AgainstRevision: against,
					})
				}
			}
		}
		assertValidatorParity(t, fmt.Sprintf("mutation[%d]", i), row)
		if validateDurableParquetRowContract(row) == nil {
			accepted++
		} else {
			refused++
		}
	}

	// Dedicated boundary case: >256 enrichments must be refused by both validators.
	tooMany := make([]durableParquetEnrichment, 257)
	for i := range tooMany {
		v := "ok"
		tooMany[i] = durableParquetEnrichment{
			Name:            fmt.Sprintf("attr_%03d", i),
			Value:           &v,
			Operation:       "head_object",
			ObservedAt:      validT2,
			AgainstRevision: durableParquetRevision{Kind: "opaque-etag", Value: "etag-1"},
		}
	}
	assertValidatorParity(t, "boundary/enrichments_gt_256", durableParquetRow{
		Namespace:   "objects",
		Key:         "alpha/file.dat",
		Revision:    &durableParquetRevision{Kind: "opaque-etag", Value: "etag-1"},
		SizeBytes:   42,
		FirstSeen:   durableParquetStamp{SnapshotID: "run_1", At: validT1},
		LastSeen:    durableParquetStamp{SnapshotID: "run_2", At: validT2},
		LastChanged: durableParquetStamp{SnapshotID: "run_2", At: validT2},
		Enrichments: tooMany,
	})

	require.Greater(t, accepted, 100, "expected mutation corpus to exercise valid rows")
	require.Greater(t, refused, 500, "expected mutation corpus to exercise refused rows")
}

func FuzzValidateDurableParquetRowContract(f *testing.F) {
	validAt := "2026-06-01T00:00:00.000000000Z"
	laterAt := "2026-06-02T00:00:00.000000000Z"
	f.Add("objects", "a/b.dat", "opaque-etag", "rev1", int64(42), validAt, "run_1", validAt, "run_1", validAt, "run_1", validAt, false, "content_type", "head_object", validAt)
	f.Add("objects", "a/b.dat", "ETAG", "rev1", int64(42), validAt, "run_1", validAt, "run_1", validAt, "run_1", validAt, false, "content_type", "head_object", validAt)
	f.Add("objects", "a/b.dat", "opaque-etag", "rev1", int64(42), "bad-ts", "run_1", validAt, "run_1", validAt, "run_1", validAt, false, "content_type", "head_object", validAt)
	f.Add("objects", "a/b.dat", "opaque-etag", "rev1", int64(42), validAt, "", validAt, "run_1", validAt, "run_1", validAt, false, "content_type", "head_object", validAt)
	f.Add("objects", "a/b.dat", "opaque-etag", "rev1", int64(42), validAt, "run_1", laterAt, "run_1", validAt, "run_1", validAt, true, "", "", "")
	f.Add("objects", "a/b.dat", "opaque-etag", "rev1", int64(-1), validAt, "run_1", validAt, "run_2", laterAt, "run_2", laterAt, true, "BadName", "bad op", validAt)

	f.Fuzz(func(t *testing.T, ns, key, revKind, revVal string, size int64, lastMod, fsID, fsAt, lsID, lsAt, lcID, lcAt string, deleted bool, enrName, enrOp, enrObs string) {
		row := durableParquetRow{
			Namespace:   ns,
			Key:         key,
			SizeBytes:   size,
			FirstSeen:   durableParquetStamp{SnapshotID: fsID, At: fsAt},
			LastSeen:    durableParquetStamp{SnapshotID: lsID, At: lsAt},
			LastChanged: durableParquetStamp{SnapshotID: lcID, At: lcAt},
		}
		if revKind != "" || revVal != "" {
			row.Revision = &durableParquetRevision{Kind: revKind, Value: revVal}
		}
		if lastMod != "" {
			lm := lastMod
			row.LastModified = &lm
		}
		if deleted {
			row.Deleted = &durableParquetStamp{SnapshotID: lcID, At: lcAt}
		}
		if enrName != "" || enrOp != "" || enrObs != "" {
			v := "val"
			row.Enrichments = []durableParquetEnrichment{{
				Name:            enrName,
				Value:           &v,
				Operation:       enrOp,
				ObservedAt:      enrObs,
				AgainstRevision: durableParquetRevision{Kind: revKind, Value: revVal},
			}}
		}
		assertValidatorParity(t, "fuzz", row)
	})
}

func TestWalkSegmentFilePrefixVerified_MultiPageSeekParity(t *testing.T) {
	const totalRows = 20000
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	sc := "STANDARD"
	ct := "application/octet-stream"
	as := "ARCHIVE"

	rows := make([]CurrentObjectRow, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		mod := base.Add(time.Duration(i) * time.Second)
		part := i / 400 // 50 parts: p00..p49
		sub := (i / 40) % 10
		item := i % 40
		r := CurrentObjectRow{
			IndexSetID:       "idx_multipage_test",
			RelKey:           fmt.Sprintf("p%02d/s%02d/item-%03d.dat", part, sub, item),
			SizeBytes:        int64(100 + i),
			LastModified:     &mod,
			ETag:             fmt.Sprintf("etag-%06d", i),
			StorageClass:     &sc,
			FirstSeenRunID:   "run_mp_1",
			FirstSeenAt:      mod,
			LastChangedRunID: "run_mp_1",
			LastChangedAt:    mod,
			LastSeenRunID:    "run_mp_1",
			LastSeenAt:       mod,
		}
		if i%3 == 0 {
			r.ContentType = &ct
			r.ArchiveStatus = &as
			r.HeadEnrichedAt = &mod
		}
		rows = append(rows, r)
	}

	sorted, err := normalizeAndSortSegmentRows(rows, "idx_multipage_test")
	require.NoError(t, err)
	pqRows := make([]durableParquetRow, 0, len(sorted))
	for _, r := range sorted {
		pqRows = append(pqRows, durableParquetFromCurrentRow(r, "run_mp_1"))
	}

	prefixes := []string{
		"p00/s00/item-000.dat", // exact first key
		"p00/s00/",             // first page
		"p05/s03/",             // mid-page start
		"p12/s07/",             // mid-file
		"p24/s09/",             // crosses row-group boundary in 3-RG layout
		"p25/",                 // spans multiple pages & row groups
		"p33/s04/",             // late mid-page start
		"p49/s09/",             // final page
		"p49/s09/item-039.dat", // exact last key
		"p25/s99/",             // in-range no match
		"zzz-past-end/",        // past last key
	}

	for _, maxRowsPerRG := range []int64{totalRows, 7000} {
		t.Run(fmt.Sprintf("maxRG=%d", maxRowsPerRG), func(t *testing.T) {
			dir := t.TempDir()
			var buf bytes.Buffer
			writer := parquet.NewGenericWriter[durableParquetRow](&buf,
				durableParquetSchema,
				parquet.Compression(&parquet.Zstd),
				parquet.DataPageVersion(2),
				parquet.PageBufferSize(1024), // forces dozens of pages per column
				parquet.MaxRowsPerRowGroup(maxRowsPerRG),
				parquet.CreatedBy("gonimbus", "indexsubstrate", "v1"),
				parquet.KeyValueMetadata("gonimbus.index_set_id", "idx_multipage_test"),
				parquet.KeyValueMetadata("gonimbus.run_id", "run_mp_1"),
				parquet.KeyValueMetadata("gonimbus.segment_format", SegmentFormatParquet),
				parquet.KeyValueMetadata("gonimbus.encoding_profile", "parquet-inventory/v0"),
			)
			_, writeErr := writer.Write(pqRows)
			require.NoError(t, writeErr)
			require.NoError(t, writer.Close())

			raw := buf.Bytes()
			sum := sha256.Sum256(raw)
			desc := segmentDescriptorFromParquet(SegmentWriterConfig{
				Dir:        dir,
				IndexSetID: "idx_multipage_test",
				RunID:      "run_mp_1",
			}, 0, pqRows, hex.EncodeToString(sum[:]))
			desc.SizeBytes = int64(len(raw))
			require.NoError(t, os.WriteFile(filepath.Join(dir, desc.Path), raw, 0o600))

			var fullRows []CurrentObjectRow
			require.NoError(t, WalkSegmentFileVerified(dir, desc, func(row CurrentObjectRow) error {
				fullRows = append(fullRows, row)
				return nil
			}))
			require.Len(t, fullRows, totalRows)

			for _, prefix := range prefixes {
				var want []CurrentObjectRow
				for _, r := range fullRows {
					if strings.HasPrefix(r.RelKey, prefix) {
						want = append(want, r)
					}
				}
				var got []CurrentObjectRow
				stats, walkErr := WalkSegmentFilePrefixVerified(context.Background(), dir, desc, prefix, func(row CurrentObjectRow) error {
					got = append(got, row)
					return nil
				})
				require.NoError(t, walkErr, "prefix=%s", prefix)
				require.Equal(t, want, got, "prefix=%s", prefix)
				require.Equal(t, int64(totalRows-len(want)), stats.RowsPrefixPruned, "prefix=%s", prefix)
			}
		})
	}
}
