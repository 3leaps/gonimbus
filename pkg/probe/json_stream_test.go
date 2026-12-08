package probe

import (
	"bytes"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// runJSONStreamLoop mirrors internal/cmd/content_probe.go's until_resolved loop
// including early termination on RequiredSettledForTermination.
func runJSONStreamLoop(p *Prober, data []byte, chunkBytes, maxBytes int, initialVars map[string]string) (referenceRunOutcome, streamStats) {
	readLimit := maxBytes
	exhaustsObject := false
	if len(data) > 0 && len(data) <= readLimit {
		readLimit = len(data)
		exhaustsObject = true
	}

	session := p.NewStreamSession(initialVars)
	defer session.Close()

	var (
		bytesRead    int64
		lastErr      error
		lastProbeRes *Result
	)
	termination := TerminationStreamExhausted

	for start := 0; start < readLimit; {
		end := start + chunkBytes
		if end > readLimit {
			end = readLimit
		}
		chunk := data[start:end]
		if len(chunk) == 0 {
			termination = TerminationStreamExhausted
			break
		}
		bytesRead += int64(len(chunk))
		atReadLimit := int(bytesRead) >= readLimit

		res, err := session.FeedChunk(chunk, bytesRead, "", atReadLimit, func(err error) bool {
			return (!atReadLimit || !exhaustsObject) && isIncompleteTestErr(err)
		})
		if err != nil {
			lastErr = err
			if isIncompleteTestErr(err) && atReadLimit && !exhaustsObject {
				termination = TerminationMaxBytesReached
			} else {
				termination = TerminationParseError
			}
			break
		}
		lastProbeRes = res
		allResolved := p.RequiredResolvedForTermination(res)
		if allResolved || session.RequiredSettledForTermination(res) {
			if allResolved {
				termination = TerminationAllRequiredResolved
			} else if atReadLimit && exhaustsObject {
				termination = TerminationStreamExhausted
			} else {
				termination = TerminationAllRequiredSettled
			}
			res.Audit.TerminationReason = termination
			FinalizeAuditForTermination(&res.Audit)
			return referenceRunOutcome{
				finalRes:    res,
				termination: termination,
				bytesRead:   bytesRead,
			}, session.statsSnapshot()
		}
		if atReadLimit {
			if exhaustsObject {
				termination = TerminationStreamExhausted
			} else {
				termination = TerminationMaxBytesReached
			}
			break
		}
		start += len(chunk)
	}

	if termination != TerminationParseError && int(bytesRead) >= maxBytes && !exhaustsObject {
		termination = TerminationMaxBytesReached
	}
	res, err := session.Finalize(bytesRead, termination)
	if err != nil {
		if termination != TerminationMaxBytesReached && termination != TerminationParseError && isIncompleteTestErr(err) {
			termination = TerminationParseError
		}
		if lastProbeRes != nil {
			res = lastProbeRes
			res.Audit.BytesRead = bytesRead
		} else {
			res = p.UnresolvedResult(bytesRead, termination)
		}
		lastErr = err
	}
	res.Audit.TerminationReason = termination
	FinalizeAuditForTermination(&res.Audit)
	return referenceRunOutcome{
		finalRes:    res,
		finalErr:    lastErr,
		termination: termination,
		bytesRead:   bytesRead,
	}, session.statsSnapshot()
}

// TestJSONPathFixedWindowV054Goldens locks down v0.5.4 fixed_window formatting
// parity for scalars and composites alongside the lossless large-integer fix
// and null-as-unresolved behavior.
func TestJSONPathFixedWindowV054Goldens(t *testing.T) {
	doc := []byte(`{
		"str": "hello world",
		"bool_t": true,
		"bool_f": false,
		"small_int": 42,
		"zero": 0,
		"neg_int": -7,
		"frac_one": 1.0,
		"exp_thousand": 1e3,
		"pi": 3.14,
		"large_int": 9007199254740993,
		"neg_large_int": -9007199254740993,
		"huge_int": 12345678901234567890,
		"null_val": null,
		"empty_str": "   ",
		"comp_obj": {"a": 1.0, "b": 1e3, "c": 3.14, "big": 9007199254740993, "flag": true, "n": null},
		"comp_arr": [1.0, 1e3, 9007199254740993, "ok"]
	}`)

	cfg := Config{
		Extract: []ExtractorConfig{
			{Name: "str", Type: "json_path", JSONPath: "$.str"},
			{Name: "bool_t", Type: "json_path", JSONPath: "$.bool_t"},
			{Name: "bool_f", Type: "json_path", JSONPath: "$.bool_f"},
			{Name: "small_int", Type: "json_path", JSONPath: "$.small_int"},
			{Name: "zero", Type: "json_path", JSONPath: "$.zero"},
			{Name: "neg_int", Type: "json_path", JSONPath: "$.neg_int"},
			{Name: "frac_one", Type: "json_path", JSONPath: "$.frac_one"},
			{Name: "exp_thousand", Type: "json_path", JSONPath: "$.exp_thousand"},
			{Name: "pi", Type: "json_path", JSONPath: "$.pi"},
			{Name: "large_int", Type: "json_path", JSONPath: "$.large_int"},
			{Name: "neg_large_int", Type: "json_path", JSONPath: "$.neg_large_int"},
			{Name: "huge_int", Type: "json_path", JSONPath: "$.huge_int"},
			{Name: "null_val", Type: "json_path", JSONPath: "$.null_val"},
			{Name: "empty_str", Type: "json_path", JSONPath: "$.empty_str"},
			{Name: "comp_obj", Type: "json_path", JSONPath: "$.comp_obj"},
			{Name: "comp_arr", Type: "json_path", JSONPath: "$.comp_arr"},
		},
	}

	p, err := New(cfg)
	require.NoError(t, err)

	vars, err := p.Probe(doc)
	require.NoError(t, err)

	require.Equal(t, "hello world", vars["str"])
	require.Equal(t, "true", vars["bool_t"])
	require.Equal(t, "false", vars["bool_f"])
	require.Equal(t, "42", vars["small_int"])
	require.Equal(t, "0", vars["zero"])
	require.Equal(t, "-7", vars["neg_int"])
	require.Equal(t, "1", vars["frac_one"])
	require.Equal(t, "1000", vars["exp_thousand"])
	require.Equal(t, "3.14", vars["pi"])
	require.Equal(t, "9007199254740993", vars["large_int"])
	require.Equal(t, "-9007199254740993", vars["neg_large_int"])
	require.Equal(t, "12345678901234567890", vars["huge_int"])
	require.Equal(t, `{"a":1,"b":1000,"big":9007199254740993,"c":3.14,"flag":true,"n":null}`, vars["comp_obj"])
	require.Equal(t, `[1,1000,9007199254740993,"ok"]`, vars["comp_arr"])

	_, hasNull := vars["null_val"]
	require.False(t, hasNull, "JSON null must be unresolved (missing)")
	_, hasEmpty := vars["empty_str"]
	require.False(t, hasEmpty, "whitespace-only string must be unresolved")
}

func TestJSONPathFixedWindowNullRequiredMissingPolicy(t *testing.T) {
	cfg := Config{
		QuarantinePrefix: "_unresolved/",
		Extract: []ExtractorConfig{
			{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true, OnMissing: OnMissingQuarantine},
		},
	}
	p, err := New(cfg)
	require.NoError(t, err)

	res, err := p.ProbeDetailed([]byte(`{"id":null}`), 11, TerminationFixedWindow)
	require.NoError(t, err)
	require.False(t, p.AllRequiredResolved(res.Vars))

	routing, failed := p.ApplyMissingPolicies(res.Vars, &res.Audit)
	require.False(t, failed)
	require.Equal(t, "quarantine", routing)
	require.Equal(t, "_unresolved", res.Vars["id"])
}

func TestJSONStreamCorpus(t *testing.T) {
	cases := []struct {
		name            string
		cfg             Config
		data            []byte
		chunkBytes      int
		maxBytes        int
		wantTermination string
		wantVars        map[string]string
		wantRouting     string
		wantFailed      bool
		wantErr         bool
		wantMaxBytes    int64 // if > 0, assert bytesRead <= wantMaxBytes
	}{
		{
			name: "resolves in chunk 1",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "64"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.meta.id", Required: true}},
			},
			data:            []byte(`{"meta":{"id":"rec-001"},"pad":"` + strings.Repeat("x", 1024) + `"}`),
			chunkBytes:      64,
			maxBytes:        4096,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"id": "rec-001"},
			wantRouting:     "normal",
			wantMaxBytes:    64,
		},
		{
			name: "resolves in later chunk",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "64"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.meta.id", Required: true}},
			},
			data:            []byte(`{"pad":"` + strings.Repeat("a", 200) + `","meta":{"id":"rec-later"},"tail":"` + strings.Repeat("z", 1024) + `"}`),
			chunkBytes:      64,
			maxBytes:        4096,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"id": "rec-later"},
			wantRouting:     "normal",
			wantMaxBytes:    320,
		},
		{
			name: "exact chunk boundary at value end",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "20"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true}},
			},
			// `{"id":"exact-val12"}` is 20 bytes
			data:            []byte(`{"id":"exact-val12"}`),
			chunkBytes:      20,
			maxBytes:        1024,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"id": "exact-val12"},
			wantRouting:     "normal",
		},
		{
			name: "split multi-byte UTF-8 and unicode escapes across tiny chunks",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "3"},
				Extract: []ExtractorConfig{
					{Name: "label", Type: "json_path", JSONPath: "$.label", Required: true},
					{Name: "escaped", Type: "json_path", JSONPath: "$.escaped", Required: true},
				},
			},
			data:            []byte(`{"label":"café-日本語-🚀","escaped":"hi\u0020\uD83D\uDE00\u0021"}`),
			chunkBytes:      3,
			maxBytes:        1024,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"label": "café-日本語-🚀", "escaped": "hi 😀!"},
			wantRouting:     "normal",
		},
		{
			name: "nested objects and array indices",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "19"},
				Extract: []ExtractorConfig{
					{Name: "item_id", Type: "json_path", JSONPath: "$.items[2].meta.id", Required: true},
					{Name: "first_tag", Type: "json_path", JSONPath: "a.b[0].tag", Required: true},
				},
			},
			data:            []byte(`{"a":{"b":[{"tag":"alpha"},{"tag":"beta"}]},"items":[{"meta":{"id":"i0"}},{"meta":{"id":"i1"}},{"meta":{"id":"i2"}}]}`),
			chunkBytes:      19,
			maxBytes:        4096,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"item_id": "i2", "first_tag": "alpha"},
			wantRouting:     "normal",
		},
		{
			name: "top-level array path",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "11"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "[0].id", Required: true}},
			},
			data:            []byte(`[{"id":"root-arr-0"},{"id":"root-arr-1"}]`),
			chunkBytes:      11,
			maxBytes:        1024,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"id": "root-arr-0"},
			wantRouting:     "normal",
		},
		{
			name: "multiple json_path extractors in different chunks plus derived",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "32"},
				Extract: []ExtractorConfig{
					{Name: "event_date", Type: "json_path", JSONPath: "$.header.date", Required: true},
					{Name: "region", Type: "json_path", JSONPath: "$.body.region", Required: true},
				},
				Derived: []DerivedConfig{
					{Name: "year", From: "event_date", Transform: TransformSubstring, Args: map[string]any{"start": 0, "end": 4}},
					{Name: "region_upper", From: "region", Transform: TransformUppercase},
				},
			},
			data:            []byte(`{"header":{"date":"2026-08-19"},"pad":"` + strings.Repeat("p", 120) + `","body":{"region":"us-west"}}`),
			chunkBytes:      32,
			maxBytes:        4096,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"event_date": "2026-08-19", "region": "us-west", "year": "2026", "region_upper": "US-WEST"},
			wantRouting:     "normal",
		},
		{
			name: "mixed json_path and regex extractors",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "32"},
				Extract: []ExtractorConfig{
					{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true},
					{Name: "code", Type: "regex", Pattern: `CODE-([0-9]{4})`, Group: 1, Required: true},
				},
			},
			data:            []byte(`{"id":"j-1","pad":"` + strings.Repeat("x", 90) + `","note":"ref CODE-7742 end"}`),
			chunkBytes:      32,
			maxBytes:        4096,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"id": "j-1", "code": "7742"},
			wantRouting:     "normal",
		},
		{
			name: "overlapping composite and nested scalar targets in single pass",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "13"},
				Extract: []ExtractorConfig{
					{Name: "meta", Type: "json_path", JSONPath: "$.meta", Required: true},
					{Name: "id", Type: "json_path", JSONPath: "$.meta.id", Required: true},
				},
			},
			data:            []byte(`{"meta":{"id":"m-9","v":1.0,"big":9007199254740993}}`),
			chunkBytes:      13,
			maxBytes:        4096,
			wantTermination: TerminationAllRequiredResolved,
			wantVars:        map[string]string{"meta": `{"big":9007199254740993,"id":"m-9","v":1}`, "id": "m-9"},
			wantRouting:     "normal",
		},
		{
			name: "never resolves max_bytes_reached with fail",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "128", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.missing", Required: true, OnMissing: OnMissingFail}},
			},
			data:            []byte(`{"pad":"` + strings.Repeat("a", 512) + `","missing":"late"}`),
			chunkBytes:      32,
			maxBytes:        128,
			wantTermination: TerminationMaxBytesReached,
			wantRouting:     "normal",
			wantFailed:      true,
		},
		{
			name: "never resolves max_bytes_reached with quarantine",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "128", ChunkBytes: "32"},
				QuarantinePrefix: "_unresolved/",
				Extract:          []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.missing", Required: true, OnMissing: OnMissingQuarantine}},
			},
			data:            []byte(`{"pad":"` + strings.Repeat("a", 512) + `","missing":"late"}`),
			chunkBytes:      32,
			maxBytes:        128,
			wantTermination: TerminationMaxBytesReached,
			wantVars:        map[string]string{"id": "_unresolved"},
			wantRouting:     "quarantine",
		},
		{
			name: "never resolves stream_exhausted with quarantine",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "32"},
				QuarantinePrefix: "_unresolved/",
				Extract:          []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.missing", Required: true, OnMissing: OnMissingQuarantine}},
			},
			data:            []byte(`{"other":"value"}`),
			chunkBytes:      32,
			maxBytes:        1024,
			wantTermination: TerminationStreamExhausted,
			wantVars:        map[string]string{"id": "_unresolved"},
			wantRouting:     "quarantine",
		},
		{
			name: "early syntax error before resolution yields parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true}},
			},
			data:            []byte(`{"bad": ]}`),
			chunkBytes:      32,
			maxBytes:        1024,
			wantTermination: TerminationParseError,
			wantFailed:      true,
			wantErr:         true,
		},
		{
			name: "late syntax error before resolution yields parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true}},
			},
			data:            []byte(`{"pad":"` + strings.Repeat("x", 80) + `", invalid}`),
			chunkBytes:      32,
			maxBytes:        1024,
			wantTermination: TerminationParseError,
			wantFailed:      true,
			wantErr:         true,
		},
		{
			name: "UTF-8 BOM rejected per RFC 8259",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true}},
			},
			data:            append([]byte{0xEF, 0xBB, 0xBF}, []byte(`{"id":"ok"}`)...),
			chunkBytes:      32,
			maxBytes:        1024,
			wantTermination: TerminationParseError,
			wantFailed:      true,
			wantErr:         true,
		},
		{
			name: "truncated JSON at stream_exhausted yields parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true}},
			},
			data:            []byte(`{"other":"value"`),
			chunkBytes:      32,
			maxBytes:        1024,
			wantTermination: TerminationParseError,
			wantFailed:      true,
			wantErr:         true,
		},
		{
			name: "truncated number at max_bytes does not emit partial digits",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "10", ChunkBytes: "10"},
				QuarantinePrefix: "_unresolved/",
				Extract:          []ExtractorConfig{{Name: "n", Type: "json_path", JSONPath: "$.n", Required: true, OnMissing: OnMissingQuarantine}},
			},
			// First 10 bytes: `{"n":12345` out of `{"n":123456789}`
			data:            []byte(`{"n":123456789}`),
			chunkBytes:      10,
			maxBytes:        10,
			wantTermination: TerminationMaxBytesReached,
			wantVars:        map[string]string{"n": "_unresolved"},
			wantRouting:     "quarantine",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(tc.cfg)
			require.NoError(t, err)

			out, _ := runJSONStreamLoop(p, tc.data, tc.chunkBytes, tc.maxBytes, nil)
			require.Equal(t, tc.wantTermination, out.termination)
			if tc.wantErr {
				require.Error(t, out.finalErr)
			}
			if tc.wantMaxBytes > 0 {
				require.LessOrEqual(t, out.bytesRead, tc.wantMaxBytes)
			}

			routing, failed := p.ApplyMissingPolicies(out.finalRes.Vars, &out.finalRes.Audit)
			require.Equal(t, tc.wantFailed, failed)
			if tc.wantRouting != "" {
				require.Equal(t, tc.wantRouting, routing)
			}
			for k, v := range tc.wantVars {
				require.Equal(t, v, out.finalRes.Vars[k], "var %s", k)
			}
		})
	}
}

func TestJSONStreamFirstOccurrenceSettlesEarly(t *testing.T) {
	pad := strings.Repeat("x", 8*1024)

	cases := []struct {
		name        string
		data        []byte
		onMissing   string
		wantRouting string
		wantFailed  bool
	}{
		{
			name:        "null settles early with quarantine ignoring later duplicate key",
			data:        []byte(`{"id":null,"pad":"` + pad + `","id":"duplicate-should-not-be-read"}`),
			onMissing:   OnMissingQuarantine,
			wantRouting: "quarantine",
			wantFailed:  false,
		},
		{
			name:        "null settles early with fail ignoring later duplicate key",
			data:        []byte(`{"id":null,"pad":"` + pad + `","id":"duplicate-should-not-be-read"}`),
			onMissing:   OnMissingFail,
			wantRouting: "normal",
			wantFailed:  true,
		},
		{
			name:        "empty string settles early with quarantine ignoring later duplicate key",
			data:        []byte(`{"id":"","pad":"` + pad + `","id":"duplicate-should-not-be-read"}`),
			onMissing:   OnMissingQuarantine,
			wantRouting: "quarantine",
			wantFailed:  false,
		},
		{
			name:        "whitespace string settles early with fail ignoring later duplicate key",
			data:        []byte(`{"id":"   \t\n ","pad":"` + pad + `","id":"duplicate-should-not-be-read"}`),
			onMissing:   OnMissingFail,
			wantRouting: "normal",
			wantFailed:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "65536", ChunkBytes: "64"},
				Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true, OnMissing: tc.onMissing}},
			}
			if tc.onMissing == OnMissingQuarantine {
				cfg.QuarantinePrefix = "_unresolved/"
			}
			p, err := New(cfg)
			require.NoError(t, err)

			out, stats := runJSONStreamLoop(p, tc.data, 64, 65536, nil)
			require.Equal(t, TerminationAllRequiredSettled, out.termination)
			require.Equal(t, int64(64), out.bytesRead, "must stop after chunk 1 without reading to max_bytes")
			require.Equal(t, int64(64), stats.JSONBytesFed)

			routing, failed := p.ApplyMissingPolicies(out.finalRes.Vars, &out.finalRes.Audit)
			require.Equal(t, tc.wantRouting, routing)
			require.Equal(t, tc.wantFailed, failed)
			if tc.onMissing == OnMissingQuarantine {
				require.Equal(t, "_unresolved", out.finalRes.Vars["id"])
			} else {
				_, exists := out.finalRes.Vars["id"]
				require.False(t, exists)
			}
		})
	}
}

func TestJSONStreamLinearScaling(t *testing.T) {
	cfg := Config{
		ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "32MB", ChunkBytes: "64KB"},
		QuarantinePrefix: "_unresolved/",
		Extract:          []ExtractorConfig{{Name: "target", Type: "json_path", JSONPath: "$.target", Required: true, OnMissing: OnMissingQuarantine}},
	}
	p, err := New(cfg)
	require.NoError(t, err)

	makeDoc := func(sizeBytes int) []byte {
		var buf bytes.Buffer
		buf.Grow(sizeBytes + 256)
		buf.WriteString(`{"records":[`)
		elem := `{"k":"` + strings.Repeat("0123456789abcdef", 64) + `"}`
		first := true
		for buf.Len() < sizeBytes {
			if !first {
				buf.WriteByte(',')
			}
			first = false
			buf.WriteString(elem)
		}
		buf.WriteString(`],"target":"found-at-end"}`)
		return buf.Bytes()
	}

	sizes := []int{4 << 20, 8 << 20, 16 << 20}
	var results []struct {
		size   int64
		fed    int64
		tokens int64
	}
	for _, sz := range sizes {
		doc := makeDoc(sz)
		out, stats := runJSONStreamLoop(p, doc, 64<<10, 32<<20, nil)
		require.Equal(t, TerminationAllRequiredResolved, out.termination)
		require.Equal(t, "found-at-end", out.finalRes.Vars["target"])
		require.Equal(t, int64(len(doc)), stats.JSONBytesFed, "each byte must be fed at most once")
		results = append(results, struct {
			size   int64
			fed    int64
			tokens int64
		}{size: int64(len(doc)), fed: stats.JSONBytesFed, tokens: stats.JSONTokenCount})
	}

	// Verify linear growth: doubling document size doubles JSONBytesFed and JSONTokenCount
	// within a tight tolerance (strictly < 2.2x, never quadratic 4x).
	for i := 1; i < len(results); i++ {
		prev := results[i-1]
		cur := results[i]
		fedRatio := float64(cur.fed) / float64(prev.fed)
		tokRatio := float64(cur.tokens) / float64(prev.tokens)
		require.InDelta(t, 2.0, fedRatio, 0.15, "JSONBytesFed ratio should be ~2.0, got %.3f", fedRatio)
		require.InDelta(t, 2.0, tokRatio, 0.15, "JSONTokenCount ratio should be ~2.0, got %.3f", tokRatio)
	}
}

func TestJSONStreamDifferentialAgainstFixedWindow(t *testing.T) {
	docs := []struct {
		name string
		data []byte
		cfg  Config
	}{
		{
			name: "scalars and composites",
			data: []byte(`{"s":"hello","b":true,"i":42,"big":9007199254740993,"f":1.0,"e":1e3,"pi":3.14,"n":null,"obj":{"x":1.0,"y":9007199254740993},"arr":[1.0,2,true,"z"]}`),
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "17"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{
					{Name: "s", Type: "json_path", JSONPath: "$.s"},
					{Name: "b", Type: "json_path", JSONPath: "$.b"},
					{Name: "i", Type: "json_path", JSONPath: "$.i"},
					{Name: "big", Type: "json_path", JSONPath: "$.big"},
					{Name: "f", Type: "json_path", JSONPath: "$.f"},
					{Name: "e", Type: "json_path", JSONPath: "$.e"},
					{Name: "pi", Type: "json_path", JSONPath: "$.pi"},
					{Name: "n", Type: "json_path", JSONPath: "$.n"},
					{Name: "obj", Type: "json_path", JSONPath: "$.obj"},
					{Name: "arr", Type: "json_path", JSONPath: "$.arr", Required: true},
				},
			},
		},
		{
			name: "nested arrays and unicode",
			data: []byte(`{"rows":[{"id":1,"name":"αβγ"},{"id":9007199254740995,"name":"delta\u0020end"}]}`),
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "7"},
				Extract: []ExtractorConfig{
					{Name: "id", Type: "json_path", JSONPath: "$.rows[1].id", Required: true},
					{Name: "name", Type: "json_path", JSONPath: "$.rows[1].name", Required: true},
				},
			},
		},
		{
			name: "root array with nested objects",
			data: []byte(`[{"k":"v0"},{"k":"v1","meta":{"c":2.0}}]`),
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: "5"},
				Extract: []ExtractorConfig{
					{Name: "k", Type: "json_path", JSONPath: "[1].k", Required: true},
					{Name: "meta", Type: "json_path", JSONPath: "[1].meta", Required: true},
				},
			},
		},
	}

	chunkSizes := []int{1, 3, 7, 17, 64, 4096}
	for _, doc := range docs {
		t.Run(doc.name, func(t *testing.T) {
			fixedCfg := doc.cfg
			fixedCfg.ReadStrategy = ReadStrategyConfig{Mode: ReadStrategyFixedWindow}
			fixedProber, err := New(fixedCfg)
			require.NoError(t, err)
			wantVars, err := fixedProber.Probe(doc.data)
			require.NoError(t, err)

			streamProber, err := New(doc.cfg)
			require.NoError(t, err)
			for _, cs := range chunkSizes {
				out, _ := runJSONStreamLoop(streamProber, doc.data, cs, 4096, nil)
				require.NoError(t, out.finalErr, "chunk=%d", cs)
				require.Equal(t, wantVars, out.finalRes.Vars, fmt.Sprintf("chunk=%d mismatch", cs))
			}
		})
	}
}

func TestJSONStreamNoGoroutineLeak(t *testing.T) {
	cfg := Config{
		ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "32"},
		QuarantinePrefix: "_unresolved/",
		Extract:          []ExtractorConfig{{Name: "target", Type: "json_path", JSONPath: "$.target", Required: true, OnMissing: OnMissingQuarantine}},
	}
	p, err := New(cfg)
	require.NoError(t, err)

	runtime.GC()
	time.Sleep(10 * time.Millisecond)
	before := runtime.NumGoroutine()

	for i := 0; i < 50; i++ {
		// 1. Close immediately without feeding.
		s1 := p.NewStreamSession(nil)
		s1.Close()
		s1.Close()

		// 2. Partial chunk then abort.
		s2 := p.NewStreamSession(nil)
		_, _ = s2.FeedChunk([]byte(`{"pad":"partial`), 15, "", false, isIncompleteTestErr)
		s2.Close()

		// 3. Normal early resolution.
		s3 := p.NewStreamSession(nil)
		_, _ = s3.FeedChunk([]byte(`{"target":"ok","rest":"more"}`), 29, "", false, isIncompleteTestErr)
		s3.Close()

		// 4. Settled missing (null) early stop.
		s4 := p.NewStreamSession(nil)
		_, _ = s4.FeedChunk([]byte(`{"target":null,"rest":"more"}`), 29, "", false, isIncompleteTestErr)
		s4.Close()

		// 5. Parse error exit path.
		s5 := p.NewStreamSession(nil)
		_, _ = s5.FeedChunk([]byte(`{invalid}`), 9, "", false, isIncompleteTestErr)
		s5.Close()

		// 6. Clean EOF exit path.
		s6 := p.NewStreamSession(nil)
		_, _ = s6.FeedChunk([]byte(`{"other":"v"}`), 13, "", true, isIncompleteTestErr)
		s6.Close()
	}

	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	after := runtime.NumGoroutine()
	require.LessOrEqual(t, after, before+2, "JSON decoder goroutines leaked: before=%d after=%d", before, after)
}

func TestStreamSessionRegexDerivedDoesNotSettlePrematurely(t *testing.T) {
	cfg := Config{
		ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "64", ChunkBytes: "7"},
		Extract: []ExtractorConfig{
			{Name: "date", Type: "regex", Pattern: `DATE=([0-9]+)`, Group: 1, Required: true},
		},
		Derived: []DerivedConfig{
			{Name: "year", From: "date", Transform: TransformSubstring, Args: map[string]any{"start": 0, "end": 4}},
		},
	}
	p, err := New(cfg)
	require.NoError(t, err)

	// Chunk 1 (7 bytes) is "DATE=20": regex matches "20", year=substring(0,4)
	// fails on chunk 1. The session must NOT treat the regex match as settled
	// and must continue reading chunk 2 ("26;") so year resolves to "2026".
	out, _ := runJSONStreamLoop(p, []byte("DATE=2026;"), 7, 64, nil)
	require.NoError(t, out.finalErr)
	require.Equal(t, TerminationAllRequiredResolved, out.termination)
	require.Equal(t, "2026", out.finalRes.Vars["date"])
	require.Equal(t, "2026", out.finalRes.Vars["year"])
}

func TestJSONStreamOptionalMissingDoesNotDiscardRequiredAtMaxBytes(t *testing.T) {
	cfg := Config{
		ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "32", ChunkBytes: "32"},
		Extract: []ExtractorConfig{
			{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true},
			{Name: "missing", Type: "json_path", JSONPath: "$.missing", Required: false},
		},
	}
	p, err := New(cfg)
	require.NoError(t, err)

	// First 32 bytes: `{"id":"ok","padding":"0123456789` (truncated mid-string at max_bytes)
	data := []byte(`{"id":"ok","padding":"` + strings.Repeat("0123456789", 8) + `"}`)
	out, _ := runJSONStreamLoop(p, data, 32, 32, nil)
	require.NoError(t, out.finalErr)
	require.Equal(t, TerminationAllRequiredResolved, out.termination)
	require.Equal(t, "ok", out.finalRes.Vars["id"])

	routing, failed := p.ApplyMissingPolicies(out.finalRes.Vars, &out.finalRes.Audit)
	require.False(t, failed)
	require.Equal(t, "normal", routing)
}

func TestJSONStreamSelfDelimitedScalarsAtExactChunkBoundary(t *testing.T) {
	pad := `"padding":"` + strings.Repeat("x", 256) + `"}`
	cases := []struct {
		name            string
		prefix          string
		suffix          string
		wantTermination string
		wantVal         string
	}{
		{name: "null with comma at exact boundary", prefix: `{"id":null,`, suffix: pad, wantTermination: TerminationAllRequiredSettled},
		{name: "null with closing brace at exact boundary", prefix: `{"id":null}`, suffix: "", wantTermination: TerminationStreamExhausted},
		{name: "empty string with comma at exact boundary", prefix: `{"id":"",`, suffix: pad, wantTermination: TerminationAllRequiredSettled},
		{name: "whitespace string with comma at exact boundary", prefix: `{"id":"   ",`, suffix: pad, wantTermination: TerminationAllRequiredSettled},
		{name: "string value with comma at exact boundary", prefix: `{"id":"ok",`, suffix: pad, wantTermination: TerminationAllRequiredResolved, wantVal: "ok"},
		{name: "true with comma at exact boundary", prefix: `{"id":true,`, suffix: pad, wantTermination: TerminationAllRequiredResolved, wantVal: "true"},
		{name: "false with comma at exact boundary", prefix: `{"id":false,`, suffix: pad, wantTermination: TerminationAllRequiredResolved, wantVal: "false"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chunkLen := len(tc.prefix)
			cfg := Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4096", ChunkBytes: fmt.Sprintf("%d", chunkLen)},
				QuarantinePrefix: "_unresolved/",
				Extract:          []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true, OnMissing: OnMissingQuarantine}},
			}
			p, err := New(cfg)
			require.NoError(t, err)

			data := []byte(tc.prefix + tc.suffix)
			out, stats := runJSONStreamLoop(p, data, chunkLen, 4096, nil)
			require.NoError(t, out.finalErr)
			require.Equal(t, tc.wantTermination, out.termination)
			require.Equal(t, int64(chunkLen), out.bytesRead, "must settle/resolve on chunk 1 without reading chunk 2")
			require.Equal(t, int64(chunkLen), stats.JSONBytesFed)
			if tc.wantVal != "" {
				require.Equal(t, tc.wantVal, out.finalRes.Vars["id"])
			}
		})
	}
}

func TestJSONStreamSyntaxErrorAtMaxBytesPreservesParseError(t *testing.T) {
	cfg := Config{
		ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "8", ChunkBytes: "8"},
		Extract:      []ExtractorConfig{{Name: "id", Type: "json_path", JSONPath: "$.id", Required: true}},
	}
	p, err := New(cfg)
	require.NoError(t, err)

	// 9-byte object; first 8 bytes `{"id": ]` contain a genuine syntax error right at max_bytes.
	data := []byte(`{"id": ]}`)
	out, _ := runJSONStreamLoop(p, data, 8, 8, nil)
	require.Error(t, out.finalErr)
	require.Equal(t, TerminationParseError, out.termination)
}

func TestJSONStreamNestingDepthLimit(t *testing.T) {
	deepDepth := maxJSONNestingDepth + 1
	cases := []struct {
		name string
		path string
		data []byte
	}{
		{
			name: "unselected deeply nested array",
			path: "$.target",
			data: []byte(`{"pad":` + strings.Repeat("[", deepDepth) + `1` + strings.Repeat("]", deepDepth) + `,"target":"ok"}`),
		},
		{
			name: "unselected deeply nested object",
			path: "$.target",
			data: []byte(`{"pad":` + strings.Repeat(`{"a":`, deepDepth) + `1` + strings.Repeat("}", deepDepth) + `,"target":"ok"}`),
		},
		{
			name: "selected composite deeply nested array",
			path: "$.target",
			data: []byte(`{"target":` + strings.Repeat("[", deepDepth) + `1` + strings.Repeat("]", deepDepth) + `}`),
		},
		{
			name: "selected composite deeply nested object",
			path: "$.target",
			data: []byte(`{"target":` + strings.Repeat(`{"a":`, deepDepth) + `1` + strings.Repeat("}", deepDepth) + `}`),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1MB", ChunkBytes: "4KB"},
				Extract:      []ExtractorConfig{{Name: "target", Type: "json_path", JSONPath: tc.path, Required: true}},
			}
			p, err := New(cfg)
			require.NoError(t, err)

			out, _ := runJSONStreamLoop(p, tc.data, 4096, 1<<20, nil)
			require.Error(t, out.finalErr)
			require.Contains(t, out.finalErr.Error(), "exceeded max")
			require.Equal(t, TerminationParseError, out.termination)
			_, hasTarget := out.finalRes.Vars["target"]
			require.False(t, hasTarget)
		})
	}

	t.Run("walker explicit maxDepth guard enforces cap independently of stdlib", func(t *testing.T) {
		w := newJSONTokenWalker(bytes.NewReader([]byte(`{"a":{"b":{"c":1}}}`)), nil)
		w.maxDepth = 2
		err := w.walk(nil, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeded max nesting depth 2")
	})
}

func TestJSONStreamInvalidPostValueDelimiterRejected(t *testing.T) {
	cases := []struct {
		name       string
		path       string
		data       []byte
		chunkSizes []int
	}{
		{name: "leading zero number 01", path: "$.n", data: []byte(`{"n":01}`), chunkSizes: []int{64, 6, 3}},
		{name: "negative leading zero -01", path: "$.n", data: []byte(`{"n":-01}`), chunkSizes: []int{64, 7, 3}},
		{name: "number with trailing ident 123x", path: "$.n", data: []byte(`{"n":123x}`), chunkSizes: []int{64, 8, 4}},
		{name: "malformed float 1.2.3", path: "$.n", data: []byte(`{"n":1.2.3}`), chunkSizes: []int{64, 8, 4}},
		{name: "string with trailing ident", path: "$.s", data: []byte(`{"s":"ok"x}`), chunkSizes: []int{64, 9, 7, 4}},
		{name: "bool true with trailing ident", path: "$.b", data: []byte(`{"b":truex}`), chunkSizes: []int{64, 9, 8, 4}},
		{name: "bool false with trailing ident", path: "$.b", data: []byte(`{"b":falsex}`), chunkSizes: []int{64, 10, 8, 4}},
		{name: "null with trailing ident", path: "$.z", data: []byte(`{"z":nullx}`), chunkSizes: []int{64, 9, 8, 4}},
		{name: "truncated bool inside object at EOF", path: "$.b", data: []byte(`{"b":true`), chunkSizes: []int{64, 9, 4}},
		{name: "composite object with trailing ident", path: "$.v", data: []byte(`{"v":{}x}`), chunkSizes: []int{64, 7, 4}},
		{name: "composite array with trailing ident", path: "$.v", data: []byte(`{"v":[]x}`), chunkSizes: []int{64, 7, 4}},
		{name: "composite object with mismatched array closer", path: "$.v", data: []byte(`{"v":{}]`), chunkSizes: []int{64, 7, 4}},
		{name: "array parent composite object with trailing ident", path: "[0]", data: []byte(`[{}x]`), chunkSizes: []int{64, 3, 2}},
		{name: "array parent composite array with trailing ident", path: "[0]", data: []byte(`[[]x]`), chunkSizes: []int{64, 3, 2}},
		{name: "array parent composite object with mismatched object closer", path: "[0]", data: []byte(`[{}}`), chunkSizes: []int{64, 3, 2}},
	}

	for _, tc := range cases {
		for _, cs := range tc.chunkSizes {
			t.Run(fmt.Sprintf("%s/chunk=%d", tc.name, cs), func(t *testing.T) {
				cfg := Config{
					ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: fmt.Sprintf("%d", cs)},
					Extract:      []ExtractorConfig{{Name: "v", Type: "json_path", JSONPath: tc.path, Required: true}},
				}
				p, err := New(cfg)
				require.NoError(t, err)

				out, _ := runJSONStreamLoop(p, tc.data, cs, 1024, nil)
				require.Error(t, out.finalErr)
				require.Equal(t, TerminationParseError, out.termination)
				_, hasVar := out.finalRes.Vars["v"]
				require.False(t, hasVar)
			})
		}
	}
}

func TestJSONStreamAdversarialWhitespaceLinearScaling(t *testing.T) {
	cfg := Config{
		ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "4MB", ChunkBytes: "4KB"},
		Extract:      []ExtractorConfig{{Name: "target", Type: "json_path", JSONPath: "$.target", Required: true}},
	}
	p, err := New(cfg)
	require.NoError(t, err)

	// 1 MiB leading whitespace + 1 MiB inter-token whitespace fed in 4 KiB chunks.
	ws := strings.Repeat(" \t\r\n", 256*1024) // 1 MiB
	doc := []byte(ws + "{" + ws + `"target"` + " : " + `"resolved-after-ws"` + "}")

	out, stats := runJSONStreamLoop(p, doc, 4096, 4<<20, nil)
	require.NoError(t, out.finalErr)
	require.Equal(t, TerminationAllRequiredResolved, out.termination)
	require.Equal(t, "resolved-after-ws", out.finalRes.Vars["target"])
	require.Equal(t, int64(len(doc)), stats.JSONBytesFed)
	require.LessOrEqual(t, stats.JSONTokenCount, int64(4), "collapsed whitespace should not inflate token count")
}

func TestJSONInvalidUTF8InStringReplacedWithFFFDInBothModes(t *testing.T) {
	// Raw invalid UTF-8 byte 0xFF inside a JSON string is replaced with U+FFFD
	// by Go's encoding/json in both fixed_window and until_resolved.
	data := []byte("{\"s\":\"bad\xffbyte\"}")

	fixedCfg := Config{
		Extract: []ExtractorConfig{{Name: "s", Type: "json_path", JSONPath: "$.s", Required: true}},
	}
	fixedProber, err := New(fixedCfg)
	require.NoError(t, err)
	fixedVars, err := fixedProber.Probe(data)
	require.NoError(t, err)
	require.Equal(t, "bad\uFFFDbyte", fixedVars["s"])

	streamCfg := Config{
		ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "5"},
		Extract:      []ExtractorConfig{{Name: "s", Type: "json_path", JSONPath: "$.s", Required: true}},
	}
	streamProber, err := New(streamCfg)
	require.NoError(t, err)
	out, _ := runJSONStreamLoop(streamProber, data, 5, 1024, nil)
	require.NoError(t, out.finalErr)
	require.Equal(t, TerminationAllRequiredResolved, out.termination)
	require.Equal(t, "bad\uFFFDbyte", out.finalRes.Vars["s"])
}
