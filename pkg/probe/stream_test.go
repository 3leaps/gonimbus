package probe

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// referenceFullBufferProbe replays the v0.5.2 full-buffer until_resolved loop
// over data using the given chunkBytes and maxBytes, returning per-chunk
// snapshots plus the final result for differential testing.
type probeSnapshot struct {
	bytesRead int64
	res       *Result
	err       error
}

type referenceRunOutcome struct {
	snapshots   []probeSnapshot
	finalRes    *Result
	finalErr    error
	termination string
	bytesRead   int64
}

func cloneResult(r *Result) *Result {
	if r == nil {
		return nil
	}
	vars := make(map[string]string, len(r.Vars))
	for k, v := range r.Vars {
		vars[k] = v
	}
	exts := make([]ExtractorAudit, len(r.Audit.Extractors))
	for i, e := range r.Audit.Extractors {
		exts[i] = e
		if e.BytesAtResolution != nil {
			v := *e.BytesAtResolution
			exts[i].BytesAtResolution = &v
		}
		if e.ResolvedPriority != nil {
			v := *e.ResolvedPriority
			exts[i].ResolvedPriority = &v
		}
	}
	return &Result{
		Vars: vars,
		Audit: ProbeAudit{
			Extractors:             exts,
			BytesRead:              r.Audit.BytesRead,
			TerminationReason:      r.Audit.TerminationReason,
			TruncatedFallbackCount: r.Audit.TruncatedFallbackCount,
		},
	}
}
func isIncompleteTestErr(err error) bool {
	if err == nil {
		return false
	}
	var extractErr *ExtractError
	for errors.As(err, &extractErr) && extractErr.Err != nil {
		err = extractErr.Err
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "unexpected end") ||
		strings.Contains(msg, "eof")
}

func runReferenceFullBuffer(p *Prober, data []byte, chunkBytes, maxBytes int, initialVars map[string]string) referenceRunOutcome {
	readLimit := maxBytes
	exhaustsObject := false
	if len(data) > 0 && len(data) <= readLimit {
		readLimit = len(data)
		exhaustsObject = true
	}

	var (
		buf          []byte
		bytesRead    int64
		lastErr      error
		lastProbeRes *Result
		snapshots    []probeSnapshot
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
		buf = append(buf, chunk...)
		bytesRead += int64(len(chunk))
		atReadLimit := int(bytesRead) >= readLimit

		res, err := p.ProbeDetailedAllowIncompleteWithVars(buf, bytesRead, "", initialVars, func(err error) bool {
			return !atReadLimit && isIncompleteTestErr(err)
		})
		if !atReadLimit {
			snapshots = append(snapshots, probeSnapshot{bytesRead: bytesRead, res: cloneResult(res), err: err})
		}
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
		if p.RequiredResolvedForTermination(res) {
			res.Audit.TerminationReason = TerminationAllRequiredResolved
			FinalizeAuditForTermination(&res.Audit)
			return referenceRunOutcome{
				snapshots:   snapshots,
				finalRes:    res,
				termination: TerminationAllRequiredResolved,
				bytesRead:   bytesRead,
			}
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

	if int(bytesRead) >= maxBytes && !exhaustsObject {
		termination = TerminationMaxBytesReached
	}
	res, err := p.ProbeDetailedWithVars(buf, bytesRead, termination, initialVars)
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
		snapshots:   snapshots,
		finalRes:    res,
		finalErr:    lastErr,
		termination: termination,
		bytesRead:   bytesRead,
	}
}

func runStreamSessionLoop(p *Prober, data []byte, chunkBytes, maxBytes int, initialVars map[string]string) (referenceRunOutcome, streamStats) {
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
		snapshots    []probeSnapshot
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
			return !atReadLimit && isIncompleteTestErr(err)
		})
		if !atReadLimit {
			snapshots = append(snapshots, probeSnapshot{bytesRead: bytesRead, res: cloneResult(res), err: err})
		}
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
		if p.RequiredResolvedForTermination(res) {
			res.Audit.TerminationReason = TerminationAllRequiredResolved
			FinalizeAuditForTermination(&res.Audit)
			return referenceRunOutcome{
				snapshots:   snapshots,
				finalRes:    res,
				termination: TerminationAllRequiredResolved,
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

	if int(bytesRead) >= maxBytes && !exhaustsObject {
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
		snapshots:   snapshots,
		finalRes:    res,
		finalErr:    lastErr,
		termination: termination,
		bytesRead:   bytesRead,
	}, session.statsSnapshot()
}

func assertOutcomesEquivalent(t *testing.T, label string, want, got referenceRunOutcome) {
	t.Helper()
	require.Equal(t, want.termination, got.termination, "%s: termination", label)
	require.Equal(t, want.bytesRead, got.bytesRead, "%s: bytesRead", label)
	require.Equal(t, want.finalErr != nil, got.finalErr != nil, "%s: finalErr presence (want=%v got=%v)", label, want.finalErr, got.finalErr)
	if want.finalErr != nil && got.finalErr != nil {
		require.Equal(t, want.finalErr.Error(), got.finalErr.Error(), "%s: finalErr text", label)
	}
	require.Equal(t, want.finalRes.Vars, got.finalRes.Vars, "%s: final vars", label)
	require.Equal(t, want.finalRes.Audit, got.finalRes.Audit, "%s: final audit", label)
	require.Equal(t, len(want.snapshots), len(got.snapshots), "%s: snapshot count", label)
	for i := range want.snapshots {
		ws := want.snapshots[i]
		gs := got.snapshots[i]
		require.Equal(t, ws.bytesRead, gs.bytesRead, "%s: snap[%d] bytesRead", label, i)
		require.Equal(t, ws.err != nil, gs.err != nil, "%s: snap[%d] err presence (want=%v got=%v)", label, i, ws.err, gs.err)
		if ws.err != nil && gs.err != nil {
			require.Equal(t, ws.err.Error(), gs.err.Error(), "%s: snap[%d] err text", label, i)
		}
		if ws.res != nil && gs.res != nil {
			require.Equal(t, ws.res.Vars, gs.res.Vars, "%s: snap[%d] vars", label, i)
			require.Equal(t, ws.res.Audit, gs.res.Audit, "%s: snap[%d] audit", label, i)
		}
	}
}

func TestStreamSessionPrefixEquivalenceCorpus(t *testing.T) {
	cases := []struct {
		name       string
		cfg        Config
		data       []byte
		chunkBytes int
		maxBytes   int
	}{
		{
			name: "xml resolves in first chunk",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "64"},
				Extract:      []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingFail}},
			},
			data:       []byte(`<Root><Target>2026-05-01</Target><Pad>` + strings.Repeat("a", 200) + `</Pad></Root>`),
			chunkBytes: 64,
			maxBytes:   512,
		},
		{
			name: "xml resolves in later chunk",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingFail}},
			},
			data:       []byte(`<Root><Pad>` + strings.Repeat("x", 100) + `</Pad><Target>2026-06-15</Target></Root>`),
			chunkBytes: 32,
			maxBytes:   512,
		},
		{
			name: "xml resolves exactly at chunk boundary",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingFail}},
			},
			// "<Root><Target>123456</Target>" is 29 bytes; pad 3 bytes so </Target> ends at byte 32.
			data:       []byte(`<Root>   <Target>123456</Target><More>tail</More></Root>`),
			chunkBytes: 32,
			maxBytes:   512,
		},
		{
			name: "xml value spans chunk boundary",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "24"},
				Extract:      []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingFail}},
			},
			data:       []byte(`<Root><Pad>12345</Pad><Target>2026-12-06</Target></Root>`),
			chunkBytes: 24,
			maxBytes:   512,
		},
		{
			name: "xml never resolves max_bytes_reached quarantine",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "128", ChunkBytes: "32"},
				QuarantinePrefix: "_unresolved/",
				Extract:          []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingQuarantine}},
			},
			data:       []byte(`<Root><Pad>` + strings.Repeat("z", 300) + `</Pad></Root>`),
			chunkBytes: 32,
			maxBytes:   128,
		},
		{
			name: "xml never resolves stream_exhausted",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
				QuarantinePrefix: "_unresolved/",
				Extract:          []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingQuarantine}},
			},
			data:       []byte(`<Root><Other>none</Other></Root>`),
			chunkBytes: 32,
			maxBytes:   512,
		},
		{
			name: "xml malformed early parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingFail}},
			},
			data:       []byte(`<Root><Broken></Mismatch><Target>ok</Target></Root>`),
			chunkBytes: 32,
			maxBytes:   512,
		},
		{
			name: "xml malformed late parse_error",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingFail}},
			},
			data:       []byte(`<Root><Pad>` + strings.Repeat("a", 80) + `</Pad><Broken></Mismatch></Root>`),
			chunkBytes: 32,
			maxBytes:   512,
		},
		{
			name: "xml required resolves mid-chunk with optional unresolved and trailing malformed in same chunk",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "128"},
				Extract: []ExtractorConfig{
					{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingFail},
					{Name: "opt", Type: "xml_xpath", XPath: "//Optional", Required: false},
				},
			},
			data:       []byte(`<Root><Target>ok</Target><Broken></Mismatch></Root>`),
			chunkBytes: 128,
			maxBytes:   512,
		},
		{
			name: "xml priority lower resolves first then primary resolves later",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{{
					Name:          "dt",
					Type:          "xml_xpath",
					XPathPriority: []string{"//Primary", "//Fallback"},
					Required:      true,
					OnMissing:     OnMissingFail,
				}},
				Derived: []DerivedConfig{{
					Name:      "year",
					From:      "dt",
					Transform: TransformSubstring,
					Args:      map[string]any{"start": 0, "end": 4},
				}},
			},
			data:       []byte(`<Root><Fallback>2025-01-01</Fallback><Pad>` + strings.Repeat("p", 80) + `</Pad><Primary>2026-12-06</Primary></Root>`),
			chunkBytes: 32,
			maxBytes:   512,
		},
		{
			name: "xml priority empty primary skips to fallback",
			cfg: Config{
				ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
				QuarantinePrefix: "_unresolved/",
				Extract: []ExtractorConfig{{
					Name:          "dt",
					Type:          "xml_xpath",
					XPathPriority: []string{"//Primary", "//Fallback"},
					Required:      true,
					OnMissing:     OnMissingFail,
				}},
			},
			data:       []byte(`<Root><Primary>   </Primary><Pad>` + strings.Repeat("p", 50) + `</Pad><Fallback>2026-07-04</Fallback></Root>`),
			chunkBytes: 32,
			maxBytes:   512,
		},
		{
			name: "regex bounded greedy capture extends across chunk boundary when second field keeps stream open",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "id", Type: "regex", Pattern: `id=([0-9]{1,4})`, Group: 1, Required: true, OnMissing: OnMissingFail},
					{Name: "tag", Type: "regex", Pattern: `tag=([a-z]{4})`, Group: 1, Required: true, OnMissing: OnMissingFail},
				},
			},
			// "01234567890id=12" is 16 bytes; chunk 2 begins with "34..." extending id to "1234".
			data:       []byte(`01234567890id=1234xxxxxxxxxxxxxxtag=done`),
			chunkBytes: 16,
			maxBytes:   512,
		},
		{
			name: "regex bounded stops early with partial greedy value when only required field",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "id", Type: "regex", Pattern: `id=([0-9]{1,4})`, Group: 1, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte(`01234567890id=1234`),
			chunkBytes: 16,
			maxBytes:   512,
		},
		{
			name: "regex bounded earlier alternation candidate overtakes later tentative match",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "3"},
				Extract: []ExtractorConfig{
					{Name: "opt", Type: "regex", Pattern: `ab.{0,3}z|x`, Group: 0, Required: false},
					{Name: "end", Type: "regex", Pattern: `END`, Group: 0, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte(`abxz..END`),
			chunkBytes: 3,
			maxBytes:   512,
		},
		{
			name: "regex bounded earlier alternation candidate with leading padding",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "8"},
				Extract: []ExtractorConfig{
					{Name: "opt", Type: "regex", Pattern: `ab.{0,3}z|x`, Group: 0, Required: false},
					{Name: "end", Type: "regex", Pattern: `END`, Group: 0, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte(strings.Repeat(".", 21) + `abxz....END`),
			chunkBytes: 8,
			maxBytes:   512,
		},
		{
			name: "regex bounded vanishing match on split UTF-8 recovers later match",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "9"},
				Extract: []ExtractorConfig{
					{Name: "k", Type: "regex", Pattern: `k=\PL`, Group: 0, Required: true, OnMissing: OnMissingFail},
					{Name: "end", Type: "regex", Pattern: `END=[0-9]{2}`, Group: 0, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte("row 1 k=été filler; row 2 k=1 and more text here; END=42 trailer"),
			chunkBytes: 9,
			maxBytes:   512,
		},
		{
			name: "regex bounded no synthetic U+FFFD from capped right edge",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "6"},
				Extract: []ExtractorConfig{
					{Name: "opt", Type: "regex", Pattern: `(\x{FFFD}|x)`, Group: 1, Required: false},
					{Name: "req", Type: "regex", Pattern: `bbb`, Group: 0, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte("K😊bbbé"),
			chunkBytes: 6,
			maxBytes:   512,
		},
		{
			name: "regex literal U+FFFD prefix falls back to full buffer",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "5"},
				Extract: []ExtractorConfig{
					{Name: "bad", Type: "regex", Pattern: "\uFFFD.+", Group: 0, Required: false},
					{Name: "end", Type: "regex", Pattern: `END`, Group: 0, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte("abcdété END"),
			chunkBytes: 5,
			maxBytes:   512,
		},
		{
			name: "regex optional group absent in chunk 1 resolves in chunk 2",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "val", Type: "regex", Pattern: `foo(bar)?`, Group: 1, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte(`0123456789012foobar`),
			chunkBytes: 16,
			maxBytes:   512,
		},
		{
			name: "regex start anchor and word boundary fallback preserves prefix semantics",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "16"},
				Extract: []ExtractorConfig{
					{Name: "head", Type: "regex", Pattern: `^HDR:([A-Z]{3})\b`, Group: 1, Required: true, OnMissing: OnMissingFail},
					{Name: "tail", Type: "regex", Pattern: `\bEND=([0-9]{2})$`, Group: 1, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte(`HDR:ABC padding padding END=42`),
			chunkBytes: 16,
			maxBytes:   512,
		},
		{
			name: "regex literal-prefix gated unbounded pattern",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "24"},
				Extract: []ExtractorConfig{
					{Name: "id", Type: "regex", Pattern: `<id>([^<]+)</id>`, Group: 1, Required: true, OnMissing: OnMissingFail},
				},
			},
			data:       []byte(`<root>` + strings.Repeat("x", 60) + `<id>alpha-99</id></root>`),
			chunkBytes: 24,
			maxBytes:   512,
		},
		{
			name: "xml declared ISO-8859-1 charset across chunks",
			cfg: Config{
				ReadStrategy: ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
				Extract:      []ExtractorConfig{{Name: "city", Type: "xml_xpath", XPath: "//City", Required: true, OnMissing: OnMissingFail}},
			},
			data:       append([]byte(`<?xml version="1.0" encoding="ISO-8859-1"?><Root><Pad>`+strings.Repeat("a", 40)+`</Pad><City>Caf`), 0xe9, '<', '/', 'C', 'i', 't', 'y', '>', '<', '/', 'R', 'o', 'o', 't', '>'),
			chunkBytes: 32,
			maxBytes:   512,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			require.NoError(t, cfg.Validate())
			p, err := New(cfg)
			require.NoError(t, err)

			want := runReferenceFullBuffer(p, tc.data, tc.chunkBytes, tc.maxBytes, nil)
			got, _ := runStreamSessionLoop(p, tc.data, tc.chunkBytes, tc.maxBytes, nil)
			assertOutcomesEquivalent(t, tc.name, want, got)
		})
	}
}

// TestStreamSessionSplitUTF8AcrossChunkBoundary pins the declared correctness
// improvement over v0.5.2: splitting a multi-byte UTF-8 character across a
// chunk boundary in XML element text no longer triggers a false parse_error.
func TestStreamSessionSplitUTF8AcrossChunkBoundary(t *testing.T) {
	prefix := []byte(`<?xml version="1.0"?><Root><Pad>`)
	padLen := 63 - len(prefix)
	// Place 3-byte UTF-8 U+2014 (0xe2 0x80 0x94) straddling byte 64.
	data := bytes.Join([][]byte{
		prefix,
		bytes.Repeat([]byte("x"), padLen),
		[]byte("—"),
		[]byte(`</Pad><Target>café-2026</Target></Root>`),
	}, nil)
	require.Equal(t, 63, len(prefix)+padLen)

	cfg := Config{
		ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "64"},
		QuarantinePrefix: "_unresolved/",
		Extract:          []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingQuarantine}},
	}
	require.NoError(t, cfg.Validate())
	p, err := New(cfg)
	require.NoError(t, err)

	got, _ := runStreamSessionLoop(p, data, 64, 1024, nil)
	require.NoError(t, got.finalErr)
	require.Equal(t, TerminationAllRequiredResolved, got.termination)
	require.Equal(t, "café-2026", got.finalRes.Vars["target"])
}

func TestStreamSessionXMLScalingLinear(t *testing.T) {
	row := []byte("<Record><Field>0001234567 generic text value one</Field></Record>\n")
	header := []byte("<?xml version=\"1.0\"?>\n<Root>\n")
	chunkBytes := 64 * 1024

	sizes := []int{4 * 1024 * 1024, 8 * 1024 * 1024, 16 * 1024 * 1024}
	cfg := Config{
		ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "16MB", ChunkBytes: "64KB"},
		QuarantinePrefix: "_unresolved/",
		Extract:          []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingQuarantine}},
	}
	require.NoError(t, cfg.Validate())
	p, err := New(cfg)
	require.NoError(t, err)

	// Build one 16 MiB + margin buffer once and reuse for 4/8/16 MiB max_bytes.
	var doc bytes.Buffer
	doc.Grow(17 * 1024 * 1024)
	doc.Write(header)
	for doc.Len() < 16*1024*1024+1024 {
		doc.Write(row)
	}
	doc.WriteString("</Root>\n")
	data := doc.Bytes()

	var fedCounts []int64
	var tokCounts []int64
	for _, maxBytes := range sizes {
		out, stats := runStreamSessionLoop(p, data, chunkBytes, maxBytes, nil)
		require.Equal(t, TerminationMaxBytesReached, out.termination)
		require.Equal(t, int64(maxBytes), stats.XMLBytesFed)
		fedCounts = append(fedCounts, stats.XMLBytesFed)
		tokCounts = append(tokCounts, stats.XMLTokenCount)
	}

	// Doubling max_bytes must double parse work (linear, <= 2.1x, not ~4x quadratic).
	require.InDelta(t, 2.0, float64(fedCounts[1])/float64(fedCounts[0]), 0.05)
	require.InDelta(t, 2.0, float64(fedCounts[2])/float64(fedCounts[1]), 0.05)
	require.LessOrEqual(t, float64(tokCounts[1])/float64(tokCounts[0]), 2.1)
	require.LessOrEqual(t, float64(tokCounts[2])/float64(tokCounts[1]), 2.1)
}

func TestStreamSessionRegexScalingLinear(t *testing.T) {
	chunkBytes := 64 * 1024
	sizes := []int{4 * 1024 * 1024, 8 * 1024 * 1024, 16 * 1024 * 1024}
	data := bytes.Repeat([]byte("generic filler line without target token 0123456789\n"), 340000)

	t.Run("bounded unanchored regex", func(t *testing.T) {
		cfg := Config{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "16MB", ChunkBytes: "64KB"},
			QuarantinePrefix: "_unresolved/",
			Extract:          []ExtractorConfig{{Name: "dt", Type: "regex", Pattern: `date=([0-9]{4}-[0-9]{2}-[0-9]{2})`, Group: 1, Required: true, OnMissing: OnMissingQuarantine}},
		}
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		var scanned []int64
		for _, maxBytes := range sizes {
			out, stats := runStreamSessionLoop(p, data, chunkBytes, maxBytes, nil)
			require.Equal(t, TerminationMaxBytesReached, out.termination)
			require.Zero(t, stats.FullBufferScans)
			require.LessOrEqual(t, stats.RegexScanBytes, int64(maxBytes)*2)
			scanned = append(scanned, stats.RegexScanBytes)
		}
		require.LessOrEqual(t, float64(scanned[1])/float64(scanned[0]), 2.1)
		require.LessOrEqual(t, float64(scanned[2])/float64(scanned[1]), 2.1)
	})

	t.Run("literal-prefix gated unbounded regex", func(t *testing.T) {
		cfg := Config{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "16MB", ChunkBytes: "64KB"},
			QuarantinePrefix: "_unresolved/",
			Extract:          []ExtractorConfig{{Name: "id", Type: "regex", Pattern: `<TargetId>([^<]+)</TargetId>`, Group: 1, Required: true, OnMissing: OnMissingQuarantine}},
		}
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		var scanned []int64
		for _, maxBytes := range sizes {
			out, stats := runStreamSessionLoop(p, data, chunkBytes, maxBytes, nil)
			require.Equal(t, TerminationMaxBytesReached, out.termination)
			require.Zero(t, stats.FullBufferScans)
			require.LessOrEqual(t, stats.RegexScanBytes, int64(maxBytes)*2)
			scanned = append(scanned, stats.RegexScanBytes)
		}
		require.LessOrEqual(t, float64(scanned[1])/float64(scanned[0]), 2.1)
		require.LessOrEqual(t, float64(scanned[2])/float64(scanned[1]), 2.1)
	})
}

func TestStreamSessionDifferentialAgainstFullBuffer(t *testing.T) {
	rng := rand.New(rand.NewSource(20261206))

	recipes := []Config{
		{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
			QuarantinePrefix: "_unresolved/",
			Extract:          []ExtractorConfig{{Name: "a", Type: "xml_xpath", XPath: "//A", Required: true, OnMissing: OnMissingQuarantine}},
		},
		{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
			QuarantinePrefix: "_unresolved/",
			Extract: []ExtractorConfig{
				{Name: "p", Type: "xml_xpath", XPathPriority: []string{"//P1", "//P2"}, Required: true, OnMissing: OnMissingFail},
				{Name: "opt", Type: "xml_xpath", XPath: "//Opt", Required: false},
			},
		},
		{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
			QuarantinePrefix: "_unresolved/",
			Extract: []ExtractorConfig{
				{Name: "id", Type: "regex", Pattern: `id=([0-9]{1,5})`, Group: 1, Required: true, OnMissing: OnMissingQuarantine},
				{Name: "code", Type: "regex", Pattern: `<Code>([^<]+)</Code>`, Group: 1, Required: true, OnMissing: OnMissingQuarantine},
			},
		},
		{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
			QuarantinePrefix: "_unresolved/",
			Extract: []ExtractorConfig{
				{Name: "a", Type: "xml_xpath", XPath: "//A", Required: true, OnMissing: OnMissingQuarantine},
				{Name: "id", Type: "regex", Pattern: `id=([0-9]{1,4})`, Group: 1, Required: true, OnMissing: OnMissingQuarantine},
				{Name: "tail", Type: "regex", Pattern: `\bEND=([0-9]{2})$`, Group: 1, Required: false},
			},
		},
		{
			ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "32"},
			QuarantinePrefix: "_unresolved/",
			Extract: []ExtractorConfig{
				{Name: "k", Type: "regex", Pattern: `k=\PL`, Group: 0, Required: true, OnMissing: OnMissingQuarantine},
				{Name: "alt", Type: "regex", Pattern: `ab.{0,3}z|x`, Group: 0, Required: false},
				{Name: "end", Type: "regex", Pattern: `END=[0-9]{2}`, Group: 0, Required: true, OnMissing: OnMissingQuarantine},
			},
		},
	}

	tags := []string{"A", "P1", "P2", "Opt", "Code", "Noise"}
	chunkSizes := []int{3, 7, 9, 13, 24, 32, 64}

	for rIdx := range recipes {
		cfg := recipes[rIdx]
		require.NoError(t, cfg.Validate())
		p, err := New(cfg)
		require.NoError(t, err)

		for iter := 0; iter < 80; iter++ {
			var doc bytes.Buffer
			hasXML := false
			for _, ex := range cfg.Extract {
				if ex.Type == "xml_xpath" {
					hasXML = true
					break
				}
			}
			if hasXML {
				doc.WriteString("<Root>")
				elems := 3 + rng.Intn(12)
				for e := 0; e < elems; e++ {
					tag := tags[rng.Intn(len(tags))]
					if rng.Intn(8) == 0 {
						doc.WriteString("<" + tag + " attr=\"1\"/>")
						continue
					}
					if rng.Intn(10) == 0 {
						doc.WriteString("<!-- comment -->")
					}
					doc.WriteString("<" + tag + ">")
					switch rng.Intn(6) {
					case 0:
						doc.WriteString("   ")
					case 1:
						fmt.Fprintf(&doc, "id=%d", rng.Intn(99999))
					case 2:
						fmt.Fprintf(&doc, "<Nested>val-%d</Nested>", rng.Intn(1000))
					case 3:
						doc.WriteString(strings.Repeat("x", 1+rng.Intn(30)))
					case 4:
						fmt.Fprintf(&doc, "END=%02d", rng.Intn(99))
					case 5:
						fmt.Fprintf(&doc, "<![CDATA[cd-%d]]>", rng.Intn(100))
					}
					doc.WriteString("</" + tag + ">")
				}
				if rng.Intn(6) == 0 {
					doc.WriteString("<Bad></Wrong>")
				}
				doc.WriteString("</Root>")
			} else {
				// Regex-only documents include multi-byte UTF-8 and alternation tokens.
				parts := 3 + rng.Intn(10)
				for e := 0; e < parts; e++ {
					switch rng.Intn(7) {
					case 0:
						doc.WriteString("row k=été filler; ")
					case 1:
						fmt.Fprintf(&doc, "row k=%d; ", rng.Intn(9))
					case 2:
						doc.WriteString("abxz ")
					case 3:
						doc.WriteString("abx ")
					case 4:
						fmt.Fprintf(&doc, "id=%d ", rng.Intn(99999))
					case 5:
						fmt.Fprintf(&doc, "<Code>c-%d</Code> ", rng.Intn(99))
					case 6:
						fmt.Fprintf(&doc, "END=%02d ", rng.Intn(99))
					}
				}
			}

			data := doc.Bytes()
			chunkBytes := chunkSizes[rng.Intn(len(chunkSizes))]
			maxBytes := 32 + rng.Intn(len(data)+64)

			want := runReferenceFullBuffer(p, data, chunkBytes, maxBytes, nil)
			got, _ := runStreamSessionLoop(p, data, chunkBytes, maxBytes, nil)
			assertOutcomesEquivalent(t, fmt.Sprintf("recipe=%d iter=%d chunk=%d max=%d", rIdx, iter, chunkBytes, maxBytes), want, got)
		}
	}
}

func TestStreamSessionNoGoroutineLeak(t *testing.T) {
	cfg := Config{
		ReadStrategy:     ReadStrategyConfig{Mode: ReadStrategyUntilResolved, MaxBytes: "1024", ChunkBytes: "32"},
		QuarantinePrefix: "_unresolved/",
		Extract:          []ExtractorConfig{{Name: "target", Type: "xml_xpath", XPath: "//Target", Required: true, OnMissing: OnMissingQuarantine}},
	}
	require.NoError(t, cfg.Validate())
	p, err := New(cfg)
	require.NoError(t, err)

	runtime.GC()
	time.Sleep(10 * time.Millisecond)
	before := runtime.NumGoroutine()

	for i := 0; i < 50; i++ {
		// Case 1: Close immediately without feeding.
		s1 := p.NewStreamSession(nil)
		s1.Close()
		s1.Close() // idempotent

		// Case 2: Feed partial chunk, then abort (simulates provider error / ctx cancel).
		s2 := p.NewStreamSession(nil)
		_, _ = s2.FeedChunk([]byte(`<Root><Pad>partial`), 18, "", false, isIncompleteTestErr)
		s2.Close()

		// Case 3: Normal resolution.
		s3 := p.NewStreamSession(nil)
		_, _ = s3.FeedChunk([]byte(`<Root><Target>ok</Target></Root>`), 32, "", true, isIncompleteTestErr)
		s3.Close()
	}

	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	after := runtime.NumGoroutine()
	require.LessOrEqual(t, after, before+2, "goroutines leaked: before=%d after=%d", before, after)
}
