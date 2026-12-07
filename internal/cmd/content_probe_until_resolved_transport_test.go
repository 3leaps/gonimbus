package cmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/probe"
	"github.com/3leaps/gonimbus/pkg/provider"
)

// runContentProbeUntilResolvedLegacyOracle preserves the v0.5.3 per-chunk
// GetRange loop as a test-only equivalence oracle.
func runContentProbeUntilResolvedLegacyOracle(ctx context.Context, prov contentProbeProvider, key string, prober *probe.Prober, cfg *probe.Config, initialVars map[string]string) (*contentProbeTaskResult, error) {
	ranger, ok := prov.(provider.ObjectRanger)
	if !ok {
		return nil, fmt.Errorf("provider does not support range reads")
	}
	meta, err := prov.Head(ctx, key)
	if err != nil {
		return nil, err
	}
	readLimit := cfg.ReadStrategy.MaxBytesValue
	exhaustsObject := false
	if meta.Size > 0 && meta.Size <= readLimit {
		readLimit = meta.Size
		exhaustsObject = true
	}
	chunkBytes := cfg.ReadStrategy.ChunkBytesValue
	if chunkBytes <= 0 {
		chunkBytes = probe.DefaultChunkBytes
	}

	session := prober.NewStreamSession(initialVars)
	defer session.Close()

	var (
		bytesRead    int64
		lastErr      error
		resolvedAt   = map[string]int64{}
		lastProbeRes *probe.Result
	)
	termination := probe.TerminationStreamExhausted
	for start := int64(0); start < readLimit; {
		end := start + chunkBytes - 1
		if end >= readLimit {
			end = readLimit - 1
		}
		body, _, err := ranger.GetRange(ctx, key, start, end)
		if err != nil {
			return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead}, err
		}
		chunk, readErr := io.ReadAll(body)
		_ = body.Close()
		if readErr != nil {
			return &contentProbeTaskResult{meta: meta, bytesRead: bytesRead + int64(len(chunk))}, readErr
		}
		if len(chunk) == 0 {
			termination = probe.TerminationStreamExhausted
			break
		}
		bytesRead += int64(len(chunk))
		atReadLimit := bytesRead >= readLimit

		res, err := session.FeedChunk(chunk, bytesRead, "", atReadLimit, func(err error) bool {
			return !atReadLimit && isIncompleteProbeParseError(err)
		})
		if err != nil {
			lastErr = err
			if isIncompleteProbeParseError(err) && atReadLimit && !exhaustsObject {
				termination = probe.TerminationMaxBytesReached
			} else {
				termination = probe.TerminationParseError
			}
			break
		}
		rememberBytesAtResolution(res, resolvedAt)
		lastProbeRes = res
		if prober.RequiredResolvedForTermination(res) {
			res.Audit.TerminationReason = probe.TerminationAllRequiredResolved
			probe.FinalizeAuditForTermination(&res.Audit)
			applyBytesAtResolution(&res.Audit, resolvedAt)
			routingClass, requiredFailed, failureErr := prober.ApplyMissingPoliciesDetailed(res.Vars, &res.Audit, res.Failures)
			if requiredFailed {
				if failureErr == nil {
					failureErr = fmt.Errorf("required extractors unresolved")
				}
				return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, extractErr: failureErr}, nil
			}
			return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, quarantinePrefix: quarantinePrefixForRouting(routingClass, cfg)}, nil
		}
		if atReadLimit {
			if exhaustsObject {
				termination = probe.TerminationStreamExhausted
			} else {
				termination = probe.TerminationMaxBytesReached
			}
			break
		}
		start += int64(len(chunk))
	}

	if bytesRead >= cfg.ReadStrategy.MaxBytesValue && !exhaustsObject {
		termination = probe.TerminationMaxBytesReached
	}
	res, err := session.Finalize(bytesRead, termination)
	if err != nil {
		if termination != probe.TerminationMaxBytesReached && termination != probe.TerminationParseError && isIncompleteProbeParseError(err) {
			termination = probe.TerminationParseError
		}
		if lastProbeRes != nil {
			res = lastProbeRes
			res.Audit.BytesRead = bytesRead
		} else {
			res = prober.UnresolvedResult(bytesRead, termination)
		}
		lastErr = err
	}
	res.Audit.TerminationReason = termination
	probe.FinalizeAuditForTermination(&res.Audit)
	applyBytesAtResolution(&res.Audit, resolvedAt)
	routingClass, requiredFailed, failureErr := prober.ApplyMissingPoliciesDetailed(res.Vars, &res.Audit, res.Failures)
	if requiredFailed {
		if failureErr == nil {
			failureErr = lastErr
		}
		if failureErr == nil {
			failureErr = fmt.Errorf("required extractors unresolved")
		}
		return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, extractErr: failureErr}, nil
	}
	if lastErr != nil && routingClass != "quarantine" {
		return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, extractErr: lastErr}, nil
	}
	return &contentProbeTaskResult{vars: res.Vars, audit: &res.Audit, meta: meta, bytesRequested: cfg.ReadStrategy.MaxBytesValue, bytesRead: bytesRead, routingClass: routingClass, quarantinePrefix: quarantinePrefixForRouting(routingClass, cfg)}, nil
}

type trackedRangeBody struct {
	data            []byte
	pos             int
	failAfter       int // >= 0: return failErr after delivering failAfter bytes from this body
	failErr         error
	eofWithLastRead bool // simulate Go net/http returning (n, io.EOF) on the exact final byte
	closed          bool
	closedBeforeEOF bool
	mu              sync.Mutex
}

func (b *trackedRangeBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, errors.New("read on closed body")
	}
	if b.failAfter >= 0 && b.pos >= b.failAfter {
		return 0, b.failErr
	}
	if b.pos >= len(b.data) {
		return 0, io.EOF
	}
	limit := len(b.data)
	if b.failAfter >= 0 && b.failAfter < limit {
		limit = b.failAfter
	}
	n := copy(p, b.data[b.pos:limit])
	b.pos += n
	if b.failAfter >= 0 && b.pos >= b.failAfter {
		return n, b.failErr
	}
	if b.eofWithLastRead && b.pos >= len(b.data) {
		return n, io.EOF
	}
	return n, nil
}

func (b *trackedRangeBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		if b.pos < len(b.data) {
			b.closedBeforeEOF = true
		}
	}
	return nil
}

type faultPlan struct {
	failAfter int // bytes delivered from that GetRange call before failing
	err       error
}

type instrumentedRangeProvider struct {
	mu           sync.Mutex
	key          string
	data         []byte
	unknownSize  bool
	overDeliver  int // if > 0, append this many extra bytes beyond endInclusive
	faults       map[int]faultPlan
	ranges       []rangeCall
	bodies       []*trackedRangeBody
	headCalls    int
	lastModified time.Time
}

func newInstrumentedRangeProvider(key string, data []byte) *instrumentedRangeProvider {
	return &instrumentedRangeProvider{
		key:          key,
		data:         data,
		lastModified: time.Unix(1700000000, 0).UTC(),
	}
}

func (p *instrumentedRangeProvider) List(context.Context, provider.ListOptions) (*provider.ListResult, error) {
	return &provider.ListResult{}, nil
}

func (p *instrumentedRangeProvider) Head(context.Context, string) (*provider.ObjectMeta, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.headCalls++
	size := int64(len(p.data))
	if p.unknownSize {
		size = 0
	}
	return &provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:          p.key,
			Size:         size,
			LastModified: p.lastModified,
		},
	}, nil
}

func (p *instrumentedRangeProvider) Close() error { return nil }

func (p *instrumentedRangeProvider) GetRange(_ context.Context, _ string, start, endInclusive int64) (io.ReadCloser, int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	callIdx := len(p.ranges)
	p.ranges = append(p.ranges, rangeCall{start: start, end: endInclusive})

	var slice []byte
	if start < int64(len(p.data)) {
		end := endInclusive
		if end >= int64(len(p.data)) {
			end = int64(len(p.data)) - 1
		}
		if end >= start {
			slice = append([]byte(nil), p.data[start:end+1]...)
		}
	}
	if p.overDeliver > 0 {
		slice = append(slice, bytes.Repeat([]byte("Z"), p.overDeliver)...)
	}

	body := &trackedRangeBody{
		data:            slice,
		failAfter:       -1,
		eofWithLastRead: true, // match Go net/http returning (n, io.EOF) on final byte of Content-Length
	}
	if fp, ok := p.faults[callIdx]; ok {
		body.failAfter = fp.failAfter
		body.failErr = fp.err
	}
	p.bodies = append(p.bodies, body)
	return body, int64(len(slice)), nil
}

func assertProbeResultsEqual(t *testing.T, want, got *contentProbeTaskResult) {
	t.Helper()
	require.Equal(t, want.bytesRequested, got.bytesRequested)
	require.Equal(t, want.bytesRead, got.bytesRead)
	require.Equal(t, want.routingClass, got.routingClass)
	require.Equal(t, want.quarantinePrefix, got.quarantinePrefix)
	require.Equal(t, want.vars, got.vars)
	require.Equal(t, want.audit, got.audit)
	if want.extractErr == nil {
		require.NoError(t, got.extractErr)
	} else {
		require.Error(t, got.extractErr)
		require.Equal(t, want.extractErr.Error(), got.extractErr.Error())
	}
}

func TestUntilResolvedTwoRequestEquivalenceCorpus(t *testing.T) {
	const (
		chunk64K = "64KB"
		chunk1M  = "1MB"
		max4M    = "4MB"
	)

	buildXML := func(padBytes int, inner string) []byte {
		var b bytes.Buffer
		b.WriteString(`<root><pad>`)
		b.Write(bytes.Repeat([]byte("a"), padBytes))
		b.WriteString(`</pad>`)
		b.WriteString(inner)
		b.WriteString(`</root>`)
		return b.Bytes()
	}

	// Split a 3-byte UTF-8 rune ("€" = 0xE2 0x82 0xAC) across the 64 KiB boundary.
	splitUTF8 := func() []byte {
		prefix := `<root><pad>`
		padLen := 64*1024 - len(prefix) - 1 // first byte of "€" sits at 65535
		var b bytes.Buffer
		b.WriteString(prefix)
		b.Write(bytes.Repeat([]byte("x"), padLen))
		b.WriteString("€</pad><date>2026-12-07</date></root>")
		return b.Bytes()
	}()

	cases := []struct {
		name        string
		data        []byte
		unknownSize bool
		cfg         func(chunk string) *probe.Config
		maxCalls    map[string]int
	}{
		{
			name: "resolves_first_chunk",
			data: buildXML(1024, `<date>2026-12-07</date>`+strings.Repeat("x", 200*1024)),
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 1, chunk1M: 1},
		},
		{
			name: "resolves_late_chunk",
			data: buildXML(2*1024*1024+1234, `<date>2026-12-07</date>`+strings.Repeat("x", 200*1024)),
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 2, chunk1M: 2},
		},
		{
			name: "value_spanning_64k_boundary",
			data: func() []byte {
				prefix := `<root><pad>`
				padLen := 64*1024 - len(prefix) - len(`</pad><date>2026-`)
				return []byte(prefix + strings.Repeat("b", padLen) + `</pad><date>2026-12-07</date></root>`)
			}(),
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 2, chunk1M: 1},
		},
		{
			name: "split_multibyte_utf8_across_boundary",
			data: splitUTF8,
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 2, chunk1M: 1},
		},
		{
			name: "never_resolves_exceeds_max_bytes_quarantine",
			data: buildXML(5*1024*1024, `<other>none</other>`),
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy:     probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					QuarantinePrefix: "_unresolved/",
					Extract:          []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingQuarantine}},
				}
			},
			maxCalls: map[string]int{chunk64K: 2, chunk1M: 2},
		},
		{
			name: "never_resolves_smaller_than_max_bytes_known_size",
			data: buildXML(150*1024, `<other>none</other>`),
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 2, chunk1M: 1},
		},
		{
			name:        "never_resolves_smaller_than_max_bytes_unknown_size",
			data:        buildXML(150*1024, `<other>none</other>`),
			unknownSize: true,
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 2, chunk1M: 1},
		},
		{
			name: "parse_error_early",
			data: []byte(`<root><broken><mismatch></root>` + strings.Repeat("a", 200*1024)),
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 1, chunk1M: 1},
		},
		{
			name: "parse_error_late",
			data: []byte(`<root><pad>` + strings.Repeat("a", 150*1024) + `</pad><broken><mismatch></root>` + strings.Repeat("z", 100*1024)),
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 2, chunk1M: 1},
		},
		{
			name: "multi_extractor_derived_and_priority_fallback",
			data: buildXML(150*1024, `<fallbackDate>2026-11-30</fallbackDate><site>east01</site>`),
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy:     probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					QuarantinePrefix: "_unresolved/",
					Extract: []probe.ExtractorConfig{
						{Name: "site", Type: "regex", Pattern: `<site>([^<]+)</site>`, Group: 1, Required: true, OnMissing: probe.OnMissingFail},
						{Name: "date", Type: "xml_xpath", XPathPriority: []string{"//primaryDate", "//fallbackDate"}, Required: true, OnMissing: probe.OnMissingQuarantine},
					},
					Derived: []probe.DerivedConfig{
						{Name: "year", From: "date", Transform: probe.TransformSubstring, Args: map[string]any{"start": 0, "end": 4}},
					},
				}
			},
			maxCalls: map[string]int{chunk64K: 2, chunk1M: 1},
		},
		{
			name: "empty_object",
			data: nil,
			cfg: func(chunk string) *probe.Config {
				return &probe.Config{
					ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: max4M, ChunkBytes: chunk},
					Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
				}
			},
			maxCalls: map[string]int{chunk64K: 1, chunk1M: 1},
		},
	}

	for _, chunk := range []string{chunk64K, chunk1M} {
		for _, tc := range cases {
			t.Run(tc.name+"/"+chunk, func(t *testing.T) {
				cfg := tc.cfg(chunk)
				require.NoError(t, cfg.Validate())
				p, err := probe.New(*cfg)
				require.NoError(t, err)

				oracleProv := newInstrumentedRangeProvider("obj.xml", tc.data)
				oracleProv.unknownSize = tc.unknownSize
				want, wantErr := runContentProbeUntilResolvedLegacyOracle(context.Background(), oracleProv, "obj.xml", p, cfg, nil)

				gotProv := newInstrumentedRangeProvider("obj.xml", tc.data)
				gotProv.unknownSize = tc.unknownSize
				got, gotErr := runContentProbeUntilResolved(context.Background(), gotProv, "obj.xml", p, cfg, nil)

				require.Equal(t, wantErr, gotErr)
				assertProbeResultsEqual(t, want, got)

				// Request count and bounds invariants.
				expectedMax := tc.maxCalls[chunk]
				require.Equal(t, expectedMax, len(gotProv.ranges), "unexpected GetRange count: %+v", gotProv.ranges)
				readLimit := cfg.ReadStrategy.MaxBytesValue
				if !tc.unknownSize && int64(len(tc.data)) > 0 && int64(len(tc.data)) <= readLimit {
					readLimit = int64(len(tc.data))
				}
				for _, r := range gotProv.ranges {
					require.LessOrEqual(t, r.end, readLimit-1, "range end %d exceeded readLimit-1 %d", r.end, readLimit-1)
					if len(tc.data) > 0 {
						require.Less(t, r.start, int64(len(tc.data)), "range started at or past object end: %+v", r)
					}
				}
				for i, b := range gotProv.bodies {
					require.True(t, b.closed, "body[%d] was not closed", i)
				}
			})
		}
	}
}

func TestUntilResolvedShortObjectNoRetryNoBackoff(t *testing.T) {
	origBackoff := untilResolvedMidBodyBackoff
	untilResolvedMidBodyBackoff = []time.Duration{5 * time.Second, 5 * time.Second, 5 * time.Second}
	t.Cleanup(func() { untilResolvedMidBodyBackoff = origBackoff })

	// Object is 150 KiB (smaller than 4 MiB max_bytes, larger than 64 KiB chunk_bytes).
	data := []byte(`<root><pad>` + strings.Repeat("p", 150*1024) + `</pad><other>v</other></root>`)
	cfg := &probe.Config{
		ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "4MB", ChunkBytes: "64KB"},
		Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
	}
	require.NoError(t, cfg.Validate())
	p, err := probe.New(*cfg)
	require.NoError(t, err)

	for _, unknownSize := range []bool{false, true} {
		name := "known_size"
		if unknownSize {
			name = "unknown_size"
		}
		t.Run(name, func(t *testing.T) {
			prov := newInstrumentedRangeProvider("short.xml", data)
			prov.unknownSize = unknownSize

			start := time.Now()
			got, err := runContentProbeUntilResolved(context.Background(), prov, "short.xml", p, cfg, nil)
			elapsed := time.Since(start)

			require.NoError(t, err)
			require.Error(t, got.extractErr)
			require.Equal(t, probe.TerminationStreamExhausted, got.audit.TerminationReason)
			require.Equal(t, int64(len(data)), got.bytesRead)
			require.Len(t, prov.ranges, 2, "must issue exactly 2 range calls with zero retries")
			require.Less(t, prov.ranges[1].start, int64(len(data)))
			// Backoff is 5s if a clean short EOF were misclassified as retryable.
			require.Less(t, elapsed, 2*time.Second, "short object must not incur retry backoff delay")
		})
	}
}

func TestUntilResolvedSecondBodyClosedBeforeEOFAndLimitClamped(t *testing.T) {
	t.Run("early_resolve_closes_second_body_before_eof", func(t *testing.T) {
		// Resolves in chunk 3 of a 1 MiB object (64 KiB chunks).
		data := []byte(`<root><pad>` + strings.Repeat("a", 2*64*1024+100) + `</pad><date>2026-12-07</date>` + strings.Repeat("b", 800*1024) + `</root>`)
		prov := newInstrumentedRangeProvider("early2.xml", data)
		cfg := &probe.Config{
			ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "1MB", ChunkBytes: "64KB"},
			Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
		}
		require.NoError(t, cfg.Validate())
		p, err := probe.New(*cfg)
		require.NoError(t, err)

		got, err := runContentProbeUntilResolved(context.Background(), prov, "early2.xml", p, cfg, nil)
		require.NoError(t, err)
		require.NoError(t, got.extractErr)
		require.Equal(t, "2026-12-07", got.vars["date"])
		require.Len(t, prov.ranges, 2)
		require.Len(t, prov.bodies, 2)
		require.True(t, prov.bodies[1].closed)
		require.True(t, prov.bodies[1].closedBeforeEOF, "second body must be closed before EOF on early resolution")
	})

	t.Run("overdelivering_server_clamped_by_limit_reader", func(t *testing.T) {
		data := []byte(`<root><pad>` + strings.Repeat("x", 256*1024) + `</pad></root>`)
		prov := newInstrumentedRangeProvider("over.xml", data)
		prov.overDeliver = 128 * 1024 // misbehaving server sends 128 KiB past range end
		cfg := &probe.Config{
			ReadStrategy:     probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "128KB", ChunkBytes: "64KB"},
			QuarantinePrefix: "_unresolved/",
			Extract:          []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingQuarantine}},
		}
		require.NoError(t, cfg.Validate())
		p, err := probe.New(*cfg)
		require.NoError(t, err)

		got, err := runContentProbeUntilResolved(context.Background(), prov, "over.xml", p, cfg, nil)
		require.NoError(t, err)
		require.NoError(t, got.extractErr)
		require.Equal(t, cfg.ReadStrategy.MaxBytesValue, got.bytesRead, "bytesRead must never exceed max_bytes")
		require.Equal(t, probe.TerminationMaxBytesReached, got.audit.TerminationReason)
		require.Len(t, prov.ranges, 2)
		require.Len(t, prov.bodies, 2)
		require.Equal(t, int(cfg.ReadStrategy.ChunkBytesValue), prov.bodies[0].pos, "request 1 must not consume past chunk_bytes")
		require.Equal(t, int(cfg.ReadStrategy.MaxBytesValue-cfg.ReadStrategy.ChunkBytesValue), prov.bodies[1].pos, "request 2 must not consume past readLimit")
		for _, b := range prov.bodies {
			require.True(t, b.closed)
		}
	})
}

func TestUntilResolvedMidBodyRetryAndClassification(t *testing.T) {
	origBackoff := untilResolvedMidBodyBackoff
	untilResolvedMidBodyBackoff = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	t.Cleanup(func() { untilResolvedMidBodyBackoff = origBackoff })

	// 256 KiB object, target resolves in chunk 3 (offset ~140 KiB).
	data := []byte(`<root><pad>` + strings.Repeat("a", 140*1024) + `</pad><date>2026-12-07</date>` + strings.Repeat("b", 100*1024) + `</root>`)
	cfg := &probe.Config{
		ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "512KB", ChunkBytes: "64KB"},
		Extract:      []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingFail}},
	}
	require.NoError(t, cfg.Validate())
	p, err := probe.New(*cfg)
	require.NoError(t, err)

	cleanProv := newInstrumentedRangeProvider("retry.xml", data)
	want, err := runContentProbeUntilResolved(context.Background(), cleanProv, "retry.xml", p, cfg, nil)
	require.NoError(t, err)

	transientErr := &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}

	t.Run("mid_chunk_transient_error_reopens_at_exact_offset", func(t *testing.T) {
		prov := newInstrumentedRangeProvider("retry.xml", data)
		// Drop second body mid-chunk after 10_000 bytes.
		prov.faults = map[int]faultPlan{
			1: {failAfter: 10_000, err: transientErr},
		}
		got, err := runContentProbeUntilResolved(context.Background(), prov, "retry.xml", p, cfg, nil)
		require.NoError(t, err)
		assertProbeResultsEqual(t, want, got)
		require.Len(t, prov.ranges, 3)
		require.Equal(t, rangeCall{start: cfg.ReadStrategy.ChunkBytesValue + 10_000, end: int64(len(data) - 1)}, prov.ranges[2])
		for _, b := range prov.bodies {
			require.True(t, b.closed)
		}
	})

	t.Run("mid_body_unexpected_eof_from_transport_retries", func(t *testing.T) {
		prov := newInstrumentedRangeProvider("retry.xml", data)
		prov.faults = map[int]faultPlan{
			1: {failAfter: 20_000, err: io.ErrUnexpectedEOF},
		}
		got, err := runContentProbeUntilResolved(context.Background(), prov, "retry.xml", p, cfg, nil)
		require.NoError(t, err)
		assertProbeResultsEqual(t, want, got)
		require.Len(t, prov.ranges, 3)
		require.Equal(t, rangeCall{start: cfg.ReadStrategy.ChunkBytesValue + 20_000, end: int64(len(data) - 1)}, prov.ranges[2])
	})

	t.Run("retry_budget_exhaustion_preserves_transient_classification", func(t *testing.T) {
		prov := newInstrumentedRangeProvider("retry.xml", data)
		prov.faults = map[int]faultPlan{
			1: {failAfter: 1024, err: transientErr},
			2: {failAfter: 1024, err: transientErr},
			3: {failAfter: 1024, err: transientErr},
			4: {failAfter: 1024, err: transientErr},
		}
		_, err := runContentProbeUntilResolved(context.Background(), prov, "retry.xml", p, cfg, nil)
		require.Error(t, err)
		require.Equal(t, output.ErrCodeTransient, contentProbeErrCode(err))
		// Request 1 + Request 2 initial + 3 mid-body retries = 5 total GetRange calls.
		require.Len(t, prov.ranges, 5)
		for _, b := range prov.bodies {
			require.True(t, b.closed)
		}
	})

	t.Run("non_retryable_error_fails_immediately_without_retry", func(t *testing.T) {
		prov := newInstrumentedRangeProvider("retry.xml", data)
		prov.faults = map[int]faultPlan{
			1: {failAfter: 1024, err: provider.ErrAccessDenied},
		}
		_, err := runContentProbeUntilResolved(context.Background(), prov, "retry.xml", p, cfg, nil)
		require.Error(t, err)
		require.Equal(t, output.ErrCodeAccessDenied, contentProbeErrCode(err))
		require.Len(t, prov.ranges, 2, "non-retryable error must not trigger re-open")
	})

	t.Run("final_byte_error_on_request1_propagates", func(t *testing.T) {
		prov := newInstrumentedRangeProvider("retry.xml", data)
		prov.faults = map[int]faultPlan{
			0: {failAfter: int(cfg.ReadStrategy.ChunkBytesValue), err: io.ErrUnexpectedEOF},
		}
		_, err := runContentProbeUntilResolved(context.Background(), prov, "retry.xml", p, cfg, nil)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Len(t, prov.ranges, 1)
	})

	t.Run("final_budget_byte_retryable_error_propagates_without_reopen", func(t *testing.T) {
		// Unresolved object whose second body delivers all remaining bytes up to readLimit
		// alongside a retryable transport error on the final byte.
		unresolved := []byte(`<root><pad>` + strings.Repeat("x", 200*1024) + `</pad></root>`)
		limitCfg := &probe.Config{
			ReadStrategy:     probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "128KB", ChunkBytes: "64KB"},
			QuarantinePrefix: "_unresolved/",
			Extract:          []probe.ExtractorConfig{{Name: "date", Type: "xml_xpath", XPath: "//date", Required: true, OnMissing: probe.OnMissingQuarantine}},
		}
		require.NoError(t, limitCfg.Validate())
		limitProber, err := probe.New(*limitCfg)
		require.NoError(t, err)

		prov := newInstrumentedRangeProvider("final-err.xml", unresolved)
		prov.faults = map[int]faultPlan{
			1: {failAfter: int(limitCfg.ReadStrategy.MaxBytesValue - limitCfg.ReadStrategy.ChunkBytesValue), err: transientErr},
		}
		_, err = runContentProbeUntilResolved(context.Background(), prov, "final-err.xml", limitProber, limitCfg, nil)
		require.Error(t, err)
		require.Equal(t, output.ErrCodeTransient, contentProbeErrCode(err))
		require.Len(t, prov.ranges, 2, "must not reopen past readLimit or discard terminal error")
	})
}
