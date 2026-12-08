package probe

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"regexp"
	"regexp/syntax"
	"strings"
	"unicode/utf8"
)

// maxBoundedRegexWindow caps the overlap window used by the bounded-length
// regex fast path. Patterns with a finite maximum match length above this cap
// fall back to full-buffer evaluation.
const maxBoundedRegexWindow = 64 * 1024

// streamStats records incremental parse work performed during a StreamSession.
// It is unexported and used for deterministic scaling tests without wall-clock
// assertions.
type streamStats struct {
	XMLBytesFed       int64
	XMLTokenCount     int64
	JSONBytesFed      int64
	JSONTokenCount    int64
	DelimitedBytesFed int64
	DelimitedRowsRead int64
	RegexScanBytes    int64
	RegexScanCalls    int64
	FullBufferScans   int64
}

// StreamSession maintains per-object incremental extractor state across chunks
// for until_resolved probing. Callers must call Close when finished to release
// any streaming decoder goroutine.
type StreamSession struct {
	prober      *Prober
	initialVars map[string]string
	bytesRead   int64

	xmlRunner        *xmlStreamRunner
	jsonRunner       *jsonStreamRunner
	delimitedRunners []*delimitedStreamRunner
	delimitedByIndex map[int]*delimitedStreamRunner
	regexStates      []*regexStreamState
	regexBuf         []byte

	stats  streamStats
	closed bool
}

// NewStreamSession initializes an incremental probing session for p.
func (p *Prober) NewStreamSession(initialVars map[string]string) *StreamSession {
	s := &StreamSession{
		prober:      p,
		initialVars: initialVars,
		regexStates: make([]*regexStreamState, len(p.extractors)),
	}

	var xmlTargets []*xmlStreamTarget
	var jsonTargets []*jsonStreamTarget
	type delimitedGroup struct {
		framing       delimitedFramingKey
		headerMatchRe *regexp.Regexp
		targets       []*delimitedStreamTarget
	}
	var delimitedGroups []*delimitedGroup
	delimitedGroupByKey := map[delimitedFramingKey]*delimitedGroup{}
	for i, entry := range p.extractors {
		switch ex := entry.extractor.(type) {
		case *xmlXPathExtractor:
			xmlTargets = append(xmlTargets, &xmlStreamTarget{
				extractorIndex: i,
				candidates: []xmlStreamCandidate{{
					xpath: ex.xpath,
				}},
			})
		case *xmlXPathPriorityExtractor:
			cands := make([]xmlStreamCandidate, len(ex.xpaths))
			for j, x := range ex.xpaths {
				cands[j] = xmlStreamCandidate{
					xpath:    x,
					expr:     ex.exprs[j],
					priority: j + 1,
				}
			}
			xmlTargets = append(xmlTargets, &xmlStreamTarget{
				extractorIndex: i,
				isPriority:     true,
				candidates:     cands,
			})
		case *jsonPathExtractor:
			jsonTargets = append(jsonTargets, newJSONStreamTarget(i, ex.path))
		case *delimitedExtractor:
			grp, ok := delimitedGroupByKey[ex.framing]
			if !ok {
				grp = &delimitedGroup{
					framing:       ex.framing,
					headerMatchRe: ex.headerMatchRe,
				}
				delimitedGroupByKey[ex.framing] = grp
				delimitedGroups = append(delimitedGroups, grp)
			}
			grp.targets = append(grp.targets, newDelimitedStreamTarget(i, ex))
		case *regexExtractor:
			s.regexStates[i] = newRegexStreamState(ex)
		}
	}

	if len(xmlTargets) > 0 {
		s.xmlRunner = newXMLStreamRunner(xmlTargets)
	}
	if len(jsonTargets) > 0 {
		s.jsonRunner = newJSONStreamRunner(jsonTargets)
	}
	if len(delimitedGroups) > 0 {
		s.delimitedByIndex = make(map[int]*delimitedStreamRunner)
		for _, grp := range delimitedGroups {
			runner := newDelimitedStreamRunner(grp.framing, grp.headerMatchRe, grp.targets)
			s.delimitedRunners = append(s.delimitedRunners, runner)
			for _, t := range grp.targets {
				s.delimitedByIndex[t.extractorIndex] = runner
			}
		}
	}
	return s
}

// statsSnapshot returns a snapshot of the incremental parse work counters.
func (s *StreamSession) statsSnapshot() streamStats {
	stats := s.stats
	if s.xmlRunner != nil {
		stats.XMLBytesFed = s.xmlRunner.bytesFed
		stats.XMLTokenCount = s.xmlRunner.tokenCount
	}
	if s.jsonRunner != nil {
		stats.JSONBytesFed = s.jsonRunner.bytesFed
		stats.JSONTokenCount = s.jsonRunner.tokenCount
	}
	for _, r := range s.delimitedRunners {
		stats.DelimitedBytesFed += r.bytesFed
		stats.DelimitedRowsRead += r.rowsRead
	}
	return stats
}

// Close releases resources held by the session, including joining any active
// streaming decoder goroutines. Close is idempotent.
func (s *StreamSession) Close() {
	if s == nil || s.closed {
		return
	}
	s.closed = true
	if s.xmlRunner != nil {
		s.xmlRunner.close()
	}
	if s.jsonRunner != nil {
		s.jsonRunner.close()
	}
	for _, r := range s.delimitedRunners {
		r.close()
	}
}

// FeedChunk advances all configured extractors with the next chunk of bytes and
// returns the current probe Result. When isFinal is true, EOF is signaled to
// streaming decoders after consuming chunk so incomplete-document errors
// surface on the final read pass. When incomplete is non-nil and returns true
// for an extractor error, that extractor stays unresolved for this pass.
func (s *StreamSession) FeedChunk(chunk []byte, bytesRead int64, terminationReason string, isFinal bool, incomplete func(error) bool) (*Result, error) {
	prevLen := len(s.regexBuf)
	s.bytesRead = bytesRead

	if s.xmlRunner != nil {
		if len(chunk) > 0 {
			s.xmlRunner.feed(chunk)
		}
		if isFinal {
			s.xmlRunner.finishEOF()
		}
	}
	if s.jsonRunner != nil {
		if len(chunk) > 0 {
			s.jsonRunner.feed(chunk)
		}
		if isFinal {
			s.jsonRunner.finishEOF()
		}
	}
	for _, r := range s.delimitedRunners {
		if len(chunk) > 0 {
			r.feed(chunk)
		}
		if isFinal {
			r.finishEOF()
		}
	}
	if s.hasRegex() && len(chunk) > 0 {
		s.regexBuf = append(s.regexBuf, chunk...)
		for _, rs := range s.regexStates {
			if rs != nil {
				rs.advance(s.regexBuf, prevLen, &s.stats)
			}
		}
	}
	return s.evaluate(bytesRead, terminationReason, incomplete)
}

// Finalize signals EOF to any streaming decoder and returns the final probe
// Result for the given termination reason.
func (s *StreamSession) Finalize(bytesRead int64, terminationReason string) (*Result, error) {
	s.bytesRead = bytesRead
	if s.xmlRunner != nil {
		s.xmlRunner.finishEOF()
	}
	if s.jsonRunner != nil {
		s.jsonRunner.finishEOF()
	}
	for _, r := range s.delimitedRunners {
		r.finishEOF()
	}
	return s.evaluate(bytesRead, terminationReason, nil)
}

// RequiredSettledForTermination reports whether every required extractor and
// required derived field has reached a terminal state: either resolved, or
// definitively settled as missing (such as a JSON null or empty/whitespace
// string on the first occurrence of a json_path). Callers can stop streaming
// early when this returns true.
//
// Regex extractors are not treated as permanently immutable while any required
// derived field depending on them remains unresolved, because additional bytes
// may extend a regex match and allow the derived transform to succeed.
func (s *StreamSession) RequiredSettledForTermination(res *Result) bool {
	if s == nil || res == nil {
		return false
	}
	if s.prober.RequiredResolvedForTermination(res) {
		return true
	}
	immutableByName := make(map[string]bool, len(s.prober.extractors)+len(s.initialVars))
	for k, v := range s.initialVars {
		if strings.TrimSpace(v) != "" {
			immutableByName[k] = true
		}
	}
	for i, entry := range s.prober.extractors {
		resolved := strings.TrimSpace(res.Vars[entry.cfg.Name]) != ""
		if resolved && entry.isPriority() && !auditTerminalReady(res.Audit, entry.cfg.Name) {
			resolved = false
		}
		settled := resolved
		immutable := false
		var jsonTarget *jsonStreamTarget
		if s.jsonRunner != nil {
			jsonTarget = s.jsonRunner.targetFor(i)
		}
		if jsonTarget != nil {
			if jsonTarget.settled {
				settled = true
				immutable = true
			}
		} else if resolved && s.regexStates[i] == nil {
			// Non-regex (e.g. XML) resolved extractors have closed their first element.
			immutable = true
		}
		immutableByName[entry.cfg.Name] = immutable
		if entry.cfg.Required && !settled {
			return false
		}
	}
	for _, entry := range s.prober.derived {
		if !entry.cfg.RequiredValue() {
			continue
		}
		if strings.TrimSpace(res.Vars[entry.cfg.Name]) != "" {
			continue
		}
		if !immutableByName[entry.cfg.From] {
			return false
		}
	}
	return true
}

func (s *StreamSession) hasRegex() bool {
	for _, rs := range s.regexStates {
		if rs != nil {
			return true
		}
	}
	return false
}

func (s *StreamSession) evaluate(bytesRead int64, terminationReason string, incomplete func(error) bool) (*Result, error) {
	out := map[string]string{}
	for k, v := range s.initialVars {
		if strings.TrimSpace(v) != "" {
			out[k] = strings.TrimSpace(v)
		}
	}
	failures := map[string]error{}
	audit := make([]ExtractorAudit, 0, len(s.prober.extractors))

	for i, entry := range s.prober.extractors {
		ex := entry.extractor
		obs, err := s.observeExtractor(i, entry, terminationReason)
		if err != nil {
			if incomplete != nil && incomplete(err) {
				audit = append(audit, ExtractorAudit{
					Name:      entry.cfg.Name,
					Type:      entry.cfg.Type,
					Required:  entry.cfg.Required,
					OnMissing: entry.cfg.OnMissing,
				})
				continue
			}
			return nil, &ExtractError{Extractor: ex.Name(), Err: err}
		}
		item := ExtractorAudit{
			Name:      entry.cfg.Name,
			Type:      entry.cfg.Type,
			Required:  entry.cfg.Required,
			OnMissing: entry.cfg.OnMissing,
		}
		if !obs.resolved {
			if obs.unresolvedReason != "" {
				item.UnresolvedReason = obs.unresolvedReason
				failures[ex.Name()] = errors.New(obs.unresolvedReason)
			}
			audit = append(audit, item)
			continue
		}
		v := strings.TrimSpace(obs.value)
		if v == "" {
			audit = append(audit, item)
			continue
		}
		out[ex.Name()] = v
		at := bytesRead
		item.Resolved = true
		item.BytesAtResolution = &at
		if obs.resolvedPriority > 0 {
			priority := obs.resolvedPriority
			item.ResolvedPriority = &priority
			item.ResolvedXPath = obs.resolvedXPath
			item.TruncatedFallback = obs.truncatedFallback
		}
		audit = append(audit, item)
	}

	for _, d := range s.prober.derived {
		v, ok, err := d.derive(out)
		if err != nil {
			failures[d.cfg.Name] = err
			continue
		}
		if !ok || strings.TrimSpace(v) == "" {
			continue
		}
		out[d.cfg.Name] = strings.TrimSpace(v)
	}

	return &Result{
		Vars:     out,
		Failures: failures,
		Audit: ProbeAudit{
			Extractors:             audit,
			BytesRead:              bytesRead,
			TerminationReason:      terminationReason,
			TruncatedFallbackCount: truncatedFallbackCount(audit),
		},
	}, nil
}

func (s *StreamSession) observeExtractor(index int, entry configuredExtractor, terminationReason string) (extractorObservation, error) {
	if s.xmlRunner != nil {
		if target := s.xmlRunner.targetFor(index); target != nil {
			return target.observation(s.xmlRunner.err, terminationReason)
		}
	}
	if s.jsonRunner != nil {
		if target := s.jsonRunner.targetFor(index); target != nil {
			return target.observation(s.jsonRunner.err, terminationReason)
		}
	}
	if runner, ok := s.delimitedByIndex[index]; ok {
		if target := runner.targetFor(index); target != nil {
			return target.observation(runner.syntaxErr, runner.eofQuoteErr, terminationReason)
		}
	}
	if rs := s.regexStates[index]; rs != nil {
		return rs.observation()
	}
	return entry.observe(s.regexBuf, terminationReason)
}

// ---------------------------------------------------------------------------
// Single-pass streaming XML observer
// ---------------------------------------------------------------------------

type xmlStreamCandidate struct {
	xpath    *XMLXPath
	expr     string
	priority int

	// State owned by the XML decoder goroutine while running; read by main only
	// when the goroutine is parked on needCh or has closed doneCh.
	capturing  bool
	startDepth int
	buf        strings.Builder
	seenFirst  bool
	resolved   bool
	value      string
}

type xmlStreamTarget struct {
	extractorIndex int
	isPriority     bool
	candidates     []xmlStreamCandidate
}

func (t *xmlStreamTarget) satisfied() bool {
	if !t.isPriority {
		return len(t.candidates) == 0 || t.candidates[0].seenFirst
	}
	// A priority extractor stops needing tokens as soon as a candidate has
	// resolved with non-empty text and all higher-priority candidates have
	// already seen their first element (so no higher-priority winner can arrive),
	// OR all candidates have seen their first element.
	for i := range t.candidates {
		c := &t.candidates[i]
		if !c.seenFirst {
			return false
		}
		if c.resolved {
			return true
		}
	}
	return true
}

func (t *xmlStreamTarget) observation(streamErr error, terminationReason string) (extractorObservation, error) {
	if !t.isPriority {
		if len(t.candidates) == 0 {
			return extractorObservation{}, fmt.Errorf("xpath is nil")
		}
		c := &t.candidates[0]
		if c.seenFirst {
			return extractorObservation{value: c.value, resolved: c.resolved}, nil
		}
		if streamErr != nil {
			return extractorObservation{}, streamErr
		}
		return extractorObservation{}, nil
	}

	if len(t.candidates) == 0 {
		return extractorObservation{}, fmt.Errorf("xpath_priority is empty")
	}
	for i := range t.candidates {
		c := &t.candidates[i]
		if c.seenFirst {
			if c.resolved {
				return extractorObservation{
					value:             c.value,
					resolved:          true,
					resolvedPriority:  c.priority,
					resolvedXPath:     c.expr,
					truncatedFallback: c.priority > 1 && isNonEOFPriorityTermination(terminationReason),
				}, nil
			}
			// First element had empty trimmed text: skip to next priority candidate.
			continue
		}
		// Candidate i has not seen its first element yet.
		if streamErr != nil && !isIncompleteXMLError(streamErr) {
			return extractorObservation{}, streamErr
		}
		// Incomplete XML errors are swallowed per candidate in priority mode,
		// allowing lower-priority candidates that already resolved to be observed.
	}
	return extractorObservation{}, nil
}

type chunkMsg struct {
	data []byte
	eof  bool
}

var errStreamClosed = errors.New("xml stream closed")

type chunkReader struct {
	feedCh  chan chunkMsg
	needCh  chan struct{}
	pending []byte
	hasFed  bool
	eof     bool
	closed  bool
}

func (r *chunkReader) nextChunk() error {
	if r.eof {
		if r.closed {
			return errStreamClosed
		}
		return io.EOF
	}
	if r.hasFed {
		r.needCh <- struct{}{}
	}
	msg, ok := <-r.feedCh
	if !ok {
		r.eof = true
		r.closed = true
		return errStreamClosed
	}
	r.hasFed = true
	if msg.eof {
		r.eof = true
		return io.EOF
	}
	r.pending = msg.data
	return nil
}

func (r *chunkReader) Read(p []byte) (int, error) {
	for len(r.pending) == 0 {
		if err := r.nextChunk(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

func (r *chunkReader) ReadByte() (byte, error) {
	for len(r.pending) == 0 {
		if err := r.nextChunk(); err != nil {
			return 0, err
		}
	}
	b := r.pending[0]
	r.pending = r.pending[1:]
	return b, nil
}

type xmlStreamRunner struct {
	targets    []*xmlStreamTarget
	byIndex    map[int]*xmlStreamTarget
	reader     *chunkReader
	doneCh     chan struct{}
	done       bool
	closed     bool
	err        error
	bytesFed   int64
	tokenCount int64
}

func newXMLStreamRunner(targets []*xmlStreamTarget) *xmlStreamRunner {
	byIndex := make(map[int]*xmlStreamTarget, len(targets))
	for _, t := range targets {
		byIndex[t.extractorIndex] = t
	}
	cr := &chunkReader{
		feedCh: make(chan chunkMsg),
		needCh: make(chan struct{}),
	}
	r := &xmlStreamRunner{
		targets: targets,
		byIndex: byIndex,
		reader:  cr,
		doneCh:  make(chan struct{}),
	}
	go r.run()
	return r
}

func (r *xmlStreamRunner) targetFor(extractorIndex int) *xmlStreamTarget {
	return r.byIndex[extractorIndex]
}

func (r *xmlStreamRunner) allSatisfied() bool {
	for _, t := range r.targets {
		if !t.satisfied() {
			return false
		}
	}
	return true
}

func (r *xmlStreamRunner) run() {
	defer close(r.doneCh)

	dec := newXMLDecoder(r.reader)
	var stack []string

	for {
		if r.allSatisfied() {
			return
		}
		tok, err := dec.Token()
		if err != nil {
			if err == io.EOF || errors.Is(err, errStreamClosed) {
				return
			}
			r.err = err
			return
		}
		r.tokenCount++

		switch t := tok.(type) {
		case xml.StartElement:
			name := t.Name.Local
			stack = append(stack, name)
			depth := len(stack)
			for _, target := range r.targets {
				for i := range target.candidates {
					c := &target.candidates[i]
					if c.seenFirst || c.capturing || c.xpath == nil {
						continue
					}
					if c.xpath.matchesStack(stack) {
						c.capturing = true
						c.startDepth = depth
						c.buf.Reset()
					}
				}
			}
		case xml.CharData:
			for _, target := range r.targets {
				for i := range target.candidates {
					c := &target.candidates[i]
					if c.capturing {
						c.buf.Write([]byte(t))
					}
				}
			}
		case xml.EndElement:
			depth := len(stack)
			for _, target := range r.targets {
				for i := range target.candidates {
					c := &target.candidates[i]
					if c.capturing && c.startDepth == depth {
						c.capturing = false
						c.seenFirst = true
						val := strings.TrimSpace(c.buf.String())
						c.buf.Reset()
						if val != "" {
							c.resolved = true
							c.value = val
						}
					}
				}
			}
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
		}
	}
}

func (r *xmlStreamRunner) feed(chunk []byte) {
	if r.done || r.closed || len(chunk) == 0 {
		return
	}
	r.bytesFed += int64(len(chunk))
	select {
	case r.reader.feedCh <- chunkMsg{data: chunk}:
	case <-r.doneCh:
		r.done = true
		return
	}
	select {
	case <-r.reader.needCh:
	case <-r.doneCh:
		r.done = true
	}
}

func (r *xmlStreamRunner) finishEOF() {
	if r.done || r.closed {
		return
	}
	select {
	case r.reader.feedCh <- chunkMsg{eof: true}:
	case <-r.doneCh:
		r.done = true
		return
	}
	<-r.doneCh
	r.done = true
}

func (r *xmlStreamRunner) close() {
	if r.closed {
		return
	}
	r.closed = true
	close(r.reader.feedCh)
	<-r.doneCh
	r.done = true
}

func (x *XMLXPath) matchesStack(stack []string) bool {
	if x == nil || len(stack) == 0 || len(x.path) == 0 {
		return false
	}
	if x.anywhere {
		return stack[len(stack)-1] == x.path[0]
	}
	return len(stack) == len(x.path) && stackEqual(stack, x.path)
}

// ---------------------------------------------------------------------------
// Incremental regex state (fast path A + literal-prefix gate + fallback)
// ---------------------------------------------------------------------------

type regexStreamMode int

const (
	regexModeFullBuffer regexStreamMode = iota
	regexModeBounded
	regexModePrefixGated
)

type regexStreamState struct {
	ex       *regexExtractor
	mode     regexStreamMode
	maxBytes int
	prefix   []byte

	prefixSeen   bool
	hasMatch     bool
	matchStart   int
	minScanStart int
	finalized    bool

	value    string
	resolved bool
	err      error
}

func newRegexStreamState(ex *regexExtractor) *regexStreamState {
	rs := &regexStreamState{ex: ex, mode: regexModeFullBuffer}
	if ex == nil || ex.re == nil {
		return rs
	}
	if maxBytes, ok := boundedUnanchoredRegexMaxBytes(ex.re.String()); ok {
		rs.mode = regexModeBounded
		rs.maxBytes = maxBytes
		return rs
	}
	if prefix, _ := ex.re.LiteralPrefix(); len(prefix) > 0 && !strings.ContainsRune(prefix, utf8.RuneError) {
		rs.mode = regexModePrefixGated
		rs.prefix = []byte(prefix)
	}
	return rs
}

func (rs *regexStreamState) advance(buf []byte, prevLen int, stats *streamStats) {
	if rs.ex == nil || rs.ex.re == nil {
		rs.err = fmt.Errorf("regex is nil")
		return
	}
	switch rs.mode {
	case regexModeBounded:
		rs.advanceBounded(buf, prevLen, stats)
	case regexModePrefixGated:
		rs.advancePrefixGated(buf, prevLen, stats)
	default:
		rs.scanFull(buf, stats)
	}
}

func (rs *regexStreamState) advanceBounded(buf []byte, prevLen int, stats *streamStats) {
	if rs.finalized {
		return
	}
	curLen := len(buf)
	wasMatch := rs.hasMatch
	suffixStart := prevLen - rs.maxBytes - utf8.UTFMax
	if suffixStart < 0 {
		suffixStart = 0
	}
	for steps := 0; steps < utf8.UTFMax-1 && suffixStart > 0 && !utf8.RuneStart(buf[suffixStart]); steps++ {
		suffixStart--
	}

	scanStart := suffixStart
	if wasMatch && rs.minScanStart < scanStart {
		scanStart = rs.minScanStart
	}

	// Scan through the true prefix end with no artificial right edge so a
	// complete multi-byte UTF-8 rune in buf is never sliced into a synthetic
	// U+FFFD.
	window := buf[scanStart:]
	stats.RegexScanBytes += int64(len(window))
	stats.RegexScanCalls++
	loc := rs.ex.re.FindSubmatchIndex(window)
	if loc == nil {
		rs.hasMatch = false
		rs.minScanStart = 0
		rs.value = ""
		rs.resolved = false
		rs.err = nil
		return
	}
	rs.hasMatch = true
	rs.matchStart = scanStart + loc[0]
	if !wasMatch {
		rs.minScanStart = scanStart
	} else if rs.matchStart >= suffixStart {
		rs.minScanStart = suffixStart
	}
	rs.setFromSubmatchIndex(window, loc)
	if rs.matchStart+rs.maxBytes+utf8.UTFMax <= curLen {
		rs.finalized = true
	}
}

func (rs *regexStreamState) advancePrefixGated(buf []byte, prevLen int, stats *streamStats) {
	if !rs.prefixSeen {
		tailStart := prevLen - len(rs.prefix) + 1
		if tailStart < 0 {
			tailStart = 0
		}
		tail := buf[tailStart:]
		stats.RegexScanBytes += int64(len(tail))
		stats.RegexScanCalls++
		if !bytes.Contains(tail, rs.prefix) {
			return
		}
		rs.prefixSeen = true
	}
	rs.scanFull(buf, stats)
}

func (rs *regexStreamState) scanFull(buf []byte, stats *streamStats) {
	stats.RegexScanBytes += int64(len(buf))
	stats.RegexScanCalls++
	stats.FullBufferScans++
	rs.applySubmatchIndex(buf, 0)
}

func (rs *regexStreamState) applySubmatchIndex(data []byte, base int) {
	loc := rs.ex.re.FindSubmatchIndex(data)
	if loc == nil {
		rs.value = ""
		rs.resolved = false
		rs.err = nil
		return
	}
	_ = base
	rs.setFromSubmatchIndex(data, loc)
}

func (rs *regexStreamState) setFromSubmatchIndex(data []byte, loc []int) {
	groupCount := len(loc) / 2
	if rs.ex.group < 0 || rs.ex.group >= groupCount {
		rs.value = ""
		rs.resolved = false
		rs.err = fmt.Errorf("group %d out of range", rs.ex.group)
		return
	}
	start := loc[rs.ex.group*2]
	end := loc[rs.ex.group*2+1]
	rs.err = nil
	if start < 0 || end < 0 {
		rs.value = ""
		rs.resolved = false
		return
	}
	val := string(data[start:end])
	rs.value = val
	rs.resolved = strings.TrimSpace(val) != ""
}

func (rs *regexStreamState) observation() (extractorObservation, error) {
	if rs.err != nil {
		return extractorObservation{}, rs.err
	}
	return extractorObservation{
		value:    rs.value,
		resolved: rs.resolved,
	}, nil
}

// boundedUnanchoredRegexMaxBytes returns the maximum possible UTF-8 byte length
// of any match of pattern if pattern has no positional anchors or word
// boundaries and its maximum match length is finite and <= maxBoundedRegexWindow.
func boundedUnanchoredRegexMaxBytes(pattern string) (int, bool) {
	ast, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return 0, false
	}
	maxBytes, ok := astMaxMatchBytes(ast)
	if !ok || maxBytes <= 0 || maxBytes > maxBoundedRegexWindow {
		return 0, false
	}
	return maxBytes, true
}

func astMaxMatchBytes(re *syntax.Regexp) (int, bool) {
	if re == nil {
		return 0, false
	}
	switch re.Op {
	case syntax.OpNoMatch:
		return 0, false
	case syntax.OpEmptyMatch:
		return 0, true
	case syntax.OpLiteral:
		total := 0
		fold := re.Flags&syntax.FoldCase != 0
		for _, r := range re.Rune {
			if fold {
				// Unicode case-folding can map an ASCII rune to a multi-byte rune.
				total += utf8.UTFMax
			} else {
				n := utf8.RuneLen(r)
				if n < 0 {
					n = utf8.UTFMax
				}
				total += n
			}
			if total > maxBoundedRegexWindow {
				return 0, false
			}
		}
		return total, true
	case syntax.OpCharClass, syntax.OpAnyCharNotNL, syntax.OpAnyChar:
		return utf8.UTFMax, true
	case syntax.OpCapture:
		if len(re.Sub) != 1 {
			return 0, false
		}
		return astMaxMatchBytes(re.Sub[0])
	case syntax.OpQuest:
		if len(re.Sub) != 1 {
			return 0, false
		}
		return astMaxMatchBytes(re.Sub[0])
	case syntax.OpRepeat:
		if re.Max < 0 || len(re.Sub) != 1 {
			return 0, false
		}
		sub, ok := astMaxMatchBytes(re.Sub[0])
		if !ok {
			return 0, false
		}
		if re.Max == 0 || sub == 0 {
			return 0, true
		}
		if re.Max > maxBoundedRegexWindow/sub {
			return 0, false
		}
		return re.Max * sub, true
	case syntax.OpConcat:
		total := 0
		for _, sub := range re.Sub {
			n, ok := astMaxMatchBytes(sub)
			if !ok {
				return 0, false
			}
			total += n
			if total > maxBoundedRegexWindow {
				return 0, false
			}
		}
		return total, true
	case syntax.OpAlternate:
		best := 0
		for _, sub := range re.Sub {
			n, ok := astMaxMatchBytes(sub)
			if !ok {
				return 0, false
			}
			if n > best {
				best = n
			}
		}
		return best, true
	case syntax.OpStar, syntax.OpPlus,
		syntax.OpBeginLine, syntax.OpEndLine,
		syntax.OpBeginText, syntax.OpEndText,
		syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return 0, false
	default:
		return 0, false
	}
}
