package probe

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"
)

var errUTF16InputNotSupported = errors.New("UTF-16 input is not supported")

// parseDelimitedSeparator parses the configured delimiter string into a single
// valid Unicode rune compatible with encoding/csv.
func parseDelimitedSeparator(raw string) (rune, error) {
	if raw == "" {
		return ',', nil
	}
	if raw == "tab" || raw == "\t" {
		return '\t', nil
	}
	r, size := utf8.DecodeRuneInString(raw)
	if size != len(raw) {
		return 0, fmt.Errorf("must be a single Unicode character or \"tab\", got %q", raw)
	}
	if r == utf8.RuneError || !utf8.ValidRune(r) {
		return 0, fmt.Errorf("invalid Unicode rune %q", raw)
	}
	if r == 0 || r == '\r' || r == '\n' || r == '"' {
		return 0, fmt.Errorf("delimiter %q is not allowed", raw)
	}
	return r, nil
}

// delimitedFramingKey groups delimited extractors that share the exact same
// table framing so they can execute on one single-pass streaming reader.
type delimitedFramingKey struct {
	delimiter   rune
	hasHeader   bool
	skipLines   int
	headerMatch string
}

type delimitedExtractor struct {
	name            string
	framing         delimitedFramingKey
	headerMatchRe   *regexp.Regexp
	column          string
	columnIndex     *int
	caseInsensitive bool
	dataRow         int
}

func newDelimitedExtractor(cfg ExtractorConfig) (*delimitedExtractor, error) {
	sep, err := parseDelimitedSeparator(cfg.Delimiter)
	if err != nil {
		return nil, err
	}
	var headerRe *regexp.Regexp
	if cfg.HeaderMatch != "" {
		headerRe, err = regexp.Compile(cfg.HeaderMatch)
		if err != nil {
			return nil, err
		}
	}
	var colIdx *int
	if cfg.ColumnIndex != nil {
		v := *cfg.ColumnIndex
		colIdx = &v
	}
	return &delimitedExtractor{
		name: cfg.Name,
		framing: delimitedFramingKey{
			delimiter:   sep,
			hasHeader:   cfg.HasHeaderValue(),
			skipLines:   cfg.SkipLines,
			headerMatch: cfg.HeaderMatch,
		},
		headerMatchRe:   headerRe,
		column:          strings.TrimSpace(cfg.Column),
		columnIndex:     colIdx,
		caseInsensitive: cfg.CaseInsensitive,
		dataRow:         cfg.DataRow,
	}, nil
}

func (e *delimitedExtractor) Name() string { return e.name }

func (e *delimitedExtractor) Extract(data []byte) (string, bool, error) {
	obs, err := e.Observe(data, "")
	return obs.value, obs.resolved, err
}

func (e *delimitedExtractor) Observe(data []byte, terminationReason string) (extractorObservation, error) {
	target := newDelimitedStreamTarget(0, e)
	var rowsRead int64
	syntaxErr, eofQuoteErr := runDelimitedParse(bytes.NewReader(data), e.framing, e.headerMatchRe, []*delimitedStreamTarget{target}, &rowsRead)
	return target.observation(syntaxErr, eofQuoteErr, terminationReason)
}

// delimitedStreamTarget holds per-extractor state for a delimited table pass.
type delimitedStreamTarget struct {
	extractorIndex  int
	column          string
	columnIndex     *int
	caseInsensitive bool
	dataRow         int

	// Mutable parse state owned by the parser goroutine while running; read by
	// main only when the goroutine is parked on needCh or has closed doneCh.
	resolvedColIdx   int
	hasResolvedCol   bool
	unresolvable     bool
	unresolvedReason string

	seen             bool
	completeResolved bool
	completeValue    string
	eofOnlyResolved  bool
	eofOnlyValue     string
}

func newDelimitedStreamTarget(extractorIndex int, ex *delimitedExtractor) *delimitedStreamTarget {
	t := &delimitedStreamTarget{
		extractorIndex:  extractorIndex,
		column:          ex.column,
		columnIndex:     ex.columnIndex,
		caseInsensitive: ex.caseInsensitive,
		dataRow:         ex.dataRow,
		resolvedColIdx:  -1,
	}
	if ex.columnIndex != nil {
		t.resolvedColIdx = *ex.columnIndex
		t.hasResolvedCol = true
	}
	return t
}

func (t *delimitedStreamTarget) satisfied() bool {
	return t.seen || t.unresolvable
}

func (t *delimitedStreamTarget) bindHeader(header []string) {
	if t.columnIndex != nil {
		return
	}
	matchCount := 0
	matchedIdx := -1
	for idx, rawCell := range header {
		cell := strings.TrimSpace(rawCell)
		matched := false
		if t.caseInsensitive {
			matched = strings.EqualFold(cell, t.column)
		} else {
			matched = cell == t.column
		}
		if matched {
			matchCount++
			matchedIdx = idx
		}
	}
	switch {
	case matchCount == 1:
		t.resolvedColIdx = matchedIdx
		t.hasResolvedCol = true
	case matchCount > 1:
		t.unresolvable = true
		t.unresolvedReason = fmt.Sprintf("ambiguous header column %q: matched %d columns", t.column, matchCount)
	default:
		t.unresolvable = true
	}
}

func (t *delimitedStreamTarget) observation(syntaxErr, eofQuoteErr error, terminationReason string) (extractorObservation, error) {
	if t.completeResolved {
		return extractorObservation{
			value:    t.completeValue,
			resolved: true,
		}, nil
	}
	if t.unresolvable {
		return extractorObservation{
			unresolvedReason: t.unresolvedReason,
		}, nil
	}
	if syntaxErr != nil {
		return extractorObservation{}, syntaxErr
	}
	truncatedBoundary := isDelimitedTruncationTermination(terminationReason)
	if truncatedBoundary {
		// At max_bytes_reached or fixed_window boundary, an unterminated final
		// record (no trailing newline) or mid-quote truncation is incomplete,
		// not a parse error and not a valid resolved value.
		return extractorObservation{}, nil
	}
	if eofQuoteErr != nil {
		return extractorObservation{}, eofQuoteErr
	}
	if t.eofOnlyResolved {
		return extractorObservation{
			value:    t.eofOnlyValue,
			resolved: true,
		}, nil
	}
	return extractorObservation{}, nil
}

func isDelimitedTruncationTermination(terminationReason string) bool {
	return terminationReason == TerminationMaxBytesReached || terminationReason == TerminationFixedWindow
}

// stripLeadingBOM checks offset 0 of br for UTF-16 LE/BE BOMs (rejected as
// parse_error) and strips a single leading UTF-8 BOM (0xEF 0xBB 0xBF) if present.
func stripLeadingBOM(br *bufio.Reader) error {
	p2, err := br.Peek(2)
	if err != nil && err != io.EOF {
		return err
	}
	if len(p2) < 2 {
		return nil
	}
	if (p2[0] == 0xFF && p2[1] == 0xFE) || (p2[0] == 0xFE && p2[1] == 0xFF) {
		return errUTF16InputNotSupported
	}
	if p2[0] == 0xEF && p2[1] == 0xBB {
		p3, err3 := br.Peek(3)
		if err3 != nil && err3 != io.EOF {
			return err3
		}
		if len(p3) == 3 && p3[2] == 0xBF {
			_, _ = br.Discard(3)
		}
	}
	return nil
}

// readRawLine reads a single LF-terminated line (accepting both LF and CRLF)
// without imposing an arbitrary line-length cap beyond the stream's max_bytes.
func readRawLine(br *bufio.Reader) (line []byte, hasLF bool, eof bool, err error) {
	for {
		frag, rerr := br.ReadSlice('\n')
		if len(frag) > 0 {
			if len(line) == 0 && rerr == nil {
				// Single-slice fast path: copy so future ReadSlice calls cannot alias.
				out := make([]byte, len(frag))
				copy(out, frag)
				return out, true, false, nil
			}
			line = append(line, frag...)
		}
		if errors.Is(rerr, bufio.ErrBufferFull) {
			continue
		}
		if rerr == nil {
			return line, true, false, nil
		}
		if rerr == io.EOF {
			return line, len(line) > 0 && line[len(line)-1] == '\n', true, nil
		}
		return nil, false, false, rerr
	}
}

func trimLineEnding(line []byte) []byte {
	line = bytes.TrimSuffix(line, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	return line
}

// delimitedLineReader feeds encoding/csv one raw line at a time so csv.Reader
// never reads ahead past the current record's '\n', and tracks whether the
// current record ended with '\n' vs EOF as well as RFC 4180 quote state.
type delimitedLineReader struct {
	br         *bufio.Reader
	prepend    []byte
	pending    []byte
	comma      rune
	commaBytes []byte

	lastLineHadLF bool
	sawEOF        bool

	// Per-record RFC 4180 quote state (reset before each csv.Reader.Read).
	atFieldStart        bool
	inQuotedField       bool
	justClosedQuote     bool
	truncatedAfterClose bool
	quoteSyntaxErr      bool
}

func newDelimitedLineReader(br *bufio.Reader, prepend []byte, comma rune) *delimitedLineReader {
	lr := &delimitedLineReader{
		br:         br,
		prepend:    prepend,
		comma:      comma,
		commaBytes: []byte(string(comma)),
	}
	lr.resetRecordState()
	return lr
}

func (l *delimitedLineReader) resetRecordState() {
	l.atFieldStart = true
	l.inQuotedField = false
	l.justClosedQuote = false
	l.truncatedAfterClose = false
	l.quoteSyntaxErr = false
}

func (l *delimitedLineReader) isIncompleteAtEOF() bool {
	if !l.sawEOF || l.quoteSyntaxErr {
		return false
	}
	return (l.inQuotedField && !l.justClosedQuote) || l.truncatedAfterClose
}

func (l *delimitedLineReader) observeLineQuotes(line []byte) {
	if l.quoteSyntaxErr {
		return
	}
	for i := 0; i < len(line); {
		rem := line[i:]
		if l.inQuotedField {
			if l.justClosedQuote {
				switch {
				case rem[0] == '"':
					l.justClosedQuote = false
					i++
				case bytes.HasPrefix(rem, l.commaBytes):
					l.inQuotedField = false
					l.justClosedQuote = false
					l.atFieldStart = true
					i += len(l.commaBytes)
				case rem[0] == '\n':
					l.inQuotedField = false
					l.justClosedQuote = false
					l.atFieldStart = true
					i++
				case rem[0] == '\r':
					if len(rem) >= 2 && rem[1] == '\n' {
						l.inQuotedField = false
						l.justClosedQuote = false
						l.atFieldStart = true
						i += 2
					} else if len(rem) == 1 && l.sawEOF {
						// Trailing CR right at EOF may be a CRLF split by a bounded window.
						l.truncatedAfterClose = true
						i++
					} else {
						// Bare CR followed by non-LF is a definite encoding/csv syntax error.
						l.quoteSyntaxErr = true
						return
					}
				case l.sawEOF && len(rem) < len(l.commaBytes) && bytes.HasPrefix(l.commaBytes, rem):
					// Partial leading bytes of a multibyte delimiter split by a bounded window.
					l.truncatedAfterClose = true
					i = len(line)
				default:
					l.quoteSyntaxErr = true
					return
				}
				continue
			}
			if rem[0] == '"' {
				l.justClosedQuote = true
			}
			i++
			continue
		}

		if bytes.HasPrefix(rem, l.commaBytes) {
			l.atFieldStart = true
			i += len(l.commaBytes)
			continue
		}
		if rem[0] == '\n' {
			l.atFieldStart = true
			i++
			continue
		}
		if rem[0] == '\r' && len(rem) >= 2 && rem[1] == '\n' {
			l.atFieldStart = true
			i += 2
			continue
		}
		if l.atFieldStart {
			if rem[0] == '"' {
				l.inQuotedField = true
				l.atFieldStart = false
			} else {
				l.atFieldStart = false
			}
			i++
			continue
		}
		if rem[0] == '"' {
			// Bare quote inside an unquoted field is a definite syntax error.
			l.quoteSyntaxErr = true
			return
		}
		i++
	}
}

func (l *delimitedLineReader) Read(p []byte) (int, error) {
	if len(l.pending) == 0 {
		if len(l.prepend) > 0 {
			line := l.prepend
			l.prepend = nil
			l.lastLineHadLF = line[len(line)-1] == '\n'
			if !l.lastLineHadLF {
				l.sawEOF = true
			}
			l.observeLineQuotes(line)
			l.pending = line
		} else {
			if l.sawEOF {
				return 0, io.EOF
			}
			line, hasLF, eof, err := readRawLine(l.br)
			if err != nil {
				return 0, err
			}
			if len(line) == 0 {
				if eof {
					l.sawEOF = true
					return 0, io.EOF
				}
				return 0, nil
			}
			l.lastLineHadLF = hasLF
			if eof {
				l.sawEOF = true
			}
			l.observeLineQuotes(line)
			l.pending = line
		}
	}
	n := copy(p, l.pending)
	l.pending = l.pending[n:]
	return n, nil
}

// runDelimitedParse executes a single-pass delimited parse over r for all
// targets sharing the given framing. It returns any definite syntax error and
// any unclosed-quote-at-EOF error, incrementing *rowsRead per CSV record read.
func runDelimitedParse(r io.Reader, framing delimitedFramingKey, headerMatchRe *regexp.Regexp, targets []*delimitedStreamTarget, rowsRead *int64) (syntaxErr error, eofQuoteErr error) {
	if len(targets) == 0 {
		return nil, nil
	}
	allSatisfied := func() bool {
		for _, t := range targets {
			if !t.satisfied() {
				return false
			}
		}
		return true
	}

	br := bufio.NewReader(r)
	if err := stripLeadingBOM(br); err != nil {
		if errors.Is(err, errStreamClosed) {
			return nil, nil
		}
		return err, nil
	}

	var prepend []byte
	if framing.skipLines > 0 {
		for skipped := 0; skipped < framing.skipLines; skipped++ {
			line, hasLF, eof, err := readRawLine(br)
			if err != nil {
				if errors.Is(err, errStreamClosed) {
					return nil, nil
				}
				return err, nil
			}
			if len(line) == 0 && eof {
				return nil, nil
			}
			if eof && !hasLF {
				// Stream ended before completing the required preamble lines.
				return nil, nil
			}
		}
	} else if headerMatchRe != nil {
		for {
			line, _, eof, err := readRawLine(br)
			if err != nil {
				if errors.Is(err, errStreamClosed) {
					return nil, nil
				}
				return err, nil
			}
			if len(line) == 0 && eof {
				return nil, nil
			}
			if headerMatchRe.Match(trimLineEnding(line)) {
				prepend = line
				break
			}
			if eof {
				return nil, nil
			}
		}
	}

	lr := newDelimitedLineReader(br, prepend, framing.delimiter)
	cr := csv.NewReader(lr)
	cr.Comma = framing.delimiter
	cr.LazyQuotes = false
	cr.TrimLeadingSpace = false
	cr.FieldsPerRecord = -1

	classifyReadErr := func(err error) (error, error) {
		if err == io.EOF || errors.Is(err, errStreamClosed) {
			return nil, nil
		}
		if errors.Is(err, csv.ErrQuote) && lr.isIncompleteAtEOF() {
			return nil, fmt.Errorf("unclosed quote at unexpected EOF: %w", err)
		}
		return err, nil
	}

	if framing.hasHeader {
		lr.resetRecordState()
		header, err := cr.Read()
		if err != nil {
			return classifyReadErr(err)
		}
		if rowsRead != nil {
			*rowsRead++
		}
		for _, t := range targets {
			t.bindHeader(header)
		}
		if allSatisfied() {
			return nil, nil
		}
	}

	dataRowIdx := 0
	for {
		if allSatisfied() {
			return nil, nil
		}
		lr.resetRecordState()
		rec, err := cr.Read()
		if err != nil {
			return classifyReadErr(err)
		}
		if rowsRead != nil {
			*rowsRead++
		}
		terminatedByLF := lr.lastLineHadLF
		for _, t := range targets {
			if t.dataRow != dataRowIdx {
				continue
			}
			t.seen = true
			if t.unresolvable || !t.hasResolvedCol {
				continue
			}
			if t.resolvedColIdx < 0 || t.resolvedColIdx >= len(rec) {
				continue
			}
			val := strings.TrimSpace(rec[t.resolvedColIdx])
			if val == "" {
				continue
			}
			if terminatedByLF {
				t.completeResolved = true
				t.completeValue = val
			} else {
				t.eofOnlyResolved = true
				t.eofOnlyValue = val
			}
		}
		dataRowIdx++
	}
}
