package probe

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

// maxJSONNestingDepth caps JSON container nesting depth in the streaming token
// walker (matching encoding/json's Decoder.Decode limit) so deeply nested
// inputs fail cleanly with parse_error instead of exhausting stack or memory.
const maxJSONNestingDepth = 10000

// jsonIntegerPattern matches canonical RFC 8259 integer literals with no
// fraction or exponent. Matching literals are emitted verbatim so integers
// above 2^53 do not lose precision through float64 conversion.
var jsonIntegerPattern = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)

// normalizeJSONNumber preserves exact integer literals verbatim as json.Number
// and converts fractional or exponential numbers to float64 for v0.5.4-compatible
// formatting (e.g. 1.0 -> "1", 1e3 -> "1000").
func normalizeJSONNumber(n json.Number) (any, error) {
	s := n.String()
	if jsonIntegerPattern.MatchString(s) {
		return n, nil
	}
	f, err := n.Float64()
	if err != nil {
		return nil, err
	}
	return f, nil
}

// normalizeJSONValue recursively normalizes json.Number leaves inside decoded
// composite values so marshaling matches v0.5.4 for floats/exponents while
// preserving large integer precision.
func normalizeJSONValue(v any) (any, error) {
	switch x := v.(type) {
	case json.Number:
		return normalizeJSONNumber(x)
	case map[string]any:
		for k, elem := range x {
			norm, err := normalizeJSONValue(elem)
			if err != nil {
				return nil, err
			}
			x[k] = norm
		}
		return x, nil
	case []any:
		for i, elem := range x {
			norm, err := normalizeJSONValue(elem)
			if err != nil {
				return nil, err
			}
			x[i] = norm
		}
		return x, nil
	default:
		return v, nil
	}
}

// formatJSONExtractedValue converts a decoded JSON value into the string form
// returned by json_path extractors. JSON null is treated as unresolved (missing).
func formatJSONExtractedValue(v any) (string, bool, error) {
	switch x := v.(type) {
	case nil:
		return "", false, nil
	case string:
		return x, true, nil
	case json.Number:
		norm, err := normalizeJSONNumber(x)
		if err != nil {
			return "", false, err
		}
		if num, ok := norm.(json.Number); ok {
			return num.String(), true, nil
		}
		b, err := json.Marshal(norm)
		if err != nil {
			return "", false, err
		}
		return string(b), true, nil
	case bool:
		if x {
			return "true", true, nil
		}
		return "false", true, nil
	default:
		norm, err := normalizeJSONValue(v)
		if err != nil {
			return "", false, err
		}
		b, err := json.Marshal(norm)
		if err != nil {
			return "", false, err
		}
		return string(b), true, nil
	}
}

// ---------------------------------------------------------------------------
// Reusable single-pass streaming JSON token walker
// ---------------------------------------------------------------------------

type jsonFrameKind uint8

const (
	jsonFrameObject jsonFrameKind = iota + 1
	jsonFrameArray
)

type jsonFrame struct {
	kind      jsonFrameKind
	expectKey bool
	key       string
	index     int
}

type jsonTokenEventKind uint8

const (
	jsonEventObjectStart jsonTokenEventKind = iota + 1
	jsonEventObjectEnd
	jsonEventArrayStart
	jsonEventArrayEnd
	jsonEventKey
	jsonEventValue
)

// jsonTokenWalker performs a single-pass streaming walk over an io.Reader
// using encoding/json.Decoder with UseNumber enabled. It tracks the active
// object/array path stack and enforces strict single-document EOF semantics.
type jsonTokenWalker struct {
	dec          *json.Decoder
	eofCheck     func() bool
	maxDepth     int
	stack        []jsonFrame
	tokenCount   int64
	topLevelDone bool
}

func newJSONTokenWalker(r io.Reader, eofCheck func() bool) *jsonTokenWalker {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	return &jsonTokenWalker{
		dec:      dec,
		eofCheck: eofCheck,
		maxDepth: maxJSONNestingDepth,
	}
}

func (w *jsonTokenWalker) walk(shouldStop func() bool, onEvent func(kind jsonTokenEventKind, stack []jsonFrame, val any) error) error {
	for {
		if shouldStop != nil && shouldStop() {
			return nil
		}
		tok, err := w.dec.Token()
		if err != nil {
			if err == io.EOF {
				if w.tokenCount == 0 || len(w.stack) > 0 {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			return err
		}
		if w.topLevelDone {
			return fmt.Errorf("unexpected trailing JSON data")
		}
		w.tokenCount++

		switch t := tok.(type) {
		case json.Delim:
			switch t {
			case '{':
				if w.maxDepth > 0 && len(w.stack) >= w.maxDepth {
					return fmt.Errorf("exceeded max nesting depth %d", w.maxDepth)
				}
				if onEvent != nil {
					if err := onEvent(jsonEventObjectStart, w.stack, nil); err != nil {
						return err
					}
				}
				w.stack = append(w.stack, jsonFrame{kind: jsonFrameObject, expectKey: true})
			case '[':
				if w.maxDepth > 0 && len(w.stack) >= w.maxDepth {
					return fmt.Errorf("exceeded max nesting depth %d", w.maxDepth)
				}
				if onEvent != nil {
					if err := onEvent(jsonEventArrayStart, w.stack, nil); err != nil {
						return err
					}
				}
				w.stack = append(w.stack, jsonFrame{kind: jsonFrameArray, index: 0})
			case '}':
				if len(w.stack) > 0 {
					w.stack = w.stack[:len(w.stack)-1]
				}
				if onEvent != nil {
					if err := onEvent(jsonEventObjectEnd, w.stack, nil); err != nil {
						return err
					}
				}
				w.advanceParent()
			case ']':
				if len(w.stack) > 0 {
					w.stack = w.stack[:len(w.stack)-1]
				}
				if onEvent != nil {
					if err := onEvent(jsonEventArrayEnd, w.stack, nil); err != nil {
						return err
					}
				}
				w.advanceParent()
			}
		case string:
			if len(w.stack) > 0 && w.stack[len(w.stack)-1].kind == jsonFrameObject && w.stack[len(w.stack)-1].expectKey {
				w.stack[len(w.stack)-1].key = t
				w.stack[len(w.stack)-1].expectKey = false
				if onEvent != nil {
					if err := onEvent(jsonEventKey, w.stack, t); err != nil {
						return err
					}
				}
				continue
			}
			if err := validatePostValueDelimiter(w.dec, w.stack); err != nil {
				return err
			}
			if onEvent != nil {
				if err := onEvent(jsonEventValue, w.stack, t); err != nil {
					return err
				}
			}
			w.advanceParent()
		case json.Number:
			// Inside an object or array, a complete JSON number must be followed
			// by whitespace or a structural delimiter (',', '}', ']'), never EOF.
			// If EOF was reached with no buffered delimiter, the number may have
			// been truncated mid-literal at max_bytes or stream EOF.
			if len(w.stack) > 0 && w.eofCheck != nil && w.eofCheck() && !decoderHasBufferedBytes(w.dec) {
				return io.ErrUnexpectedEOF
			}
			if err := validatePostValueDelimiter(w.dec, w.stack); err != nil {
				return err
			}
			if onEvent != nil {
				if err := onEvent(jsonEventValue, w.stack, t); err != nil {
					return err
				}
			}
			w.advanceParent()
		default:
			// bool or nil (JSON null)
			if err := validatePostValueDelimiter(w.dec, w.stack); err != nil {
				return err
			}
			if onEvent != nil {
				if err := onEvent(jsonEventValue, w.stack, t); err != nil {
					return err
				}
			}
			w.advanceParent()
		}
	}
}

func (w *jsonTokenWalker) advanceParent() {
	if len(w.stack) == 0 {
		w.topLevelDone = true
		return
	}
	top := &w.stack[len(w.stack)-1]
	switch top.kind {
	case jsonFrameObject:
		top.expectKey = true
	case jsonFrameArray:
		top.index++
	}
}

func decoderHasBufferedBytes(dec *json.Decoder) bool {
	if dec == nil {
		return false
	}
	type lenner interface{ Len() int }
	if l, ok := dec.Buffered().(lenner); ok {
		return l.Len() > 0
	}
	var b [1]byte
	n, _ := dec.Buffered().Read(b[:])
	return n > 0
}

func peekBufferedByte(dec *json.Decoder) (byte, bool) {
	if dec == nil {
		return 0, false
	}
	var b [1]byte
	n, _ := dec.Buffered().Read(b[:])
	return b[0], n > 0
}

// validatePostValueDelimiter checks that any buffered lookahead byte following
// a scalar token is a legal JSON structural delimiter for the active container.
// This rejects malformed suffixes such as 01, -01, 123x, 1.2.3, "ok"x, truex,
// and nullx before early settlement can stop the decoder.
func validatePostValueDelimiter(dec *json.Decoder, stack []jsonFrame) error {
	b, ok := peekBufferedByte(dec)
	if !ok {
		return nil
	}
	switch b {
	case ' ', '\t', '\r', '\n':
		return nil
	case ',':
		if len(stack) > 0 {
			return nil
		}
	case '}':
		if len(stack) > 0 && stack[len(stack)-1].kind == jsonFrameObject {
			return nil
		}
	case ']':
		if len(stack) > 0 && stack[len(stack)-1].kind == jsonFrameArray {
			return nil
		}
	}
	return fmt.Errorf("invalid character %q after JSON value", b)
}

// ---------------------------------------------------------------------------
// Single-pass streaming JSON path observer
// ---------------------------------------------------------------------------

type jsonPathAtom struct {
	isIndex bool
	key     string
	index   int
}

func flattenJSONPath(p *JSONPath) []jsonPathAtom {
	if p == nil {
		return nil
	}
	atoms := make([]jsonPathAtom, 0, len(p.steps))
	for _, step := range p.steps {
		if step.Key != "" {
			atoms = append(atoms, jsonPathAtom{key: step.Key})
		}
		if step.Index != nil {
			atoms = append(atoms, jsonPathAtom{isIndex: true, index: *step.Index})
		}
	}
	return atoms
}

func matchesJSONStack(atoms []jsonPathAtom, stack []jsonFrame) bool {
	if len(atoms) == 0 || len(atoms) != len(stack) {
		return false
	}
	for i, atom := range atoms {
		frame := stack[i]
		if atom.isIndex {
			if frame.kind != jsonFrameArray || frame.index != atom.index {
				return false
			}
		} else {
			if frame.kind != jsonFrameObject || frame.key != atom.key {
				return false
			}
		}
	}
	return true
}

// jsonSubtreeCapture accumulates a composite JSON value (object or array)
// directly from walker events without consuming a separate Decoder stream.
type jsonSubtreeCapture struct {
	frames []jsonCaptureFrame
	root   any
	done   bool
}

type jsonCaptureFrame struct {
	isObj bool
	obj   map[string]any
	arr   []any
	key   string
}

func newJSONSubtreeCapture(startKind jsonTokenEventKind) *jsonSubtreeCapture {
	c := &jsonSubtreeCapture{}
	if startKind == jsonEventObjectStart {
		c.frames = append(c.frames, jsonCaptureFrame{isObj: true, obj: map[string]any{}})
	} else {
		c.frames = append(c.frames, jsonCaptureFrame{isObj: false, arr: []any{}})
	}
	return c
}

func (c *jsonSubtreeCapture) feed(kind jsonTokenEventKind, val any) error {
	switch kind {
	case jsonEventObjectStart:
		c.frames = append(c.frames, jsonCaptureFrame{isObj: true, obj: map[string]any{}})
	case jsonEventArrayStart:
		c.frames = append(c.frames, jsonCaptureFrame{isObj: false, arr: []any{}})
	case jsonEventKey:
		if len(c.frames) > 0 {
			c.frames[len(c.frames)-1].key = val.(string)
		}
	case jsonEventValue:
		if num, ok := val.(json.Number); ok {
			norm, err := normalizeJSONNumber(num)
			if err != nil {
				return err
			}
			val = norm
		}
		c.attachValue(val)
	case jsonEventObjectEnd:
		if len(c.frames) == 0 {
			return nil
		}
		top := c.frames[len(c.frames)-1]
		c.frames = c.frames[:len(c.frames)-1]
		c.attachValue(top.obj)
		if len(c.frames) == 0 {
			c.done = true
		}
	case jsonEventArrayEnd:
		if len(c.frames) == 0 {
			return nil
		}
		top := c.frames[len(c.frames)-1]
		c.frames = c.frames[:len(c.frames)-1]
		c.attachValue(top.arr)
		if len(c.frames) == 0 {
			c.done = true
		}
	}
	return nil
}

func (c *jsonSubtreeCapture) attachValue(v any) {
	if len(c.frames) == 0 {
		c.root = v
		return
	}
	parent := &c.frames[len(c.frames)-1]
	if parent.isObj {
		parent.obj[parent.key] = v
	} else {
		parent.arr = append(parent.arr, v)
	}
}

type jsonStreamTarget struct {
	extractorIndex int
	atoms          []jsonPathAtom

	// State owned by the JSON decoder goroutine while running; read by main
	// only when the goroutine is parked on needCh or has closed doneCh.
	capture  *jsonSubtreeCapture
	settled  bool
	resolved bool
	value    string
}

func newJSONStreamTarget(extractorIndex int, path *JSONPath) *jsonStreamTarget {
	return &jsonStreamTarget{
		extractorIndex: extractorIndex,
		atoms:          flattenJSONPath(path),
	}
}

func isIncompleteJSONError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "unexpected end") ||
		strings.Contains(msg, "eof")
}

func (t *jsonStreamTarget) observation(streamErr error, terminationReason string) (extractorObservation, error) {
	if t.settled {
		return extractorObservation{value: t.value, resolved: t.resolved}, nil
	}
	if streamErr != nil {
		if terminationReason == TerminationMaxBytesReached && isIncompleteJSONError(streamErr) {
			return extractorObservation{}, nil
		}
		return extractorObservation{}, streamErr
	}
	return extractorObservation{}, nil
}

// jsonChunkReader wraps chunkReader to emit a single RFC 8259 whitespace
// separator when a chunk ends immediately after a self-delimited JSON scalar
// ("...", true, false, or null). This allows encoding/json.Decoder.Token to
// return that completed scalar immediately without blocking for a lookahead
// byte from the next chunk, while leaving numbers (which require a real
// delimiter or EOF) and incomplete strings/keywords untouched.
type jsonLexState uint8

const (
	jsonLexNormal jsonLexState = iota
	jsonLexInString
	jsonLexStringEscape
	jsonLexJustClosedString
	jsonLexInWord
)

type jsonChunkReader struct {
	cr           *chunkReader
	lexState     jsonLexState
	wordBuf      [8]byte
	wordLen      int
	lastWasSpace bool
}

func newJSONChunkReader(cr *chunkReader) *jsonChunkReader {
	return &jsonChunkReader{cr: cr}
}

func (r *jsonChunkReader) endsAtSelfDelimitedScalar() bool {
	if r.lexState == jsonLexJustClosedString {
		return true
	}
	if r.lexState == jsonLexInWord {
		switch r.wordLen {
		case 4:
			w := string(r.wordBuf[:4])
			return w == "true" || w == "null"
		case 5:
			return string(r.wordBuf[:5]) == "false"
		}
	}
	return false
}

// Read copies bytes from the chunk stream into p while collapsing consecutive
// insignificant JSON whitespace outside strings into at most one space byte.
// Collapsing inter-token whitespace prevents encoding/json.Decoder.peek from
// retaining and rescanning arbitrarily long whitespace runs in O(N^2) time.
func (r *jsonChunkReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		for len(r.cr.pending) == 0 {
			if !r.cr.eof && r.endsAtSelfDelimitedScalar() {
				r.lexState = jsonLexNormal
				r.wordLen = 0
				r.lastWasSpace = true
				p[0] = ' '
				return 1, nil
			}
			if err := r.cr.nextChunk(); err != nil {
				return 0, err
			}
		}

		out := 0
		consumed := 0
		for consumed < len(r.cr.pending) && out < len(p) {
			b := r.cr.pending[consumed]
			consumed++
			switch r.lexState {
			case jsonLexInString:
				p[out] = b
				out++
				r.lastWasSpace = false
				switch b {
				case '\\':
					r.lexState = jsonLexStringEscape
				case '"':
					r.lexState = jsonLexJustClosedString
				}
			case jsonLexStringEscape:
				p[out] = b
				out++
				r.lastWasSpace = false
				r.lexState = jsonLexInString
			default:
				switch b {
				case ' ', '\t', '\r', '\n':
					r.lexState = jsonLexNormal
					r.wordLen = 0
					if !r.lastWasSpace {
						p[out] = ' '
						out++
						r.lastWasSpace = true
					}
				case '"':
					p[out] = b
					out++
					r.lastWasSpace = false
					r.lexState = jsonLexInString
					r.wordLen = 0
				case '{', '}', '[', ']', ':', ',':
					p[out] = b
					out++
					r.lastWasSpace = false
					r.lexState = jsonLexNormal
					r.wordLen = 0
				default:
					p[out] = b
					out++
					r.lastWasSpace = false
					if r.lexState != jsonLexInWord {
						r.lexState = jsonLexInWord
						r.wordLen = 0
					}
					if r.wordLen < len(r.wordBuf) {
						r.wordBuf[r.wordLen] = b
					}
					r.wordLen++
				}
			}
		}
		r.cr.pending = r.cr.pending[consumed:]
		if out > 0 {
			return out, nil
		}
	}
}

type jsonStreamRunner struct {
	targets    []*jsonStreamTarget
	byIndex    map[int]*jsonStreamTarget
	reader     *chunkReader
	doneCh     chan struct{}
	done       bool
	closed     bool
	err        error
	bytesFed   int64
	tokenCount int64
}

func newJSONStreamRunner(targets []*jsonStreamTarget) *jsonStreamRunner {
	byIndex := make(map[int]*jsonStreamTarget, len(targets))
	for _, t := range targets {
		byIndex[t.extractorIndex] = t
	}
	cr := &chunkReader{
		feedCh: make(chan chunkMsg),
		needCh: make(chan struct{}),
	}
	r := &jsonStreamRunner{
		targets: targets,
		byIndex: byIndex,
		reader:  cr,
		doneCh:  make(chan struct{}),
	}
	go r.run()
	return r
}

func (r *jsonStreamRunner) targetFor(extractorIndex int) *jsonStreamTarget {
	return r.byIndex[extractorIndex]
}

func (r *jsonStreamRunner) allSatisfied() bool {
	for _, t := range r.targets {
		if !t.settled {
			return false
		}
	}
	return true
}

func (r *jsonStreamRunner) run() {
	defer close(r.doneCh)

	walker := newJSONTokenWalker(newJSONChunkReader(r.reader), func() bool { return r.reader.eof })
	err := walker.walk(r.allSatisfied, func(kind jsonTokenEventKind, stack []jsonFrame, val any) error {
		r.tokenCount = walker.tokenCount

		for _, t := range r.targets {
			if t.settled {
				continue
			}
			if t.capture != nil {
				if err := t.capture.feed(kind, val); err != nil {
					return err
				}
				if t.capture.done {
					b, err := json.Marshal(t.capture.root)
					t.capture = nil
					if err != nil {
						return err
					}
					t.settled = true
					s := strings.TrimSpace(string(b))
					if s != "" {
						t.resolved = true
						t.value = s
					}
				}
				continue
			}

			switch kind {
			case jsonEventObjectStart, jsonEventArrayStart:
				if matchesJSONStack(t.atoms, stack) {
					t.capture = newJSONSubtreeCapture(kind)
				}
			case jsonEventValue:
				if matchesJSONStack(t.atoms, stack) {
					formatted, ok, err := formatJSONExtractedValue(val)
					if err != nil {
						return err
					}
					t.settled = true
					if ok && strings.TrimSpace(formatted) != "" {
						t.resolved = true
						t.value = formatted
					}
				}
			}
		}
		return nil
	})
	r.tokenCount = walker.tokenCount
	if err != nil && !errors.Is(err, errStreamClosed) {
		r.err = err
	}
}

func (r *jsonStreamRunner) feed(chunk []byte) {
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

func (r *jsonStreamRunner) finishEOF() {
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

func (r *jsonStreamRunner) close() {
	if r.closed {
		return
	}
	r.closed = true
	close(r.reader.feedCh)
	<-r.doneCh
	r.done = true
}
