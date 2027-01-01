// Package yamlcore centralizes strict YAML 1.2.2 Core loading, YAML 1.1
// compatibility hazard linting, bounded RFC 8259 JSON validation, deterministic
// YAML emission, and RFC 7493 I-JSON projection over
// github.com/3leaps/yamlprims/yaml.
package yamlcore

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/3leaps/yamlprims/yaml"
)

// ErrInputTooLarge indicates that a file or reader exceeded StrictOptions().Limits.MaxInputBytes.
var ErrInputTooLarge = errors.New("configuration input exceeds maximum allowed byte budget")

// LintRefusalError reports a fail-closed YAML 1.1 compatibility hazard on
// operator YAML input (such as a legacy octal integer, `<<` merge key, or
// truncated lint warning stream).
type LintRefusalError struct {
	Path       string
	Diagnostic yaml.LintDiagnostic
	Detail     string
}

func (e *LintRefusalError) Error() string {
	return fmt.Sprintf("%s%s", FormatSite(e.Path, e.Diagnostic.Span), e.Detail)
}

// StrictOptions returns the bounded YAML 1.2.2 Core options used across all
// gonimbus typed decoders: merge keys and unknown tags are rejected, and all
// 12 normative resource limits are enforced.
func StrictOptions() yaml.Options {
	opts := yaml.DefaultOptions()
	opts.MergeKeys = yaml.MergeKeysReject
	opts.UnknownTags = yaml.UnknownTagsReject
	return opts
}

// StrictIJSONOptions returns the bounded options used for RFC 7493 I-JSON
// projection prior to JSON Schema validation.
func StrictIJSONOptions() yaml.Options {
	opts := yaml.DefaultIJSONOptions()
	opts.MergeKeys = yaml.MergeKeysReject
	opts.UnknownTags = yaml.UnknownTagsReject
	return opts
}

// DefaultWarningWriter returns os.Stderr when w is nil. Pass io.Discard to
// suppress warnings explicitly.
func DefaultWarningWriter(w io.Writer) io.Writer {
	if w == nil {
		return os.Stderr
	}
	return w
}

// ReadBounded reads at most StrictOptions().Limits.MaxInputBytes bytes from r,
// failing closed with ErrInputTooLarge before allocating unbounded buffers.
func ReadBounded(r io.Reader) ([]byte, error) {
	if r == nil {
		return nil, errors.New("nil reader")
	}
	maxBytes := StrictOptions().Limits.MaxInputBytes
	buf, err := io.ReadAll(io.LimitReader(r, int64(maxBytes)+1))
	if err != nil {
		return nil, err
	}
	if len(buf) > maxBytes {
		return nil, fmt.Errorf("%w (%d bytes max)", ErrInputTooLarge, maxBytes)
	}
	return buf, nil
}

// ReadFileBounded reads a regular file or stream path up to
// StrictOptions().Limits.MaxInputBytes bytes, checking Stat() size before
// reading so oversize regular files fail closed without large allocations.
func ReadFileBounded(path string) ([]byte, error) {
	f, err := os.Open(path) // #nosec G304 -- caller supplies operator config/manifest path.
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	maxBytes := StrictOptions().Limits.MaxInputBytes
	if info, statErr := f.Stat(); statErr == nil && info.Mode().IsRegular() {
		if info.Size() > int64(maxBytes) {
			return nil, fmt.Errorf("%w: %s is %d bytes (%d bytes max)", ErrInputTooLarge, path, info.Size(), maxBytes)
		}
	}
	return ReadBounded(f)
}

// FormatSite formats an optional source path and 1-based line:column prefix.
func FormatSite(path string, span yaml.Span) string {
	loc := span.Start
	hasLoc := loc.Line > 0 && loc.Column > 0
	switch {
	case path != "" && hasLoc:
		return fmt.Sprintf("%s:%d:%d: ", path, loc.Line, loc.Column)
	case path != "":
		return fmt.Sprintf("%s: ", path)
	case hasLoc:
		return fmt.Sprintf("line %d, column %d: ", loc.Line, loc.Column)
	default:
		return ""
	}
}

// PathToJSONPointer renders a yamlprims PathSegment slice as an RFC 6901 JSON
// Pointer (for example "/match/include_hidden" or "/extract/0/required").
func PathToJSONPointer(segs []yaml.PathSegment) string {
	if len(segs) == 0 {
		return ""
	}
	var b strings.Builder
	for _, seg := range segs {
		b.WriteByte('/')
		switch seg.Kind {
		case yaml.PathSegmentIndex:
			b.WriteString(strconv.Itoa(seg.Index))
		default:
			if k, ok := seg.Key.AsStr(); ok {
				escaped := strings.ReplaceAll(k, "~", "~0")
				escaped = strings.ReplaceAll(escaped, "/", "~1")
				b.WriteString(escaped)
			} else {
				b.WriteString("?")
			}
		}
	}
	return b.String()
}

// LintUserYAML inspects YAML input for YAML 1.1 compatibility hazards.
// Lint errors and truncated warning streams fail closed so numeric hazards can
// never slip past MaxWarnings; numeric hazards (LintCodeYAML11Number) and merge
// keys (LintCodeYAML11MergeKey) fail closed immediately; boolean and sexagesimal
// plain scalars are returned as pending warnings.
func LintUserYAML(data []byte, path string) ([]yaml.LintDiagnostic, error) {
	opts := StrictOptions()
	if len(data) > opts.Limits.MaxInputBytes {
		return nil, fmt.Errorf("%w: %d bytes (%d max)", ErrInputTooLarge, len(data), opts.Limits.MaxInputBytes)
	}
	if HasUTF8BOMJSONPrefix(data) {
		return nil, errors.New("UTF-8 BOM is not permitted in RFC 8259 JSON")
	}
	res, lerr := yaml.LintYAML11Bytes(data, opts)
	if lerr != nil {
		return nil, lerr
	}
	var warnings []yaml.LintDiagnostic
	for _, d := range res.Diagnostics {
		switch d.Code {
		case yaml.LintCodeYAML11Number:
			return nil, &LintRefusalError{
				Path:       path,
				Diagnostic: d,
				Detail:     describeNumberHazard(d.Raw),
			}
		case yaml.LintCodeYAML11MergeKey:
			return nil, &LintRefusalError{
				Path:       path,
				Diagnostic: d,
				Detail:     fmt.Sprintf("YAML 1.1 merge key %q is not supported in YAML 1.2.2 Core", d.Raw),
			}
		case yaml.LintCodeYAML11Boolean, yaml.LintCodeYAML11Sexagesimal:
			warnings = append(warnings, d)
		}
	}
	if res.Truncated {
		return nil, &LintRefusalError{
			Path: path,
			Detail: fmt.Sprintf(
				"YAML 1.1 compatibility lint exceeded warning budget (%d warnings); refusing truncated input so trailing hazards cannot bypass validation",
				opts.Limits.MaxWarnings,
			),
		}
	}
	return warnings, nil
}

func describeNumberHazard(raw string) string {
	if sign, octDigits, decSuggestion, ok := parseLegacyOctalToken(raw); ok {
		if sign == "" {
			return fmt.Sprintf(
				"YAML 1.1 legacy octal number %q would change value under YAML 1.2.2 Core; use %q for octal, %q for decimal, or quote it if text was intended",
				raw, "0o"+octDigits, decSuggestion,
			)
		}
		if octVal, err := strconv.ParseInt(sign+octDigits, 8, 64); err == nil {
			return fmt.Sprintf(
				"YAML 1.1 signed legacy octal number %q would change value under YAML 1.2.2 Core; use %q for the octal value, %q for decimal, or quote it if text was intended",
				raw, strconv.FormatInt(octVal, 10), decSuggestion,
			)
		}
		return fmt.Sprintf(
			"YAML 1.1 signed legacy octal number %q would change value under YAML 1.2.2 Core; use %q for decimal without a leading zero, or quote it if text was intended",
			raw, decSuggestion,
		)
	}
	return fmt.Sprintf(
		"YAML 1.1 number literal %q is not valid in YAML 1.2.2 Core; quote the value if text was intended, or use plain YAML 1.2.2 numeric syntax",
		raw,
	)
}

func parseLegacyOctalToken(raw string) (sign string, octDigits string, decimalForm string, ok bool) {
	if strings.ContainsRune(raw, '_') || len(raw) < 2 {
		return "", "", "", false
	}
	digits := raw
	if digits[0] == '+' || digits[0] == '-' {
		sign = digits[:1]
		digits = digits[1:]
	}
	if len(digits) < 2 || digits[0] != '0' {
		return "", "", "", false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '7' {
			return "", "", "", false
		}
	}
	trimmedDec := strings.TrimLeft(digits, "0")
	if trimmedDec == "" {
		trimmedDec = "0"
	}
	decimalPrefix := sign
	if decimalPrefix == "+" {
		decimalPrefix = ""
	}
	return sign, digits[1:], decimalPrefix + trimmedDec, true
}

// EnrichDecodeError appends path-matched YAML 1.1 scalar guidance when a
// pending YAML 1.1 boolean or sexagesimal scalar causes a YAML 1.2.2 Core type
// mismatch (either in yamlprims typed decode or in JSON Schema validation).
func EnrichDecodeError(err error, path string, warnings []yaml.LintDiagnostic, failingPointers ...string) error {
	if err == nil || len(warnings) == 0 {
		return err
	}
	var yerr *yaml.Error
	if errors.As(err, &yerr) && yerr != nil {
		if yerr.Kind != yaml.ErrorKindType {
			return err
		}
		targetPtr := PathToJSONPointer(yerr.Path)
		for _, d := range warnings {
			if PathToJSONPointer(d.Path) == targetPtr {
				return wrapWithYAML11Hint(err, path, d)
			}
		}
		return err
	}

	errMsg := err.Error()
	for _, d := range warnings {
		dPtr := PathToJSONPointer(d.Path)
		if dPtr == "" {
			continue
		}
		for _, fp := range failingPointers {
			if fp == dPtr {
				return wrapWithYAML11Hint(err, path, d)
			}
		}
		if matchesPointerInErrorMessage(errMsg, dPtr) {
			return wrapWithYAML11Hint(err, path, d)
		}
	}
	return err
}

func matchesPointerInErrorMessage(errMsg, ptr string) bool {
	idx := strings.Index(errMsg, ptr)
	for idx >= 0 {
		end := idx + len(ptr)
		if end == len(errMsg) {
			return true
		}
		next := errMsg[end]
		if next == ':' || next == '\'' || next == '"' || next == ' ' || next == ')' || next == ']' || next == '\n' {
			return true
		}
		rest := errMsg[end:]
		nextIdx := strings.Index(rest, ptr)
		if nextIdx < 0 {
			return false
		}
		idx = end + nextIdx
	}
	return false
}

func wrapWithYAML11Hint(err error, path string, d yaml.LintDiagnostic) error {
	return fmt.Errorf(
		"%w (note: unquoted YAML 1.1 literal %q at %sresolves as a string in YAML 1.2.2 Core; use true/false for booleans or quote string literals)",
		err,
		d.Raw,
		FormatSite(path, d.Span),
	)
}

// EmitWarnings writes one diagnostic warning line per unquoted YAML 1.1 boolean
// or sexagesimal scalar that resolved as a YAML 1.2.2 string.
func EmitWarnings(w io.Writer, path string, warnings []yaml.LintDiagnostic) {
	if w == nil || len(warnings) == 0 {
		return
	}
	for _, d := range warnings {
		_, _ = fmt.Fprintf(
			w,
			"warning: %sunquoted YAML 1.1 literal %q resolved as YAML 1.2.2 string; quote it to silence this warning\n",
			FormatSite(path, d.Span),
			d.Raw,
		)
	}
}

// LoadIJSON lints YAML 1.1 hazards and projects a single non-empty YAML 1.2.2
// Core document to compact UTF-8 RFC 7493 I-JSON bytes.
func LoadIJSON(data []byte, path string) ([]byte, []yaml.LintDiagnostic, error) {
	warnings, hardErr := LintUserYAML(data, path)
	if hardErr != nil {
		return nil, nil, hardErr
	}
	ijson, yerr := yaml.LoadIJSONBytes(data, StrictIJSONOptions())
	if yerr != nil {
		return nil, nil, EnrichDecodeError(yerr, path, warnings)
	}
	return []byte(ijson), warnings, nil
}

// UnmarshalAfterIJSON decodes YAML bytes into target under StrictOptions()
// after LoadIJSON + raw schema validation succeeded, then emits any pending
// YAML 1.1 string-context warnings.
func UnmarshalAfterIJSON(data []byte, path string, target any, warnings []yaml.LintDiagnostic, warnOut io.Writer) error {
	if err := UnmarshalAfterIJSONDeferredWarnings(data, path, target, warnings); err != nil {
		return err
	}
	EmitWarnings(warnOut, path, warnings)
	return nil
}

// UnmarshalAfterIJSONDeferredWarnings decodes YAML bytes into target under
// StrictOptions() without emitting pending warnings so callers can complete
// post-decode semantic validation before writing warnings.
func UnmarshalAfterIJSONDeferredWarnings(data []byte, path string, target any, warnings []yaml.LintDiagnostic) error {
	yerr := yaml.UnmarshalWith(data, target, StrictOptions())
	if yerr != nil {
		return EnrichDecodeError(yerr, path, warnings)
	}
	return nil
}

// UnmarshalStrict lints YAML 1.1 hazards, decodes a single YAML 1.2.2 Core
// mapping document into target under StrictOptions(), and emits any pending
// YAML 1.1 string-context warnings on success.
func UnmarshalStrict(data []byte, path string, target any, warnOut io.Writer) error {
	warnings, err := UnmarshalStrictDeferredWarnings(data, path, target, false)
	if err != nil {
		return err
	}
	EmitWarnings(warnOut, path, warnings)
	return nil
}

// UnmarshalStrictDeferredWarnings lints YAML 1.1 hazards, optionally rejects
// null nodes anywhere in the document tree, and decodes into target while
// returning pending warnings so callers can run semantic validation before
// writing warnings to stderr.
func UnmarshalStrictDeferredWarnings(data []byte, path string, target any, disallowNull bool) ([]yaml.LintDiagnostic, error) {
	opts := StrictOptions()
	warnings, hardErr := LintUserYAML(data, path)
	if hardErr != nil {
		return nil, hardErr
	}
	doc, lerr := yaml.LoadBytes(data, opts)
	if lerr != nil {
		return nil, EnrichDecodeError(lerr, path, warnings)
	}
	root := doc.IntoRoot()
	if disallowNull {
		if nerr := RejectNullNodes(root, path); nerr != nil {
			return nil, nerr
		}
	}
	if uerr := yaml.UnmarshalNodeWith(root, target, opts); uerr != nil {
		return nil, EnrichDecodeError(uerr, path, warnings)
	}
	return warnings, nil
}

// RejectNullNodes iteratively walks a resolved YAML/JSON AST and refuses any
// null scalar at any depth (used by schemas that permit no null values).
func RejectNullNodes(root yaml.Node, path string) error {
	type item struct {
		node yaml.Node
		ptr  string
	}
	stack := []item{{node: root, ptr: ""}}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		val := cur.node.Value()
		switch val.Kind() {
		case yaml.ValueKindNull:
			span, _ := cur.node.Span()
			loc := cur.ptr
			if loc == "" {
				loc = "/"
			}
			return fmt.Errorf("%s%s: expected non-null value, found null", FormatSite(path, span), loc)
		case yaml.ValueKindSequence:
			seq, _ := val.AsSequence()
			for i := len(seq) - 1; i >= 0; i-- {
				stack = append(stack, item{
					node: seq[i],
					ptr:  cur.ptr + "/" + strconv.Itoa(i),
				})
			}
		case yaml.ValueKindMapping:
			m, _ := val.AsMapping()
			if m != nil {
				entries := m.Entries()
				for i := len(entries) - 1; i >= 0; i-- {
					keyStr, _ := entries[i].Key.Value().AsStr()
					esc := strings.ReplaceAll(keyStr, "~", "~0")
					esc = strings.ReplaceAll(esc, "/", "~1")
					stack = append(stack, item{
						node: entries[i].Value,
						ptr:  cur.ptr + "/" + esc,
					})
				}
			}
		case yaml.ValueKindTagged:
			if t, ok := val.AsTagged(); ok && t != nil && t.Value() != nil {
				stack = append(stack, item{node: *t.Value(), ptr: cur.ptr})
			}
		}
	}
	return nil
}

// MarshalCanonical serializes v into deterministic YAML 1.2.2 Core bytes using
// yamlprims DefaultEmitOptions() (YAML 1.1 hazard-safe quoting enabled).
func MarshalCanonical(v any) ([]byte, error) {
	out, yerr := yaml.MarshalWith(v, yaml.DefaultEmitOptions())
	if yerr != nil {
		return nil, yerr
	}
	return []byte(out), nil
}

// UnmarshalStrictJSON validates bounded RFC 8259 JSON syntax (iterative depth,
// node, key, scalar, and byte budgets, duplicate-key rejection, and strict
// UTF-8 / paired-surrogate integrity without U+FFFD replacement) and decodes
// into target via yamlprims's exact-case struct unmarshaler.
func UnmarshalStrictJSON(data []byte, path string, target any, disallowNull bool) error {
	_, err := UnmarshalStrictJSONWithBytes(data, path, target, disallowNull)
	return err
}

// UnmarshalStrictJSONWithBytes behaves identically to UnmarshalStrictJSON and
// returns the normalized JSON byte slice parsed by yamlprims so callers with
// yaml.Node spans can slice exact scalar source tokens without re-normalizing.
func UnmarshalStrictJSONWithBytes(data []byte, path string, target any, disallowNull bool) ([]byte, error) {
	normalized, err := NormalizeStrictRFC8259JSON(data, disallowNull)
	if err != nil {
		return nil, err
	}
	opts := StrictOptions()
	if len(normalized) > opts.Limits.MaxInputBytes {
		opts.Limits.MaxInputBytes = len(normalized)
	}
	doc, lerr := yaml.LoadBytes(normalized, opts)
	if lerr != nil {
		return nil, lerr
	}
	root := doc.IntoRoot()
	if disallowNull {
		if nerr := RejectNullNodes(root, path); nerr != nil {
			return nil, nerr
		}
	}
	if uerr := yaml.UnmarshalNodeWith(root, target, opts); uerr != nil {
		return nil, uerr
	}
	return normalized, nil
}

// HasUTF8BOMJSONPrefix reports whether data begins with a UTF-8 BOM followed by
// optional RFC 8259 whitespace and a '{' or '[' JSON container delimiter.
func HasUTF8BOMJSONPrefix(data []byte) bool {
	if len(data) < 4 || data[0] != 0xEF || data[1] != 0xBB || data[2] != 0xBF {
		return false
	}
	i := skipJSONWS(data, 3)
	return i < len(data) && (data[i] == '{' || data[i] == '[')
}

// LooksLikeJSONDocument reports whether data begins (after optional RFC 8259
// whitespace) with a '{' or '[' JSON container delimiter.
func LooksLikeJSONDocument(data []byte) bool {
	i := skipJSONWS(data, 0)
	return i < len(data) && (data[i] == '{' || data[i] == '[')
}

type jsonFrameState uint8

const (
	jsonObjStartOrKey jsonFrameState = iota
	jsonObjKeyOnly
	jsonObjColon
	jsonObjValue
	jsonObjCommaOrEnd
	jsonArrStartOrValue
	jsonArrValue
	jsonArrCommaOrEnd
)

type jsonContainerFrame struct {
	isObj      bool
	state      jsonFrameState
	pendingKey string
	seen       map[string]struct{}
}

type jsonRewriteSpan struct {
	start       int
	end         int
	replacement string
}

// ValidateStrictRFC8259JSON validates that data is a single well-formed RFC 8259
// JSON document within StrictOptions().Limits, with no duplicate object keys,
// no unpaired UTF-16 surrogates, and zero Go call-stack recursion.
func ValidateStrictRFC8259JSON(data []byte, disallowNull bool) error {
	_, err := NormalizeStrictRFC8259JSON(data, disallowNull)
	return err
}

// NormalizeStrictRFC8259JSON validates data under ValidateStrictRFC8259JSON and
// rewrites paired UTF-16 surrogate escapes into UTF-8 scalars and raw non-YAML
// printable scalars (U+007F, C1 controls other than U+0085, U+FFFE, U+FFFF)
// into \uXXXX escapes so downstream YAML 1.2.2 Core / JSON Schema decoders
// accept the exact RFC 8259 string domain without lossy U+FFFD replacement.
func NormalizeStrictRFC8259JSON(data []byte, disallowNull bool) ([]byte, error) {
	return normalizeStrictJSON(data, disallowNull, false)
}

// NormalizeStrictIJSON validates data under NormalizeStrictRFC8259JSON and
// additionally enforces RFC 7493 I-JSON Unicode noncharacter refusal across all
// object keys and string values (matching LoadIJSON on YAML inputs).
func NormalizeStrictIJSON(data []byte, disallowNull bool) ([]byte, error) {
	return normalizeStrictJSON(data, disallowNull, true)
}

func normalizeStrictJSON(data []byte, disallowNull bool, requireIJSON bool) ([]byte, error) {
	limits := StrictOptions().Limits
	if len(data) > limits.MaxInputBytes {
		return nil, fmt.Errorf("%w: %d bytes (%d max)", ErrInputTooLarge, len(data), limits.MaxInputBytes)
	}
	if !utf8.Valid(data) {
		return nil, errors.New("JSON input is not valid UTF-8")
	}
	if len(data) >= 3 && data[0] == 0xEF && data[1] == 0xBB && data[2] == 0xBF {
		return nil, errors.New("UTF-8 BOM is not permitted in RFC 8259 JSON")
	}

	i := skipJSONWS(data, 0)
	if i >= len(data) {
		return nil, errors.New("JSON input is empty")
	}

	var stack []jsonContainerFrame
	var rewrites []jsonRewriteSpan
	nodes := 0
	chargeNode := func() error {
		nodes++
		if nodes > limits.MaxNodes {
			return fmt.Errorf("JSON node count exceeds max_nodes (%d)", limits.MaxNodes)
		}
		return nil
	}

	expectValue := true
	rootDone := false

	for !rootDone {
		i = skipJSONWS(data, i)
		if len(stack) > 0 && !expectValue {
			top := &stack[len(stack)-1]
			switch top.state {
			case jsonObjStartOrKey:
				if i >= len(data) {
					return nil, errors.New("unexpected end of JSON object")
				}
				if data[i] == '}' {
					i++
					stack = stack[:len(stack)-1]
					if len(stack) == 0 {
						rootDone = true
					}
					continue
				}
				top.state = jsonObjKeyOnly
				continue
			case jsonObjKeyOnly:
				if i >= len(data) || data[i] != '"' {
					return nil, fmt.Errorf("expected JSON object key string at byte %d", i)
				}
				key, next, err := scanStrictJSONString(data, i, limits.MaxKeyBytes, requireIJSON, &rewrites)
				if err != nil {
					return nil, err
				}
				if len(top.seen) >= limits.MaxMappingEntries {
					return nil, fmt.Errorf("JSON object member count exceeds max_mapping_entries (%d)", limits.MaxMappingEntries)
				}
				if _, dup := top.seen[key]; dup {
					return nil, fmt.Errorf("duplicate JSON object key %q", key)
				}
				top.seen[key] = struct{}{}
				top.pendingKey = key
				top.state = jsonObjColon
				i = next
				continue
			case jsonObjColon:
				if i >= len(data) || data[i] != ':' {
					return nil, fmt.Errorf("expected ':' after JSON object key %q at byte %d", top.pendingKey, i)
				}
				i++
				top.state = jsonObjCommaOrEnd
				expectValue = true
				continue
			case jsonObjCommaOrEnd:
				if i >= len(data) {
					return nil, errors.New("unexpected end of JSON object")
				}
				switch data[i] {
				case ',':
					i++
					top.state = jsonObjKeyOnly
					continue
				case '}':
					i++
					stack = stack[:len(stack)-1]
					if len(stack) == 0 {
						rootDone = true
					}
					continue
				default:
					return nil, fmt.Errorf("expected ',' or '}' in JSON object at byte %d", i)
				}
			case jsonArrStartOrValue:
				if i >= len(data) {
					return nil, errors.New("unexpected end of JSON array")
				}
				if data[i] == ']' {
					i++
					stack = stack[:len(stack)-1]
					if len(stack) == 0 {
						rootDone = true
					}
					continue
				}
				top.state = jsonArrCommaOrEnd
				expectValue = true
				continue
			case jsonArrCommaOrEnd:
				if i >= len(data) {
					return nil, errors.New("unexpected end of JSON array")
				}
				switch data[i] {
				case ',':
					i++
					expectValue = true
					continue
				case ']':
					i++
					stack = stack[:len(stack)-1]
					if len(stack) == 0 {
						rootDone = true
					}
					continue
				default:
					return nil, fmt.Errorf("expected ',' or ']' in JSON array at byte %d", i)
				}
			}
		}

		if !expectValue {
			break
		}
		if i >= len(data) {
			return nil, errors.New("unexpected end of JSON value")
		}
		if err := chargeNode(); err != nil {
			return nil, err
		}

		switch data[i] {
		case '{':
			if len(stack)+1 > limits.MaxDepth {
				return nil, fmt.Errorf("JSON nesting depth %d exceeds max_depth (%d)", len(stack)+1, limits.MaxDepth)
			}
			i++
			stack = append(stack, jsonContainerFrame{
				isObj: true,
				state: jsonObjStartOrKey,
				seen:  make(map[string]struct{}),
			})
			expectValue = false
		case '[':
			if len(stack)+1 > limits.MaxDepth {
				return nil, fmt.Errorf("JSON nesting depth %d exceeds max_depth (%d)", len(stack)+1, limits.MaxDepth)
			}
			i++
			stack = append(stack, jsonContainerFrame{
				isObj: false,
				state: jsonArrStartOrValue,
			})
			expectValue = false
		case '"':
			_, next, err := scanStrictJSONString(data, i, limits.MaxScalarBytes, requireIJSON, &rewrites)
			if err != nil {
				return nil, err
			}
			i = next
			expectValue = false
			if len(stack) == 0 {
				rootDone = true
			}
		case 't':
			if i+4 > len(data) || string(data[i:i+4]) != "true" {
				return nil, fmt.Errorf("invalid JSON literal at byte %d", i)
			}
			i += 4
			expectValue = false
			if len(stack) == 0 {
				rootDone = true
			}
		case 'f':
			if i+5 > len(data) || string(data[i:i+5]) != "false" {
				return nil, fmt.Errorf("invalid JSON literal at byte %d", i)
			}
			i += 5
			expectValue = false
			if len(stack) == 0 {
				rootDone = true
			}
		case 'n':
			if i+4 > len(data) || string(data[i:i+4]) != "null" {
				return nil, fmt.Errorf("invalid JSON literal at byte %d", i)
			}
			if disallowNull {
				return nil, fmt.Errorf("expected non-null value, found null at byte %d", i)
			}
			i += 4
			expectValue = false
			if len(stack) == 0 {
				rootDone = true
			}
		default:
			if data[i] == '-' || (data[i] >= '0' && data[i] <= '9') {
				next, err := scanStrictJSONNumber(data, i, limits.MaxScalarBytes)
				if err != nil {
					return nil, err
				}
				i = next
				expectValue = false
				if len(stack) == 0 {
					rootDone = true
				}
			} else {
				return nil, fmt.Errorf("unexpected JSON character %q at byte %d", data[i], i)
			}
		}
	}

	i = skipJSONWS(data, i)
	if i != len(data) {
		return nil, fmt.Errorf("unexpected trailing JSON content at byte %d", i)
	}
	if len(rewrites) == 0 {
		return data, nil
	}
	out := make([]byte, 0, len(data))
	cursor := 0
	for _, rw := range rewrites {
		out = append(out, data[cursor:rw.start]...)
		out = append(out, rw.replacement...)
		cursor = rw.end
	}
	out = append(out, data[cursor:]...)
	return out, nil
}

func skipJSONWS(data []byte, i int) int {
	for i < len(data) {
		switch data[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func isUnicodeNoncharacter(r rune) bool {
	return (r >= 0xFDD0 && r <= 0xFDEF) || (r&0xFFFE) == 0xFFFE
}

func needsJSONEscapeForYAML(r rune) bool {
	return r == 0x7F || (r >= 0x80 && r <= 0x9F && r != 0x85) || r == 0xFFFE || r == 0xFFFF
}

func scanStrictJSONString(data []byte, start int, maxBytes int, requireIJSON bool, rewrites *[]jsonRewriteSpan) (string, int, error) {
	i := start + 1
	var b strings.Builder
	for i < len(data) {
		c := data[i]
		if c == '"' {
			return b.String(), i + 1, nil
		}
		if c < 0x20 {
			return "", 0, fmt.Errorf("unescaped control character 0x%02x in JSON string at byte %d", c, i)
		}
		if c != '\\' {
			r, width := utf8.DecodeRune(data[i:])
			if r == utf8.RuneError && width == 1 {
				return "", 0, fmt.Errorf("invalid UTF-8 in JSON string at byte %d", i)
			}
			if requireIJSON && isUnicodeNoncharacter(r) {
				return "", 0, fmt.Errorf("unicode noncharacter U+%04X is not permitted in RFC 7493 I-JSON", r)
			}
			if b.Len()+width > maxBytes {
				return "", 0, fmt.Errorf("JSON string exceeds byte budget (%d)", maxBytes)
			}
			if needsJSONEscapeForYAML(r) && rewrites != nil {
				*rewrites = append(*rewrites, jsonRewriteSpan{
					start:       i,
					end:         i + width,
					replacement: fmt.Sprintf("\\u%04x", r),
				})
			}
			b.Write(data[i : i+width])
			i += width
			continue
		}
		escStart := i
		i++
		if i >= len(data) {
			return "", 0, errors.New("unterminated escape in JSON string")
		}
		var outRune rune
		switch data[i] {
		case '"', '\\', '/':
			outRune = rune(data[i])
			i++
		case 'b':
			outRune = '\b'
			i++
		case 'f':
			outRune = '\f'
			i++
		case 'n':
			outRune = '\n'
			i++
		case 'r':
			outRune = '\r'
			i++
		case 't':
			outRune = '\t'
			i++
		case 'u':
			if i+5 > len(data) {
				return "", 0, fmt.Errorf("incomplete \\uXXXX escape in JSON string at byte %d", i)
			}
			u1, err := parseHexUint16(data[i+1 : i+5])
			if err != nil {
				return "", 0, fmt.Errorf("invalid \\uXXXX escape in JSON string at byte %d: %w", i, err)
			}
			i += 5
			r1 := rune(u1)
			if utf16.IsSurrogate(r1) {
				// Must be a high surrogate immediately followed by \uDC00..\uDFFF low surrogate.
				if r1 >= 0xDC00 || i+6 > len(data) || data[i] != '\\' || data[i+1] != 'u' {
					return "", 0, fmt.Errorf("unpaired UTF-16 surrogate \\u%04X in JSON string", u1)
				}
				u2, err := parseHexUint16(data[i+2 : i+6])
				if err != nil {
					return "", 0, fmt.Errorf("invalid low surrogate escape in JSON string at byte %d: %w", i, err)
				}
				r2 := rune(u2)
				if r2 < 0xDC00 || r2 > 0xDFFF {
					return "", 0, fmt.Errorf("unpaired UTF-16 high surrogate \\u%04X followed by \\u%04X in JSON string", u1, u2)
				}
				i += 6
				outRune = utf16.DecodeRune(r1, r2)
				if requireIJSON && isUnicodeNoncharacter(outRune) {
					return "", 0, fmt.Errorf("unicode noncharacter U+%04X is not permitted in RFC 7493 I-JSON", outRune)
				}
				if rewrites != nil {
					var utf8Buf [utf8.UTFMax]byte
					n := utf8.EncodeRune(utf8Buf[:], outRune)
					*rewrites = append(*rewrites, jsonRewriteSpan{
						start:       escStart,
						end:         i,
						replacement: string(utf8Buf[:n]),
					})
				}
			} else {
				outRune = r1
				if requireIJSON && isUnicodeNoncharacter(outRune) {
					return "", 0, fmt.Errorf("unicode noncharacter U+%04X is not permitted in RFC 7493 I-JSON", outRune)
				}
			}
		default:
			return "", 0, fmt.Errorf("invalid escape \\%c in JSON string at byte %d", data[i], i)
		}
		if b.Len()+utf8.RuneLen(outRune) > maxBytes {
			return "", 0, fmt.Errorf("JSON string exceeds byte budget (%d)", maxBytes)
		}
		b.WriteRune(outRune)
	}
	return "", 0, errors.New("unterminated JSON string")
}

func parseHexUint16(b []byte) (uint16, error) {
	var v uint16
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= uint16(c - '0')
		case c >= 'a' && c <= 'f':
			v |= uint16(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			v |= uint16(c - 'A' + 10)
		default:
			return 0, fmt.Errorf("non-hex digit %q", c)
		}
	}
	return v, nil
}

func scanStrictJSONNumber(data []byte, start int, maxBytes int) (int, error) {
	i := start
	if data[i] == '-' {
		i++
		if i >= len(data) {
			return 0, fmt.Errorf("incomplete JSON number at byte %d", start)
		}
	}
	if data[i] == '0' {
		i++
		if i < len(data) && data[i] >= '0' && data[i] <= '9' {
			return 0, fmt.Errorf("leading zero in JSON number at byte %d", start)
		}
	} else if data[i] >= '1' && data[i] <= '9' {
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	} else {
		return 0, fmt.Errorf("invalid JSON number at byte %d", start)
	}
	if i < len(data) && data[i] == '.' {
		i++
		if i >= len(data) || data[i] < '0' || data[i] > '9' {
			return 0, fmt.Errorf("missing fraction digits in JSON number at byte %d", start)
		}
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	}
	if i < len(data) && (data[i] == 'e' || data[i] == 'E') {
		i++
		if i < len(data) && (data[i] == '+' || data[i] == '-') {
			i++
		}
		if i >= len(data) || data[i] < '0' || data[i] > '9' {
			return 0, fmt.Errorf("missing exponent digits in JSON number at byte %d", start)
		}
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	}
	if i-start > maxBytes {
		return 0, fmt.Errorf("JSON number token exceeds byte budget (%d)", maxBytes)
	}
	return i, nil
}
