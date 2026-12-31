// Package yamlcore centralizes strict YAML 1.2.2 Core loading, YAML 1.1
// compatibility hazard linting, deterministic YAML emission, and RFC 7493
// I-JSON projection over github.com/3leaps/yamlprims/yaml.
package yamlcore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/3leaps/yamlprims/yaml"
)

// LintRefusalError reports a fail-closed YAML 1.1 compatibility hazard on
// operator YAML input (such as a legacy octal integer or `<<` merge key).
type LintRefusalError struct {
	Path       string
	Diagnostic yaml.LintDiagnostic
	Detail     string
}

func (e *LintRefusalError) Error() string {
	return fmt.Sprintf("%s%s", FormatSite(e.Path, e.Diagnostic.Span), e.Detail)
}

// StrictOptions returns the bounded YAML 1.2.2 Core options used across all
// gonimbus typed YAML decoders: merge keys and unknown tags are rejected, and
// all 12 normative resource limits are enforced.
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

// LintUserYAML inspects YAML input for YAML 1.1 compatibility hazards.
// Numeric hazards (LintCodeYAML11Number) and merge keys (LintCodeYAML11MergeKey)
// fail closed immediately so values never change silently under YAML 1.2.2 Core;
// boolean and sexagesimal plain scalars are returned as pending warnings.
func LintUserYAML(data []byte, path string) ([]yaml.LintDiagnostic, error) {
	res, lerr := yaml.LintYAML11Bytes(data, StrictOptions())
	if lerr != nil {
		// Let LoadIJSONBytes / UnmarshalWith report the canonical parse or limit error.
		return nil, nil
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
	return warnings, nil
}

func describeNumberHazard(raw string) string {
	if octSuggestion, decSuggestion, ok := parseLegacyOctalToken(raw); ok {
		return fmt.Sprintf(
			"YAML 1.1 legacy octal number %q would change value under YAML 1.2.2 Core; use %q for octal, %q for decimal, or quote it if text was intended",
			raw, octSuggestion, decSuggestion,
		)
	}
	return fmt.Sprintf(
		"YAML 1.1 number literal %q is not valid in YAML 1.2.2 Core; quote the value if text was intended, or use plain YAML 1.2.2 numeric syntax",
		raw,
	)
}

func parseLegacyOctalToken(raw string) (octalForm string, decimalForm string, ok bool) {
	if strings.ContainsRune(raw, '_') || len(raw) < 2 {
		return "", "", false
	}
	sign := ""
	digits := raw
	if digits[0] == '+' || digits[0] == '-' {
		sign = digits[:1]
		digits = digits[1:]
	}
	if len(digits) < 2 || digits[0] != '0' {
		return "", "", false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '7' {
			return "", "", false
		}
	}
	trimmedDec := strings.TrimLeft(digits, "0")
	if trimmedDec == "" {
		trimmedDec = "0"
	}
	return sign + "0o" + digits[1:], sign + trimmedDec, true
}

// EnrichDecodeError appends YAML 1.1 scalar guidance when a pending YAML 1.1
// boolean or sexagesimal scalar causes a YAML 1.2.2 Core type mismatch.
func EnrichDecodeError(err error, path string, warnings []yaml.LintDiagnostic) error {
	if err == nil || len(warnings) == 0 {
		return err
	}
	var yerr *yaml.Error
	if errors.As(err, &yerr) && yerr.Kind == yaml.ErrorKindType {
		d := warnings[0]
		return fmt.Errorf(
			"%w (note: unquoted YAML 1.1 literal %q at %sresolves as a string in YAML 1.2.2 Core; use true/false for booleans or quote string literals)",
			err,
			d.Raw,
			FormatSite(path, d.Span),
		)
	}
	return err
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
	yerr := yaml.UnmarshalWith(data, target, StrictOptions())
	if yerr != nil {
		return EnrichDecodeError(yerr, path, warnings)
	}
	EmitWarnings(warnOut, path, warnings)
	return nil
}

// UnmarshalStrict lints YAML 1.1 hazards, decodes a single YAML 1.2.2 Core
// mapping document into target under StrictOptions(), and emits any pending
// YAML 1.1 string-context warnings on success.
func UnmarshalStrict(data []byte, path string, target any, warnOut io.Writer) error {
	warnings, hardErr := LintUserYAML(data, path)
	if hardErr != nil {
		return hardErr
	}
	yerr := yaml.UnmarshalWith(data, target, StrictOptions())
	if yerr != nil {
		return EnrichDecodeError(yerr, path, warnings)
	}
	EmitWarnings(warnOut, path, warnings)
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

// CanFallbackToJSON reports whether an extensionless load failure from
// LoadIJSON / UnmarshalStrict is eligible to retry via encoding/json.
// Duplicate keys, resource-budget refusals, merge keys, YAML 1.1 lint refusals,
// unknown fields, multi-document streams, and schema/type errors NEVER fall
// back to JSON; only pure YAML lexical/syntax errors (such as JSON UTF-16
// surrogate-pair escapes) on valid duplicate-free JSON are eligible.
func CanFallbackToJSON(yamlErr error, data []byte) bool {
	if yamlErr == nil {
		return false
	}
	var lintRefusal *LintRefusalError
	if errors.As(yamlErr, &lintRefusal) {
		return false
	}
	var yerr *yaml.Error
	if !errors.As(yamlErr, &yerr) {
		return false
	}
	if yerr.Kind != yaml.ErrorKindSyntax {
		return false
	}
	if !json.Valid(data) {
		return false
	}
	return ValidateJSONNoDuplicateKeys(data) == nil
}

// ValidateJSONNoDuplicateKeys verifies that data contains exactly one top-level
// JSON value and no object at any depth repeats a member key.
func ValidateJSONNoDuplicateKeys(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := walkJSONValue(dec); err != nil {
		return err
	}
	if tok, err := dec.Token(); err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("unexpected trailing JSON token %v", tok)
	}
	return nil
}

func walkJSONValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := kTok.(string)
			if !ok {
				return fmt.Errorf("expected JSON object string key, got %T", kTok)
			}
			if _, dup := seen[key]; dup {
				return fmt.Errorf("duplicate JSON object key %q", key)
			}
			seen[key] = struct{}{}
			if err := walkJSONValue(dec); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return err
		}
		if endTok != json.Delim('}') {
			return fmt.Errorf("expected closing '}', got %v", endTok)
		}
		return nil
	case '[':
		for dec.More() {
			if err := walkJSONValue(dec); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return err
		}
		if endTok != json.Delim(']') {
			return fmt.Errorf("expected closing ']', got %v", endTok)
		}
		return nil
	default:
		return fmt.Errorf("unexpected JSON delimiter %q", string(delim))
	}
}

// UnmarshalStrictJSON decodes a single duplicate-key-free JSON object into
// target with DisallowUnknownFields() and refuses null or trailing documents.
func UnmarshalStrictJSON(data []byte, target any) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return errors.New("JSON input is empty")
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return errors.New("expected JSON object, found null")
	}
	if err := ValidateJSONNoDuplicateKeys(trimmed); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	if tok, err := dec.Token(); err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("unexpected trailing JSON token %v", tok)
	}
	return nil
}

// ParseJSONCountOrString parses a raw JSON token at a size-count field that
// accepts either a JSON string or a plain JSON integer fitting in int64.
func ParseJSONCountOrString(field string, raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", nil
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return "", fmt.Errorf("%s: expected string or integer, found null", field)
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return "", fmt.Errorf("%s: %w", field, err)
		}
		return s, nil
	}
	if trimmed[0] == '-' || (trimmed[0] >= '0' && trimmed[0] <= '9') {
		if bytes.ContainsAny(trimmed, ".eE") {
			return "", fmt.Errorf("%s: expected string or integer, found float", field)
		}
		n, err := strconv.ParseInt(string(trimmed), 10, 64)
		if err != nil {
			return "", fmt.Errorf("%s: integer out of range for int64: %w", field, err)
		}
		return strconv.FormatInt(n, 10), nil
	}
	return "", fmt.Errorf("%s: expected string or integer", field)
}
