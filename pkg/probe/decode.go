package probe

import (
	"fmt"
	"io"
	"math"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/3leaps/yamlprims/yaml"

	"github.com/3leaps/gonimbus/internal/yamlcore"
)

type wireProbeConfig struct {
	Schema           string            `yaml:"$schema,omitempty"`
	ReadStrategy     wireReadStrategy  `yaml:"read_strategy,omitempty"`
	QuarantinePrefix string            `yaml:"quarantine_prefix,omitempty"`
	Extract          []ExtractorConfig `yaml:"extract"`
	Derived          []DerivedConfig   `yaml:"derived,omitempty"`
}

type wireReadStrategy struct {
	Mode       string    `yaml:"mode,omitempty"`
	MaxBytes   yaml.Node `yaml:"max_bytes,omitempty"`
	ChunkBytes yaml.Node `yaml:"chunk_bytes,omitempty"`
}

// DecodeConfigBytes parses a probe configuration from YAML 1.2.2 Core or strict
// RFC 8259 JSON bytes, enforcing exact-case unknown-field rejection, recursive
// non-null validation, multi-document refusal, bounded resource limits, and
// YAML 1.1 hazard checks while accepting positive integer counts (>= 1, aligned
// with JSON Schema integer semantics) at read_strategy.{max_bytes,chunk_bytes}
// and rejecting floating-point tokens in integer derived[].args fields.
func DecodeConfigBytes(data []byte, path string, warnOut io.Writer) (*Config, error) {
	warnOut = yamlcore.DefaultWarningWriter(warnOut)
	ext := strings.ToLower(filepath.Ext(path))

	var wire wireProbeConfig
	var warnings []yaml.LintDiagnostic
	var err error
	parsedBytes := data
	if ext == ".json" {
		parsedBytes, err = yamlcore.UnmarshalStrictJSONWithBytes(data, path, &wire, true)
	} else if ext != ".yaml" && ext != ".yml" && yamlcore.LooksLikeJSONDocument(data) {
		if _, jerr := yamlcore.NormalizeStrictRFC8259JSON(data, true); jerr == nil {
			parsedBytes, err = yamlcore.UnmarshalStrictJSONWithBytes(data, path, &wire, true)
		} else {
			warnings, err = yamlcore.UnmarshalStrictDeferredWarnings(data, path, &wire, true)
		}
	} else {
		warnings, err = yamlcore.UnmarshalStrictDeferredWarnings(data, path, &wire, true)
	}
	if err != nil {
		return nil, err
	}

	maxBytes, err := decodePositiveCountOrString("read_strategy.max_bytes", path, parsedBytes, wire.ReadStrategy.MaxBytes)
	if err != nil {
		return nil, err
	}
	chunkBytes, err := decodePositiveCountOrString("read_strategy.chunk_bytes", path, parsedBytes, wire.ReadStrategy.ChunkBytes)
	if err != nil {
		return nil, err
	}
	if err := validateDecodedDerivedIntArgs(path, wire.Derived); err != nil {
		return nil, err
	}

	return &Config{
		Schema: wire.Schema,
		ReadStrategy: ReadStrategyConfig{
			Mode:       wire.ReadStrategy.Mode,
			MaxBytes:   maxBytes,
			ChunkBytes: chunkBytes,
		},
		QuarantinePrefix: wire.QuarantinePrefix,
		Extract:          wire.Extract,
		Derived:          wire.Derived,
		pendingWarnOut:   warnOut,
		pendingWarnPath:  path,
		pendingWarnings:  warnings,
	}, nil
}

func decodePositiveCountOrString(field, path string, parsedBytes []byte, node yaml.Node) (string, error) {
	span, present := node.Span()
	if !present || span.Start.Line == 0 {
		return "", nil
	}
	val := node.Value()
	if s, ok := val.AsStr(); ok {
		return s, nil
	}
	if i, ok := val.AsInt(); ok {
		n, ok64 := i.Int64()
		if !ok64 {
			return "", fmt.Errorf("%s%s: integer out of range for int64", yamlcore.FormatSite(path, span), field)
		}
		if n < 1 {
			return "", fmt.Errorf("%s%s: integer byte count must be >= 1, got %d", yamlcore.FormatSite(path, span), field, n)
		}
		return strconv.FormatInt(n, 10), nil
	}
	if f, ok := val.AsFloat(); ok {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", fmt.Errorf("%s%s: expected string or positive integer, found non-finite float", yamlcore.FormatSite(path, span), field)
		}
		rawTok, okTok := extractFloatScalarToken(parsedBytes, span)
		if !okTok {
			return "", fmt.Errorf("%s%s: expected string or positive integer, found float", yamlcore.FormatSite(path, span), field)
		}
		n, isInt, inRange := parseExactDecimalFloatInt64(rawTok)
		if !isInt {
			return "", fmt.Errorf("%s%s: expected string or positive integer, found non-integer float", yamlcore.FormatSite(path, span), field)
		}
		if !inRange {
			return "", fmt.Errorf("%s%s: integer out of range for int64", yamlcore.FormatSite(path, span), field)
		}
		if n < 1 {
			return "", fmt.Errorf("%s%s: integer byte count must be >= 1, got %d", yamlcore.FormatSite(path, span), field, n)
		}
		return strconv.FormatInt(n, 10), nil
	}
	return "", fmt.Errorf("%s%s: expected string or positive integer, found %s", yamlcore.FormatSite(path, span), field, val.KindName())
}

func extractFloatScalarToken(parsedBytes []byte, span yaml.Span) (string, bool) {
	start := span.Start.ByteOffset
	end := span.End.ByteOffset
	if start < 0 || end <= start || end > len(parsedBytes) {
		return "", false
	}
	rawSpan := string(parsedBytes[start:end])
	tok := strings.TrimSpace(rawSpan)
	if tok == "" {
		return "", false
	}
	switch tok[0] {
	case '"', '\'', '|', '>':
		// Recover the exact YAML 1.2.2 decoded scalar text (including \x/\u/\U escapes,
		// line continuations, and block chomping) using yamlprims's own string resolver.
		doc, lerr := yaml.LoadBytes([]byte("!!str "+rawSpan), yamlcore.StrictOptions())
		if lerr != nil {
			return "", false
		}
		decoded, ok := doc.IntoRoot().Value().AsStr()
		if !ok {
			return "", false
		}
		tok = strings.TrimSpace(decoded)
		if tok == "" {
			return "", false
		}
	}
	return tok, true
}

func parseExactDecimalFloatInt64(tok string) (val int64, isInt bool, inRange bool) {
	neg := false
	if tok[0] == '+' || tok[0] == '-' {
		neg = tok[0] == '-'
		tok = tok[1:]
		if tok == "" {
			return 0, false, false
		}
	}

	mantissa := tok
	var exp int64
	if eIdx := strings.IndexAny(tok, "eE"); eIdx >= 0 {
		mantissa = tok[:eIdx]
		expStr := tok[eIdx+1:]
		if mantissa == "" || expStr == "" {
			return 0, false, false
		}
		expNeg := false
		if expStr[0] == '+' || expStr[0] == '-' {
			expNeg = expStr[0] == '-'
			expStr = expStr[1:]
			if expStr == "" {
				return 0, false, false
			}
		}
		for i := 0; i < len(expStr); i++ {
			if expStr[i] < '0' || expStr[i] > '9' {
				return 0, false, false
			}
			if exp < 10_000_000 {
				exp = exp*10 + int64(expStr[i]-'0')
			}
		}
		if expNeg {
			exp = -exp
		}
	}

	intPart := mantissa
	fracPart := ""
	if dotIdx := strings.IndexByte(mantissa, '.'); dotIdx >= 0 {
		intPart = mantissa[:dotIdx]
		fracPart = mantissa[dotIdx+1:]
		if strings.IndexByte(fracPart, '.') >= 0 {
			return 0, false, false
		}
	}
	if len(intPart)+len(fracPart) == 0 {
		return 0, false, false
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return 0, false, false
		}
	}
	for i := 0; i < len(fracPart); i++ {
		if fracPart[i] < '0' || fracPart[i] > '9' {
			return 0, false, false
		}
	}

	digits := strings.TrimLeft(intPart+fracPart, "0")
	if digits == "" {
		return 0, true, true
	}
	shift := exp - int64(len(fracPart))
	var intDigits string
	if shift < 0 {
		drop := -shift
		if drop >= int64(len(digits)) {
			return 0, false, false
		}
		dropInt := int(drop)
		for i := len(digits) - dropInt; i < len(digits); i++ {
			if digits[i] != '0' {
				return 0, false, false
			}
		}
		intDigits = digits[:len(digits)-dropInt]
	} else {
		if shift > 19 || int64(len(digits))+shift > 19 {
			return 0, true, false
		}
		intDigits = digits + strings.Repeat("0", int(shift))
	}

	if neg {
		n, err := strconv.ParseInt("-"+intDigits, 10, 64)
		if err != nil {
			return 0, true, false
		}
		return n, true, true
	}
	n, err := strconv.ParseInt(intDigits, 10, 64)
	if err != nil {
		return 0, true, false
	}
	return n, true, true
}

func validateDecodedDerivedIntArgs(path string, derived []DerivedConfig) error {
	prefix := ""
	if path != "" {
		prefix = path + ": "
	}
	for i, d := range derived {
		if len(d.Args) == 0 {
			continue
		}
		var intKeys []string
		switch strings.TrimSpace(strings.ToLower(d.Transform)) {
		case TransformSubstring:
			intKeys = []string{"start", "end"}
		case TransformRegexCapture:
			intKeys = []string{"group"}
		case TransformPad:
			intKeys = []string{"width"}
		}
		for _, key := range intKeys {
			v, ok := d.Args[key]
			if !ok {
				continue
			}
			switch v.(type) {
			case float64, float32:
				return fmt.Errorf("%sderived[%d].args.%s: must be an integer, found float", prefix, i, key)
			}
		}
	}
	return nil
}
