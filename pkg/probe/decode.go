package probe

import (
	"fmt"
	"io"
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
// YAML 1.1 hazard checks while accepting positive decimal integer counts (>= 1)
// at read_strategy.{max_bytes,chunk_bytes}.
func DecodeConfigBytes(data []byte, path string, warnOut io.Writer) (*Config, error) {
	warnOut = yamlcore.DefaultWarningWriter(warnOut)
	ext := strings.ToLower(filepath.Ext(path))

	var wire wireProbeConfig
	var warnings []yaml.LintDiagnostic
	var err error
	if ext == ".json" {
		err = yamlcore.UnmarshalStrictJSON(data, path, &wire, true)
	} else if ext != ".yaml" && ext != ".yml" && yamlcore.LooksLikeJSONDocument(data) {
		if _, jerr := yamlcore.NormalizeStrictRFC8259JSON(data, true); jerr == nil {
			err = yamlcore.UnmarshalStrictJSON(data, path, &wire, true)
		} else {
			warnings, err = yamlcore.UnmarshalStrictDeferredWarnings(data, path, &wire, true)
		}
	} else {
		warnings, err = yamlcore.UnmarshalStrictDeferredWarnings(data, path, &wire, true)
	}
	if err != nil {
		return nil, err
	}

	maxBytes, err := decodePositiveCountOrString("read_strategy.max_bytes", path, wire.ReadStrategy.MaxBytes)
	if err != nil {
		return nil, err
	}
	chunkBytes, err := decodePositiveCountOrString("read_strategy.chunk_bytes", path, wire.ReadStrategy.ChunkBytes)
	if err != nil {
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

func decodePositiveCountOrString(field, path string, node yaml.Node) (string, error) {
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
	return "", fmt.Errorf("%s%s: expected string or positive integer, found %s", yamlcore.FormatSite(path, span), field, val.KindName())
}
