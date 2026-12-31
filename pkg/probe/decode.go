package probe

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/3leaps/yamlprims/yaml"

	"github.com/3leaps/gonimbus/internal/yamlcore"
)

type wireProbeYAMLConfig struct {
	Schema           string               `yaml:"$schema,omitempty"`
	ReadStrategy     wireReadStrategyYAML `yaml:"read_strategy,omitempty"`
	QuarantinePrefix string               `yaml:"quarantine_prefix,omitempty"`
	Extract          []ExtractorConfig    `yaml:"extract"`
	Derived          []DerivedConfig      `yaml:"derived,omitempty"`
}

type wireReadStrategyYAML struct {
	Mode       string    `yaml:"mode,omitempty"`
	MaxBytes   yaml.Node `yaml:"max_bytes,omitempty"`
	ChunkBytes yaml.Node `yaml:"chunk_bytes,omitempty"`
}

type wireProbeJSONConfig struct {
	Schema           *string               `json:"$schema"`
	ReadStrategy     *wireReadStrategyJSON `json:"read_strategy"`
	QuarantinePrefix *string               `json:"quarantine_prefix"`
	Extract          *[]ExtractorConfig    `json:"extract"`
	Derived          *[]DerivedConfig      `json:"derived"`
}

type wireReadStrategyJSON struct {
	Mode       *string         `json:"mode"`
	MaxBytes   json.RawMessage `json:"max_bytes"`
	ChunkBytes json.RawMessage `json:"chunk_bytes"`
}

// DecodeConfigBytes parses a probe configuration from YAML 1.2.2 Core or JSON
// bytes, enforcing unknown-field, null, multi-document, and YAML 1.1 hazard
// checks while accepting plain decimal integer counts at
// read_strategy.{max_bytes,chunk_bytes}.
func DecodeConfigBytes(data []byte, path string, warnOut io.Writer) (*Config, error) {
	warnOut = yamlcore.DefaultWarningWriter(warnOut)
	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".json" {
		return decodeProbeJSON(data)
	}

	var warnBuf bytes.Buffer
	cfg, yamlErr := decodeProbeYAML(data, path, &warnBuf)
	if yamlErr == nil {
		if warnBuf.Len() > 0 {
			_, _ = warnOut.Write(warnBuf.Bytes())
		}
		return cfg, nil
	}
	if ext != ".yaml" && ext != ".yml" && yamlcore.CanFallbackToJSON(yamlErr, data) {
		if jsonCfg, jsonErr := decodeProbeJSON(data); jsonErr == nil {
			return jsonCfg, nil
		}
	}
	return nil, yamlErr
}

func decodeProbeYAML(data []byte, path string, warnOut io.Writer) (*Config, error) {
	var wire wireProbeYAMLConfig
	if err := yamlcore.UnmarshalStrict(data, path, &wire, warnOut); err != nil {
		return nil, err
	}
	maxBytes, err := decodeYAMLCountOrString("read_strategy.max_bytes", path, wire.ReadStrategy.MaxBytes)
	if err != nil {
		return nil, err
	}
	chunkBytes, err := decodeYAMLCountOrString("read_strategy.chunk_bytes", path, wire.ReadStrategy.ChunkBytes)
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
	}, nil
}

func decodeYAMLCountOrString(field, path string, node yaml.Node) (string, error) {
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
		return strconv.FormatInt(n, 10), nil
	}
	return "", fmt.Errorf("%s%s: expected string or integer, found %s", yamlcore.FormatSite(path, span), field, val.KindName())
}

func decodeProbeJSON(data []byte) (*Config, error) {
	// probe.Config's non-pointer string/slice/struct fields forbid explicit JSON null
	// (matching YAML 1.2.2 Core non-pointer decoding). Check raw keys before decode.
	var rawMap map[string]json.RawMessage
	if err := yamlcore.UnmarshalStrictJSON(data, &rawMap); err != nil {
		return nil, err
	}
	for _, nonNullKey := range []string{"$schema", "read_strategy", "quarantine_prefix", "extract", "derived"} {
		if v, exists := rawMap[nonNullKey]; exists && bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			return nil, fmt.Errorf("%s: expected value, found null", nonNullKey)
		}
	}
	var wire wireProbeJSONConfig
	if err := yamlcore.UnmarshalStrictJSON(data, &wire); err != nil {
		return nil, err
	}
	var cfg Config
	if wire.Schema != nil {
		cfg.Schema = *wire.Schema
	}
	if wire.QuarantinePrefix != nil {
		cfg.QuarantinePrefix = *wire.QuarantinePrefix
	}
	if wire.Extract != nil {
		cfg.Extract = *wire.Extract
	}
	if wire.Derived != nil {
		cfg.Derived = *wire.Derived
	}
	if wire.ReadStrategy != nil {
		var rsMap map[string]json.RawMessage
		if err := json.Unmarshal(rawMap["read_strategy"], &rsMap); err == nil {
			if modeRaw, exists := rsMap["mode"]; exists && bytes.Equal(bytes.TrimSpace(modeRaw), []byte("null")) {
				return nil, fmt.Errorf("read_strategy.mode: expected string, found null")
			}
		}
		if wire.ReadStrategy.Mode != nil {
			cfg.ReadStrategy.Mode = *wire.ReadStrategy.Mode
		}
		maxBytes, err := yamlcore.ParseJSONCountOrString("read_strategy.max_bytes", wire.ReadStrategy.MaxBytes)
		if err != nil {
			return nil, err
		}
		chunkBytes, err := yamlcore.ParseJSONCountOrString("read_strategy.chunk_bytes", wire.ReadStrategy.ChunkBytes)
		if err != nil {
			return nil, err
		}
		cfg.ReadStrategy.MaxBytes = maxBytes
		cfg.ReadStrategy.ChunkBytes = chunkBytes
	}
	return &cfg, nil
}
