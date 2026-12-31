package manifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/3leaps/gonimbus/internal/yamlcore"
)

// manifestWarningWriter receives YAML 1.1 compatibility warnings emitted on
// string-context scalars. Tests may swap it temporarily within single-threaded
// test cases or inspect CLI stderr.
var manifestWarningWriter io.Writer = os.Stderr

// Load reads and validates a manifest from the given file path.
//
// The file format is determined by extension: .yaml/.yml for YAML, .json for JSON.
// If the extension is unrecognized, YAML is attempted first, then JSON.
//
// After loading, the manifest is validated against the JSON schema, and
// defaults are applied to optional fields.
//
// Returns an error if:
//   - The file cannot be read (not found, permission denied, etc.)
//   - The file content is not valid YAML or JSON
//   - The manifest fails schema validation
func Load(path string) (*Manifest, error) {
	// Read file contents
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("manifest file not found: %s", path)
		}
		if os.IsPermission(err) {
			return nil, fmt.Errorf("permission denied reading manifest: %s", path)
		}
		return nil, fmt.Errorf("failed to read manifest file: %w", err)
	}

	return LoadFromBytes(data, path)
}

// LoadFromBytes parses and validates a manifest from raw bytes.
//
// The path parameter is used for error messages and format detection.
// If path is empty, format detection falls back to trying YAML first.
//
// Validation is performed on the raw data (converted to JSON) before parsing
// into the typed struct. This ensures strict validation including rejection
// of unknown fields (additionalProperties: false in the schema).
func LoadFromBytes(data []byte, path string) (*Manifest, error) {
	if len(data) == 0 {
		return nil, errors.New("manifest file is empty")
	}

	manifest, err := loadAndValidateJobManifest(data, path)
	if err != nil {
		return nil, err
	}

	if err := validateConnectionSemantics(manifest); err != nil {
		return nil, err
	}

	// Apply defaults
	manifest.ApplyDefaults()

	return manifest, nil
}

// LoadFromReader reads and validates a manifest from an io.Reader.
//
// The path parameter is used for error messages and format detection.
// If path is empty, format detection falls back to trying YAML first.
func LoadFromReader(r io.Reader, path string) (*Manifest, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read manifest: %w", err)
	}
	return LoadFromBytes(data, path)
}

func loadAndValidateJobManifest(data []byte, path string) (*Manifest, error) {
	ext := strings.ToLower(filepath.Ext(path))

	switch ext {
	case ".json":
		jsonData, err := validateRawJSONSyntax(data, "manifest")
		if err != nil {
			return nil, err
		}
		if err := ValidateRaw(jsonData); err != nil {
			return nil, err
		}
		return parseJSON(data)
	case ".yaml", ".yml":
		return loadJobManifestYAML(data, path, manifestWarningWriter)
	default:
		var warnBuf bytes.Buffer
		m, yamlErr := loadJobManifestYAML(data, path, &warnBuf)
		if yamlErr == nil {
			if manifestWarningWriter != nil && warnBuf.Len() > 0 {
				_, _ = manifestWarningWriter.Write(warnBuf.Bytes())
			}
			return m, nil
		}
		if yamlcore.CanFallbackToJSON(yamlErr, data) {
			if jsonData, jErr := validateRawJSONSyntax(data, "manifest"); jErr == nil {
				if err := ValidateRaw(jsonData); err != nil {
					return nil, err
				}
				return parseJSON(data)
			}
		}
		var vErrs ValidationErrors
		if errors.As(yamlErr, &vErrs) {
			return nil, yamlErr
		}
		return nil, fmt.Errorf("failed to parse manifest (tried YAML and JSON): %w", yamlErr)
	}
}

func loadJobManifestYAML(data []byte, path string, warnOut io.Writer) (*Manifest, error) {
	ijsonData, warnings, rawErr := yamlcore.LoadIJSON(data, path)
	if rawErr != nil {
		return nil, fmt.Errorf("invalid YAML in manifest: %w", rawErr)
	}
	if err := ValidateRaw(ijsonData); err != nil {
		return nil, yamlcore.EnrichDecodeError(err, path, warnings)
	}
	var m Manifest
	if err := yamlcore.UnmarshalAfterIJSON(data, path, &m, warnings, warnOut); err != nil {
		return nil, fmt.Errorf("invalid YAML in manifest: %w", err)
	}
	return &m, nil
}

// parseJSON parses manifest data as JSON into a fresh Manifest value.
func parseJSON(data []byte) (*Manifest, error) {
	var manifest Manifest
	if err := yamlcore.UnmarshalStrictJSON(data, &manifest); err != nil {
		return nil, fmt.Errorf("invalid JSON in manifest: %w", err)
	}
	return &manifest, nil
}

func validateConnectionSemantics(m *Manifest) error {
	if m == nil {
		return errors.New("manifest is nil")
	}
	switch strings.TrimSpace(m.Connection.Provider) {
	case "s3", "gcs":
		if strings.TrimSpace(m.Connection.Bucket) == "" {
			return fmt.Errorf("connection.bucket is required when connection.provider=%s", m.Connection.Provider)
		}
	case "file":
		baseDir := strings.TrimSpace(m.Connection.BaseDir)
		if baseDir == "" {
			return fmt.Errorf("connection.base_dir is required when connection.provider=file")
		}
		if !filepath.IsAbs(baseDir) {
			return fmt.Errorf("connection.base_dir must be absolute when connection.provider=file")
		}
		if filepath.Clean(baseDir) != baseDir {
			return fmt.Errorf("connection.base_dir must be clean when connection.provider=file")
		}
	default:
		return fmt.Errorf("unsupported connection.provider %q", m.Connection.Provider)
	}
	return nil
}

func validateRawJSONSyntax(data []byte, kind string) ([]byte, error) {
	var raw any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("invalid JSON in %s: %w", kind, err)
	}
	if err := yamlcore.ValidateJSONNoDuplicateKeys(data); err != nil {
		return nil, fmt.Errorf("invalid JSON in %s: %w", kind, err)
	}
	return data, nil
}
