package manifest

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/3leaps/yamlprims/yaml"

	"github.com/3leaps/gonimbus/internal/yamlcore"
)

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
	// Read file contents within MaxInputBytes budget.
	data, err := yamlcore.ReadFileBounded(path)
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
	return loadFromBytesWithWarnings(data, path, os.Stderr)
}

func loadFromBytesWithWarnings(data []byte, path string, warnOut io.Writer) (*Manifest, error) {
	if len(data) == 0 {
		return nil, errors.New("manifest file is empty")
	}

	manifest, warnings, err := loadAndValidateJobManifest(data, path)
	if err != nil {
		return nil, err
	}

	if err := validateConnectionSemantics(manifest); err != nil {
		return nil, err
	}

	yamlcore.EmitWarnings(warnOut, path, warnings)

	// Apply defaults
	manifest.ApplyDefaults()

	return manifest, nil
}

// LoadFromReader reads and validates a manifest from an io.Reader within MaxInputBytes.
//
// The path parameter is used for error messages and format detection.
// If path is empty, format detection falls back to YAML 1.2.2 Core (a superset of JSON).
func LoadFromReader(r io.Reader, path string) (*Manifest, error) {
	data, err := yamlcore.ReadBounded(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read manifest: %w", err)
	}
	return LoadFromBytes(data, path)
}

func loadAndValidateJobManifest(data []byte, path string) (*Manifest, []yaml.LintDiagnostic, error) {
	ext := strings.ToLower(filepath.Ext(path))

	switch ext {
	case ".json":
		jsonData, err := validateRawJSONSyntax(data, "manifest")
		if err != nil {
			return nil, nil, err
		}
		if err := ValidateRaw(jsonData); err != nil {
			return nil, nil, err
		}
		m, err := parseJSON(jsonData, path)
		return m, nil, err
	case ".yaml", ".yml":
		return loadJobManifestYAML(data, path)
	default:
		if hasUTF8BOM(data) && looksLikeJSONDocument(data[3:]) {
			_, err := validateRawJSONSyntax(data, "manifest")
			return nil, nil, err
		}
		if looksLikeJSONDocument(data) {
			if jsonData, jsonErr := yamlcore.NormalizeStrictRFC8259JSON(data, false); jsonErr == nil {
				if err := ValidateRaw(jsonData); err != nil {
					return nil, nil, err
				}
				m, err := parseJSON(jsonData, path)
				return m, nil, err
			}
		}
		m, warnings, yamlErr := loadJobManifestYAML(data, path)
		if yamlErr == nil {
			return m, warnings, nil
		}
		var vErrs ValidationErrors
		if errors.As(yamlErr, &vErrs) {
			return nil, nil, yamlErr
		}
		return nil, nil, fmt.Errorf("failed to parse manifest (tried YAML and JSON): %w", yamlErr)
	}
}

func loadJobManifestYAML(data []byte, path string) (*Manifest, []yaml.LintDiagnostic, error) {
	ijsonData, warnings, rawErr := yamlcore.LoadIJSON(data, path)
	if rawErr != nil {
		return nil, nil, fmt.Errorf("invalid YAML in manifest: %w", rawErr)
	}
	if err := ValidateRaw(ijsonData); err != nil {
		return nil, nil, yamlcore.EnrichDecodeError(err, path, warnings, validationErrorPointers(err)...)
	}
	var m Manifest
	if err := yamlcore.UnmarshalAfterIJSONDeferredWarnings(data, path, &m, warnings); err != nil {
		return nil, nil, fmt.Errorf("invalid YAML in manifest: %w", err)
	}
	return &m, warnings, nil
}

func validationErrorPointers(err error) []string {
	var vErrs ValidationErrors
	if errors.As(err, &vErrs) {
		ptrs := make([]string, 0, len(vErrs))
		for _, ve := range vErrs {
			if ve.Path != "" {
				ptrs = append(ptrs, ve.Path)
			}
		}
		return ptrs
	}
	var tvErrs transferValidationErrors
	if errors.As(err, &tvErrs) {
		ptrs := make([]string, 0, len(tvErrs))
		for _, ve := range tvErrs {
			if ve.Path != "" {
				ptrs = append(ptrs, ve.Path)
			}
		}
		return ptrs
	}
	return nil
}

// parseJSON parses manifest data as bounded RFC 8259 JSON into a fresh Manifest value.
func parseJSON(data []byte, path string) (*Manifest, error) {
	var manifest Manifest
	if err := yamlcore.UnmarshalStrictJSON(data, path, &manifest, false); err != nil {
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
	norm, err := yamlcore.NormalizeStrictRFC8259JSON(data, false)
	if err != nil {
		return nil, fmt.Errorf("invalid JSON in %s: %w", kind, err)
	}
	return norm, nil
}

func hasUTF8BOM(data []byte) bool {
	return len(data) >= 3 && data[0] == 0xEF && data[1] == 0xBB && data[2] == 0xBF
}

func looksLikeJSONDocument(data []byte) bool {
	for _, b := range data {
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		case '{', '[':
			return true
		default:
			return false
		}
	}
	return false
}
