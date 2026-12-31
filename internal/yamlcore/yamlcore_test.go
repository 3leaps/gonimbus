package yamlcore_test

import (
	"bytes"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/3leaps/yamlprims/yaml"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/yamlcore"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	return filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", ".."))
}

// TestNoFirstPartyLegacyYAMLImports enforces zero direct imports of either
// legacy YAML v3 module path across all first-party Go source, tool, and test
// files in the repository.
func TestNoFirstPartyLegacyYAMLImports(t *testing.T) {
	root := repoRoot(t)
	fset := token.NewFileSet()
	banned := map[string]struct{}{
		"gopkg.in/yaml.v3":   {},
		"go.yaml.in/yaml/v3": {},
	}
	skipDirs := map[string]struct{}{
		".git":     {},
		".gocache": {},
		"vendor":   {},
		"dist":     {},
	}

	var goFilesChecked int
	var violations []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if _, skip := skipDirs[d.Name()]; skip {
				return filepath.SkipDir
			}
			return nil
		}
		if filepath.Ext(path) != ".go" {
			return nil
		}
		goFilesChecked++
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		for _, imp := range f.Imports {
			impPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				continue
			}
			if _, bad := banned[impPath]; bad {
				violations = append(violations, rel+" imports "+impPath)
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, goFilesChecked, 50, "import guard must scan the repository's Go files")
	require.Empty(t, violations, "legacy YAML imports found in first-party Go files")
}

// TestRepositoryYAMLFixturesYAML11Audit runs yaml.LintYAML11Bytes across all
// first-party non-workflow YAML files in the repository to guard against
// unintended YAML 1.1 scalar or merge-key hazards.
func TestRepositoryYAMLFixturesYAML11Audit(t *testing.T) {
	root := repoRoot(t)
	skipDirs := map[string]struct{}{
		".git":     {},
		".gocache": {},
		"vendor":   {},
		"dist":     {},
	}

	var checked int
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if _, skip := skipDirs[d.Name()]; skip {
				return filepath.SkipDir
			}
			return nil
		}
		ext := strings.ToLower(filepath.Ext(path))
		if ext != ".yaml" && ext != ".yml" {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		require.NoError(t, err)
		relSlash := filepath.ToSlash(rel)
		// GitHub Actions workflow files use the standard top-level `on:` trigger
		// key and are audited separately by scripts/release-workflow-permissions.py.
		if strings.HasPrefix(relSlash, ".github/workflows/") {
			return nil
		}
		checked++
		raw, err := os.ReadFile(path)
		require.NoError(t, err, relSlash)
		res, lerr := yaml.LintYAML11Bytes(raw, yamlcore.StrictOptions())
		if lerr != nil {
			t.Fatalf("%s: LintYAML11Bytes failed: %v", relSlash, lerr)
		}
		require.Empty(t, res.Diagnostics, "%s has unquoted YAML 1.1 hazards", relSlash)
		return nil
	})
	require.NoError(t, err)
	require.GreaterOrEqual(t, checked, 20)
}

func TestYAML11LintPolicy_RefusalsAndWarnings(t *testing.T) {
	type sample struct {
		Count int    `yaml:"count,omitempty"`
		Flag  bool   `yaml:"flag,omitempty"`
		Label string `yaml:"label,omitempty"`
	}

	t.Run("legacy octal refused with 0o and decimal guidance", func(t *testing.T) {
		var dst sample
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("count: 0755\n"), "sample.yaml", &dst, &warn)
		require.Error(t, err)
		require.Contains(t, err.Error(), `"0o755"`)
		require.Contains(t, err.Error(), `"755"`)
		require.Empty(t, warn.String())
	})

	t.Run("underscore number in string field refused with quote guidance", func(t *testing.T) {
		var dst sample
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("label: 2026_12_31\n"), "sample.yaml", &dst, &warn)
		require.Error(t, err)
		require.Contains(t, err.Error(), "2026_12_31")
		require.Contains(t, err.Error(), "quote the value if text was intended")
		require.NotContains(t, err.Error(), "0o")
		require.Empty(t, warn.String())
	})

	t.Run("merge key refused", func(t *testing.T) {
		var dst sample
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("<<: {count: 1}\nlabel: ok\n"), "sample.yaml", &dst, &warn)
		require.Error(t, err)
		require.Contains(t, err.Error(), "merge key")
		require.Empty(t, warn.String())
	})

	t.Run("yaml11 bool into bool field refused with hint and no stderr warning", func(t *testing.T) {
		var dst sample
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("flag: yes\n"), "sample.yaml", &dst, &warn)
		require.Error(t, err)
		require.Contains(t, err.Error(), "expected bool, found string")
		require.Contains(t, err.Error(), `unquoted YAML 1.1 literal "yes"`)
		require.Empty(t, warn.String())
	})

	t.Run("yaml11 bool and sexagesimal into string field succeed with warning", func(t *testing.T) {
		var dst struct {
			Region string `yaml:"region"`
			Window string `yaml:"window"`
		}
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("region: no\nwindow: 1:30\n"), "sample.yaml", &dst, &warn)
		require.NoError(t, err)
		require.Equal(t, "no", dst.Region)
		require.Equal(t, "1:30", dst.Window)
		require.Contains(t, warn.String(), `sample.yaml:1:9: unquoted YAML 1.1 literal "no"`)
		require.Contains(t, warn.String(), `sample.yaml:2:9: unquoted YAML 1.1 literal "1:30"`)
	})
}

func TestCanFallbackToJSON_BlocksSecurityRefusals(t *testing.T) {
	type sample struct {
		A string `json:"a" yaml:"a"`
	}
	dupJSON := []byte(`{"a":"first","a":"second"}`)
	var s sample
	err := yamlcore.UnmarshalStrict(dupJSON, "", &s, nil)
	require.Error(t, err)
	require.False(t, yamlcore.CanFallbackToJSON(err, dupJSON), "duplicate-key JSON must never fall back")

	// A synthetic YAML syntax error on valid duplicate-free JSON is eligible, while
	// duplicate-key JSON is still blocked even if wrapped in a syntax error.
	validJSON := []byte(`{"a":"ok"}`)
	synErr := &yaml.Error{Kind: yaml.ErrorKindSyntax, Message: "synthetic syntax error"}
	require.True(t, yamlcore.CanFallbackToJSON(synErr, validJSON))
	require.False(t, yamlcore.CanFallbackToJSON(synErr, dupJSON))
	var fresh sample
	require.NoError(t, yamlcore.UnmarshalStrictJSON(validJSON, &fresh))
	require.Equal(t, "ok", fresh.A)
}
