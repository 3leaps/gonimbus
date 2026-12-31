package yamlcore_test

import (
	"bytes"
	"fmt"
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

func TestYAML11LintPolicy_RefusalsWarningsTruncationAndSignedOctal(t *testing.T) {
	type sample struct {
		Count int    `yaml:"count,omitempty"`
		Flag  bool   `yaml:"flag,omitempty"`
		Label string `yaml:"label,omitempty"`
	}

	t.Run("unsigned legacy octal refused with 0o and decimal guidance", func(t *testing.T) {
		var dst sample
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("count: 0755\n"), "sample.yaml", &dst, &warn)
		require.Error(t, err)
		require.Contains(t, err.Error(), `"0o755"`)
		require.Contains(t, err.Error(), `"755"`)
		require.Empty(t, warn.String())
	})

	t.Run("signed legacy octal refused without invalid signed 0o syntax", func(t *testing.T) {
		var dst sample
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("count: -0755\n"), "sample.yaml", &dst, &warn)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "-0o")
		require.Contains(t, err.Error(), `"-493"`)
		require.Contains(t, err.Error(), `"-755"`)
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

	t.Run("yaml11 bool into bool field refused with path-matched hint and no stderr warning", func(t *testing.T) {
		var dst sample
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("label: no\nflag: yes\n"), "sample.yaml", &dst, &warn)
		require.Error(t, err)
		require.Contains(t, err.Error(), "expected bool, found string")
		require.Contains(t, err.Error(), `unquoted YAML 1.1 literal "yes"`)
		require.NotContains(t, err.Error(), `unquoted YAML 1.1 literal "no"`)
		require.Empty(t, warn.String())
	})

	t.Run("unrelated type mismatch does not misattribute pending yaml11 warning", func(t *testing.T) {
		var dst sample
		var warn bytes.Buffer
		err := yamlcore.UnmarshalStrict([]byte("label: no\ncount: not_an_int\n"), "sample.yaml", &dst, &warn)
		require.Error(t, err)
		require.NotContains(t, err.Error(), `unquoted YAML 1.1 literal "no"`)
		require.Empty(t, warn.String())
	})

	t.Run("truncated warning stream fails closed so trailing octal cannot bypass lint", func(t *testing.T) {
		maxWarn := yamlcore.StrictOptions().Limits.MaxWarnings
		var b strings.Builder
		b.WriteString("items:\n")
		for i := 0; i < maxWarn+10; i++ {
			b.WriteString("  - no\n")
		}
		b.WriteString("count: 0755\n")

		var dst struct {
			Items []string `yaml:"items"`
			Count int      `yaml:"count"`
		}
		err := yamlcore.UnmarshalStrict([]byte(b.String()), "truncated.yaml", &dst, &bytes.Buffer{})
		require.Error(t, err)
		var refusal *yamlcore.LintRefusalError
		require.ErrorAs(t, err, &refusal)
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

func TestReadBoundedAndStrictRFC8259JSON_SecurityInvariants(t *testing.T) {
	t.Run("ReadBounded and ReadFileBounded refuse inputs over MaxInputBytes", func(t *testing.T) {
		maxBytes := yamlcore.StrictOptions().Limits.MaxInputBytes
		oversize := bytes.Repeat([]byte("a"), maxBytes+1)

		_, err := yamlcore.ReadBounded(bytes.NewReader(oversize))
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)

		tmpPath := filepath.Join(t.TempDir(), "oversize.yaml")
		require.NoError(t, os.WriteFile(tmpPath, oversize, 0o600))
		_, err = yamlcore.ReadFileBounded(tmpPath)
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)
	})

	t.Run("iterative depth cap blocks deep nesting without recursion", func(t *testing.T) {
		maxDepth := yamlcore.StrictOptions().Limits.MaxDepth
		deepArrays := strings.Repeat("[", maxDepth+1) + strings.Repeat("]", maxDepth+1)
		err := yamlcore.ValidateStrictRFC8259JSON([]byte(deepArrays), false)
		require.ErrorContains(t, err, "exceeds max_depth")

		// Massive unclosed bracket prefix fails immediately at depth 129 without stack growth.
		unclosed := bytes.Repeat([]byte("["), 200_000)
		err = yamlcore.ValidateStrictRFC8259JSON(unclosed, false)
		require.ErrorContains(t, err, "exceeds max_depth")
	})

	t.Run("duplicate JSON keys including unicode escapes are refused", func(t *testing.T) {
		type sample struct {
			A     string `yaml:"a,omitempty"`
			Emoji string `yaml:"😀,omitempty"`
		}
		for _, raw := range []string{
			`{"a":"first","a":"second"}`,
			`{"a":"first","\u0061":"second"}`,
			`{"😀":"first","\uD83D\uDE00":"second"}`,
		} {
			var dst sample
			err := yamlcore.UnmarshalStrictJSON([]byte(raw), "sample.json", &dst, false)
			require.ErrorContains(t, err, "duplicate JSON object key", raw)
		}
	})

	t.Run("unpaired UTF-16 surrogates refused while valid surrogate pairs round-trip", func(t *testing.T) {
		type sample struct {
			S string `yaml:"s"`
		}
		for _, bad := range []string{
			`{"s":"\uD83D"}`,
			`{"s":"\uDE00"}`,
			`{"s":"\uD83D\u0041"}`,
			`{"s":"\\uD83D\uDE00"}`,
		} {
			var dst sample
			err := yamlcore.UnmarshalStrictJSON([]byte(bad), "bad.json", &dst, false)
			require.ErrorContains(t, err, "surrogate", bad)
		}

		var okDst sample
		err := yamlcore.UnmarshalStrictJSON([]byte(`{"s":"prefix-\uD83D\uDE00-suffix"}`), "ok.json", &okDst, true)
		require.NoError(t, err)
		require.Equal(t, "prefix-😀-suffix", okDst.S)
		require.False(t, strings.ContainsRune(okDst.S, '\uFFFD'))

		// Raw RFC 8259 scalars outside YAML c-printable (U+007F, C1 U+0080, U+FFFE, U+FFFF)
		// decode identically to their \uXXXX escaped forms under UnmarshalStrictJSON.
		rawNonYAML := []byte("{\"s\":\"del-\x7f-c1-\u0080-nonchar-\ufffe\uffff\"}")
		var rawDst sample
		require.NoError(t, yamlcore.UnmarshalStrictJSON(rawNonYAML, "raw.json", &rawDst, true))
		require.Equal(t, "del-\x7f-c1-\u0080-nonchar-\ufffe\uffff", rawDst.S)

		// NormalizeStrictIJSON refuses Unicode noncharacters (both raw and \u-escaped).
		for _, noncharJSON := range [][]byte{
			[]byte(`{"s":"bad-\uFFFF"}`),
			[]byte(`{"s":"bad-\uFDD0"}`),
			[]byte(`{"s":"bad-\uD83F\uDFFE"}`),
			[]byte("{\"s\":\"bad-\uffff\"}"),
		} {
			_, err := yamlcore.NormalizeStrictIJSON(noncharJSON, false)
			require.ErrorContains(t, err, "noncharacter")
		}
	})

	t.Run("exact-case struct matching and disallowNull enforcement on JSON", func(t *testing.T) {
		type inner struct {
			Count int `yaml:"count"`
		}
		type sample struct {
			Name  string `yaml:"name"`
			Inner inner  `yaml:"inner"`
		}

		var dst sample
		err := yamlcore.UnmarshalStrictJSON([]byte(`{"NAME":"wrong-case","inner":{"count":1}}`), "case.json", &dst, true)
		require.Error(t, err, "case-mismatched JSON keys must be rejected")

		err = yamlcore.UnmarshalStrictJSON([]byte(`{"name":"ok","inner":null}`), "null.json", &dst, true)
		require.ErrorContains(t, err, "null")

		err = yamlcore.UnmarshalStrictJSON([]byte(fmt.Sprintf(`{"name":"ok","inner":{"count":%d}}`, 1)), "valid.json", &dst, true)
		require.NoError(t, err)
		require.Equal(t, "ok", dst.Name)
		require.Equal(t, 1, dst.Inner.Count)
	})
}
