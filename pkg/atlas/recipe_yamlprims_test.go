package atlas

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadRecipeFromBytes_StrictYAML12AndRFC8259Parity(t *testing.T) {
	validYAML := `$schema: "https://schemas.3leaps.dev/gonimbus/v1.0.0/atlas-recipe.schema.json"
version: "1.0"
hash: sha256
coverage: scoped
dimensions:
  - name: day
    kind: temporal-day
    extractor:
      type: regex
      pattern: "([0-9]{4}-[0-9]{2}-[0-9]{2})"
      group: 1
shard_by:
  - day
`
	r, err := loadRecipeFromBytesWithWarnings([]byte(validYAML), "recipe.yaml", &bytes.Buffer{})
	require.NoError(t, err)
	require.Equal(t, "1.0", r.Version)

	t.Run("yaml11_string_warning_emitted_only_after_semantic_validation_succeeds", func(t *testing.T) {
		var warn bytes.Buffer
		withWarn := `version: "1.0"
dimensions:
  - name: flag_dim
    kind: categorical
    from: no
    extractor:
      type: regex
      pattern: "(x)"
      group: 1
shard_by:
  - flag_dim
`
		got, err := loadRecipeFromBytesWithWarnings([]byte(withWarn), "recipe.yaml", &warn)
		require.NoError(t, err)
		require.Equal(t, "no", got.Dimensions[0].From)
		require.Contains(t, warn.String(), `unquoted YAML 1.1 literal "no"`)

		// Semantic validation failure suppresses pending YAML 1.1 warnings.
		warn.Reset()
		invalidSemantic := strings.Replace(withWarn, "shard_by:\n  - flag_dim", "shard_by:\n  - unknown_dim", 1)
		_, err = loadRecipeFromBytesWithWarnings([]byte(invalidSemantic), "recipe.yaml", &warn)
		require.Error(t, err)
		require.Empty(t, warn.String())
	})

	refusals := []struct {
		name string
		path string
		raw  string
	}{
		{"unknown_key_yaml", "recipe.yaml", validYAML + "extra_field: true\n"},
		{"unknown_key_json", "recipe.json", `{"version":"1.0","extra":1,"dimensions":[{"name":"d","kind":"categorical","extractor":{"type":"regex","pattern":"(x)","group":1}}],"shard_by":["d"]}`},
		{"case_mismatched_key_json", "recipe.json", `{"version":"1.0","COVERAGE":"full","dimensions":[{"name":"d","kind":"categorical","extractor":{"type":"regex","pattern":"(x)","group":1}}],"shard_by":["d"]}`},
		{"nested_null_extractor_json", "recipe.json", `{"version":"1.0","dimensions":[{"name":"d","kind":"categorical","extractor":null}],"shard_by":["d"]}`},
		{"nested_null_classification_json", "recipe.json", `{"version":"1.0","dimensions":[{"name":"d","kind":"categorical","classification":null,"extractor":{"type":"regex","pattern":"(x)","group":1}}],"shard_by":["d"]}`},
		{"null_system_fields_yaml", "recipe.yaml", validYAML + "system_fields:\n"},
		{"unpaired_surrogate_json", "recipe.json", `{"version":"1.0","dimensions":[{"name":"d","kind":"categorical","from":"bad-\uD83D","extractor":{"type":"regex","pattern":"(x)","group":1}}],"shard_by":["d"]}`},
		{"bom_json_with_json_ext", "recipe.json", "\xef\xbb\xbf" + `{"version":"1.0","dimensions":[{"name":"d","kind":"categorical","extractor":{"type":"regex","pattern":"(x)","group":1}}],"shard_by":["d"]}`},
		{"bom_json_with_yaml_ext", "recipe.yaml", "\xef\xbb\xbf" + `{"version":"1.0","dimensions":[{"name":"d","kind":"categorical","extractor":{"type":"regex","pattern":"(x)","group":1}}],"shard_by":["d"]}`},
		{"bom_json_extensionless", "", "\xef\xbb\xbf" + `{"version":"1.0","dimensions":[{"name":"d","kind":"categorical","extractor":{"type":"regex","pattern":"(x)","group":1}}],"shard_by":["d"]}`},
		{"xpath_priority_unsupported_in_atlas", "recipe.yaml", "version: \"1.0\"\ndimensions:\n  - name: d\n    kind: categorical\n    extractor:\n      type: xml_xpath\n      xpath_priority: ['//a', '//b']\nshard_by: [d]\n"},
		{"unquoted_float_version_in_string", "recipe.yaml", "version: 1.0\ndimensions:\n  - name: d\n    kind: categorical\n    extractor:\n      type: regex\n      pattern: '(x)'\n      group: 1\nshard_by: [d]\n"},
		{"empty_null_in_string", "recipe.yaml", "coverage:\ndimensions:\n  - name: d\n    kind: categorical\n    extractor:\n      type: regex\n      pattern: '(x)'\n      group: 1\nshard_by: [d]\n"},
		{"comment_only", "recipe.yaml", "# empty recipe\n"},
		{"multi_document", "recipe.yaml", validYAML + "---\n" + validYAML},
		{"merge_key", "recipe.yaml", "<<: {coverage: full}\n" + validYAML},
		{"legacy_octal", "recipe.yaml", "dimensions:\n  - name: d\n    kind: categorical\n    extractor:\n      type: regex\n      pattern: '(x)'\n      group: 010\nshard_by: [d]\n"},
		{"duplicate_key", "recipe.yaml", "coverage: full\n" + validYAML},
		{"custom_tag", "recipe.yaml", "coverage: !tag scoped\n" + validYAML},
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadRecipeFromBytesWithWarnings([]byte(tc.raw), tc.path, &bytes.Buffer{})
			require.Error(t, err)
		})
	}
}
