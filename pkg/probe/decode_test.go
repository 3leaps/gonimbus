package probe_test

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/fulmenhq/gofulmen/schema"
	"github.com/santhosh-tekuri/jsonschema/v5"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/probe"
)

func loadProbeConfigSchemaValidators(t *testing.T) (*schema.Validator, *jsonschema.Schema) {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	schemaPath := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "schemas", "gonimbus", "v1.0.0", "probe-config.schema.json"))
	raw, err := os.ReadFile(schemaPath)
	require.NoError(t, err)
	v, err := schema.NewValidator(raw)
	require.NoError(t, err)

	c := jsonschema.NewCompiler()
	require.NoError(t, c.AddResource(schemaPath, bytes.NewReader(raw)))
	exactSchema, err := c.Compile(schemaPath)
	require.NoError(t, err)
	return v, exactSchema
}

func validateExactProbeSchemaJSON(t *testing.T, s *jsonschema.Schema, raw []byte) error {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc any
	require.NoError(t, dec.Decode(&doc))
	return s.Validate(doc)
}

func TestDecodeConfigBytes_StrictYAML12AndRFC8259Parity(t *testing.T) {
	t.Run("top_level_schema_field_accepted", func(t *testing.T) {
		input := []byte(`$schema: "https://schemas.3leaps.dev/gonimbus/v1.0.0/probe-config.schema.json"
extract:
  - name: doc_date
    type: regex
    pattern: "([0-9]{8})"
    group: 1
`)
		var warn bytes.Buffer
		cfg, err := probe.DecodeConfigBytes(input, "probe.yaml", &warn)
		require.NoError(t, err)
		require.NoError(t, cfg.Validate())
		require.Equal(t, "https://schemas.3leaps.dev/gonimbus/v1.0.0/probe-config.schema.json", cfg.Schema)
		require.Empty(t, warn.String())
	})

	t.Run("unknown_and_case_mismatched_fields_refused_in_YAML_and_JSON", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			path string
			raw  string
		}{
			{
				name: "unknown top-level key yaml",
				path: "probe.yaml",
				raw:  "unknown_key: 1\nextract:\n  - name: a\n    type: regex\n    pattern: x\n",
			},
			{
				name: "unknown nested key yaml",
				path: "probe.yaml",
				raw:  "read_strategy:\n  mode: until_resolved\n  max_byte: 64\nextract:\n  - name: a\n    type: regex\n    pattern: x\n",
			},
			{
				name: "unknown top-level key json",
				path: "probe.json",
				raw:  `{"unknown_key":1,"extract":[{"name":"a","type":"regex","pattern":"x"}]}`,
			},
			{
				name: "case-mismatched top-level key json",
				path: "probe.json",
				raw:  `{"QUARANTINE_PREFIX":"q/","extract":[{"name":"a","type":"regex","pattern":"x"}]}`,
			},
			{
				name: "case-mismatched nested key json",
				path: "probe.json",
				raw:  `{"extract":[{"NAME":"a","type":"regex","pattern":"x"}]}`,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := probe.DecodeConfigBytes([]byte(tc.raw), tc.path, &bytes.Buffer{})
				require.Error(t, err)
			})
		}
	})

	t.Run("positive_numeric_and_string_byte_counts_aligned_with_schema", func(t *testing.T) {
		validator, exactSchema := loadProbeConfigSchemaValidators(t)
		for _, jsonSample := range []struct {
			raw          string
			wantMax      string
			wantChunk    string
			exactFloat64 bool
		}{
			{`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":64,"chunk_bytes":16},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`, "64", "16", true},
			{`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":64.0,"chunk_bytes":16.0},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`, "64", "16", true},
			{`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":1e3,"chunk_bytes":6.4e1},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`, "1000", "64", true},
			{`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":9007199254740993.0,"chunk_bytes":64},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`, "9007199254740993", "64", true},
			{`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":9223372036854775807,"chunk_bytes":9223372036854775807.0},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`, "9223372036854775807", "9223372036854775807", false},
			{`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":"64KiB","chunk_bytes":"16KiB"},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`, "64KiB", "16KiB", true},
		} {
			require.NoError(t, validateExactProbeSchemaJSON(t, exactSchema, []byte(jsonSample.raw)), jsonSample.raw)
			if jsonSample.exactFloat64 {
				diags, err := validator.ValidateJSON([]byte(jsonSample.raw))
				require.NoError(t, err)
				require.Empty(t, diags, "schema must accept positive integer-valued and string byte counts: %s", jsonSample.raw)
			}

			cfg, err := probe.DecodeConfigBytes([]byte(jsonSample.raw), "probe.json", &bytes.Buffer{})
			require.NoError(t, err)
			require.Equal(t, jsonSample.wantMax, cfg.ReadStrategy.MaxBytes)
			require.Equal(t, jsonSample.wantChunk, cfg.ReadStrategy.ChunkBytes)
			require.NoError(t, cfg.Validate())
		}

		// Schema and decoder both reject integer/float byte counts above MaxInt64 (9223372036854775807).
		for _, overMaxJSON := range []string{
			`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":9223372036854775808},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`,
			`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":64,"chunk_bytes":9223372036854775808},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`,
			`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":99999999999999999999999},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`,
			`{"$schema":"gonimbus/v1.0.0/probe-config","read_strategy":{"mode":"until_resolved","max_bytes":1e30},"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}]}`,
		} {
			require.Error(t, validateExactProbeSchemaJSON(t, exactSchema, []byte(overMaxJSON)), overMaxJSON)
			diags, err := validator.ValidateJSON([]byte(overMaxJSON))
			require.NoError(t, err)
			require.NotEmpty(t, diags, "schema must reject byte counts above MaxInt64: %s", overMaxJSON)
			_, err = probe.DecodeConfigBytes([]byte(overMaxJSON), "probe.json", &bytes.Buffer{})
			require.Error(t, err, overMaxJSON)
		}

		for _, yamlSample := range []struct {
			raw       string
			wantMax   string
			wantChunk string
		}{
			{
				raw:       "read_strategy:\n  mode: until_resolved\n  max_bytes: 64\n  chunk_bytes: 16\nextract:\n  - name: a\n    type: regex\n    pattern: '(x)'\n    group: 1\n",
				wantMax:   "64",
				wantChunk: "16",
			},
			{
				raw:       "read_strategy:\n  mode: until_resolved\n  max_bytes: 64.0\n  chunk_bytes: 1.6e1\nextract:\n  - name: a\n    type: regex\n    pattern: '(x)'\n    group: 1\n",
				wantMax:   "64",
				wantChunk: "16",
			},
			{
				raw:       "read_strategy:\n  mode: until_resolved\n  max_bytes: &mb 9007199254740993.0\n  chunk_bytes: *mb\nextract:\n  - name: a\n    type: regex\n    pattern: '(x)'\n    group: 1\n",
				wantMax:   "9007199254740993",
				wantChunk: "9007199254740993",
			},
			{
				raw:       "read_strategy:\n  mode: until_resolved\n  max_bytes: !!float \"9007199254740993.0\"\n  chunk_bytes: !!float '6400e-2'\nextract:\n  - name: a\n    type: regex\n    pattern: '(x)'\n    group: 1\n",
				wantMax:   "9007199254740993",
				wantChunk: "64",
			},
			{
				raw:       "read_strategy:\n  mode: until_resolved\n  max_bytes: !!float \"64\\x2e0\"\n  chunk_bytes: !!float |- # block float\n    16.0\nextract:\n  - name: a\n    type: regex\n    pattern: '(x)'\n    group: 1\n",
				wantMax:   "64",
				wantChunk: "16",
			},
			{
				raw:       "read_strategy:\n  mode: until_resolved\n  max_bytes: !!float \"64\\\n    \\u002e0\"\n  chunk_bytes: !!float |2-\n    16.0\nextract:\n  - name: a\n    type: regex\n    pattern: '(x)'\n    group: 1\n",
				wantMax:   "64",
				wantChunk: "16",
			},
		} {
			cfg, err := probe.DecodeConfigBytes([]byte(yamlSample.raw), "probe.yaml", &bytes.Buffer{})
			require.NoError(t, err)
			require.Equal(t, yamlSample.wantMax, cfg.ReadStrategy.MaxBytes)
			require.Equal(t, yamlSample.wantChunk, cfg.ReadStrategy.ChunkBytes)
			require.NoError(t, cfg.Validate())
		}

		// Zero, negative, fractional, imprecise, huge-exponent, non-numeric, null, and overflow
		// counts fail closed at decode time even when read_strategy.mode is fixed_window.
		for _, bad := range []struct {
			path string
			raw  string
		}{
			{"probe.yaml", "read_strategy:\n  mode: fixed_window\n  max_bytes: 0\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: fixed_window\n  max_bytes: 0.0\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: fixed_window\n  max_bytes: -1\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: fixed_window\n  max_bytes: -1.0\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: fixed_window\n  chunk_bytes: 0\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.json", `{"read_strategy":{"mode":"fixed_window","max_bytes":0},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"fixed_window","max_bytes":0.0},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"fixed_window","max_bytes":-16},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"fixed_window","max_bytes":-16.0},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"fixed_window","chunk_bytes":0},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: 1.5\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: 64.00000000000000001\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: !!float \"64.00000000000000001\"\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: &bad !!float \"64.00000000000000001\"\n  chunk_bytes: *bad\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: !!float \"64\\x2e00000000000000001\"\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: 1e500000\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: .inf\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: .nan\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: 1e30\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: true\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes:\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.yaml", "read_strategy:\n  mode: until_resolved\n  max_bytes: 99999999999999999999999\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"probe.json", `{"read_strategy":{"mode":"until_resolved","max_bytes":1.5},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"until_resolved","max_bytes":64.00000000000000001},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"until_resolved","max_bytes":1e500000},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"until_resolved","max_bytes":1e30},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"until_resolved","max_bytes":null},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"probe.json", `{"read_strategy":{"mode":"until_resolved","max_bytes":99999999999999999999999},"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
		} {
			_, err := probe.DecodeConfigBytes([]byte(bad.raw), bad.path, &bytes.Buffer{})
			require.Error(t, err, bad.raw)
		}
	})

	t.Run("unquoted_ISO_dates_and_integer_args_in_derived_transforms", func(t *testing.T) {
		raw := []byte(`extract:
  - name: raw_day
    type: regex
    pattern: "([0-9]{4}-[0-9]{2}-[0-9]{2})"
    group: 1
derived:
  - name: year_part
    from: raw_day
    transform: substring
    args:
      start: 0
      end: 4
  - name: slash_day
    from: raw_day
    transform: format
    args:
      input_layout: 2006-01-02
      output_layout: "2006/01/02"
  - name: mapped_day
    from: raw_day
    transform: lookup
    args:
      match_mode: exact
      default: 2026-12-31
      table:
        - match: 2026-01-01
          value: 2026-01-02
`)
		var warn bytes.Buffer
		cfg, err := probe.DecodeConfigBytes(raw, "probe.yaml", &warn)
		require.NoError(t, err)
		require.NoError(t, cfg.Validate())
		require.Empty(t, warn.String())

		// Whole-number float literals (e.g. 0.0 / 4.0) into integer derived args fail closed
		// at the file-decoding boundary in both YAML & JSON.
		for _, floatArg := range []struct {
			path string
			raw  string
		}{
			{
				path: "probe.yaml",
				raw:  "extract:\n  - name: a\n    type: regex\n    pattern: (x)\n    group: 1\nderived:\n  - name: d\n    from: a\n    transform: pad\n    args:\n      width: 4.0\n",
			},
			{
				path: "probe.json",
				raw:  `{"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}],"derived":[{"name":"d","from":"a","transform":"pad","args":{"width":4.0}}]}`,
			},
			{
				path: "probe.yaml",
				raw:  "extract:\n  - name: a\n    type: regex\n    pattern: (x)\n    group: 1\nderived:\n  - name: d\n    from: a\n    transform: substring\n    args:\n      start: 0.0\n      end: 4\n",
			},
			{
				path: "probe.json",
				raw:  `{"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1}],"derived":[{"name":"d","from":"a","transform":"regex_capture","args":{"pattern":"(x)","group":1.0}}]}`,
			},
		} {
			_, err := probe.DecodeConfigBytes([]byte(floatArg.raw), floatArg.path, &bytes.Buffer{})
			require.ErrorContains(t, err, "must be an integer")
		}
	})

	t.Run("public_go_api_preserves_json_unmarshal_float64_derived_int_args", func(t *testing.T) {
		rawJSON := []byte(`{
			"extract": [
				{"name": "code", "type": "regex", "pattern": "^([A-Z0-9-]+)$", "group": 1}
			],
			"derived": [
				{"name": "prefix", "from": "code", "transform": "substring", "args": {"start": 0, "end": 3}},
				{"name": "digits", "from": "code", "transform": "regex_capture", "args": {"pattern": "-([0-9]+)$", "group": 1}},
				{"name": "padded", "from": "code", "transform": "pad", "args": {"width": 10, "char": "0", "side": "left"}}
			]
		}`)
		var cfg probe.Config
		require.NoError(t, json.Unmarshal(rawJSON, &cfg))
		// Confirm json.Unmarshal populated float64 values in Derived[].Args.
		require.IsType(t, float64(0), cfg.Derived[0].Args["start"])
		require.IsType(t, float64(0), cfg.Derived[1].Args["group"])
		require.IsType(t, float64(0), cfg.Derived[2].Args["width"])

		p, err := probe.New(cfg)
		require.NoError(t, err)
		res, err := p.Probe([]byte("ABC-42"))
		require.NoError(t, err)
		require.Equal(t, "ABC", res["prefix"])
		require.Equal(t, "42", res["digits"])
		require.Equal(t, "0000ABC-42", res["padded"])

		// Also support json.Number, float32, and uint in programmatic Go callers, while
		// rejecting fractional, non-finite, and out-of-range float64 values.
		progCfg := probe.Config{
			Extract: []probe.ExtractorConfig{{Name: "a", Type: "regex", Pattern: "^(.+)$", Group: 1}},
			Derived: []probe.DerivedConfig{
				{Name: "s", From: "a", Transform: probe.TransformSubstring, Args: map[string]any{"start": json.Number("0"), "end": float32(2)}},
				{Name: "p", From: "a", Transform: probe.TransformPad, Args: map[string]any{"width": uint(4)}},
			},
		}
		pProg, err := probe.New(progCfg)
		require.NoError(t, err)
		progRes, err := pProg.Probe([]byte("xy"))
		require.NoError(t, err)
		require.Equal(t, "xy", progRes["s"])
		require.Equal(t, "00xy", progRes["p"])

		for _, badVal := range []any{float64(1.5), math.NaN(), math.Inf(1), math.Inf(-1), math.Ldexp(1, 63)} {
			badCfg := probe.Config{
				Extract: []probe.ExtractorConfig{{Name: "a", Type: "regex", Pattern: "^(.+)$", Group: 1}},
				Derived: []probe.DerivedConfig{
					{Name: "p", From: "a", Transform: probe.TransformPad, Args: map[string]any{"width": badVal}},
				},
			}
			_, err := probe.New(badCfg)
			require.Error(t, err)
		}
	})

	t.Run("recursive_null_and_surrogate_and_yaml12_refusals", func(t *testing.T) {
		var warn bytes.Buffer
		cfg, err := probe.DecodeConfigBytes([]byte("quarantine_prefix: off\nextract:\n  - name: a\n    type: regex\n    pattern: '(1:30)'\n    group: 1\n    required: true\n    on_missing: quarantine\n"), "probe.yaml", &warn)
		require.NoError(t, err)
		require.Empty(t, warn.String(), "warnings must remain buffered until Validate succeeds")
		require.NoError(t, cfg.Validate())
		require.Equal(t, "off", cfg.QuarantinePrefix)
		require.Contains(t, warn.String(), `unquoted YAML 1.1 literal "off"`)

		// Semantic Validate failure suppresses buffered YAML 1.1 warnings.
		var suppressedWarn bytes.Buffer
		invalidCfg, err := probe.DecodeConfigBytes([]byte("quarantine_prefix: off\nextract:\n  - name: a\n    type: regex\n    pattern: '['\n"), "probe.yaml", &suppressedWarn)
		require.NoError(t, err)
		require.Error(t, invalidCfg.Validate())
		require.Empty(t, suppressedWarn.String())

		refusals := []struct {
			name string
			path string
			raw  string
		}{
			{"merge_key", "probe.yaml", "base: &b\n  quarantine_prefix: q/\n<<: *b\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"legacy_octal", "probe.yaml", "extract:\n  - name: a\n    type: regex\n    pattern: (x)\n    group: 0755\n"},
			{"underscore_in_string", "probe.yaml", "quarantine_prefix: 2026_12_31\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"yaml11_bool_in_bool", "probe.yaml", "extract:\n  - name: a\n    type: regex\n    pattern: x\n    required: yes\n"},
			{"duplicate_key_yaml", "probe.yaml", "quarantine_prefix: a/\nquarantine_prefix: b/\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"duplicate_key_json", "probe.json", `{"quarantine_prefix":"a/","quarantine_prefix":"b/","extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"unquoted_int_in_string", "probe.yaml", "quarantine_prefix: 20261231\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"unquoted_int_in_string_slice", "probe.yaml", "extract:\n  - name: a\n    type: xml_xpath\n    xpath_priority: [//a, 1]\n"},
			{"empty_null_into_string", "probe.yaml", "quarantine_prefix:\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"empty_null_into_struct", "probe.yaml", "read_strategy:\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
			{"empty_null_into_extract_slice_yaml", "probe.yaml", "extract:\n"},
			{"empty_null_into_derived_slice_yaml", "probe.yaml", "extract:\n  - name: a\n    type: regex\n    pattern: x\nderived:\n"},
			{"explicit_null_xpath_priority_yaml", "probe.yaml", "extract:\n  - name: a\n    type: xml_xpath\n    xpath: //a\n    xpath_priority: null\n"},
			{"explicit_null_derived_args_yaml", "probe.yaml", "extract:\n  - name: a\n    type: regex\n    pattern: x\nderived:\n  - name: d\n    from: a\n    transform: lowercase\n    args: null\n"},
			{"nested_null_group_json", "probe.json", `{"extract":[{"name":"a","type":"regex","pattern":"(x)","group":null}]}`},
			{"nested_null_has_header_json", "probe.json", `{"extract":[{"name":"a","type":"delimited","column":"c","has_header":null}]}`},
			{"unpaired_surrogate_json", "probe.json", `{"quarantine_prefix":"bad-\uD800","extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"bom_json_with_json_ext", "probe.json", "\xef\xbb\xbf" + `{"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"bom_json_with_yaml_ext", "probe.yaml", "\xef\xbb\xbf" + `{"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"bom_json_extensionless", "", "\xef\xbb\xbf" + `{"extract":[{"name":"a","type":"regex","pattern":"x"}]}`},
			{"deep_nesting_json", "probe.json", strings.Repeat("[", 130) + strings.Repeat("]", 130)},
			{"empty_file", "probe.yaml", ""},
			{"comment_only", "probe.yaml", "# only a comment\n"},
			{"multiple_documents", "probe.yaml", "extract:\n  - name: a\n    type: regex\n    pattern: x\n---\nextract:\n  - name: b\n    type: regex\n    pattern: y\n"},
			{"float_into_int_yaml", "probe.yaml", "extract:\n  - name: a\n    type: regex\n    pattern: (x)\n    group: 1.0\n"},
			{"float_into_int_json", "probe.json", `{"extract":[{"name":"a","type":"regex","pattern":"(x)","group":1.0}]}`},
			{"int64_overflow", "probe.yaml", "extract:\n  - name: a\n    type: regex\n    pattern: (x)\n    group: 99999999999999999999999\n"},
			{"custom_tag", "probe.yaml", "quarantine_prefix: !custom foo\nextract:\n  - name: a\n    type: regex\n    pattern: x\n"},
		}
		for _, tc := range refusals {
			t.Run(tc.name, func(t *testing.T) {
				_, err := probe.DecodeConfigBytes([]byte(tc.raw), tc.path, &bytes.Buffer{})
				require.Error(t, err)
			})
		}
	})

	t.Run("alias_expansion_budget_refused", func(t *testing.T) {
		raw := []byte(`extract:
  - name: a
    type: xml_xpath
    xpath_priority: &l0 ["//a","//b","//c","//d","//e","//f","//g","//h","//i","//j"]
`)
		_, err := probe.DecodeConfigBytes(raw, "probe.yaml", &bytes.Buffer{})
		require.NoError(t, err)

		var b strings.Builder
		b.WriteString("extract:\n  - name: a\n    type: regex\n    pattern: x\nderived:\n  - name: d\n    from: a\n    transform: lowercase\n    args:\n")
		b.WriteString("      l0: &l0 [1,2,3,4,5,6,7,8,9,10]\n")
		b.WriteString("      l1: &l1 [*l0,*l0,*l0,*l0,*l0,*l0,*l0,*l0,*l0,*l0]\n")
		b.WriteString("      l2: &l2 [*l1,*l1,*l1,*l1,*l1,*l1,*l1,*l1,*l1,*l1]\n")
		b.WriteString("      l3: &l3 [*l2,*l2,*l2,*l2,*l2,*l2,*l2,*l2,*l2,*l2]\n")
		b.WriteString("      l4: &l4 [*l3,*l3,*l3,*l3,*l3,*l3,*l3,*l3,*l3,*l3]\n")
		b.WriteString("      l5: [*l4,*l4]\n")
		_, err = probe.DecodeConfigBytes([]byte(b.String()), "probe.yaml", &bytes.Buffer{})
		require.Error(t, err)
	})
}
