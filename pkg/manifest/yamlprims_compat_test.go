package manifest

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/internal/yamlcore"
)

func TestManifestYAMLPrims_CompatibilityAndStrictness(t *testing.T) {
	t.Run("unquoted_ISO_dates_in_index_scope_and_job_filters_decode_as_strings", func(t *testing.T) {
		idxYAML := []byte(`version: "1.0"
connection:
  provider: s3
  bucket: demo-bucket
  base_uri: "s3://demo-bucket/data/"
build:
  scope:
    type: date_partitions
    date:
      segment_index: 0
      format: "2006-01-02"
      range:
        after: 2026-12-31
        before: 2027-01-01
  match:
    filters:
      modified:
        after: 2026-12-31T10:00:00Z
        before: 2027-01-01T00:00:00Z
`)
		idx, err := loadIndexManifestFromBytesWithWarnings(idxYAML, "index.yaml", &bytes.Buffer{})
		require.NoError(t, err)
		require.Equal(t, "2006-01-02", idx.Build.Scope.Date.Format)
		require.Equal(t, "2026-12-31", idx.Build.Scope.Date.Range.After)
		require.Equal(t, "2027-01-01", idx.Build.Scope.Date.Range.Before)
		require.Equal(t, "2026-12-31T10:00:00Z", idx.Build.Match.Filters.Modified.After)

		jobYAML := []byte(`version: "1.0"
connection:
  provider: s3
  bucket: demo-bucket
match:
  includes: ["**"]
  filters:
    modified:
      after: 2026-12-31
      before: 2027-01-01
`)
		job, err := loadFromBytesWithWarnings(jobYAML, "job.yaml", &bytes.Buffer{})
		require.NoError(t, err)
		require.Equal(t, "2026-12-31", job.Match.Filters.Modified.After)
		require.Equal(t, "2027-01-01", job.Match.Filters.Modified.Before)
	})

	t.Run("yaml11_string_warning_on_yaml_manifest_and_silent_on_json", func(t *testing.T) {
		var warn bytes.Buffer
		jobYAML := []byte(`version: "1.0"
connection:
  provider: s3
  bucket: demo-bucket
  region: no
match:
  includes: ["**"]
`)
		m, err := loadFromBytesWithWarnings(jobYAML, "job.yaml", &warn)
		require.NoError(t, err)
		require.Equal(t, "no", m.Connection.Region)
		require.Contains(t, warn.String(), `unquoted YAML 1.1 literal "no"`)

		warn.Reset()
		jobJSON := []byte(`{"version":"1.0","connection":{"provider":"s3","bucket":"demo-bucket","region":"no"},"match":{"includes":["**"]}}`)
		mj, err := loadFromBytesWithWarnings(jobJSON, "job.json", &warn)
		require.NoError(t, err)
		require.Equal(t, "no", mj.Connection.Region)
		require.Empty(t, warn.String())

		// Post-schema semantic failure (relative connection.base_dir for provider=file) suppresses warnings.
		warn.Reset()
		invalidSemantics := []byte("version: \"1.0\"\nconnection:\n  provider: file\n  base_dir: relative/path\n  region: no\nmatch:\n  includes: [\"**\"]\n")
		_, err = loadFromBytesWithWarnings(invalidSemantics, "job.yaml", &warn)
		require.Error(t, err)
		require.Empty(t, warn.String())
	})

	t.Run("path_matched_yaml11_hint_on_boolean_schema_failure", func(t *testing.T) {
		var warn bytes.Buffer
		jobYAML := []byte(`version: "1.0"
connection:
  provider: s3
  bucket: demo-bucket
  region: no
match:
  includes: ["**"]
  include_hidden: yes
`)
		_, err := loadFromBytesWithWarnings(jobYAML, "job.yaml", &warn)
		require.Error(t, err)
		require.Contains(t, err.Error(), `unquoted YAML 1.1 literal "yes"`)
		require.NotContains(t, err.Error(), `unquoted YAML 1.1 literal "no"`)
		require.Empty(t, warn.String())
	})

	t.Run("extensionless_and_json_manifests_enforce_duplicates_surrogates_and_depth_caps", func(t *testing.T) {
		dupJSON := []byte(`{
  "version": "1.0",
  "version": "1.0",
  "source": {"provider": "s3", "bucket": "src"},
  "target": {"provider": "s3", "bucket": "dst"},
  "match": {"includes": ["**"]},
  "transfer": {"mode": "copy"}
}`)
		_, err := loadTransferFromBytesWithWarnings(dupJSON, "", &bytes.Buffer{})
		require.Error(t, err, "extensionless duplicate-key JSON must fail closed")
		_, err = loadTransferFromBytesWithWarnings(dupJSON, "transfer.json", &bytes.Buffer{})
		require.Error(t, err, "explicit .json duplicate-key manifest must fail closed")

		escapedDupJSON := []byte(`{
  "version": "1.0",
  "\u0076ersion": "1.0",
  "connection": {"provider": "s3", "bucket": "demo"},
  "match": {"includes": ["**"]}
}`)
		_, err = loadFromBytesWithWarnings(escapedDupJSON, "job.json", &bytes.Buffer{})
		require.Error(t, err)

		unpairedSurrogateJSON := []byte(`{
  "version": "1.0",
  "connection": {"provider": "s3", "bucket": "demo", "region": "bad-\uD83D"},
  "match": {"includes": ["**"]}
}`)
		_, err = loadFromBytesWithWarnings(unpairedSurrogateJSON, "job.json", &bytes.Buffer{})
		require.Error(t, err)
		_, err = loadFromBytesWithWarnings(unpairedSurrogateJSON, "", &bytes.Buffer{})
		require.Error(t, err)

		deepJSON := []byte(strings.Repeat("[", 130) + strings.Repeat("]", 130))
		_, err = loadFromBytesWithWarnings(deepJSON, "job.json", &bytes.Buffer{})
		require.Error(t, err)
		_, err = loadIndexManifestFromBytesWithWarnings(deepJSON, "index.json", &bytes.Buffer{})
		require.Error(t, err)

		// Valid paired-surrogate JSON succeeds both extensionless and with .json.
		surrogateJSON := []byte(`{
  "version": "1.0",
  "source": {"provider": "s3", "bucket": "src", "region": "emoji-\uD83D\uDE00"},
  "target": {"provider": "s3", "bucket": "dst"},
  "match": {"includes": ["**"]},
  "transfer": {"mode": "copy"}
}`)
		tm, err := loadTransferFromBytesWithWarnings(surrogateJSON, "", &bytes.Buffer{})
		require.NoError(t, err)
		require.Equal(t, "emoji-😀", tm.Source.Region)

		tmJSON, err := loadTransferFromBytesWithWarnings(surrogateJSON, "transfer.json", &bytes.Buffer{})
		require.NoError(t, err)
		require.Equal(t, "emoji-😀", tmJSON.Source.Region)

		// UTF-8 BOM-prefixed JSON is refused consistently on both .json and extensionless paths.
		bomJobJSON := append([]byte{0xEF, 0xBB, 0xBF}, []byte(`{"version":"1.0","connection":{"provider":"s3","bucket":"demo"},"match":{"includes":["**"]}}`)...)
		_, err = loadFromBytesWithWarnings(bomJobJSON, "job.json", &bytes.Buffer{})
		require.ErrorContains(t, err, "UTF-8 BOM")
		_, err = loadFromBytesWithWarnings(bomJobJSON, "", &bytes.Buffer{})
		require.ErrorContains(t, err, "UTF-8 BOM")

		bomTransferJSON := append([]byte{0xEF, 0xBB, 0xBF}, surrogateJSON...)
		_, err = loadTransferFromBytesWithWarnings(bomTransferJSON, "", &bytes.Buffer{})
		require.ErrorContains(t, err, "UTF-8 BOM")

		bomIndexJSON := append([]byte{0xEF, 0xBB, 0xBF}, []byte(`{"version":"1.0","connection":{"provider":"s3","bucket":"demo","base_uri":"s3://demo/data/"}}`)...)
		_, err = loadIndexManifestFromBytesWithWarnings(bomIndexJSON, "", &bytes.Buffer{})
		require.ErrorContains(t, err, "UTF-8 BOM")

		// RFC 7493 I-JSON noncharacter parity: \uFFFF and \uFDD0 refused in JSON manifests just as in YAML manifests.
		noncharJobJSON := []byte(`{"version":"1.0","connection":{"provider":"s3","bucket":"demo","region":"bad-\uFFFF"},"match":{"includes":["**"]}}`)
		_, err = loadFromBytesWithWarnings(noncharJobJSON, "job.json", &bytes.Buffer{})
		require.ErrorContains(t, err, "noncharacter")
		_, err = loadFromBytesWithWarnings(noncharJobJSON, "", &bytes.Buffer{})
		require.Error(t, err)

		noncharIndexJSON := []byte(`{"version":"1.0","connection":{"provider":"s3","bucket":"demo","base_uri":"s3://demo/data/","region":"bad-\uFFFF"}}`)
		_, err = loadIndexManifestFromBytesWithWarnings(noncharIndexJSON, "index.json", &bytes.Buffer{})
		require.ErrorContains(t, err, "noncharacter")

		noncharTransferJSON := []byte(`{"version":"1.0","source":{"provider":"s3","bucket":"src","region":"bad-\uFDD0"},"target":{"provider":"s3","bucket":"dst"},"match":{"includes":["**"]},"transfer":{"mode":"copy"}}`)
		_, err = loadTransferFromBytesWithWarnings(noncharTransferJSON, "transfer.json", &bytes.Buffer{})
		require.ErrorContains(t, err, "noncharacter")
	})

	t.Run("oversize_manifest_files_readers_and_bytes_refused_with_ErrInputTooLarge", func(t *testing.T) {
		maxBytes := yamlcore.StrictOptions().Limits.MaxInputBytes
		oversize := bytes.Repeat([]byte(" "), maxBytes+1)

		_, err := LoadFromReader(bytes.NewReader(oversize), "job.yaml")
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)
		_, err = LoadFromBytes(oversize, "job.yaml")
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)
		_, err = LoadIndexManifestFromBytes(oversize, "index.yaml")
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)
		_, err = LoadTransferFromBytes(oversize, "transfer.yaml")
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)

		jobPath := filepath.Join(t.TempDir(), "oversize.yaml")
		require.NoError(t, os.WriteFile(jobPath, oversize, 0o600))
		_, err = Load(jobPath)
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)
		_, err = LoadIndexManifest(jobPath)
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)
		_, err = LoadTransfer(jobPath)
		require.ErrorIs(t, err, yamlcore.ErrInputTooLarge)
	})

	t.Run("strict_yaml12_core_manifest_refusals", func(t *testing.T) {
		base := `version: "1.0"
connection:
  provider: s3
  bucket: demo-bucket
`
		cases := []struct {
			name string
			raw  string
		}{
			{"merge_key", "defaults: &d\n  region: us-east-1\n" + base + "  <<: *d\nmatch:\n  includes: ['**']\n"},
			{"legacy_octal", base + "match:\n  includes: ['**']\ncrawl:\n  concurrency: 010\n"},
			{"underscore_in_string", base + "  profile: 2026_12_31\nmatch:\n  includes: ['**']\n"},
			{"yaml11_bool_in_bool", base + "match:\n  includes: ['**']\n  include_hidden: yes\n"},
			{"unquoted_float_version", strings.Replace(base, `"1.0"`, `1.0`, 1) + "match:\n  includes: ['**']\n"},
			{"empty_null_string", base + "  profile:\nmatch:\n  includes: ['**']\n"},
			{"comment_only", "# comment only\n"},
			{"multiple_documents", base + "match:\n  includes: ['**']\n---\n" + base + "match:\n  includes: ['**']\n"},
			{"float_into_int", base + "match:\n  includes: ['**']\ncrawl:\n  concurrency: 4.0\n"},
			{"int64_overflow", base + "match:\n  includes: ['**']\ncrawl:\n  concurrency: 99999999999999999999999\n"},
			{"custom_tag", base + "  region: !custom us-east-1\nmatch:\n  includes: ['**']\n"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := loadFromBytesWithWarnings([]byte(tc.raw), "job.yaml", &bytes.Buffer{})
				require.Error(t, err)
			})
		}
	})
}
