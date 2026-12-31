package manifest

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestManifestYAMLPrims_BehaviourTableCoverage(t *testing.T) {
	t.Run("Row13_unquoted_ISO_dates_in_index_scope_and_job_filters", func(t *testing.T) {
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
		idx, err := LoadIndexManifestFromBytes(idxYAML, "index.yaml")
		require.NoError(t, err)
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
		job, err := LoadFromBytes(jobYAML, "job.yaml")
		require.NoError(t, err)
		require.Equal(t, "2026-12-31", job.Match.Filters.Modified.After)
		require.Equal(t, "2027-01-01", job.Match.Filters.Modified.Before)
	})

	t.Run("Row8_yaml11_string_warning_on_manifest_and_silent_on_json", func(t *testing.T) {
		var warn bytes.Buffer
		prev := manifestWarningWriter
		manifestWarningWriter = &warn
		t.Cleanup(func() { manifestWarningWriter = prev })

		jobYAML := []byte(`version: "1.0"
connection:
  provider: s3
  bucket: demo-bucket
  region: no
match:
  includes: ["**"]
`)
		m, err := LoadFromBytes(jobYAML, "job.yaml")
		require.NoError(t, err)
		require.Equal(t, "no", m.Connection.Region)
		require.Contains(t, warn.String(), `unquoted YAML 1.1 literal "no"`)

		warn.Reset()
		jobJSON := []byte(`{"version":"1.0","connection":{"provider":"s3","bucket":"demo-bucket","region":"no"},"match":{"includes":["**"]}}`)
		mj, err := LoadFromBytes(jobJSON, "job.json")
		require.NoError(t, err)
		require.Equal(t, "no", mj.Connection.Region)
		require.Empty(t, warn.String())
	})

	t.Run("Row9_extensionless_transfer_never_bypasses_duplicate_key_or_budget_refusals", func(t *testing.T) {
		dupJSON := []byte(`{
  "version": "1.0",
  "version": "1.0",
  "source": {"provider": "s3", "bucket": "src"},
  "target": {"provider": "s3", "bucket": "dst"},
  "match": {"includes": ["**"]},
  "transfer": {"mode": "copy"}
}`)
		_, err := LoadTransferFromBytes(dupJSON, "")
		require.Error(t, err, "extensionless duplicate-key JSON must not bypass YAML duplicate-key refusal via JSON fallback")

		dupYAML := []byte(`version: "1.0"
source:
  provider: s3
  bucket: src
  bucket: src2
target:
  provider: s3
  bucket: dst
match:
  includes: ["**"]
transfer:
  mode: copy
`)
		_, err = LoadTransferFromBytes(dupYAML, "")
		require.Error(t, err)

		// Valid duplicate-free extensionless JSON succeeds cleanly on a fresh target.
		surrogateJSON := []byte(`{
  "version": "1.0",
  "source": {"provider": "s3", "bucket": "src", "region": "emoji-\uD83D\uDE00"},
  "target": {"provider": "s3", "bucket": "dst"},
  "match": {"includes": ["**"]},
  "transfer": {"mode": "copy"}
}`)
		tm, err := LoadTransferFromBytes(surrogateJSON, "")
		require.NoError(t, err)
		require.Equal(t, "emoji-😀", tm.Source.Region)
	})

	t.Run("Rows5_6_7_14_15_16_17_18_manifest_refusals", func(t *testing.T) {
		base := `version: "1.0"
connection:
  provider: s3
  bucket: demo-bucket
`
		cases := []struct {
			name string
			raw  string
		}{
			{"Row5_merge_key", "defaults: &d\n  region: us-east-1\n" + base + "  <<: *d\nmatch:\n  includes: ['**']\n"},
			{"Row6_legacy_octal", base + "match:\n  includes: ['**']\ncrawl:\n  concurrency: 010\n"},
			{"Row6_underscore_in_string", base + "  profile: 2026_12_31\nmatch:\n  includes: ['**']\n"},
			{"Row7_yaml11_bool_in_bool", base + "match:\n  includes: ['**']\n  include_hidden: yes\n"},
			{"Row14_unquoted_float_version", strings.Replace(base, `"1.0"`, `1.0`, 1) + "match:\n  includes: ['**']\n"},
			{"Row15_empty_null_string", base + "  profile:\nmatch:\n  includes: ['**']\n"},
			{"Row16_comment_only", "# comment only\n"},
			{"Row17_multiple_documents", base + "match:\n  includes: ['**']\n---\n" + base + "match:\n  includes: ['**']\n"},
			{"Row18_float_into_int", base + "match:\n  includes: ['**']\ncrawl:\n  concurrency: 4.0\n"},
			{"Row18_int64_overflow", base + "match:\n  includes: ['**']\ncrawl:\n  concurrency: 99999999999999999999999\n"},
			{"Row18_custom_tag", base + "  region: !custom us-east-1\nmatch:\n  includes: ['**']\n"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := LoadFromBytes([]byte(tc.raw), "job.yaml")
				require.Error(t, err)
			})
		}
	})
}
