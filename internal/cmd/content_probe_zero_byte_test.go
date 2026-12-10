package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/probe"
	"github.com/3leaps/gonimbus/pkg/provider"
)

type strictProbeReadProvider struct {
	key            string
	headSize       int64
	data           []byte
	rangeCalls     int
	getObjectCalls int
}

func (p *strictProbeReadProvider) List(context.Context, provider.ListOptions) (*provider.ListResult, error) {
	return &provider.ListResult{}, nil
}

func (p *strictProbeReadProvider) Head(_ context.Context, _ string) (*provider.ObjectMeta, error) {
	return &provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:          p.key,
			Size:         p.headSize,
			LastModified: time.Unix(1700000000, 0).UTC(),
		},
	}, nil
}

func (p *strictProbeReadProvider) Close() error { return nil }

func (p *strictProbeReadProvider) GetRange(_ context.Context, _ string, start, endInclusive int64) (io.ReadCloser, int64, error) {
	p.rangeCalls++
	if len(p.data) == 0 || start < 0 || start >= int64(len(p.data)) {
		return nil, 0, errors.New("InvalidRange: The requested range is not satisfiable")
	}
	if endInclusive >= int64(len(p.data)) {
		endInclusive = int64(len(p.data)) - 1
	}
	b := p.data[start : endInclusive+1]
	return io.NopCloser(bytes.NewReader(b)), int64(len(b)), nil
}

func (p *strictProbeReadProvider) GetObject(_ context.Context, _ string) (io.ReadCloser, int64, error) {
	p.getObjectCalls++
	return io.NopCloser(bytes.NewReader(p.data)), int64(len(p.data)), nil
}

func TestRunContentProbeUntilResolved_ZeroByteAndAbsentLength(t *testing.T) {
	cfg := &probe.Config{
		ReadStrategy:     probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "128", ChunkBytes: "16"},
		QuarantinePrefix: "_unresolved/",
		Extract: []probe.ExtractorConfig{{
			Name:      "date",
			Type:      "xml_xpath",
			XPath:     "//date",
			Required:  true,
			OnMissing: probe.OnMissingQuarantine,
		}},
	}
	require.NoError(t, cfg.Validate())
	prober, err := probe.New(*cfg)
	require.NoError(t, err)

	t.Run("zero_byte_object_skips_range_and_matches_one_byte_nomatch", func(t *testing.T) {
		zeroProv := &strictProbeReadProvider{key: "empty.xml", headSize: 0, data: nil}
		zeroRes, err := runContentProbeUntilResolved(context.Background(), zeroProv, "empty.xml", prober, cfg, nil)
		require.NoError(t, err)
		require.Nil(t, zeroRes.extractErr)
		require.Equal(t, 0, zeroProv.rangeCalls, "zero-byte object must not issue GetRange")
		require.Equal(t, 1, zeroProv.getObjectCalls, "zero-byte object uses one unranged GetObject")
		require.Equal(t, int64(0), zeroRes.bytesRead)
		require.Equal(t, probe.TerminationStreamExhausted, zeroRes.audit.TerminationReason)

		oneByteProv := &strictProbeReadProvider{key: "one.xml", headSize: 1, data: []byte("x")}
		oneRes, err := runContentProbeUntilResolved(context.Background(), oneByteProv, "one.xml", prober, cfg, nil)
		require.NoError(t, err)
		require.Nil(t, oneRes.extractErr)
		require.Equal(t, 1, oneByteProv.rangeCalls)
		require.Equal(t, 0, oneByteProv.getObjectCalls)

		require.Equal(t, oneRes.routingClass, zeroRes.routingClass)
		require.Equal(t, oneRes.quarantinePrefix, zeroRes.quarantinePrefix)
		require.Equal(t, oneRes.vars, zeroRes.vars)
		require.Equal(t, oneRes.audit.TerminationReason, zeroRes.audit.TerminationReason)
	})

	t.Run("absent_length_non_empty_object_reads_and_resolves", func(t *testing.T) {
		body := []byte(`<root><pad>` + strings.Repeat("x", 32) + `</pad><date>2026-05-15</date></root>`)
		prov := &strictProbeReadProvider{
			key:      "unknown-len.xml",
			headSize: 0, // Head omitted Content-Length
			data:     body,
		}
		res, err := runContentProbeUntilResolved(context.Background(), prov, "unknown-len.xml", prober, cfg, nil)
		require.NoError(t, err)
		require.Nil(t, res.extractErr)
		require.Equal(t, 0, prov.rangeCalls)
		require.Equal(t, 1, prov.getObjectCalls)
		require.Equal(t, "normal", res.routingClass)
		require.Equal(t, map[string]string{"date": "2026-05-15"}, res.vars)
		require.Equal(t, probe.TerminationAllRequiredResolved, res.audit.TerminationReason)
	})

	t.Run("large_object_preserves_range_read_path", func(t *testing.T) {
		body := []byte(`<root><pad>` + strings.Repeat("x", 40) + `</pad><date>2026-05-15</date></root>`)
		prov := &strictProbeReadProvider{
			key:      "large.xml",
			headSize: int64(len(body)),
			data:     body,
		}
		res, err := runContentProbeUntilResolved(context.Background(), prov, "large.xml", prober, cfg, nil)
		require.NoError(t, err)
		require.Nil(t, res.extractErr)
		require.Equal(t, 2, prov.rangeCalls)
		require.Equal(t, 0, prov.getObjectCalls)
		require.Equal(t, map[string]string{"date": "2026-05-15"}, res.vars)
	})
}

func zeroByteFixtureEntries() []patternFixtureEntry {
	return []patternFixtureEntry{
		{relKey: "a.dat", body: []byte("tag=ok\n")},
		{relKey: "empty.dat", body: nil},
		{relKey: "a.dat/", body: nil},
	}
}

func parseProbeReflowRecordsByRelKey(t *testing.T, stdout, prefix string) (map[string]reflowInputRecord, probe.Summary) {
	t.Helper()
	records := make(map[string]reflowInputRecord)
	var (
		summary    probe.Summary
		hasSummary bool
	)
	for _, rawLine := range strings.Split(strings.TrimSpace(stdout), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		var env output.Record
		require.NoError(t, json.Unmarshal([]byte(line), &env))
		switch env.Type {
		case "gonimbus.reflow.input.v1":
			var rec reflowInputRecord
			require.NoError(t, json.Unmarshal(env.Data, &rec))
			rel := strings.TrimPrefix(rec.SourceKey, prefix)
			records[rel] = rec
		case probe.SummaryRecordType:
			s, err := probe.ParseSummary(env.Data)
			require.NoError(t, err)
			summary = s
			hasSummary = true
		case output.TypeError:
			t.Fatalf("unexpected error record in probe output: %s", line)
		}
	}
	require.True(t, hasSummary, "probe output must end with summary record")
	return records, summary
}

// TestContentProbeZeroByteFixtureMatchesOneByteNoMatch verifies the separate
// three-key zero-byte fixture (a.dat 7B, empty.dat 0B, a.dat/ 0B) under default
// --bytes in both fixed_window and until_resolved modes, asserting that both
// zero-byte records match a 1-byte non-matching object under the same recipe
// and issue zero GetRange calls.
func TestContentProbeZeroByteFixtureMatchesOneByteNoMatch(t *testing.T) {
	const prefix = "z/"
	recipes := []struct {
		name string
		yaml string
	}{
		{
			name: "fixed_window_optional",
			yaml: "extract:\n  - name: tag\n    type: regex\n    pattern: 'tag=([a-z]+)'\n    group: 1\n    required: false\n",
		},
		{
			name: "until_resolved_quarantine",
			yaml: "read_strategy:\n  mode: until_resolved\n  max_bytes: 128\n  chunk_bytes: 16\nquarantine_prefix: _unresolved/\nextract:\n  - name: tag\n    type: regex\n    pattern: 'tag=([a-z]+)'\n    group: 1\n    required: true\n    on_missing: quarantine\n",
		},
	}

	for _, recipe := range recipes {
		t.Run(recipe.name, func(t *testing.T) {
			cfgPath := filepath.Join(t.TempDir(), "probe.yaml")
			require.NoError(t, os.WriteFile(cfgPath, []byte(recipe.yaml), 0o600))

			// Run the three-key fixture with default --bytes.
			prov := newCountingMemoryProbeProvider(prefix, zeroByteFixtureEntries())
			stdout, err := runContentProbeCLIForPatternTestWithArgs(
				t,
				prov,
				"s3://test-bucket/"+prefix+"\n",
				[]string{"--stdin", "--config", cfgPath, "--emit", "reflow-input", "--concurrency", "1"},
			)
			require.NoError(t, err)

			records, summary := parseProbeReflowRecordsByRelKey(t, stdout, prefix)
			require.Equal(t, 0, summary.ExitCode)
			require.Zero(t, summary.Errors)
			require.Len(t, records, 3)

			// Zero-byte objects must never issue GetRange and must use one unranged GetObject.
			for _, zeroKey := range []string{"empty.dat", "a.dat/"} {
				require.Equal(t, 0, prov.recordedRangeCalls(prefix+zeroKey), "zero-byte %s must not call GetRange", zeroKey)
				require.Equal(t, 1, prov.recordedGetObjectCalls(prefix+zeroKey), "zero-byte %s must call GetObject once", zeroKey)
			}
			require.GreaterOrEqual(t, prov.recordedRangeCalls(prefix+"a.dat"), 1)
			require.Equal(t, 0, prov.recordedGetObjectCalls(prefix+"a.dat"))

			// Run a 1-byte non-matching reference object under the exact same recipe.
			refProv := newCountingMemoryProbeProvider(prefix, []patternFixtureEntry{
				{relKey: "nomatch.dat", body: []byte("x")},
			})
			refStdout, err := runContentProbeCLIForPatternTestWithArgs(
				t,
				refProv,
				"s3://test-bucket/"+prefix+"nomatch.dat\n",
				[]string{"--stdin", "--config", cfgPath, "--emit", "reflow-input", "--concurrency", "1"},
			)
			require.NoError(t, err)
			refRecords, refSummary := parseProbeReflowRecordsByRelKey(t, refStdout, prefix)
			require.Equal(t, 0, refSummary.ExitCode)
			require.Zero(t, refSummary.Errors)
			refRec := refRecords["nomatch.dat"]

			// Zero-byte records must carry the exact same routing, vars, and probe
			// outcome fields as the 1-byte non-matching object (differing only in
			// identity/size/bytes_read).
			for _, zeroKey := range []string{"empty.dat", "a.dat/"} {
				got := records[zeroKey]
				require.Equal(t, refRec.RoutingClass, got.RoutingClass, "routing_class parity for %s", zeroKey)
				require.Equal(t, refRec.QuarantinePrefix, got.QuarantinePrefix, "quarantine_prefix parity for %s", zeroKey)
				require.Equal(t, refRec.Vars, got.Vars, "vars parity for %s", zeroKey)
				require.NotNil(t, got.Probe)
				require.NotNil(t, refRec.Probe)
				require.Equal(t, int64(0), got.Probe.BytesRead)
				require.Equal(t, refRec.Probe.TerminationReason, got.Probe.TerminationReason, "termination_reason parity for %s", zeroKey)
				require.Equal(t, refRec.Probe.Extractors, got.Probe.Extractors, "extractors parity for %s", zeroKey)
			}
		})
	}
}
