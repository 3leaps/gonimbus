package cmd

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/probe"
)

func TestRunContentProbeUntilResolvedDelimited(t *testing.T) {
	t.Run("resolves csv across preamble and stops early", func(t *testing.T) {
		data := []byte("# export banner\n# generated 2026-10-01\nsite_id,report_date,notes\nWEST-01,2026-10-01,ok\n" + strings.Repeat("EAST-02,2026-10-02,padding\n", 100))
		prov := newRangeProbeProvider("report.csv", data)
		cfg := &probe.Config{
			ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "4KB", ChunkBytes: "64"},
			Extract: []probe.ExtractorConfig{
				{Name: "site", Type: "delimited", HeaderMatch: `^site_id,`, Column: "site_id", Required: true, OnMissing: probe.OnMissingFail},
				{Name: "dt", Type: "delimited", HeaderMatch: `^site_id,`, Column: "report_date", Required: true, OnMissing: probe.OnMissingFail},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := probe.New(*cfg)
		require.NoError(t, err)

		got, err := runContentProbeUntilResolved(context.Background(), prov, "report.csv", p, cfg, nil)
		require.NoError(t, err)
		require.Nil(t, got.extractErr)
		require.Equal(t, map[string]string{"site": "WEST-01", "dt": "2026-10-01"}, got.vars)
		require.Equal(t, probe.TerminationAllRequiredResolved, got.audit.TerminationReason)
		require.Less(t, got.bytesRead, int64(len(data)))
	})

	t.Run("truncated mid-quote at max_bytes_reached quarantines instead of parse_error", func(t *testing.T) {
		data := []byte("site_id,note\nWEST-01,\"long quoted field exceeding twenty four bytes\"\n")
		prov := newRangeProbeProvider("truncated.csv", data)
		cfg := &probe.Config{
			ReadStrategy:     probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "28", ChunkBytes: "14"},
			QuarantinePrefix: "_unresolved/",
			Extract: []probe.ExtractorConfig{
				{Name: "note", Type: "delimited", Column: "note", Required: true, OnMissing: probe.OnMissingQuarantine},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := probe.New(*cfg)
		require.NoError(t, err)

		got, err := runContentProbeUntilResolved(context.Background(), prov, "truncated.csv", p, cfg, nil)
		require.NoError(t, err)
		require.Nil(t, got.extractErr)
		require.Equal(t, "quarantine", got.routingClass)
		require.Equal(t, "_unresolved", got.vars["note"])
		require.Equal(t, probe.TerminationMaxBytesReached, got.audit.TerminationReason)
	})

	t.Run("unclosed quote at stream_exhausted returns parse_error", func(t *testing.T) {
		data := []byte("site_id,note\nWEST-01,\"unclosed quote")
		prov := newRangeProbeProvider("broken.csv", data)
		cfg := &probe.Config{
			ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "16"},
			Extract: []probe.ExtractorConfig{
				{Name: "note", Type: "delimited", Column: "note", Required: true, OnMissing: probe.OnMissingFail},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := probe.New(*cfg)
		require.NoError(t, err)

		got, err := runContentProbeUntilResolved(context.Background(), prov, "broken.csv", p, cfg, nil)
		require.NoError(t, err)
		require.Error(t, got.extractErr)
		require.Equal(t, probe.TerminationParseError, got.audit.TerminationReason)
	})

	t.Run("ambiguous duplicate header fails with clear reason", func(t *testing.T) {
		data := []byte("site_id,other,site_id\nA,X,B\n")
		prov := newRangeProbeProvider("dup.csv", data)
		cfg := &probe.Config{
			ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "16"},
			Extract: []probe.ExtractorConfig{
				{Name: "site", Type: "delimited", Column: "site_id", Required: true, OnMissing: probe.OnMissingFail},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := probe.New(*cfg)
		require.NoError(t, err)

		got, err := runContentProbeUntilResolved(context.Background(), prov, "dup.csv", p, cfg, nil)
		require.NoError(t, err)
		require.Error(t, got.extractErr)
		require.Contains(t, got.extractErr.Error(), "ambiguous header column")
		require.Equal(t, probe.TerminationStreamExhausted, got.audit.TerminationReason)
		require.Contains(t, got.audit.Extractors[0].UnresolvedReason, "ambiguous header column")
	})

	t.Run("utf16 BOM returns parse_error", func(t *testing.T) {
		data := []byte{0xFF, 0xFE, 'a', 0x00, ',', 0x00, 'b', 0x00}
		prov := newRangeProbeProvider("utf16.csv", data)
		cfg := &probe.Config{
			ReadStrategy: probe.ReadStrategyConfig{Mode: probe.ReadStrategyUntilResolved, MaxBytes: "512", ChunkBytes: "16"},
			Extract: []probe.ExtractorConfig{
				{Name: "a", Type: "delimited", Column: "a", Required: true, OnMissing: probe.OnMissingFail},
			},
		}
		require.NoError(t, cfg.Validate())
		p, err := probe.New(*cfg)
		require.NoError(t, err)

		got, err := runContentProbeUntilResolved(context.Background(), prov, "utf16.csv", p, cfg, nil)
		require.NoError(t, err)
		require.Error(t, got.extractErr)
		require.Contains(t, got.extractErr.Error(), "UTF-16 input is not supported")
		require.Equal(t, probe.TerminationParseError, got.audit.TerminationReason)
	})
}
