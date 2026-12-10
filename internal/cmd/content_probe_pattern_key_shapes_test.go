package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bmatcuk/doublestar/v4"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/probe"
	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/uri"
)

type patternFixtureEntry struct {
	relKey string
	body   []byte
}

func patternKeyShapeFixture() []patternFixtureEntry {
	return []patternFixtureEntry{
		{relKey: "a.dat", body: []byte("tag=ok\n")},
		{relKey: "x/a.dat", body: []byte("tag=ok\n")},
		{relKey: ".a.dat", body: []byte("tag=ok\n")},
		{relKey: ".tmp/a.dat", body: []byte("tag=ok\n")},
		{relKey: "x/.h/a.dat", body: []byte("tag=ok\n")},
		{relKey: "a.dat/", body: nil},
		{relKey: "x/a.dat/", body: nil},
		{relKey: "x/", body: nil},
		{relKey: "b.txt", body: []byte("tag=ok\n")},
		{relKey: "a.datx", body: []byte("tag=ok\n")},
	}
}

type patternKeyShapeCase struct {
	name          string
	suffix        string
	includeHidden bool
	expectedRel   []string
}

func patternKeyShapeCases() []patternKeyShapeCase {
	t2 := []string{"a.dat", "x/a.dat"}
	t3 := append(append([]string(nil), t2...), ".a.dat", ".tmp/a.dat", "x/.h/a.dat")
	t4 := append(append([]string(nil), t2...), "a.dat/", "x/a.dat/")
	t5 := append(append([]string(nil), t3...), "a.dat/", "x/a.dat/")
	t6 := append(append([]string(nil), t4...), "b.txt")

	all := make([]string, 0, len(patternKeyShapeFixture()))
	for _, entry := range patternKeyShapeFixture() {
		all = append(all, entry.relKey)
	}

	return []patternKeyShapeCase{
		{name: "T1_prefix", suffix: "", includeHidden: false, expectedRel: all},
		{name: "T2_glob_default", suffix: "**/*.dat", includeHidden: false, expectedRel: t2},
		{name: "T3_glob_include_hidden", suffix: "**/*.dat", includeHidden: true, expectedRel: t3},
		{name: "T4_glob_slash_brace_default", suffix: "**/*.dat{,/}", includeHidden: false, expectedRel: t4},
		{name: "T5_glob_slash_brace_include_hidden", suffix: "**/*.dat{,/}", includeHidden: true, expectedRel: t5},
		{name: "T6_glob_multi_ext_slash_brace", suffix: "**/*.{dat,txt}{,/}", includeHidden: false, expectedRel: t6},
	}
}

// countingMemoryProbeProvider holds an exact key map (including a key and the
// same name ending in '/') and records every List prefix and read call.
type countingMemoryProbeProvider struct {
	mu             sync.Mutex
	objects        map[string][]byte
	listPrefixes   []string
	rangeCalls     map[string]int
	getObjectCalls map[string]int
}

func newCountingMemoryProbeProvider(prefix string, entries []patternFixtureEntry) *countingMemoryProbeProvider {
	objs := make(map[string][]byte, len(entries))
	for _, e := range entries {
		objs[prefix+e.relKey] = append([]byte(nil), e.body...)
	}
	return &countingMemoryProbeProvider{
		objects:        objs,
		rangeCalls:     make(map[string]int),
		getObjectCalls: make(map[string]int),
	}
}

func (p *countingMemoryProbeProvider) List(_ context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.listPrefixes = append(p.listPrefixes, opts.Prefix)

	keys := make([]string, 0, len(p.objects))
	for k := range p.objects {
		if strings.HasPrefix(k, opts.Prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	out := make([]provider.ObjectSummary, 0, len(keys))
	for _, k := range keys {
		out = append(out, provider.ObjectSummary{
			Key:          k,
			Size:         int64(len(p.objects[k])),
			LastModified: time.Unix(1700000000, 0).UTC(),
		})
	}
	return &provider.ListResult{Objects: out}, nil
}

func (p *countingMemoryProbeProvider) Head(_ context.Context, key string) (*provider.ObjectMeta, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	data, ok := p.objects[key]
	if !ok {
		return nil, provider.ErrNotFound
	}
	return &provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:          key,
			Size:         int64(len(data)),
			LastModified: time.Unix(1700000000, 0).UTC(),
		},
	}, nil
}

func (p *countingMemoryProbeProvider) GetRange(_ context.Context, key string, start, endInclusive int64) (io.ReadCloser, int64, error) {
	p.mu.Lock()
	data, ok := p.objects[key]
	p.rangeCalls[key]++
	p.mu.Unlock()
	if !ok {
		return nil, 0, provider.ErrNotFound
	}
	if len(data) == 0 || start < 0 || start >= int64(len(data)) {
		return nil, 0, errors.New("InvalidRange: The requested range is not satisfiable")
	}
	if endInclusive >= int64(len(data)) {
		endInclusive = int64(len(data)) - 1
	}
	b := data[start : endInclusive+1]
	return io.NopCloser(bytes.NewReader(b)), int64(len(b)), nil
}

func (p *countingMemoryProbeProvider) GetObject(_ context.Context, key string) (io.ReadCloser, int64, error) {
	p.mu.Lock()
	data, ok := p.objects[key]
	p.getObjectCalls[key]++
	p.mu.Unlock()
	if !ok {
		return nil, 0, provider.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(data)), int64(len(data)), nil
}

func (p *countingMemoryProbeProvider) Close() error { return nil }

func (p *countingMemoryProbeProvider) recordedListPrefixes() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.listPrefixes...)
}

func (p *countingMemoryProbeProvider) recordedRangeCalls(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rangeCalls[key]
}

func (p *countingMemoryProbeProvider) recordedGetObjectCalls(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.getObjectCalls[key]
}

func writeOptionalTagProbeConfig(t *testing.T) string {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "probe.yaml")
	const cfgYAML = `extract:
  - name: tag
    type: regex
    pattern: 'tag=([a-z]+)'
    group: 1
    required: false
`
	require.NoError(t, os.WriteFile(cfgPath, []byte(cfgYAML), 0o600))
	return cfgPath
}

func runContentProbeCLIForPatternTest(t *testing.T, prov contentProbeProvider, cfgPath, stdinData string, includeHidden bool) (string, error) {
	t.Helper()
	args := []string{
		"--stdin",
		"--config", cfgPath,
		"--emit", "reflow-input",
		"--concurrency", "2",
	}
	if includeHidden {
		args = append(args, "--include-hidden")
	}
	return runContentProbeCLIForPatternTestWithArgs(t, prov, stdinData, args)
}

func runContentProbeCLIForPatternTestWithArgs(t *testing.T, prov contentProbeProvider, stdinData string, args []string) (string, error) {
	t.Helper()

	oldStdin := contentProbeStdin
	oldConcurrency := contentProbeConcurrency
	oldBytes := contentProbeBytes
	oldConfig := contentProbeConfigPath
	oldEmit := contentProbeEmit
	oldRewrite := contentProbeRewriteFrom
	oldIncludeHidden := contentProbeIncludeHidden
	oldProvider := newContentProbeProvider
	oldChanged := make(map[string]bool)
	contentProbeCmd.Flags().VisitAll(func(f *pflag.Flag) {
		oldChanged[f.Name] = f.Changed
	})
	t.Cleanup(func() {
		contentProbeStdin = oldStdin
		contentProbeConcurrency = oldConcurrency
		contentProbeBytes = oldBytes
		contentProbeConfigPath = oldConfig
		contentProbeEmit = oldEmit
		contentProbeRewriteFrom = oldRewrite
		contentProbeIncludeHidden = oldIncludeHidden
		newContentProbeProvider = oldProvider
		contentProbeCmd.Flags().VisitAll(func(f *pflag.Flag) {
			f.Changed = oldChanged[f.Name]
		})
		contentProbeCmd.SetIn(nil)
		contentProbeCmd.SetOut(nil)
		contentProbeCmd.SetErr(nil)
		contentProbeCmd.SetArgs(nil)
	})

	// Reset flags to their registered Cobra defaults before parsing so the real
	// flag definitions (--bytes, --emit, --include-hidden, --stdin, --config)
	// are exercised without duplicating default literals here.
	contentProbeCmd.Flags().VisitAll(func(f *pflag.Flag) {
		require.NoError(t, f.Value.Set(f.DefValue))
		f.Changed = false
	})
	newContentProbeProvider = func(context.Context, *uri.ObjectURI, int) (contentProbeProvider, error) {
		return prov, nil
	}

	require.NoError(t, contentProbeCmd.Flags().Parse(args))
	contentProbeCmd.SetContext(context.Background())
	contentProbeCmd.SetIn(strings.NewReader(stdinData))
	var outBuf bytes.Buffer
	contentProbeCmd.SetOut(&outBuf)
	err := runContentProbe(contentProbeCmd, nil)
	return outBuf.String(), err
}

func parseProbeSelectedRelKeys(t *testing.T, stdout, prefix string) ([]string, probe.Summary) {
	t.Helper()
	return parseProbeSelectedRelKeysWithSanitizer(t, stdout, prefix, nil)
}

func parseProbeSelectedRelKeysWithSanitizer(t *testing.T, stdout, prefix string, sanitize func(string) string) ([]string, probe.Summary) {
	t.Helper()

	var (
		keys       []string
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
			require.True(t, strings.HasPrefix(rec.SourceKey, prefix), "selected key must stay under fixture prefix")
			keys = append(keys, strings.TrimPrefix(rec.SourceKey, prefix))
		case probe.SummaryRecordType:
			s, err := probe.ParseSummary(env.Data)
			require.NoError(t, err)
			summary = s
			hasSummary = true
		case output.TypeError:
			msg := line
			if sanitize != nil {
				msg = sanitize(msg)
			}
			t.Fatalf("unexpected error record in probe output: %s", msg)
		}
	}
	require.True(t, hasSummary, "probe output must end with summary record")
	sort.Strings(keys)
	return keys, summary
}

func TestContentProbePatternKeyShapesAndIncludeHidden(t *testing.T) {
	const prefix = "p/"
	cfgPath := writeOptionalTagProbeConfig(t)
	fixture := patternKeyShapeFixture()
	cases := patternKeyShapeCases()

	var t1Keys, t3Keys []string

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prov := newCountingMemoryProbeProvider(prefix, fixture)
			inputURI := "s3://test-bucket/" + prefix + tc.suffix + "\n"

			stdout, err := runContentProbeCLIForPatternTest(t, prov, cfgPath, inputURI, tc.includeHidden)
			require.NoError(t, err)

			gotKeys, summary := parseProbeSelectedRelKeys(t, stdout, prefix)
			require.Equal(t, 0, summary.ExitCode)
			require.Zero(t, summary.Errors)
			require.ElementsMatch(t, tc.expectedRel, gotKeys)

			// Each pattern (and prefix) input lists its derived literal prefix
			// exactly once and nothing else, with or without --include-hidden.
			require.Equal(t, []string{prefix}, prov.recordedListPrefixes())

			if tc.name == "T1_prefix" {
				t1Keys = gotKeys
			}
			if tc.name == "T3_glob_include_hidden" {
				t3Keys = gotKeys
			}
		})
	}

	// Computed equivalence: T3 equals T1 filtered by "text after the last '/'
	// matches the basename glob under the engine's glob semantics".
	require.NotEmpty(t, t1Keys)
	var computedT3 []string
	for _, k := range t1Keys {
		afterLastSlash := k
		if idx := strings.LastIndex(k, "/"); idx >= 0 {
			afterLastSlash = k[idx+1:]
		}
		matched, err := doublestar.Match("*.dat", afterLastSlash)
		require.NoError(t, err)
		if matched {
			computedT3 = append(computedT3, k)
		}
	}
	require.ElementsMatch(t, computedT3, t3Keys)
}

func TestContentProbeIncludeHiddenNoOpOnNonPatternInputsAndCommandWide(t *testing.T) {
	const prefix = "p/"
	cfgPath := writeOptionalTagProbeConfig(t)
	fixture := patternKeyShapeFixture()

	t.Run("prefix_and_exact_with_include_hidden", func(t *testing.T) {
		prov := newCountingMemoryProbeProvider(prefix, fixture)
		stdinData := "s3://test-bucket/" + prefix + "\n" + "s3://test-bucket/" + prefix + ".a.dat\n"

		stdout, err := runContentProbeCLIForPatternTest(t, prov, cfgPath, stdinData, true)
		require.NoError(t, err)

		gotKeys, summary := parseProbeSelectedRelKeys(t, stdout, prefix)
		require.Equal(t, 0, summary.ExitCode)
		require.Zero(t, summary.Errors)
		// 10 keys from prefix + 1 exact key = 11 emitted records.
		require.Len(t, gotKeys, len(fixture)+1)
		require.Equal(t, []string{prefix}, prov.recordedListPrefixes())
	})

	t.Run("command_wide_multiple_pattern_lines", func(t *testing.T) {
		// Include a hidden .txt key selected exclusively by the second pattern
		// so the test proves --include-hidden applies beyond the first pattern.
		extended := append(append([]patternFixtureEntry(nil), fixture...),
			patternFixtureEntry{relKey: ".hidden.txt", body: []byte("tag=ok\n")},
		)
		prov := newCountingMemoryProbeProvider(prefix, extended)
		stdinData := "s3://test-bucket/" + prefix + "**/*.dat\n" +
			"s3://test-bucket/" + prefix + "**/*.txt\n"

		stdout, err := runContentProbeCLIForPatternTest(t, prov, cfgPath, stdinData, true)
		require.NoError(t, err)

		gotKeys, summary := parseProbeSelectedRelKeys(t, stdout, prefix)
		require.Equal(t, 0, summary.ExitCode)
		require.Zero(t, summary.Errors)
		require.ElementsMatch(t, []string{"a.dat", "x/a.dat", ".a.dat", ".tmp/a.dat", "x/.h/a.dat", "b.txt", ".hidden.txt"}, gotKeys)
		// One listing per pattern input.
		require.Equal(t, []string{prefix, prefix}, prov.recordedListPrefixes())
	})
}

func normalizeContentProbeGoldenJSONL(t *testing.T, stdout string) string {
	t.Helper()

	rawLines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	require.NotEmpty(t, rawLines)

	var (
		sharedJobID string
		outLines    = make([]string, 0, len(rawLines))
	)
	for _, rawLine := range rawLines {
		var obj map[string]any
		require.NoError(t, json.Unmarshal([]byte(rawLine), &obj))

		tsVal, ok := obj["ts"].(string)
		require.True(t, ok, "record must carry string ts")
		_, err := time.Parse(time.RFC3339Nano, tsVal)
		require.NoError(t, err, "ts must be valid RFC3339")
		obj["ts"] = "TS"

		jobID, ok := obj["job_id"].(string)
		require.True(t, ok && jobID != "", "record must carry non-empty job_id")
		if sharedJobID == "" {
			sharedJobID = jobID
		} else {
			require.Equal(t, sharedJobID, jobID, "all records must share one job_id")
		}
		obj["job_id"] = "JOB_ID"

		if obj["type"] == probe.SummaryRecordType {
			data, ok := obj["data"].(map[string]any)
			require.True(t, ok, "summary data must be an object")
			wallMS, ok := data["wall_ms"].(float64)
			require.True(t, ok && wallMS >= 0, "summary wall_ms must be non-negative")
			data["wall_ms"] = 0
		}

		canonical, err := json.Marshal(obj)
		require.NoError(t, err)
		outLines = append(outLines, string(canonical))
	}
	return strings.Join(outLines, "\n") + "\n"
}

// TestContentProbePatternT2DefaultStdoutGolden pins the exact default-path
// stdout JSONL output for T2 (default --bytes, default --emit, no
// --include-hidden) over the ten-key fixture with volatile fields (ts, job_id,
// summary wall_ms) normalized.
func TestContentProbePatternT2DefaultStdoutGolden(t *testing.T) {
	const prefix = "p/"
	cfgPath := writeOptionalTagProbeConfig(t)
	prov := newCountingMemoryProbeProvider(prefix, patternKeyShapeFixture())

	stdout, err := runContentProbeCLIForPatternTestWithArgs(
		t,
		prov,
		"s3://test-bucket/"+prefix+"**/*.dat\n",
		[]string{
			"--stdin",
			"--config", cfgPath,
			"--concurrency", "1",
		},
	)
	require.NoError(t, err)
	require.Equal(t, []string{prefix}, prov.recordedListPrefixes())

	const golden = `{"data":{"probe":{"bytes_read":7,"extractors":[{"bytes_at_resolution":7,"name":"tag","required":false,"resolved":true,"type":"regex"}],"termination_reason":"all_required_resolved"},"source_key":"p/a.dat","source_last_modified":"2023-11-14T22:13:20Z","source_size_bytes":7,"source_uri":"s3://test-bucket/p/a.dat","vars":{"tag":"ok"}},"job_id":"JOB_ID","provider":"s3","ts":"TS","type":"gonimbus.reflow.input.v1"}` + "\n" +
		`{"data":{"probe":{"bytes_read":7,"extractors":[{"bytes_at_resolution":7,"name":"tag","required":false,"resolved":true,"type":"regex"}],"termination_reason":"all_required_resolved"},"source_key":"p/x/a.dat","source_last_modified":"2023-11-14T22:13:20Z","source_size_bytes":7,"source_uri":"s3://test-bucket/p/x/a.dat","vars":{"tag":"ok"}},"job_id":"JOB_ID","provider":"s3","ts":"TS","type":"gonimbus.reflow.input.v1"}` + "\n" +
		`{"advisory":true,"data":{"bytes_read":14,"emitted":{"probe":0,"reflow_input":2},"enumerated":2,"errors":0,"errors_by_code":{},"exit_code":0,"inputs":1,"invalid_inputs":0,"processed":2,"routing":{"normal":2,"quarantine":0},"termination":"completed","wall_ms":0},"job_id":"JOB_ID","provider":"s3","ts":"TS","type":"gonimbus.content.probe.summary.v1"}` + "\n"

	require.Equal(t, golden, normalizeContentProbeGoldenJSONL(t, stdout))
}
