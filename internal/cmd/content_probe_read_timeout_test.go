package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fulmenhq/gofulmen/foundry"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/output"
	"github.com/3leaps/gonimbus/pkg/probe"
	"github.com/3leaps/gonimbus/pkg/provider"
)

func saveAndResetContentProbeTestFlags(t *testing.T) {
	t.Helper()
	oldStdin := contentProbeStdin
	oldConcurrency := contentProbeConcurrency
	oldBytes := contentProbeBytes
	oldConfig := contentProbeConfigPath
	oldEmit := contentProbeEmit
	oldRewrite := contentProbeRewriteFrom
	oldRegion := contentProbeRegion
	oldProfile := contentProbeProfile
	oldEndpoint := contentProbeEndpoint
	oldGCP := contentProbeGCPProject
	oldHidden := contentProbeIncludeHidden
	oldTimeout := contentProbeReadTimeout
	oldProvider := newContentProbeProvider
	t.Cleanup(func() {
		contentProbeStdin = oldStdin
		contentProbeConcurrency = oldConcurrency
		contentProbeBytes = oldBytes
		contentProbeConfigPath = oldConfig
		contentProbeEmit = oldEmit
		contentProbeRewriteFrom = oldRewrite
		contentProbeRegion = oldRegion
		contentProbeProfile = oldProfile
		contentProbeEndpoint = oldEndpoint
		contentProbeGCPProject = oldGCP
		contentProbeIncludeHidden = oldHidden
		contentProbeReadTimeout = oldTimeout
		newContentProbeProvider = oldProvider
	})
}

type parsedProbeJSONL struct {
	reflowInputs []reflowInputRecord
	errors       []output.ErrorRecord
	summary      probe.Summary
}

func parseContentProbeOutputLines(t *testing.T, raw string) parsedProbeJSONL {
	t.Helper()
	var out parsedProbeJSONL
	trimmed := strings.TrimSpace(raw)
	require.NotEmpty(t, trimmed)
	for _, line := range strings.Split(trimmed, "\n") {
		var env struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &env), "line: %s", line)
		switch env.Type {
		case "gonimbus.reflow.input.v1":
			var rec reflowInputRecord
			require.NoError(t, json.Unmarshal(env.Data, &rec))
			out.reflowInputs = append(out.reflowInputs, rec)
		case output.TypeError:
			var rec output.ErrorRecord
			require.NoError(t, json.Unmarshal(env.Data, &rec))
			out.errors = append(out.errors, rec)
		case probe.SummaryRecordType:
			require.NoError(t, json.Unmarshal(env.Data, &out.summary))
		}
	}
	return out
}

func TestContentProbeReadTimeout_ValidationAndDefaultUnchanged(t *testing.T) {
	saveAndResetContentProbeTestFlags(t)

	cfgPath := filepath.Join(t.TempDir(), "probe.yaml")
	require.NoError(t, os.WriteFile(cfgPath, []byte("extract:\n  - name: tag\n    type: regex\n    pattern: 'tag=([a-z0-9]+)'\n    group: 1\n    required: true\n    on_missing: fail\n"), 0o600))

	contentProbeStdin = true
	contentProbeConcurrency = 1
	contentProbeBytes = 4096
	contentProbeConfigPath = cfgPath
	contentProbeEmit = "reflow-input"
	contentProbeReadTimeout = -5 * time.Second

	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetIn(strings.NewReader("s3://test-bucket/a.txt\n"))
	var negBuf bytes.Buffer
	cmd.SetOut(&negBuf)
	err := runContentProbe(cmd, nil)
	var cause *probeExitCause
	require.ErrorAs(t, err, &cause)
	require.Equal(t, int(foundry.ExitInvalidArgument), cause.code)

	// Zero or negative wrap passthrough & capability-preservation matrix.
	type baseOnly struct{ provider.Provider }
	type getOnly struct {
		provider.Provider
		provider.ObjectGetter
	}
	type rangeOnly struct {
		provider.Provider
		provider.ObjectRanger
	}
	type getAndRange struct {
		provider.Provider
		provider.ObjectGetter
		provider.ObjectRanger
	}

	b0 := &baseOnly{}
	require.Same(t, b0, wrapContentProbeReadTimeout(b0, 0))

	wb := wrapContentProbeReadTimeout(b0, time.Second)
	_, hasGet := wb.(provider.ObjectGetter)
	_, hasRange := wb.(provider.ObjectRanger)
	require.False(t, hasGet)
	require.False(t, hasRange)

	wg := wrapContentProbeReadTimeout(&getOnly{}, time.Second)
	_, hasGet = wg.(provider.ObjectGetter)
	_, hasRange = wg.(provider.ObjectRanger)
	require.True(t, hasGet)
	require.False(t, hasRange)

	wr := wrapContentProbeReadTimeout(&rangeOnly{}, time.Second)
	_, hasGet = wr.(provider.ObjectGetter)
	_, hasRange = wr.(provider.ObjectRanger)
	require.False(t, hasGet)
	require.True(t, hasRange)

	wgr := wrapContentProbeReadTimeout(&getAndRange{}, time.Second)
	_, hasGet = wgr.(provider.ObjectGetter)
	_, hasRange = wgr.(provider.ObjectRanger)
	require.True(t, hasGet)
	require.True(t, hasRange)
}

func TestContentProbeReadTimeout_KeepAliveReuseAndCallerCancelPrecedence(t *testing.T) {
	saveAndResetContentProbeTestFlags(t)

	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_MAX_ATTEMPTS", "1")

	var newConns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		if key == "stall-cancel.txt" {
			<-r.Context().Done()
			return
		}
		payload := "tag=reused\n" + strings.Repeat("z", 20)
		w.Header().Set("ETag", `"etag-reuse"`)
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		start, end := 0, len(payload)-1
		status := http.StatusOK
		if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
			_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
			if end >= len(payload) {
				end = len(payload) - 1
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			status = http.StatusPartialContent
		}
		slice := payload[start : end+1]
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
		w.WriteHeader(status)
		_, _ = io.WriteString(w, slice)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	fixedCfg := filepath.Join(t.TempDir(), "fixed.yaml")
	require.NoError(t, os.WriteFile(fixedCfg, []byte("extract:\n  - name: tag\n    type: regex\n    pattern: 'tag=([a-z]+)'\n    group: 1\n    required: true\n    on_missing: fail\n"), 0o600))

	untilCfg := filepath.Join(t.TempDir(), "until.yaml")
	require.NoError(t, os.WriteFile(untilCfg, []byte("read_strategy:\n  mode: until_resolved\n  max_bytes: 64\n  chunk_bytes: 16\nextract:\n  - name: tag\n    type: regex\n    pattern: 'tag=([a-z]+)'\n    group: 1\n    required: true\n    on_missing: fail\n"), 0o600))

	for _, mode := range []struct {
		name string
		cfg  string
	}{
		{"fixed_window", fixedCfg},
		{"until_resolved_first_chunk", untilCfg},
	} {
		t.Run("keepalive_"+mode.name, func(t *testing.T) {
			newConns.Store(0)
			contentProbeStdin = true
			contentProbeConcurrency = 1
			contentProbeBytes = 32
			contentProbeConfigPath = mode.cfg
			contentProbeEmit = "reflow-input"
			contentProbeRegion = "us-east-1"
			contentProbeEndpoint = srv.URL
			contentProbeReadTimeout = 500 * time.Millisecond

			cmd := &cobra.Command{}
			cmd.SetContext(context.Background())
			cmd.SetIn(strings.NewReader("s3://test-bucket/k1.txt\ns3://test-bucket/k2.txt\ns3://test-bucket/k3.txt\ns3://test-bucket/k4.txt\n"))
			var out bytes.Buffer
			cmd.SetOut(&out)
			require.NoError(t, runContentProbe(cmd, nil))

			parsed := parseContentProbeOutputLines(t, out.String())
			require.Len(t, parsed.reflowInputs, 4)
			require.Equal(t, int32(1), newConns.Load(), "sequential healthy probes under --read-timeout must reuse one HTTP/1.1 keep-alive connection")
		})
	}

	t.Run("caller_cancellation_preempts_read_timeout_as_aborted", func(t *testing.T) {
		contentProbeStdin = true
		contentProbeConcurrency = 1
		contentProbeBytes = 64
		contentProbeConfigPath = fixedCfg
		contentProbeEmit = "reflow-input"
		contentProbeRegion = "us-east-1"
		contentProbeEndpoint = srv.URL
		contentProbeReadTimeout = 2 * time.Second

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(80 * time.Millisecond)
			cancel()
		}()

		cmd := &cobra.Command{}
		cmd.SetContext(ctx)
		cmd.SetIn(strings.NewReader("s3://test-bucket/stall-cancel.txt\n"))
		var out bytes.Buffer
		cmd.SetOut(&out)
		err := runContentProbe(cmd, nil)
		var cause *probeExitCause
		require.ErrorAs(t, err, &cause)
		require.Equal(t, int(foundry.ExitSignalInt), cause.code)
		parsed := parseContentProbeOutputLines(t, out.String())
		require.Equal(t, "aborted", parsed.summary.Termination)
	})
}

func TestContentProbeReadTimeout_WireStallsAndSlowMovingReads(t *testing.T) {
	saveAndResetContentProbeTestFlags(t)

	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_MAX_ATTEMPTS", "1")

	const readTimeout = 120 * time.Millisecond

	var midBodyRangeCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		flusher, _ := w.(http.Flusher)

		switch key {
		case "ok-1.txt", "ok-2.txt":
			payload := fmt.Sprintf("pad=%s\ntag=good\n", strings.Repeat("a", 48))
			w.Header().Set("ETag", `"etag-ok"`)
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
				w.WriteHeader(http.StatusOK)
				return
			}
			start, end := 0, len(payload)-1
			status := http.StatusOK
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
				if end >= len(payload) {
					end = len(payload) - 1
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
				status = http.StatusPartialContent
			}
			slice := payload[start : end+1]
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
			w.WriteHeader(status)
			_, _ = io.WriteString(w, slice)

		case "stall-head.txt":
			if r.Method == http.MethodHead {
				<-r.Context().Done()
				return
			}
			w.WriteHeader(http.StatusOK)

		case "stall-first-byte.txt":
			payloadLen := 64
			w.Header().Set("ETag", `"etag-first"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", payloadLen))
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			// Send headers immediately, then stall before byte 1.
			w.WriteHeader(http.StatusPartialContent)
			if flusher != nil {
				flusher.Flush()
			}
			<-r.Context().Done()

		case "stall-mid-body.txt":
			totalLen := 128
			w.Header().Set("ETag", `"etag-mid"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", totalLen))
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			midBodyRangeCalls.Add(1)
			// In until_resolved with chunk_bytes=16, Request 1 asks for bytes=0-15
			// and Request 2 asks for bytes=16-127. Let Request 1 complete cleanly,
			// and stall mid-body during Request 2 (or during fixed_window read).
			if r.Header.Get("Range") == "bytes=0-15" {
				part := strings.Repeat("x", 16)
				w.Header().Set("Content-Length", "16")
				w.Header().Set("Content-Range", "bytes 0-15/128")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, part)
				return
			}
			w.Header().Set("Content-Length", "112")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, strings.Repeat("y", 20))
			if flusher != nil {
				flusher.Flush()
			}
			<-r.Context().Done()

		case "slow-moving.txt":
			// Total payload 80 bytes delivered in 8 chunks spaced 35ms apart
			// (~280ms total > 2 * readTimeout, but every pause is < 120ms).
			chunks := []string{
				"0123456789",
				"0123456789",
				"0123456789",
				"0123456789",
				"0123456789",
				"0123456789",
				"tag=moving",
				"0123456789",
			}
			full := strings.Join(chunks, "")
			w.Header().Set("ETag", `"etag-slow"`)
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(full)))
				w.WriteHeader(http.StatusOK)
				return
			}
			start, end := 0, len(full)-1
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				_, _ = fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
				if end >= len(full) {
					end = len(full) - 1
				}
			}
			slice := full[start : end+1]
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(full)))
			w.WriteHeader(http.StatusPartialContent)
			if flusher != nil {
				flusher.Flush()
			}
			for pos := 0; pos < len(slice); pos += 10 {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(30 * time.Millisecond):
				}
				limit := pos + 10
				if limit > len(slice) {
					limit = len(slice)
				}
				_, _ = io.WriteString(w, slice[pos:limit])
				if flusher != nil {
					flusher.Flush()
				}
			}

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	fixedCfg := filepath.Join(t.TempDir(), "fixed.yaml")
	require.NoError(t, os.WriteFile(fixedCfg, []byte("extract:\n  - name: tag\n    type: regex\n    pattern: 'tag=([a-z]+)'\n    group: 1\n    required: true\n    on_missing: fail\n"), 0o600))

	untilCfg := filepath.Join(t.TempDir(), "until.yaml")
	require.NoError(t, os.WriteFile(untilCfg, []byte("read_strategy:\n  mode: until_resolved\n  max_bytes: 128\n  chunk_bytes: 16\nextract:\n  - name: tag\n    type: regex\n    pattern: 'tag=([a-z]+)'\n    group: 1\n    required: true\n    on_missing: fail\n"), 0o600))

	runProbe := func(t *testing.T, cfgFile string, keys []string) (parsedProbeJSONL, int, time.Duration) {
		t.Helper()
		contentProbeStdin = true
		contentProbeConcurrency = 2
		contentProbeBytes = 128
		contentProbeConfigPath = cfgFile
		contentProbeEmit = "reflow-input"
		contentProbeRegion = "us-east-1"
		contentProbeEndpoint = srv.URL
		contentProbeReadTimeout = readTimeout

		var lines []string
		for _, k := range keys {
			lines = append(lines, "s3://test-bucket/"+k)
		}
		cmd := &cobra.Command{}
		cmd.SetContext(context.Background())
		cmd.SetIn(strings.NewReader(strings.Join(lines, "\n") + "\n"))
		var out bytes.Buffer
		cmd.SetOut(&out)

		started := time.Now()
		err := runContentProbe(cmd, nil)
		elapsed := time.Since(started)
		exitCode := 0
		if err != nil {
			var cause *probeExitCause
			require.ErrorAs(t, err, &cause)
			exitCode = cause.code
		}
		return parseContentProbeOutputLines(t, out.String()), exitCode, elapsed
	}

	for _, stallKey := range []string{"stall-head.txt", "stall-first-byte.txt", "stall-mid-body.txt"} {
		for _, mode := range []struct {
			name string
			cfg  string
		}{
			{"fixed_window", fixedCfg},
			{"until_resolved", untilCfg},
		} {
			t.Run(mode.name+"_"+stallKey, func(t *testing.T) {
				if stallKey == "stall-mid-body.txt" {
					midBodyRangeCalls.Store(0)
				}
				parsed, exitCode, elapsed := runProbe(t, mode.cfg, []string{"ok-1.txt", stallKey, "ok-2.txt"})
				require.Equal(t, int(foundry.ExitExternalServiceUnavailable), exitCode)
				require.Less(t, elapsed, 2*time.Second, "stalled object must time out within bounded window")

				require.Len(t, parsed.reflowInputs, 2, "N-1 healthy objects must complete")
				require.Len(t, parsed.errors, 1, "stalled object must emit 1 TIMEOUT error record")
				require.Equal(t, output.ErrCodeTimeout, parsed.errors[0].Code)
				require.Equal(t, stallKey, parsed.errors[0].Key)

				require.Equal(t, int64(3), parsed.summary.Inputs)
				require.Equal(t, int64(3), parsed.summary.Enumerated)
				require.Equal(t, int64(3), parsed.summary.Processed)
				require.Equal(t, int64(2), parsed.summary.Emitted.ReflowInput)
				require.Equal(t, int64(1), parsed.summary.Errors)
				require.Equal(t, int64(1), parsed.summary.ErrorsByCode[output.ErrCodeTimeout])

				if stallKey == "stall-mid-body.txt" && mode.name == "until_resolved" {
					// Request 1 (0-15) + Request 2 (16-127) = 2 range calls; must NOT retry mid-body on idle timeout.
					require.Equal(t, int32(2), midBodyRangeCalls.Load(), "idle timeout must not trigger mid-body range retry")
				}
			})
		}
	}

	for _, mode := range []struct {
		name string
		cfg  string
	}{
		{"fixed_window", fixedCfg},
		{"until_resolved", untilCfg},
	} {
		t.Run("slow_moving_succeeds_"+mode.name, func(t *testing.T) {
			parsed, exitCode, elapsed := runProbe(t, mode.cfg, []string{"slow-moving.txt"})
			require.Equal(t, 0, exitCode)
			require.Greater(t, elapsed, readTimeout, "total read time must exceed single idle timeout window")
			require.Empty(t, parsed.errors)
			require.Len(t, parsed.reflowInputs, 1)
			require.Equal(t, "moving", parsed.reflowInputs[0].Vars["tag"])
			require.Equal(t, "completed", parsed.summary.Termination)
		})
	}
}

func TestContentProbe_HTTP429And503ErrorCodesEndToEnd(t *testing.T) {
	saveAndResetContentProbeTestFlags(t)

	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_MAX_ATTEMPTS", "1")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
		switch key {
		case "head-bare-429.txt":
			w.WriteHeader(http.StatusTooManyRequests)
		case "get-xml-429.txt":
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", "32")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>TooManyRequests</Code><Message>Rate exceeded</Message></Error>`)
		case "get-slowdown-503.txt":
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Length", "32")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>SlowDown</Code><Message>Slow down</Message></Error>`)
		case "head-bare-503.txt":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfgPath := filepath.Join(t.TempDir(), "probe.yaml")
	require.NoError(t, os.WriteFile(cfgPath, []byte("extract:\n  - name: tag\n    type: regex\n    pattern: 'tag=([a-z]+)'\n    group: 1\n    required: true\n    on_missing: fail\n"), 0o600))

	contentProbeStdin = true
	contentProbeConcurrency = 1
	contentProbeBytes = 64
	contentProbeConfigPath = cfgPath
	contentProbeEmit = "reflow-input"
	contentProbeRegion = "us-east-1"
	contentProbeEndpoint = srv.URL
	contentProbeReadTimeout = 0

	inputs := strings.Join([]string{
		"s3://test-bucket/head-bare-429.txt",
		"s3://test-bucket/get-xml-429.txt",
		"s3://test-bucket/get-slowdown-503.txt",
		"s3://test-bucket/head-bare-503.txt",
	}, "\n") + "\n"

	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetIn(strings.NewReader(inputs))
	var out bytes.Buffer
	cmd.SetOut(&out)

	err := runContentProbe(cmd, nil)
	require.Error(t, err)
	parsed := parseContentProbeOutputLines(t, out.String())
	require.Len(t, parsed.errors, 4)

	codesByKey := map[string]string{}
	for _, e := range parsed.errors {
		codesByKey[e.Key] = e.Code
	}
	require.Equal(t, output.ErrCodeThrottled, codesByKey["head-bare-429.txt"])
	require.Equal(t, output.ErrCodeThrottled, codesByKey["get-xml-429.txt"])
	require.Equal(t, output.ErrCodeThrottled, codesByKey["get-slowdown-503.txt"])
	require.Equal(t, output.ErrCodeProviderUnavailable, codesByKey["head-bare-503.txt"])
	require.Equal(t, int64(3), parsed.summary.ErrorsByCode[output.ErrCodeThrottled])
	require.Equal(t, int64(1), parsed.summary.ErrorsByCode[output.ErrCodeProviderUnavailable])
}
