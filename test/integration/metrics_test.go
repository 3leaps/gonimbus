package integration

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/3leaps/gonimbus/internal/observability"
	"github.com/3leaps/gonimbus/internal/server"
	"github.com/3leaps/gonimbus/internal/server/handlers"
	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cleanupMetrics tears down global telemetry state so each test starts clean.
// This matters in sandboxes where lingering exporters can block future binds.
func cleanupMetrics(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		if observability.PrometheusExporter != nil {
			_ = observability.PrometheusExporter.Stop()
			observability.PrometheusExporter = nil
		}
		observability.TelemetrySystem = nil
	})
}

// isPermissionError normalizes OS-specific permission errors (macOS/Linux/BSD)
// so we can gracefully skip when loopback sockets are blocked.
func isPermissionError(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EACCES) {
		return true
	}

	msg := strings.ToLower(err.Error())
	for _, fragment := range []string{"permission denied", "operation not permitted", "not permitted"} {
		if strings.Contains(msg, fragment) {
			return true
		}
	}

	return false
}

// initMetricsOrSkip attempts to start the metrics exporter; if the environment
// forbids network binds we skip instead of failing the entire suite.
func initMetricsOrSkip(t *testing.T) {
	t.Helper()

	if err := observability.InitMetrics("test", 0, "test"); err != nil {
		if isPermissionError(err) {
			t.Skipf("skipping metrics tests due to sandbox permissions: %v", err)
		}
		require.NoError(t, err)
	}

	cleanupMetrics(t)
}

// newTestServer binds to IPv4 loopback explicitly (avoiding IPv6-only defaults)
// and skips when the sandbox refuses to open sockets.
func newTestServer(t *testing.T, setup func(*chi.Mux)) (*httptest.Server, *http.Client) {
	t.Helper()
	srv := server.New("127.0.0.1", 0)
	if setup != nil {
		if mux, ok := srv.Handler().(*chi.Mux); ok {
			setup(mux)
		}
	}

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		if isPermissionError(err) {
			t.Skipf("skipping metrics server setup: %v", err)
		}
		require.NoError(t, err)
	}

	ts := &httptest.Server{
		Listener: listener,
		Config:   &http.Server{Handler: srv.Handler()},
	}
	ts.Start()
	t.Cleanup(ts.Close)
	return ts, ts.Client()
}

func TestMetricsEndpoint_Integration(t *testing.T) {
	observability.InitCLILogger("test", false)
	observability.InitServerLogger("test", "info")

	initMetricsOrSkip(t)

	handlers.InitHealthManager("test")

	ts, client := newTestServer(t, func(mux *chi.Mux) {
		mux.Get("/fast", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("fast response"))
		})
		mux.Get("/slow", func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(50 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("slow response"))
		})
		mux.Get("/error", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("error response"))
		})
	})

	serverURL := ts.URL

	const numRequests = 50
	const numWorkers = 10

	requestChan := make(chan int, numRequests)
	for i := 0; i < numRequests; i++ {
		requestChan <- i
	}
	close(requestChan)

	start := time.Now()

	var wg sync.WaitGroup
	wg.Add(numWorkers)
	for i := 0; i < numWorkers; i++ {
		go func() {
			defer wg.Done()
			for reqNum := range requestChan {
				var path string
				switch reqNum % 4 {
				case 0:
					path = "/fast"
				case 1:
					path = "/slow"
				case 2:
					path = "/error"
				default:
					path = "/health"
				}

				resp, err := client.Get(serverURL + path)
				if err == nil {
					require.NoError(t, resp.Body.Close())
				}
			}
		}()
	}
	wg.Wait()

	elapsed := time.Since(start)

	// The Prometheus exporter refreshes its text snapshot asynchronously; poll
	// briefly so loaded runners do not observe a pre-flush empty body. Require
	// each workload endpoint on actual samples from both required metric
	// families so scrape-generated /metrics samples or other series cannot
	// satisfy the check.
	workloadEndpoints := []string{"/fast", "/slow", "/error", "/health"}
	var metricsContent string
	require.Eventually(t, func() bool {
		resp, err := client.Get(serverURL + "/metrics")
		if err != nil {
			return false
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			return false
		}
		metricsContent = string(body)
		for _, ep := range workloadEndpoints {
			if !hasMetricSampleForEndpoint(metricsContent, "test_http_requests_total", ep) ||
				!hasMetricSampleForEndpoint(metricsContent, "test_http_request_duration_ms", ep) {
				return false
			}
		}
		return true
	}, 3*time.Second, 25*time.Millisecond, "metrics endpoint should expose HTTP request and duration metrics for workload endpoints")

	for _, ep := range workloadEndpoints {
		assert.True(t, hasMetricSampleForEndpoint(metricsContent, "test_http_requests_total", ep), "Should have HTTP request counter sample for %s", ep)
		assert.True(t, hasMetricSampleForEndpoint(metricsContent, "test_http_request_duration_ms", ep), "Should have HTTP duration sample for %s", ep)
	}
	assert.True(t, elapsed < 5*time.Second, "Load test should complete in reasonable time")
	t.Logf("Load test completed: %d requests in %v (%.2f req/s)", numRequests, elapsed, float64(numRequests)/elapsed.Seconds())
}

func TestMetricsEndpoint_PrometheusFormat(t *testing.T) {
	observability.InitCLILogger("test", false)
	observability.InitServerLogger("test", "info")

	initMetricsOrSkip(t)

	handlers.InitHealthManager("test")

	ts, client := newTestServer(t, func(mux *chi.Mux) {
		mux.Get("/format-test", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"message": "format test"}`))
		})
	})

	serverURL := ts.URL

	resp, err := client.Get(serverURL + "/format-test")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	var (
		contentType    string
		metricsContent string
	)
	require.Eventually(t, func() bool {
		resp, err := client.Get(serverURL + "/metrics")
		if err != nil {
			return false
		}
		ct := resp.Header.Get("Content-Type")
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			return false
		}
		contentType = ct
		metricsContent = string(body)
		return hasMetricSampleForEndpoint(metricsContent, "test_http_requests_total", "/format-test")
	}, 3*time.Second, 25*time.Millisecond, "metrics endpoint should expose Prometheus metrics for /format-test")
	assert.True(t,
		contentType == "text/plain; version=0.0.4" ||
			contentType == "text/plain; version=0.0.4; charset=utf-8",
		"Expected Prometheus content type, got: %s", contentType)
	assert.True(t, hasMetricSampleForEndpoint(metricsContent, "test_http_requests_total", "/format-test"), "Should have /format-test request counter sample")

	lines := strings.Split(strings.TrimSpace(metricsContent), "\n")
	hasValidMetrics := false
	for _, line := range lines {
		if strings.HasPrefix(line, "#") {
			continue
		}
		if strings.Contains(line, "{") && len(strings.Fields(line)) >= 2 {
			hasValidMetrics = true
			break
		}
	}
	assert.True(t, hasValidMetrics, "Should have valid Prometheus metric lines")

	metricLines := 0
	for _, line := range lines {
		if !strings.HasPrefix(line, "#") && strings.TrimSpace(line) != "" {
			metricLines++
		}
	}
	assert.Greater(t, metricLines, 0, "Should have actual metric values")
}

func TestMetricsEndpoint_WithTelemetryDisabled(t *testing.T) {
	observability.InitCLILogger("test", false)
	observability.InitServerLogger("test", "info")

	originalExporter := observability.PrometheusExporter
	originalTelemetry := observability.TelemetrySystem
	observability.PrometheusExporter = nil
	observability.TelemetrySystem = nil
	t.Cleanup(func() {
		observability.PrometheusExporter = originalExporter
		observability.TelemetrySystem = originalTelemetry
	})

	originalEnabled := os.Getenv("GONIMBUS_METRICS_ENABLED")
	_ = os.Setenv("GONIMBUS_METRICS_ENABLED", "false")
	t.Cleanup(func() {
		if originalEnabled != "" {
			_ = os.Setenv("GONIMBUS_METRICS_ENABLED", originalEnabled)
		} else {
			_ = os.Unsetenv("GONIMBUS_METRICS_ENABLED")
		}
	})

	handlers.InitHealthManager("test")

	ts, client := newTestServer(t, func(mux *chi.Mux) {
		mux.Get("/test", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("test"))
		})
	})

	serverURL := ts.URL

	resp, err := client.Get(serverURL + "/test")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	resp, err = client.Get(serverURL + "/metrics")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
}

// Test with real command execution
func TestMetrics_CommandIntegration(t *testing.T) {
	t.Skip("Command integration test skipped - cmd.NewRootCommand not exported")
}

// hasMetricSampleForEndpoint reports whether body contains a valid non-comment
// Prometheus sample line for metricFamily (exact family name or histogram
// _bucket/_sum/_count member) with an exact endpoint="<endpoint>" label and a
// parseable numeric sample value.
func hasMetricSampleForEndpoint(body, metricFamily, endpoint string) bool {
	labelNeedle := `endpoint="` + endpoint + `"`
	for _, rawLine := range strings.Split(body, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		openBrace := strings.IndexByte(line, '{')
		closeBrace := strings.IndexByte(line, '}')
		if openBrace <= 0 || closeBrace <= openBrace {
			continue
		}
		name := line[:openBrace]
		if name != metricFamily &&
			name != metricFamily+"_bucket" &&
			name != metricFamily+"_sum" &&
			name != metricFamily+"_count" {
			continue
		}
		// Require a parseable numeric sample value after the label block.
		fields := strings.Fields(line[closeBrace+1:])
		if len(fields) == 0 {
			continue
		}
		if _, err := strconv.ParseFloat(fields[0], 64); err != nil {
			continue
		}
		// Match exact label key=value token inside {...}.
		for _, pair := range strings.Split(line[openBrace+1:closeBrace], ",") {
			if strings.TrimSpace(pair) == labelNeedle {
				return true
			}
		}
	}
	return false
}

func TestHasMetricSampleForEndpoint(t *testing.T) {
	// Mixed-series, lookalike-label, unrelated-suffix, and missing-value
	// negative controls must all be rejected.
	negativeBody := strings.Join([]string{
		`# TYPE test_http_requests_total counter`,
		`test_http_requests_total{endpoint="/metrics",method="GET",status="200"} 1`,
		`test_http_request_duration_ms_count{endpoint="/metrics",method="GET",status="200"} 1`,
		`test_http_request_size_bytes{endpoint="/fast",method="GET"} 0`,
		`test_http_requests_total{previous_endpoint="/fast",method="GET"} 1`,
		`test_http_requests_total_backup{endpoint="/fast",method="GET"} 1`,
		`test_http_requests_total{endpoint="/fast",method="GET"}`,
		`test_http_requests_total{endpoint="/fast",method="GET"} notanumber`,
	}, "\n")
	require.False(t, hasMetricSampleForEndpoint(negativeBody, "test_http_requests_total", "/fast"))
	require.False(t, hasMetricSampleForEndpoint(negativeBody, "test_http_request_duration_ms", "/fast"))

	validBody := strings.Join([]string{
		`test_http_requests_total{endpoint="/fast",method="GET",status="200"} 12`,
		`test_http_request_duration_ms_sum{endpoint="/fast",method="GET",status="200"} 4.2`,
	}, "\n")
	require.True(t, hasMetricSampleForEndpoint(validBody, "test_http_requests_total", "/fast"))
	require.True(t, hasMetricSampleForEndpoint(validBody, "test_http_request_duration_ms", "/fast"))
}
