package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apperrors "github.com/3leaps/gonimbus/internal/errors"
	"github.com/3leaps/gonimbus/internal/server/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServerUsesStandardErrorHandlers(t *testing.T) {
	srv := New("127.0.0.1", 0)

	req := httptest.NewRequest(http.MethodGet, "/does-not-exist", nil)
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected status 404, got %d", rec.Code)
	}

	var body apperrors.HTTPErrorResponse
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}

	if body.Error.Code != "NOT_FOUND" {
		t.Fatalf("expected error code NOT_FOUND, got %s", body.Error.Code)
	}
}

func TestServer_Port(t *testing.T) {
	tests := []struct {
		name string
		port int
	}{
		{"default port", 8080},
		{"custom port", 9000},
		{"zero port", 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := New("127.0.0.1", tt.port)
			assert.Equal(t, tt.port, srv.Port())
		})
	}
}

func TestServer_Handler(t *testing.T) {
	srv := New("127.0.0.1", 8080)
	handler := srv.Handler()
	assert.NotNil(t, handler)
}

func TestServer_MethodNotAllowed(t *testing.T) {
	srv := New("127.0.0.1", 0)

	// POST to a GET-only endpoint should return 405
	req := httptest.NewRequest(http.MethodPost, "/version", nil)
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)

	var body apperrors.HTTPErrorResponse
	err := json.NewDecoder(rec.Body).Decode(&body)
	require.NoError(t, err)

	assert.Equal(t, "METHOD_NOT_ALLOWED", body.Error.Code)
}

func TestServer_RoutesRegistered(t *testing.T) {
	// Initialize health manager for health endpoint tests
	handlers.InitHealthManager("test")

	srv := New("127.0.0.1", 0)

	endpoints := []struct {
		method string
		path   string
		want   int // expected status (200 or other success code)
	}{
		{"GET", "/health", http.StatusOK},
		{"GET", "/health/live", http.StatusOK},
		{"GET", "/health/ready", http.StatusOK},
		{"GET", "/health/startup", http.StatusOK},
		{"GET", "/version", http.StatusOK},
	}

	for _, ep := range endpoints {
		t.Run(ep.method+" "+ep.path, func(t *testing.T) {
			req := httptest.NewRequest(ep.method, ep.path, nil)
			rec := httptest.NewRecorder()

			srv.Handler().ServeHTTP(rec, req)

			// Just verify route is registered and returns expected status
			assert.Equal(t, ep.want, rec.Code, "endpoint %s %s should return %d", ep.method, ep.path, ep.want)
		})
	}
}

func TestServer_JobRoutesRegisteredWhenConfigured(t *testing.T) {
	srv := NewWithOptions("127.0.0.1", 0, Options{JobsRoot: t.TempDir()})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs", nil)
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestServer_JobRoutesDisabledWithoutJobsRoot(t *testing.T) {
	srv := New("127.0.0.1", 0)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs", nil)
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	assert.Equal(t, http.StatusNotFound, rec.Code)
}

func TestServer_AdminEndpointDisabledByDefault(t *testing.T) {
	// Ensure no admin token is set
	t.Setenv("GONIMBUS_ADMIN_TOKEN", "")
	t.Setenv("WORKHORSE_ADMIN_TOKEN", "")

	srv := New("127.0.0.1", 0)

	// Admin endpoint should not be registered
	req := httptest.NewRequest(http.MethodPost, "/admin/signal", nil)
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	// Should be 404 (not found) since endpoint is not registered
	assert.Equal(t, http.StatusNotFound, rec.Code)
}

// TestServer_AdminEndpointAuthRateLimitAndDispatch exercises bearer auth,
// allowed-signal filtering, dispatch callback, and separate rate limiters.
func TestServer_AdminEndpointAuthRateLimitAndDispatch(t *testing.T) {
	t.Setenv("GONIMBUS_ADMIN_TOKEN", "secret-admin-token-123")
	t.Setenv("WORKHORSE_ADMIN_TOKEN", "secret-admin-token-123")

	var dispatched []string
	srv := NewWithOptions("127.0.0.1", 0, Options{
		SignalDispatcher: func(_ context.Context, signalID string) error {
			dispatched = append(dispatched, signalID)
			return nil
		},
	})

	// 1. Missing/wrong bearer token -> 401 (up to burst=5, then 429 on unauth limiter).
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodPost, "/admin/signal", strings.NewReader(`{"signal":"HUP"}`))
		req.Header.Set("Authorization", "Bearer wrong-token")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	}
	reqUnauthBurst := httptest.NewRequest(http.MethodPost, "/admin/signal", strings.NewReader(`{"signal":"HUP"}`))
	reqUnauthBurst.Header.Set("Authorization", "Bearer wrong-token")
	recUnauthBurst := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recUnauthBurst, reqUnauthBurst)
	require.Equal(t, http.StatusTooManyRequests, recUnauthBurst.Code)

	// 2. Unauthenticated flood does NOT starve authenticated admin requests!
	reqValid := httptest.NewRequest(http.MethodPost, "/admin/signal", strings.NewReader(`{"signal":"HUP"}`))
	reqValid.Header.Set("Authorization", "Bearer secret-admin-token-123")
	recValid := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recValid, reqValid)
	require.Equal(t, http.StatusAccepted, recValid.Code)
	require.Equal(t, []string{"hup"}, dispatched)

	// 3. Disallowed signal (USR1) -> 400 Bad Request.
	reqDisallowed := httptest.NewRequest(http.MethodPost, "/admin/signal", strings.NewReader(`{"signal":"USR1"}`))
	reqDisallowed.Header.Set("Authorization", "Bearer secret-admin-token-123")
	recDisallowed := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recDisallowed, reqDisallowed)
	require.Equal(t, http.StatusBadRequest, recDisallowed.Code)

	// 4. Exhaust remaining authenticated burst (3 more requests after the 2 above -> 429 on 6th).
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodPost, "/admin/signal", strings.NewReader(`{"signal":"TERM"}`))
		req.Header.Set("Authorization", "Bearer secret-admin-token-123")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		require.Equal(t, http.StatusAccepted, rec.Code)
	}
	reqAuthBurst := httptest.NewRequest(http.MethodPost, "/admin/signal", strings.NewReader(`{"signal":"TERM"}`))
	reqAuthBurst.Header.Set("Authorization", "Bearer secret-admin-token-123")
	recAuthBurst := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recAuthBurst, reqAuthBurst)
	require.Equal(t, http.StatusTooManyRequests, recAuthBurst.Code)
}
