package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"os"
	"strings"

	"github.com/fulmenhq/gofulmen/signals"
	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"github.com/3leaps/gonimbus/internal/appid"
	"github.com/3leaps/gonimbus/internal/observability"
	"github.com/3leaps/gonimbus/internal/server/handlers"
)

// registerRoutes registers all HTTP routes
func (s *Server) registerRoutes(opts Options) {
	// Standard health endpoints per Workhorse §9
	s.router.Get("/health", handlers.HealthHandler)
	s.router.Get("/health/live", handlers.LivenessHandler)
	s.router.Get("/health/ready", handlers.ReadinessHandler)
	s.router.Get("/health/startup", handlers.StartupHandler)

	// Version endpoint
	s.router.Get("/version", handlers.VersionHandler)

	// Metrics endpoint (in server package to access HandleError)
	s.router.Get("/metrics", MetricsHandler)

	// Admin signal endpoint (optional, requires GONIMBUS_ADMIN_TOKEN)
	s.registerAdminEndpoint(opts)

	if strings.TrimSpace(opts.JobsRoot) != "" {
		jobs := handlers.NewJobsHandler(opts.JobsRoot, opts.JobsInvocation)
		s.router.Post("/api/v1/jobs", jobs.Submit)
		s.router.Get("/api/v1/jobs", jobs.List)
		s.router.Get("/api/v1/jobs/{job_id}", jobs.Status)
		s.router.Delete("/api/v1/jobs/{job_id}", jobs.Cancel)
	}
}

// registerAdminEndpoint optionally registers the admin signal endpoint
func (s *Server) registerAdminEndpoint(opts Options) {
	// Get admin token from environment (identity-aware)
	ctx := context.Background()
	identity, _ := appid.Get(ctx)
	envPrefix := "WORKHORSE_"
	if identity != nil && identity.EnvPrefix != "" {
		envPrefix = identity.EnvPrefix
	}

	adminToken := os.Getenv(envPrefix + "ADMIN_TOKEN")
	logger := observability.ServerLogger

	if adminToken == "" {
		if logger != nil {
			logger.Debug("Admin signal endpoint disabled (no " + envPrefix + "ADMIN_TOKEN set)")
		}
		return
	}

	endpoint := signals.NewAdminSignalEndpoint(
		opts.SignalDispatcher,
		signals.AdminSignalEndpointConfig{
			AllowedSignals: []string{"HUP", "TERM", "INT"},
			Logger: func(ev signals.SignalEndpointLogEvent) {
				if logger == nil {
					return
				}
				if ev.Status == "accepted" {
					logger.Info("Admin signal accepted",
						zap.String("signal", ev.Signal),
						zap.String("correlation_id", ev.CorrelationID),
						zap.String("source_ip", ev.SourceIP))
					return
				}
				logger.Warn("Admin signal rejected",
					zap.String("signal", ev.Signal),
					zap.String("error", ev.Error),
					zap.String("correlation_id", ev.CorrelationID),
					zap.String("source_ip", ev.SourceIP))
			},
		},
	)

	// Wrap AdminSignalEndpoint with constant-time bearer auth and separate
	// authenticated/unauthenticated rate limiters (10 req/min, burst 5) so
	// unauthenticated probes cannot starve authenticated administrative requests.
	handler := protectAdminSignalHandler(adminToken, 10, 5, endpoint)

	// Register admin endpoint
	s.router.Post("/admin/signal", handler.ServeHTTP)

	if logger != nil {
		logger.Info("Admin signal endpoint enabled",
			zap.String("path", "/admin/signal"),
			zap.String("auth", "bearer token"),
			zap.String("rate_limit", "10/min, burst 5"))
		logger.Warn("Admin endpoint enabled - ensure this server is not exposed to public internet")
	}
}

func protectAdminSignalHandler(adminToken string, perMinute int, burst int, next http.Handler) http.Handler {
	expectedHash := sha256.Sum256([]byte("Bearer " + adminToken))
	perSec := rate.Limit(float64(perMinute) / 60.0)
	authLimiter := rate.NewLimiter(perSec, burst)
	unauthLimiter := rate.NewLimiter(perSec, burst)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHash := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		authorized := subtle.ConstantTimeCompare(gotHash[:], expectedHash[:]) == 1
		if !authorized {
			if !unauthLimiter.Allow() {
				writeAdminSignalError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
				return
			}
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeAdminSignalError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token")
			return
		}
		if !authLimiter.Allow() {
			writeAdminSignalError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeAdminSignalError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(signals.SignalEndpointErrorResponse{
		Status:  "error",
		Error:   code,
		Message: msg,
	})
}
