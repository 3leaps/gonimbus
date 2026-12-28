package cmd

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fulmenhq/gofulmen/signals"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	errwrap "github.com/3leaps/gonimbus/internal/errors"
	"github.com/3leaps/gonimbus/internal/observability"
	"github.com/3leaps/gonimbus/internal/server"
)

func TestSignalHealthChecker(t *testing.T) {
	checker := signalHealthChecker{}

	t.Run("always returns nil", func(t *testing.T) {
		err := checker.CheckHealth(context.Background())
		assert.NoError(t, err)
	})
}

func TestTelemetryHealthChecker(t *testing.T) {
	checker := telemetryHealthChecker{}

	t.Run("returns error when telemetry not initialized", func(t *testing.T) {
		// Save and restore
		origTelemetry := observability.TelemetrySystem
		origExporter := observability.PrometheusExporter
		defer func() {
			observability.TelemetrySystem = origTelemetry
			observability.PrometheusExporter = origExporter
		}()

		observability.TelemetrySystem = nil
		observability.PrometheusExporter = nil

		err := checker.CheckHealth(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "telemetry system not initialized")
	})
}

func TestListenForServeSignalsReportsCleanShutdown(t *testing.T) {
	errChan := make(chan error, 1)

	err := listenForServeSignals(t.Context(), errChan, func(context.Context) error {
		return nil
	})

	require.NoError(t, err)
	require.NoError(t, <-errChan)
}

func TestListenForServeSignalsReportsErrors(t *testing.T) {
	errChan := make(chan error, 1)
	wantErr := errors.New("signal listener failed")

	err := listenForServeSignals(t.Context(), errChan, func(context.Context) error {
		return wantErr
	})

	require.ErrorIs(t, err, wantErr)
	require.ErrorIs(t, <-errChan, wantErr)
}

func TestIdentityHealthChecker(t *testing.T) {
	tests := []struct {
		name       string
		binaryName string
		envPrefix  string
		configName string
		wantErr    bool
		errContain string
	}{
		{
			name:       "all fields valid",
			binaryName: "myapp",
			envPrefix:  "MYAPP",
			configName: "myapp",
			wantErr:    false,
		},
		{
			name:       "missing binary name",
			binaryName: "",
			envPrefix:  "MYAPP",
			configName: "myapp",
			wantErr:    true,
			errContain: "missing binary name",
		},
		{
			name:       "missing env prefix",
			binaryName: "myapp",
			envPrefix:  "",
			configName: "myapp",
			wantErr:    true,
			errContain: "missing env prefix",
		},
		{
			name:       "missing config name",
			binaryName: "myapp",
			envPrefix:  "MYAPP",
			configName: "",
			wantErr:    true,
			errContain: "missing config name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checker := identityHealthChecker{
				binaryName: tt.binaryName,
				envPrefix:  tt.envPrefix,
				configName: tt.configName,
			}

			err := checker.CheckHealth(context.Background())
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errContain)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestIsLoopbackServeHost(t *testing.T) {
	tests := []struct {
		name string
		host string
		want bool
	}{
		{name: "localhost", host: "localhost", want: true},
		{name: "localhost with port", host: "localhost:8080", want: true},
		{name: "ipv4 loopback", host: "127.0.0.1", want: true},
		{name: "ipv4 loopback range", host: "127.1.2.3", want: true},
		{name: "ipv6 loopback", host: "::1", want: true},
		{name: "bracketed ipv6 loopback", host: "[::1]", want: true},
		{name: "bracketed ipv6 loopback with port", host: "[::1]:8080", want: true},
		{name: "empty host", host: "", want: false},
		{name: "all ipv4 interfaces", host: "0.0.0.0", want: false},
		{name: "all ipv6 interfaces", host: "::", want: false},
		{name: "lan ipv4", host: "192.168.1.20", want: false},
		{name: "public hostname", host: "gonimbus.example.com", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, isLoopbackServeHost(tt.host))
		})
	}
}

func TestServeServerOptionsRejectsNonLoopbackHost(t *testing.T) {
	_, err := serveServerOptions(t.Context(), "0.0.0.0")

	require.Error(t, err)
	require.Contains(t, err.Error(), "local job control API requires a loopback serve host")
}

func TestRunServeSignalManagerStopsOnContextCancel(t *testing.T) {
	mgr, err := newServeSignalManager(12 * time.Second)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	var cancelled atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- runServeSignalManager(ctx, mgr, func() {
			cancelled.Store(true)
		})
	}()

	time.Sleep(25 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for runServeSignalManager to stop after context cancellation")
	}
	require.True(t, cancelled.Load())
	require.True(t, mgr.Stopped())
}

func TestNewServeSignalManagerGraceBounds(t *testing.T) {
	tests := []struct {
		name            string
		shutdownTimeout time.Duration
		wantIntGrace    uint64
		wantTermGrace   uint64
	}{
		{
			name:            "non-positive keeps fulmen defaults",
			shutdownTimeout: 0,
			wantIntGrace:    signals.FulmenDefaultIntGraceMs,
			wantTermGrace:   signals.FulmenDefaultTermGraceMs,
		},
		{
			name:            "negative keeps fulmen defaults",
			shutdownTimeout: -5 * time.Second,
			wantIntGrace:    signals.FulmenDefaultIntGraceMs,
			wantTermGrace:   signals.FulmenDefaultTermGraceMs,
		},
		{
			name:            "10s raises int grace above 5s default while preserving 30s term grace",
			shutdownTimeout: 10 * time.Second,
			wantIntGrace:    12_000,
			wantTermGrace:   signals.FulmenDefaultTermGraceMs,
		},
		{
			name:            "45s raises both int and term grace",
			shutdownTimeout: 45 * time.Second,
			wantIntGrace:    47_000,
			wantTermGrace:   47_000,
		},
		{
			name:            "clamps at MaxGraceMs boundary without overflow",
			shutdownTimeout: time.Duration(signals.MaxGraceMs)*time.Millisecond + 10*time.Minute,
			wantIntGrace:    signals.MaxGraceMs,
			wantTermGrace:   signals.FulmenDefaultTermGraceMs,
		},
	}
	// Fix expected term grace for max case (MaxGraceMs > FulmenDefaultTermGraceMs).
	tests[len(tests)-1].wantTermGrace = signals.MaxGraceMs

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy, err := newServeSignalPolicy(tt.shutdownTimeout)
			require.NoError(t, err)
			mgr, err := newServeSignalManager(tt.shutdownTimeout)
			require.NoError(t, err)
			require.NotNil(t, mgr)
			grace := policy.GraceMs()
			require.NotNil(t, grace.Int)
			require.NotNil(t, grace.Term)
			require.Equal(t, tt.wantIntGrace, *grace.Int)
			require.Equal(t, tt.wantTermGrace, *grace.Term)
		})
	}
}

func TestRunServeLifecyclePreservesServerStartupErrorWhenSignalsExitFirst(t *testing.T) {
	bindErr := errors.New("listen tcp 127.0.0.1:8080: bind: address already in use")

	for i := 0; i < 64; i++ {
		mgr, err := newServeSignalManager(5 * time.Second)
		require.NoError(t, err)

		gotErr := runServeLifecycle(
			t.Context(),
			func() error {
				return bindErr
			},
			func(ctx context.Context) error {
				return runServeSignalManager(ctx, mgr, nil)
			},
			mgr.Stop,
			nil,
		)
		require.Error(t, gotErr)
		env := errwrap.EnsureEnvelope(gotErr)
		require.Equal(t, "server error", env.Message)
		require.Equal(t, bindErr.Error(), env.Context["wrapped_error"])
	}
}

func TestRunServeLifecycleShutsDownServerOnSignalStartFailure(t *testing.T) {
	sigStartErr := errors.New("signal registration failed")
	serverStopped := make(chan struct{})
	var shutdownCalled atomic.Bool

	gotErr := runServeLifecycle(
		t.Context(),
		func() error {
			<-serverStopped
			return http.ErrServerClosed
		},
		func(context.Context) error {
			return sigStartErr
		},
		func() {},
		func() {
			if shutdownCalled.CompareAndSwap(false, true) {
				close(serverStopped)
			}
		},
	)
	require.Error(t, gotErr)
	env := errwrap.EnsureEnvelope(gotErr)
	require.Equal(t, "signal handler error", env.Message)
	require.Equal(t, sigStartErr.Error(), env.Context["wrapped_error"])
	require.True(t, shutdownCalled.Load())
}

func TestServerShutdownBeforeStartIsRaceSafe(t *testing.T) {
	observability.InitServerLogger("gonimbus-test", "error", "gonimbus_test")
	srv := server.New("127.0.0.1", 0)
	require.NoError(t, srv.Shutdown(t.Context()))
}
