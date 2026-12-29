package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/fulmenhq/gofulmen/signals"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	errwrap "github.com/3leaps/gonimbus/internal/errors"
	"github.com/3leaps/gonimbus/internal/observability"
	"github.com/3leaps/gonimbus/internal/server"
	"github.com/3leaps/gonimbus/internal/server/handlers"
)

var (
	serverPort int
	serverHost string
)

// signalHealthChecker implements HealthChecker for signal system
type signalHealthChecker struct{}

func (s signalHealthChecker) CheckHealth(ctx context.Context) error {
	// Check if signal system is responsive
	// This is a basic check - in production you might want more sophisticated checks
	return nil // Signal handlers are registered and ready
}

// telemetryHealthChecker ensures telemetry system and exporter are available
type telemetryHealthChecker struct{}

func (telemetryHealthChecker) CheckHealth(ctx context.Context) error {
	if observability.TelemetrySystem == nil || observability.PrometheusExporter == nil {
		return errwrap.NewInternalError("telemetry system not initialized")
	}
	return nil
}

// identityHealthChecker validates app identity metadata
type identityHealthChecker struct {
	binaryName string
	envPrefix  string
	configName string
}

func (i identityHealthChecker) CheckHealth(ctx context.Context) error {
	switch {
	case i.binaryName == "":
		return errwrap.NewConfigInvalidError("app identity missing binary name")
	case i.envPrefix == "":
		return errwrap.NewConfigInvalidError("app identity missing env prefix")
	case i.configName == "":
		return errwrap.NewConfigInvalidError("app identity missing config name")
	}
	return nil
}

var serveCmd = &cobra.Command{
	Use:   "serve",
	Short: "Start the HTTP server",
	Long: `Start the HTTP server with graceful shutdown support.

Signal Handling:
  • Ctrl+C (SIGINT) or SIGTERM: Graceful shutdown
  • Ctrl+C twice within 2s: Force quit
  • SIGHUP: Config reload (placeholder - restart recommended)

The server will cleanly shut down the HTTP server and flush logs on shutdown.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		// Get app identity for telemetry namespace
		identity := GetAppIdentity()
		namespace := identity.TelemetryNamespace()

		// Initialize server logger with namespace
		logLevel := viper.GetString("logging.level")
		observability.InitServerLogger(identity.BinaryName, logLevel, namespace)

		metricsPort := viper.GetInt("metrics.port")
		if metricsPort == 0 {
			metricsPort = 9090
		}

		// Initialize metrics with namespace
		if err := observability.InitMetrics(identity.BinaryName, metricsPort, namespace); err != nil {
			observability.ServerLogger.Error("Failed to initialize metrics",
				zap.Error(err))
			return errwrap.WrapInternal(cmd.Context(), err, "metrics initialization failed")
		}

		observability.ServerLogger.Info("Initializing server",
			zap.String("service", identity.BinaryName),
			zap.String("namespace", namespace),
			zap.String("version", versionInfo.Version),
			zap.String("host", serverHost),
			zap.Int("port", serverPort),
			zap.Int("metrics_port", metricsPort))

		// Initialize health manager
		handlers.InitHealthManager(versionInfo.Version)
		hm := handlers.GetHealthManager()
		hm.RegisterChecker("signal_handlers", signalHealthChecker{})
		hm.RegisterChecker("telemetry", telemetryHealthChecker{})
		hm.RegisterChecker("app_identity", identityHealthChecker{
			binaryName: identity.BinaryName,
			envPrefix:  identity.EnvPrefix,
			configName: identity.ConfigName,
		})

		serverOpts, err := serveServerOptions(cmd.Context(), serverHost)
		if err != nil {
			return err
		}

		// Get shutdown timeout from config
		shutdownTimeout := viper.GetDuration("server.shutdown_timeout")
		if shutdownTimeout == 0 {
			shutdownTimeout = 10 * time.Second
		}

		sigMgr, err := newServeSignalManager(shutdownTimeout)
		if err != nil {
			return errwrap.WrapInternal(cmd.Context(), err, "signal manager initialization failed")
		}

		var (
			srv          *server.Server
			reloadMu     sync.Mutex
			shutdownOnce sync.Once
			shutdownErr  error
		)

		reloadConfig := func(ctx context.Context) error {
			reloadMu.Lock()
			defer reloadMu.Unlock()

			observability.ServerLogger.Info("Received SIGHUP: attempting config reload")
			if err := viper.ReadInConfig(); err != nil {
				if _, ok := err.(viper.ConfigFileNotFoundError); ok {
					observability.ServerLogger.Info("No config file found - using defaults and environment variables")
					return nil
				}
				observability.ServerLogger.Error("Failed to reload config file",
					zap.String("file", viper.ConfigFileUsed()),
					zap.Error(err))
				return errwrap.WrapConfigInvalid(ctx, err, "config reload failed")
			}

			observability.ServerLogger.Info("Configuration reloaded successfully",
				zap.String("file", viper.ConfigFileUsed()))
			return nil
		}

		flushLogs := func() {
			observability.ServerLogger.Info("Flushing logger...")
			if err := observability.ServerLogger.Sync(); err != nil {
				// Sync errors are often benign (stdout/stderr already closed)
				observability.ServerLogger.Warn("Logger sync returned error (may be benign)",
					zap.Error(err))
			}
		}

		shutdownServer := func() {
			if srv == nil {
				return
			}
			observability.ServerLogger.Info("Shutting down HTTP server...")
			shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()

			if err := srv.Shutdown(shutdownCtx); err != nil {
				shutdownErr = errwrap.WrapInternal(shutdownCtx, err, "server shutdown failed")
				return
			}
			observability.ServerLogger.Info("HTTP server stopped gracefully")
		}

		gracefulShutdown := func() {
			shutdownOnce.Do(func() {
				shutdownServer()
				flushLogs()
			})
		}

		// Register graceful shutdown hook (idempotent with admin/context shutdown).
		sigMgr.OnShutdown(gracefulShutdown)

		// Register config reload handler (SIGHUP) on platforms that subscribe to "hup".
		_, _ = sigMgr.Handle("hup", func(_ string) {
			_ = reloadConfig(cmd.Context())
		})

		serverOpts.SignalDispatcher = func(ctx context.Context, signalID string) error {
			switch signalID {
			case "hup":
				return reloadConfig(ctx)
			case "term", "int":
				go func() {
					gracefulShutdown()
					sigMgr.Stop()
				}()
				return nil
			default:
				return fmt.Errorf("unsupported signal %q", signalID)
			}
		}

		// Create server
		srv = server.NewWithOptions(serverHost, serverPort, serverOpts)

		// Set app identity for handlers
		handlers.SetAppIdentity(identity)

		if err := runServeLifecycle(
			cmd.Context(),
			func() error {
				observability.ServerLogger.Info("Starting HTTP server...",
					zap.String("host", serverHost),
					zap.Int("port", serverPort))
				return srv.Start()
			},
			func(ctx context.Context) error {
				return runServeSignalManager(ctx, sigMgr, gracefulShutdown)
			},
			sigMgr.Stop,
			gracefulShutdown,
		); err != nil {
			return err
		}
		if shutdownErr != nil {
			return shutdownErr
		}

		return nil
	},
}

func newServeSignalPolicy(shutdownTimeout time.Duration) (*signals.ManagerPolicy, error) {
	base, err := signals.FulmenDefaultPolicy()
	if err != nil {
		return nil, err
	}
	intGrace := signals.FulmenDefaultIntGraceMs
	termGrace := signals.FulmenDefaultTermGraceMs
	if ms := shutdownTimeout.Milliseconds(); ms > 0 {
		var minGrace uint64
		if uint64(ms) >= signals.MaxGraceMs-2_000 { // #nosec G115 -- ms > 0 checked above
			minGrace = signals.MaxGraceMs
		} else {
			minGrace = uint64(ms) + 2_000 // #nosec G115 -- ms > 0 and bounded below MaxGraceMs above
		}
		if minGrace > intGrace {
			intGrace = minGrace
		}
		if minGrace > termGrace {
			termGrace = minGrace
		}
	}
	var dtPtr *signals.DoubleTap
	if dt, ok := base.DoubleTap(); ok {
		dtCopy := dt
		dtPtr = &dtCopy
	}
	return signals.NewManagerPolicy(
		base.Subscriptions(),
		dtPtr,
		signals.GraceMs{
			Int:  &intGrace,
			Term: &termGrace,
		},
	)
}

func newServeSignalManager(shutdownTimeout time.Duration) (*signals.Manager, error) {
	policy, err := newServeSignalPolicy(shutdownTimeout)
	if err != nil {
		return nil, err
	}
	mgr := signals.NewManager(policy)
	mgr.SetExitAdapter(signals.ProcessExitAdapter)
	return mgr, nil
}

func runServeSignalManager(ctx context.Context, mgr *signals.Manager, onContextCancel func()) error {
	if _, err := mgr.Start(); err != nil {
		if errors.Is(err, signals.ErrStopped) {
			return nil
		}
		return err
	}
	stopDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			if onContextCancel != nil {
				onContextCancel()
			}
			mgr.Stop()
		case <-stopDone:
		}
	}()
	mgr.Wait()
	close(stopDone)
	return nil
}

func runServeLifecycle(
	ctx context.Context,
	startServer func() error,
	runSignals func(context.Context) error,
	stopSignals func(),
	gracefulShutdown func(),
) error {
	serverErrCh := make(chan error, 1)
	sigErrCh := make(chan error, 1)

	go func() {
		err := startServer()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
			if stopSignals != nil {
				stopSignals()
			}
			return
		}
		serverErrCh <- nil
	}()

	go func() {
		err := runSignals(ctx)
		if errors.Is(err, signals.ErrStopped) {
			err = nil
		}
		if err != nil && observability.ServerLogger != nil {
			observability.ServerLogger.Error("Signal handler error", zap.Error(err))
		}
		sigErrCh <- err
	}()

	var srvErr, sigErr error
	select {
	case srvErr = <-serverErrCh:
		if srvErr != nil {
			if stopSignals != nil {
				stopSignals()
			}
			if err := <-sigErrCh; err != nil {
				srvErr = errors.Join(srvErr, err)
			}
			return errwrap.WrapInternal(ctx, srvErr, "server error")
		}
		sigErr = <-sigErrCh
	case sigErr = <-sigErrCh:
		if gracefulShutdown != nil {
			gracefulShutdown()
		}
		srvErr = <-serverErrCh
		if srvErr != nil {
			return errwrap.WrapInternal(ctx, srvErr, "server error")
		}
	}
	if sigErr != nil {
		return errwrap.WrapInternal(ctx, sigErr, "signal handler error")
	}
	return nil
}

func listenForServeSignals(ctx context.Context, errChan chan<- error, listen func(context.Context) error) error {
	err := listen(ctx)
	select {
	case errChan <- err:
	default:
	}
	return err
}

func init() {
	rootCmd.AddCommand(serveCmd)

	serveCmd.Flags().StringVar(&serverHost, "host", "localhost", "server host")
	serveCmd.Flags().IntVarP(&serverPort, "port", "p", 8080, "server port")

	_ = viper.BindPFlag("server.host", serveCmd.Flags().Lookup("host"))
	_ = viper.BindPFlag("server.port", serveCmd.Flags().Lookup("port"))
}

func serveServerOptions(ctx context.Context, host string) (server.Options, error) {
	if !isLoopbackServeHost(host) {
		return server.Options{}, errwrap.NewConfigInvalidError("local job control API requires a loopback serve host; use --host localhost or --host 127.0.0.1")
	}
	jobsRoot, err := indexJobsRootDir()
	if err != nil {
		return server.Options{}, errwrap.WrapInternal(ctx, err, "resolve jobs root")
	}
	invocation, err := resolvedCurrentIndexBuildInvocation()
	if err != nil {
		return server.Options{}, errwrap.WrapInternal(ctx, err, "resolve job runner invocation")
	}
	return server.Options{JobsRoot: jobsRoot, JobsInvocation: &invocation}, nil
}

func isLoopbackServeHost(host string) bool {
	host = strings.TrimSpace(host)
	if host == "" {
		return false
	}
	if splitHost, _, err := net.SplitHostPort(host); err == nil {
		host = splitHost
	}
	host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
