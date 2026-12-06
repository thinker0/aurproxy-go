package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/thinker0/aurproxy-go/internal/config"
	"github.com/thinker0/aurproxy-go/internal/httpserver"
	"github.com/thinker0/aurproxy-go/internal/lifecycle"
	"github.com/thinker0/aurproxy-go/internal/metrics"
	"github.com/thinker0/aurproxy-go/internal/mirror"
	"github.com/thinker0/aurproxy-go/internal/proxy"
	"github.com/thinker0/aurproxy-go/internal/register"
	"github.com/thinker0/aurproxy-go/internal/source"
	"github.com/thinker0/aurproxy-go/internal/zkwatch"
)

var version = "dev"

func newLogger(levelStr string) *slog.Logger {
	lvl := slog.LevelInfo
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}

func main() {
	logger := newLogger(os.Getenv("AURPROXY_LOG_LEVEL"))
	if err := execute(os.Args[1:], logger); err != nil {
		logger.Error("aurproxy exited with error", "error", err)
		os.Exit(1)
	}
}

func execute(args []string, logger *slog.Logger) error {
	if len(args) == 0 {
		printUsage()
		return fmt.Errorf("subcommand required (run, run-replay, synchronize, version)")
	}
	switch args[0] {
	case "run":
		return cmdRun(args[1:], logger)
	case "run-replay", "run_replay":
		return cmdRunReplay(args[1:], logger)
	case "synchronize":
		return cmdSynchronize(args[1:], logger)
	case "version", "--version", "-v":
		fmt.Printf("aurproxy-go %s\n", version)
		return nil
	case "help", "--help", "-h":
		printUsage()
		return nil
	default:
		printUsage()
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "Usage: aurproxy <run|run-replay|synchronize|version> [flags]")
}

func cmdRun(args []string, logger *slog.Logger) error {
	opts, err := parseRunFlags(args)
	if err != nil {
		return err
	}
	if opts.logLevel != "" && opts.logLevel != "info" {
		logger = newLogger(opts.logLevel)
	}
	cfg, err := config.LoadConfig(opts.configSpec)
	if err != nil {
		return err
	}
	if opts.validateCommand != "" {
		cfg.ValidateCommand = opts.validateCommand
	}
	if opts.readinessURL != "" {
		cfg.ReadinessURL = opts.readinessURL
		if err := config.ValidateConfig(cfg); err != nil {
			return err
		}
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	ctx, cancelRun := context.WithCancel(sigCtx)
	defer cancelRun()

	m := metrics.New(opts.omitZeroMetrics)
	zkPool := zkwatch.NewPool(30*time.Second, logger)

	lc := lifecycle.NewManager(logger)
	// Ensure all registered shutdown hooks always execute on any error or signal exit.
	defer lc.ExecuteShutdown()

	var updater *proxy.Updater
	signalUpdate := func() {
		if updater != nil {
			updater.SignalUpdate()
		}
	}

	backend, extraRoutes, err := buildNginxBackend(cfg, zkPool, m, signalUpdate, logger)
	if err != nil {
		zkPool.CloseAll()
		return err
	}
	updater = proxy.NewUpdater(
		backend,
		time.Duration(opts.updatePeriod)*time.Second,
		time.Duration(opts.maxUpdateFrequency)*time.Second,
		m,
		logger,
	)

	var mirrorUpdater *mirror.Updater
	if opts.mirrorSource != "" {
		mu, mRoutes, err := buildMirrorUpdater(
			opts.mirrorSource,
			opts.mirrorPorts,
			opts.mirrorMaxQPS,
			time.Duration(opts.mirrorMaxUpdateFrequency)*time.Second,
			opts.mirrorTemplatePath,
			opts.mirrorPIDPath,
			opts.gorPath,
			opts.mirrorCommandPath,
			zkPool,
			m,
			logger,
		)
		if err != nil {
			zkPool.CloseAll()
			return err
		}
		mirrorUpdater = mu
		extraRoutes = append(extraRoutes, mRoutes...)
	}

	if opts.setup {
		defer zkPool.CloseAll()
		if err := updater.Setup(ctx); err != nil {
			return err
		}
		if mirrorUpdater != nil {
			return mirrorUpdater.Setup(ctx)
		}
		return nil
	}

	// Register shutdown hooks in reverse of desired execution order (LIFO):
	//   Executed 1st: reg.Remove()    (drain cloud LB while Nginx + healthchecks still serve traffic)
	//   Executed 2nd: zkPool.CloseAll() (immediately unblocks any hung ZK RPCs)
	//   Executed 3rd: updater.Stop() / mirrorUpdater.Stop()
	lc.RegisterShutdown(updater.Stop)
	if mirrorUpdater != nil {
		lc.RegisterShutdown(mirrorUpdater.Stop)
	}
	lc.RegisterShutdown(zkPool.CloseAll)

	// Start updater with an independent context (cancelled by updater.Stop()) so SIGTERM
	// keeps discovery & healthchecks running while reg.Remove() drains the cloud LB first.
	if err := updater.Start(context.Background(), time.Duration(opts.weightAdjustmentDelaySeconds)*time.Second); err != nil {
		return err
	}
	if mirrorUpdater != nil {
		if err := mirrorUpdater.Start(context.Background()); err != nil {
			return err
		}
	}
	// Eagerly verify template execution before registering with cloud LB (fail-fast).
	if _, err := backend.Render(); err != nil {
		return fmt.Errorf("initial nginx template render failed: %w", err)
	}
	// Tie /health readiness to initial Nginx config validation & apply success.
	lc.RegisterHealthCheck(backend.CheckHealth)

	// Optional AWS/Azure cloud registration (after discovery & template validation succeed).
	if opts.registrationClass != "" {
		regArgs, err := register.ParseCLIArgs(opts.registrationArgs)
		if err != nil {
			return fmt.Errorf("invalid --registration-arg: %w", err)
		}
		reg, err := register.Build(ctx, opts.registrationClass, regArgs, nil, logger)
		if err != nil {
			return fmt.Errorf("failed to initialize registrar: %w", err)
		}
		// Register Remove BEFORE Add so partial multi-LB Add failure rolls back cleanly via defer ExecuteShutdown.
		lc.RegisterShutdown(func() {
			rmCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if err := reg.Remove(rmCtx); err != nil {
				logger.Error("registration remove failed during shutdown", "error", err)
			}
		})
		addCtx, cancelAdd := context.WithTimeout(ctx, 60*time.Second)
		addErr := reg.Add(addCtx)
		cancelAdd()
		if addErr != nil {
			return fmt.Errorf("registration add failed: %w", addErr)
		}
		lc.RegisterHealthCheck(reg.Check)
	}

	shutdownToken := opts.shutdownToken
	if shutdownToken == "" {
		shutdownToken = os.Getenv("AURPROXY_SHUTDOWN_TOKEN")
	}
	enablePprof := opts.enablePprof || config.IsTruish(os.Getenv("AURPROXY_PPROF"))
	handler := httpserver.NewHandler(lc, m, httpserver.Options{
		EnablePprof:       enablePprof,
		ShutdownToken:     shutdownToken,
		OnShutdownTrigger: cancelRun,
		ExtraRoutes:       extraRoutes,
		Logger:            logger,
	})
	srv := httpserver.NewServer(opts.managementBind, opts.managementPort, handler)

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting management HTTP server", "addr", srv.Addr, "version", version)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		lc.ExecuteShutdown()
		return err
	case <-ctx.Done():
		logger.Info("shutting down aurproxy")
		// Run LIFO shutdown hooks (reg.Remove -> zkPool.CloseAll -> updater.Stop) BEFORE
		// closing the HTTP server so /health reports "shutting down" during cloud LB drain.
		lc.ExecuteShutdown()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

func cmdSynchronize(args []string, logger *slog.Logger) error {
	opts, err := parseSyncFlags(args)
	if err != nil {
		return err
	}
	var srcMap map[string]any
	if err := json.Unmarshal([]byte(opts.registrationSource), &srcMap); err != nil {
		return fmt.Errorf("invalid JSON in --registration-source: %w", err)
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	ctx, cancel := context.WithTimeout(sigCtx, 5*time.Minute)
	defer cancel()

	zkPool := zkwatch.NewPool(30*time.Second, logger)
	defer zkPool.CloseAll()

	src, err := source.BuildSource(srcMap, zkPool, nil, nil, logger)
	if err != nil {
		return fmt.Errorf("failed to build registration source: %w", err)
	}
	regArgs, err := register.ParseCLIArgs(opts.registrationArgs)
	if err != nil {
		return fmt.Errorf("invalid --registration-arg: %w", err)
	}
	reg, err := register.Build(ctx, opts.registrationClass, regArgs, src, logger)
	if err != nil {
		return fmt.Errorf("failed to build registrar: %w", err)
	}
	return reg.Synchronize(ctx, opts.write)
}

func cmdRunReplay(args []string, logger *slog.Logger) error {
	opts, err := parseReplayFlags(args)
	if err != nil {
		return err
	}
	if opts.logLevel != "" && opts.logLevel != "info" {
		logger = newLogger(opts.logLevel)
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	ctx, cancelRun := context.WithCancel(sigCtx)
	defer cancelRun()

	m := metrics.New(opts.omitZeroMetrics)
	zkPool := zkwatch.NewPool(30*time.Second, logger)
	lc := lifecycle.NewManager(logger)
	defer lc.ExecuteShutdown()

	tmplPath := opts.replayTemplatePath
	if tmplPath == "" {
		tmplPath = mirror.DefaultReplayTemplatePath
	}
	replayUpdater, extraRoutes, err := buildMirrorUpdater(
		opts.replaySource,
		opts.replayPort,
		opts.replayMaxQPS,
		time.Duration(opts.replayMaxUpdateFrequency)*time.Second,
		tmplPath,
		opts.replayPIDPath,
		opts.gorPath,
		opts.replayCommandPath,
		zkPool,
		m,
		logger,
	)
	if err != nil {
		zkPool.CloseAll()
		return err
	}

	if opts.setup {
		defer zkPool.CloseAll()
		return replayUpdater.Setup(ctx)
	}

	lc.RegisterShutdown(replayUpdater.Stop)
	lc.RegisterShutdown(zkPool.CloseAll)
	if err := replayUpdater.Start(context.Background()); err != nil {
		return err
	}

	shutdownToken := opts.shutdownToken
	if shutdownToken == "" {
		shutdownToken = os.Getenv("AURPROXY_SHUTDOWN_TOKEN")
	}
	enablePprof := opts.enablePprof || config.IsTruish(os.Getenv("AURPROXY_PPROF"))
	handler := httpserver.NewHandler(lc, m, httpserver.Options{
		EnablePprof:       enablePprof,
		ShutdownToken:     shutdownToken,
		OnShutdownTrigger: cancelRun,
		ExtraRoutes:       extraRoutes,
		Logger:            logger,
	})
	srv := httpserver.NewServer(opts.managementBind, opts.managementPort, handler)

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting replay management HTTP server", "addr", srv.Addr, "version", version)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		lc.ExecuteShutdown()
		return err
	case <-ctx.Done():
		logger.Info("shutting down aurproxy replay")
		lc.ExecuteShutdown()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

func buildMirrorUpdater(
	rawSource string,
	rawPorts string,
	maxQPS int,
	maxUpdateFreq time.Duration,
	templatePath string,
	pidPath string,
	gorPath string,
	commandPath string,
	zkPool *zkwatch.Pool,
	m *metrics.Metrics,
	logger *slog.Logger,
) (*mirror.Updater, []func(mux *http.ServeMux), error) {
	ports, err := mirror.ParsePorts(rawPorts)
	if err != nil {
		return nil, nil, err
	}
	var srcMap map[string]any
	if err := json.Unmarshal([]byte(rawSource), &srcMap); err != nil {
		return nil, nil, fmt.Errorf("invalid JSON in mirror/replay source: %w", err)
	}
	src, err := source.BuildSource(srcMap, zkPool, m, nil, logger)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build mirror/replay source: %w", err)
	}
	u, err := mirror.NewUpdater(mirror.Options{
		Source:             src,
		Ports:              ports,
		MaxQPS:             maxQPS,
		MaxUpdateFrequency: maxUpdateFreq,
		TemplatePath:       templatePath,
		PIDPath:            pidPath,
		GorPath:            gorPath,
		CommandPath:        commandPath,
		Metrics:            m,
		Logger:             logger,
	})
	if err != nil {
		return nil, nil, err
	}
	var routes []func(mux *http.ServeMux)
	if rr, ok := src.(source.RouteRegistrar); ok {
		routes = append(routes, rr.RegisterRoutes)
	}
	return u, routes, nil
}
