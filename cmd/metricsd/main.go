package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shoksin/metric-aggregation/internal/adapters/httpapi"
	"github.com/shoksin/metric-aggregation/internal/adapters/postgres"
	"github.com/shoksin/metric-aggregation/internal/adapters/webui"
	"github.com/shoksin/metric-aggregation/internal/app"
	"github.com/shoksin/metric-aggregation/internal/observability"
)

func main() {
	var level slog.Level
	if value := os.Getenv("LOG_LEVEL"); value != "" {
		if err := level.UnmarshalText([]byte(value)); err != nil {
			slog.Error("invalid LOG_LEVEL", "error", err)
			os.Exit(1)
		}
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil {
		logger.Error("metricsd stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	cfg, err := readIngestionConfig(os.Getenv)
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	pool, err := postgres.OpenPool(startup, os.Getenv("DATABASE_URL"))
	cancel()
	if err != nil {
		return err
	}
	defer pool.Close()

	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	var listenerConfig net.ListenConfig
	listener, err := listenerConfig.Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	store := postgres.NewStore(pool)
	service := app.NewService(store, store)
	runs := app.NewRunRegistry(store)
	telemetry := observability.New()
	ingestion, err := app.NewIngestionPool(telemetry.InstrumentIngester(service, logger), cfg.workers, cfg.queueSize)
	if err != nil {
		return err
	}

	telemetry.RegisterRuntime(ingestion.QueueDepth, cfg.queueSize, pool)

	router := http.NewServeMux()
	router.Handle("/", httpapi.New(ingestion, service, logger, httpapi.Config{
		MaxRequests:    cfg.maxRequests,
		CheckReady:     readiness(ctx, store.CheckReady),
		ObserveRequest: telemetry.ObserveHTTP,
		MetricsHandler: telemetry.Handler(),
		Runs:           runs,
	}))
	webui.Register(router, runs, logger)

	requests, cancelRequests := context.WithCancel(context.Background())
	defer cancelRequests()
	server := &http.Server{
		Handler:           router,
		BaseContext:       func(net.Listener) context.Context { return requests },
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	maintenance, stopMaintenance := context.WithCancel(ctx)
	maintenanceDone := make(chan struct{})
	go func() {
		defer close(maintenanceDone)
		runRetention(maintenance, app.NewRetention(store), logger)
	}()
	defer func() {
		stopMaintenance()
		<-maintenanceDone
	}()

	logger.Info("metricsd listening", "address", listener.Addr().String(),
		"ingest_workers", cfg.workers, "ingest_queue_size", cfg.queueSize, "ingest_max_requests", cfg.maxRequests)
	return serve(ctx, server, listener, ingestion, cancelRequests)
}

func readiness(lifetime context.Context, check func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		if err := lifetime.Err(); err != nil {
			return err
		}
		if err := check(ctx); err != nil {
			return err
		}
		return lifetime.Err()
	}
}

func serve(ctx context.Context, server *http.Server, listener net.Listener, ingestion *app.IngestionPool, cancelRequests context.CancelFunc) error {
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()

	var serveErr error
	var stopped bool
	select {
	case serveErr = <-done:
		stopped = true
	case <-ctx.Done():
	}

	// Stop HTTP intake first. Existing handlers may still finish submitting.
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(shutdown)
	if shutdownErr != nil {
		cancelRequests()
		_ = server.Close()
	}
	ingestion.Close()
	workersErr := ingestion.Wait(shutdown)

	if !stopped {
		serveErr = <-done
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, shutdownErr, workersErr)
}
