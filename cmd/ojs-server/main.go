package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"

	ojsotel "github.com/openjobspec/ojs-go-backend-common/otel"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
	ojsgrpc "github.com/openjobspec/ojs-backend-redis/internal/grpc"
	"github.com/openjobspec/ojs-backend-redis/internal/metrics"
	"github.com/openjobspec/ojs-backend-redis/internal/redis"
	"github.com/openjobspec/ojs-backend-redis/internal/scheduler"
	"github.com/openjobspec/ojs-backend-redis/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := server.LoadConfig()
	if err := cfg.BaseConfig.Validate(); err != nil {
		return fmt.Errorf("configuration error: %w", err)
	}

	// Initialize OpenTelemetry (opt-in via OJS_OTEL_ENABLED or OTEL_EXPORTER_OTLP_ENDPOINT)
	otelEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if ep := os.Getenv("OJS_OTEL_ENDPOINT"); ep != "" {
		otelEndpoint = ep
	}
	otelShutdown, err := ojsotel.Init(context.Background(), ojsotel.Config{
		ServiceName:    "ojs-backend-redis",
		ServiceVersion: core.OJSVersion,
		Enabled:        os.Getenv("OJS_OTEL_ENABLED") == "true" || otelEndpoint != "",
		Endpoint:       otelEndpoint,
	})
	if err != nil {
		return fmt.Errorf("initialize OpenTelemetry: %w", err)
	}
	defer func() { _ = otelShutdown(context.Background()) }()

	// Connect to Redis
	backend, err := redis.New(redis.BackendConfig{
		RedisURL:     cfg.RedisURL,
		PoolSize:     cfg.RedisPoolSize,
		MinIdleConns: cfg.RedisMinIdleConns,
	})
	if err != nil {
		return fmt.Errorf("connect to Redis: %w", err)
	}
	defer backend.Close()

	redisHost := cfg.RedisURL
	if u, err := url.Parse(cfg.RedisURL); err == nil {
		redisHost = u.Host
	}
	slog.Info("connected to Redis", "host", redisHost)

	// Initialize Prometheus server info metric
	metrics.Init(core.OJSVersion, "redis")

	// Start background scheduler
	sched := scheduler.New(backend, scheduler.DefaultConfig())
	sched.Start()
	defer sched.Stop()

	// Initialize real-time Pub/Sub broker
	broker := redis.NewPubSubBroker(backend.Client())
	defer broker.Close()

	authenticator := cfg.Authenticator()

	// Create HTTP server with real-time support
	router := server.NewRouterWithRealtimeAndAuth(backend, cfg, broker, broker, authenticator)
	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      router,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		IdleTimeout:  cfg.IdleTimeout,
	}

	// Async server errors are surfaced here so run() can return them and let
	// deferred cleanup execute (rather than os.Exit-ing out of a goroutine).
	errCh := make(chan error, 2)

	// Start HTTP server
	go func() {
		slog.Info("OJS HTTP server listening", "port", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("HTTP server: %w", err)
		}
	}()

	// Start gRPC server. The listener is created up front so bind failures are
	// reported synchronously and deferred cleanup still runs.
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(ojsgrpc.UnaryAuthInterceptor(authenticator)),
		grpc.StreamInterceptor(ojsgrpc.StreamAuthInterceptor(authenticator)),
	)
	ojsgrpc.Register(grpcServer, backend, ojsgrpc.WithEventSubscriber(broker))
	healthSrv := health.NewServer()
	healthpb.RegisterHealthServer(grpcServer, healthSrv)
	healthSrv.SetServingStatus("ojs.v1.OJSService", healthpb.HealthCheckResponse_SERVING)
	reflection.Register(grpcServer)

	grpcLis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", ":"+cfg.GRPCPort)
	if err != nil {
		return fmt.Errorf("listen for gRPC on port %s: %w", cfg.GRPCPort, err)
	}
	go func() {
		slog.Info("OJS gRPC server listening", "port", cfg.GRPCPort)
		if err := grpcServer.Serve(grpcLis); err != nil {
			errCh <- fmt.Errorf("gRPC server: %w", err)
		}
	}()

	// Wait for a shutdown signal or a fatal server error.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	var serveErr error
	select {
	case <-quit:
		slog.Info("shutting down...")
	case err := <-errCh:
		serveErr = err
		slog.Error("server error; shutting down", "error", err)
	}

	coordinator := &shutdownCoordinator{
		grpcSrv:  grpcServer,
		httpSrv:  srv,
		deadline: cfg.ShutdownTimeout,
	}
	if err := coordinator.shutdown(context.Background()); err != nil {
		slog.Error("HTTP server shutdown error", "error", err)
	}

	slog.Info("server stopped")
	return serveErr
}
