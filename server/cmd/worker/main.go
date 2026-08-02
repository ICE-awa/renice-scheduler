package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"github.com/ICE-awa/renice-scheduler/internal/worker"
	"github.com/ICE-awa/renice-scheduler/shared/config"
	"github.com/ICE-awa/renice-scheduler/shared/logger"
	sharedmetrics "github.com/ICE-awa/renice-scheduler/shared/metrics"
	"google.golang.org/grpc"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load config",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	logger.Init(cfg.Server.Mode)

	lis, err := net.Listen("tcp", ":9000")
	if err != nil {
		slog.Error("failed to start worker server",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	s := grpc.NewServer()
	executor := worker.NewHTTPExecutor()
	workerMetrics := sharedmetrics.NewWorkerMetrics()
	workerServer := worker.NewServerWithExecutorAndMetrics(
		cfg.Pod.Name,
		executor,
		workerMetrics,
	)
	workerv1.RegisterWorkerServiceServer(
		s,
		workerServer,
	)

	registry, err := worker.NewRegistry([]string{cfg.Etcd.Endpoint})
	if err != nil {
		slog.Error("failed to create etcd client",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serverErr := make(chan error, 1)
	go func() {
		slog.Info("server listening",
			slog.String("port", ":9000"),
		)
		if err := s.Serve(lis); err != nil {
			serverErr <- err
		}
	}()

	registryErr := make(chan error, 1)
	go func() {
		registryErr <- registry.Run(
			ctx,
			cfg.Pod.Name,
			cfg.Pod.IP+":9000",
			workerServer.SetRegistered,
		)
	}()

	metricsErr := make(chan error, 1)
	go func() {
		metricsErr <- sharedmetrics.RunHTTPServerWithReadiness(
			ctx,
			cfg.Metrics.Addr,
			workerMetrics.Registry(),
			workerServer.Ready,
		)
	}()

	select {
	case err := <-serverErr:
		slog.Error("server error",
			slog.String("error", err.Error()),
		)
		os.Exit(1)

	case err := <-registryErr:
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("worker registry stopped",
				slog.String("error", err.Error()),
			)
		}

	case err := <-metricsErr:
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("metrics server stopped",
				slog.String("error", err.Error()),
			)
		}

	case <-ctx.Done():
		slog.Info("shutdown signal received")
	}
	stop()

	stopped := make(chan struct{})
	go func() {
		s.GracefulStop()
		registry.Close()
		close(stopped)
	}()

	select {
	case <-stopped:
		slog.Info("server stopped")
	case <-time.After(15 * time.Second):
		s.Stop()
		slog.Info("force stopped server")
	}
}
