package main

import (
	"context"
	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
	"github.com/ICE-awa/renice-scheduler/internal/worker"
	"github.com/ICE-awa/renice-scheduler/shared/config"
	"github.com/ICE-awa/renice-scheduler/shared/logger"
	"google.golang.org/grpc"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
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
	workerv1.RegisterWorkerServiceServer(s, worker.NewServer(cfg.Pod.Name))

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

	lost, err := registry.Register(ctx, cfg.Pod.Name, cfg.Pod.IP+":9000")
	if err != nil {
		slog.Error("failed to registry etcd lease",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	go func() {
		for {
			select {
			case <-lost:
				lost, err = registry.Register(ctx, cfg.Pod.Name, cfg.Pod.IP+":9000")
				if err != nil {
					return
				}
			}
		}
	}()

	select {
	case err := <-serverErr:
		slog.Error("server error",
			slog.String("error", err.Error()),
		)
		os.Exit(1)

	case <-ctx.Done():
		slog.Info("shutdown signal received")
	}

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
