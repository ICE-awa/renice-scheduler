package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/ICE-awa/renice-scheduler/internal/scheduler"
	"github.com/ICE-awa/renice-scheduler/internal/task"
	"github.com/ICE-awa/renice-scheduler/shared/config"
	"github.com/ICE-awa/renice-scheduler/shared/database"
	"github.com/ICE-awa/renice-scheduler/shared/logger"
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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := database.NewPool(ctx, cfg.Database.URL)
	if err != nil {
		slog.Error("failed to connect to database",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}
	defer db.Close()

	taskRepo := task.NewTaskRepository(db)

	s, err := scheduler.NewScheduler([]string{cfg.Etcd.Endpoint}, taskRepo)
	if err != nil {
		slog.Error("failed to create scheduler",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}
	defer s.Close()

	if err := s.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("scheduler stopped",
			slog.String("error", err.Error()),
		)
	}
}
