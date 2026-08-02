package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/ICE-awa/renice-scheduler/internal/api"
	"github.com/ICE-awa/renice-scheduler/internal/scheduler"
	"github.com/ICE-awa/renice-scheduler/internal/task"
	"github.com/ICE-awa/renice-scheduler/shared/config"
	"github.com/ICE-awa/renice-scheduler/shared/database"
	"github.com/ICE-awa/renice-scheduler/shared/logger"
	sharedmetrics "github.com/ICE-awa/renice-scheduler/shared/metrics"
	"golang.org/x/sync/errgroup"
)

func main() {
	if err := run(); err != nil {
		slog.Error("scheduler process stopped",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger.Init(cfg.Server.Mode)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := database.NewPool(ctx, cfg.Database.URL)
	if err != nil {
		return err
	}
	defer db.Close()

	taskRepo := task.NewTaskRepository(db)
	schedulerMetrics := sharedmetrics.NewSchedulerMetrics()

	s, err := scheduler.NewSchedulerWithMetrics(
		cfg.Pod.Name,
		[]string{cfg.Etcd.Endpoint},
		taskRepo,
		schedulerMetrics,
	)
	if err != nil {
		return err
	}
	defer s.Close()

	controlService := task.NewService(taskRepo)
	apiServer, err := api.NewServer(
		cfg.Server.HTTPAddr,
		cfg.Server.AdminAPIKey,
		controlService,
		db,
	)
	if err != nil {
		return err
	}

	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		err := s.Run(groupCtx)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("scheduler loop stopped: %w", err)
		}
		return nil
	})
	group.Go(func() error {
		if err := apiServer.Run(groupCtx); err != nil {
			return fmt.Errorf("control API stopped: %w", err)
		}
		return nil
	})
	group.Go(func() error {
		if err := sharedmetrics.RunHTTPServer(
			groupCtx,
			cfg.Metrics.Addr,
			schedulerMetrics.Registry(),
		); err != nil {
			return fmt.Errorf("metrics server stopped: %w", err)
		}
		return nil
	})

	if err := group.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
