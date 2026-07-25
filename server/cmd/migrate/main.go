package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/ICE-awa/renice-scheduler/migrations"
	"github.com/ICE-awa/renice-scheduler/shared/config"
	"github.com/ICE-awa/renice-scheduler/shared/logger"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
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

	if err := migrateUp(cfg.Database.URL); err != nil {
		slog.Error("failed to migrate database",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	slog.Info("database migration completed")
}

func migrateUp(url string) error {
	if url == "" {
		return errors.New("DATABASE_URL is empty")
	}

	sourceDriver, err := iofs.New(migrations.FS, ".")
	if err != nil {
		return fmt.Errorf("failed to create migration source: %w", err)
	}

	migrator, err := migrate.NewWithSourceInstance("iofs", sourceDriver, url)
	if err != nil {
		_ = sourceDriver.Close()
		return fmt.Errorf("failed to create migration manager: %w", err)
	}
	defer func() {
		_, _ = migrator.Close()
	}()

	err = migrator.Up()
	if errors.Is(err, migrate.ErrNoChange) {
		slog.Info("database migration no change")
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to migrate: %w", err)
	}

	return nil
}
