package server

import (
	"context"
	"log/slog"
	"time"

	"github.com/preston-bernstein/nba-data-service/internal/config"
	"github.com/preston-bernstein/nba-data-service/internal/http/handlers"
	"github.com/preston-bernstein/nba-data-service/internal/providers"
	"github.com/preston-bernstein/nba-data-service/internal/snapshots"
)

type snapshotComponents struct {
	store  snapshots.Store
	latest handlers.LatestSource
	writer *snapshots.Writer
	syncer *snapshots.Syncer
}

func buildSnapshots(cfg config.Config, provider providers.GameProvider, logger *slog.Logger, loc *time.Location) snapshotComponents {
	basePath := cfg.Snapshots.SnapshotFolder
	writer := snapshots.NewWriter(basePath, cfg.Snapshots.RetentionDays)
	store := snapshots.NewFSStore(basePath)

	syncer := snapshots.NewSyncer(snapshots.SyncDeps{Provider: provider, Writer: writer, Logger: logger, Location: loc}, snapshots.SyncConfig{
		Enabled:      cfg.Snapshots.Enabled,
		Days:         cfg.Snapshots.Days,
		FutureDays:   cfg.Snapshots.FutureDays,
		Interval:     cfg.Snapshots.Interval,
		DailyHourUTC: cfg.Snapshots.DailyHourUTC,
	})
	if cfg.Snapshots.Enabled {
		go syncer.Run(context.Background())
	}

	return snapshotComponents{
		store:  store,
		latest: store,
		writer: writer,
		syncer: syncer,
	}
}
