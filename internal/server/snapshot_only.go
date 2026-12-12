package server

import (
	"context"
	"log/slog"

	"github.com/preston-bernstein/nba-data-service/internal/config"
	"github.com/preston-bernstein/nba-data-service/internal/poller"
	"github.com/preston-bernstein/nba-data-service/internal/providers"
	"github.com/preston-bernstein/nba-data-service/internal/snapshots"
)

// snapshotOnly reports whether the service has no way to fetch games: the balldontlie provider without a key.
// balldontlie answers 401 to every call without a key, so polling would only fail and hold /ready at 503.
func snapshotOnly(cfg config.Config) bool {
	return cfg.Provider == "balldontlie" && cfg.Balldontlie.APIKey == ""
}

// withSnapshotOnlyMode turns the background snapshot sync off when there is no key, and says so once.
func withSnapshotOnlyMode(cfg config.Config, logger *slog.Logger) config.Config {
	if !snapshotOnly(cfg) {
		return cfg
	}
	cfg.Snapshots.Enabled = false
	if logger != nil {
		logger.Warn("BALLDONTLIE_API_KEY is empty; not calling balldontlie, serving stored snapshots only")
	}
	return cfg
}

// buildPoller returns the poller and its status function. In snapshot-only mode the poller does nothing and
// the status function is nil, which /ready reads as ready.
func buildPoller(cfg config.Config, provider providers.GameProvider, writer *snapshots.Writer, opts poller.Options) (Poller, func() poller.Status) {
	if snapshotOnly(cfg) {
		return idlePoller{}, nil
	}
	plr := poller.New(provider, writer, opts)
	return plr, plr.Status
}

// idlePoller stands in for the poller when nothing can be fetched.
type idlePoller struct{}

func (idlePoller) Start(context.Context)      {}
func (idlePoller) Stop(context.Context) error { return nil }
func (idlePoller) Status() poller.Status      { return poller.Status{} }
