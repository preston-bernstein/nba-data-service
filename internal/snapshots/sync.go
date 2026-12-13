package snapshots

import (
	"context"
	"log/slog"
	"time"

	domaingames "github.com/preston-bernstein/nba-data-service/internal/domain/games"
	"github.com/preston-bernstein/nba-data-service/internal/gamedate"
	"github.com/preston-bernstein/nba-data-service/internal/logging"
	"github.com/preston-bernstein/nba-data-service/internal/providers"
)

// Syncer backfills and prunes game snapshots on a schedule.
type Syncer struct {
	provider  providers.GameProvider
	writer    *Writer
	cfg       SyncConfig
	logger    *slog.Logger
	now       func() time.Time
	loc       *time.Location
	newTicker func(time.Duration) *time.Ticker
}

// SyncConfig controls snapshot sync behavior.
type SyncConfig struct {
	Enabled      bool
	Days         int
	FutureDays   int
	Interval     time.Duration
	DailyHourUTC int
}

// SyncDeps holds what a Syncer works with. A nil Location means UTC.
type SyncDeps struct {
	Provider providers.GameProvider
	Writer   *Writer
	Logger   *slog.Logger
	Location *time.Location
}

// NewSyncer constructs a snapshot syncer for games.
func NewSyncer(deps SyncDeps, cfg SyncConfig) *Syncer {
	if cfg.Days <= 0 {
		cfg.Days = 7
	}
	if cfg.FutureDays < 0 {
		cfg.FutureDays = 0
	}
	if cfg.Interval <= 0 {
		cfg.Interval = time.Minute
	}
	if cfg.DailyHourUTC < 0 || cfg.DailyHourUTC > 23 {
		cfg.DailyHourUTC = 2
	}
	if deps.Location == nil {
		deps.Location = time.UTC
	}

	return &Syncer{
		provider:  deps.Provider,
		writer:    deps.Writer,
		cfg:       cfg,
		logger:    deps.Logger,
		now:       time.Now,
		loc:       deps.Location,
		newTicker: time.NewTicker,
	}
}

// Run performs a backfill and schedules daily refreshes. Call in a goroutine.
func (s *Syncer) Run(ctx context.Context) {
	if s == nil || !s.cfg.Enabled || s.writer == nil || s.provider == nil {
		return
	}

	logging.Info(
		s.logger,
		"snapshot sync starting",
		"past_days", s.cfg.Days,
		"future_days", s.cfg.FutureDays,
		"interval", s.cfg.Interval.String(),
		"daily_hour_utc", s.cfg.DailyHourUTC,
	)

	now := s.now().In(s.loc)
	s.backfill(ctx, now)
	if s.logger != nil {
		s.logger.Info("snapshot sync initial backfill complete",
			"msg", "window refetched; dates whose fetch failed keep their previous snapshot",
		)
	}
	go s.daily(ctx)
}

// backfill refetches every date in the window. A date's file is replaced only
// after its fetch succeeds, so a failed fetch keeps the previous snapshot.
// Expired files are pruned last, never up front.
func (s *Syncer) backfill(ctx context.Context, now time.Time) {
	dates := s.buildDates(now)
	if s.logger != nil && len(dates) > 0 {
		s.logger.Info("snapshot backfill dates", "count", len(dates), "first_dates", dates[:min(3, len(dates))])
	}
	for i, date := range dates {
		select {
		case <-ctx.Done():
			return
		default:
		}
		s.fetchAndWrite(ctx, date)
		if i < len(dates)-1 {
			s.sleep(ctx, s.cfg.Interval)
		}
	}
	if err := s.writer.PruneExpiredGamesSnapshots(); err != nil {
		logging.Warn(s.logger, "snapshot prune failed", "err", err)
	}
}

func (s *Syncer) daily(ctx context.Context) {
	ticker := s.newTicker(time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if now.UTC().Hour() == s.cfg.DailyHourUTC {
				s.backfill(ctx, s.now().In(s.loc))
			}
		}
	}
}

// buildDates lists every date in the window: past days (including today) and
// future days. All are refetched so scores and schedules stay current.
func (s *Syncer) buildDates(now time.Time) []string {
	var dates []string
	for i := 0; i <= s.cfg.Days; i++ {
		dates = append(dates, gamedate.FormatDate(now.AddDate(0, 0, -i)))
	}
	for i := 1; i <= s.cfg.FutureDays; i++ {
		dates = append(dates, gamedate.FormatDate(now.AddDate(0, 0, i)))
	}
	return dates
}

func (s *Syncer) fetchAndWrite(ctx context.Context, date string) {
	start := time.Now()
	games, err := s.provider.FetchGames(ctx, date, "")
	if err != nil {
		logging.Warn(s.logger, "snapshot sync fetch failed", "date", date, "err", err)
		return
	}
	if len(games) == 0 {
		logging.Warn(s.logger, "snapshot sync received no games", "date", date)
		return
	}
	snap := domaingames.NewTodayResponse(date, games)
	if err := s.writer.WriteGamesSnapshot(date, snap); err != nil {
		logging.Warn(s.logger, "snapshot sync write failed", "date", date, "err", err)
		return
	}
	logging.Info(s.logger, "snapshot written",
		"date", date,
		"count", len(games),
		"duration_ms", time.Since(start).Milliseconds(),
	)
}

func (s *Syncer) sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
