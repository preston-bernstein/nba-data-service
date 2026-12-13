package snapshots

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	domaingames "github.com/preston-bernstein/nba-data-service/internal/domain/games"
)

// flakyProvider fails for the dates in failing and returns a new game for the rest.
type flakyProvider struct{ failing map[string]bool }

func (p flakyProvider) FetchGames(_ context.Context, date string, _ string) ([]domaingames.Game, error) {
	if p.failing[date] {
		return nil, errors.New("balldontlie unavailable")
	}
	return []domaingames.Game{{ID: "fresh-" + date}}, nil
}

func snapshotBytes(t *testing.T, w *Writer, date string) ([]byte, bool) {
	t.Helper()
	data, err := os.ReadFile(filepath.Clean(filepath.Join(w.BasePath(), "games", date+".json")))
	if os.IsNotExist(err) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("read %s: %v", date, err)
	}
	return data, true
}

func TestBackfillKeepsSnapshotsWhenFetchFails(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	w := NewWriter(t.TempDir(), 7)
	now := time.Now().UTC()
	today := now.Format("2006-01-02")
	yesterday := now.AddDate(0, 0, -1).Format("2006-01-02")
	expired := "2020-01-01"
	for _, d := range []string{today, yesterday} {
		writeSnapshot(t, w, d, domaingames.TodayResponse{Date: d, Games: []domaingames.Game{{ID: "old-" + d}}})
	}
	writeSnapshot(t, w, expired, simpleSnapshot(expired))
	oldYesterday, _ := snapshotBytes(t, w, yesterday)

	provider := flakyProvider{failing: map[string]bool{yesterday: true}}
	s := NewSyncer(SyncDeps{Provider: provider, Writer: w, Logger: logger}, SyncConfig{Enabled: true, Days: 2, Interval: time.Nanosecond})
	s.backfill(context.Background(), now)

	if got, ok := snapshotBytes(t, w, yesterday); !ok || !bytes.Equal(got, oldYesterday) {
		t.Fatalf("failed fetch must keep the old snapshot for %s (exists=%v)", yesterday, ok)
	}
	if got, ok := snapshotBytes(t, w, today); !ok || !strings.Contains(string(got), "fresh-"+today) {
		t.Fatalf("successful fetch must replace the snapshot for %s", today)
	}
	if _, ok := snapshotBytes(t, w, expired); ok {
		t.Fatalf("expired snapshot %s must be pruned after the run", expired)
	}
	if !strings.Contains(logs.String(), "snapshot sync fetch failed") || !strings.Contains(logs.String(), yesterday) {
		t.Fatalf("failed fetch must be logged with its date, got %s", logs.String())
	}
}

func TestBackfillWithEveryFetchFailingKeepsEverySnapshot(t *testing.T) {
	w := NewWriter(t.TempDir(), 7)
	now := time.Now().UTC()
	var dates []string
	for i := 0; i < 3; i++ {
		d := now.AddDate(0, 0, -i).Format("2006-01-02")
		dates = append(dates, d)
		writeSimpleSnapshot(t, w, d)
	}
	s := NewSyncer(SyncDeps{Provider: errProvider{err: errors.New("bad key")}, Writer: w, Logger: testLogger()}, SyncConfig{Enabled: true, Days: 3, Interval: time.Nanosecond})
	s.backfill(context.Background(), now)
	for _, d := range dates {
		requireSnapshotExists(t, w, d)
	}
}

func TestBuildDatesCoversWholeWindow(t *testing.T) {
	s := NewSyncer(SyncDeps{}, SyncConfig{Enabled: true, Days: 5, FutureDays: 2})
	dates := s.buildDates(time.Date(2024, 1, 5, 10, 0, 0, 0, time.UTC))
	if len(dates) != 8 || dates[0] != "2024-01-05" || dates[5] != "2023-12-31" || dates[7] != "2024-01-07" {
		t.Fatalf("unexpected window: %v", dates)
	}
}

func TestBackfillLogsWhenPruneFails(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "games"), []byte("x"), 0o600); err != nil {
		t.Fatalf("create games file: %v", err)
	}
	s := NewSyncer(SyncDeps{Provider: errProvider{err: errors.New("down")}, Writer: NewWriter(dir, 7), Logger: logger}, SyncConfig{Enabled: true, Days: 1, Interval: time.Nanosecond})
	s.backfill(context.Background(), time.Date(2024, 1, 5, 10, 0, 0, 0, time.UTC))
	if !strings.Contains(buf.String(), "snapshot prune failed") {
		t.Fatalf("expected prune failure log, got %s", buf.String())
	}
}
