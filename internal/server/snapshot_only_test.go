package server

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/preston-bernstein/nba-data-service/internal/config"
	domaingames "github.com/preston-bernstein/nba-data-service/internal/domain/games"
	"github.com/preston-bernstein/nba-data-service/internal/gamedate"
	"github.com/preston-bernstein/nba-data-service/internal/poller"
	"github.com/preston-bernstein/nba-data-service/internal/snapshots"
	"github.com/preston-bernstein/nba-data-service/internal/testkit"
)

// upstreamCounter stands in for balldontlie and counts every request it gets.
func upstreamCounter(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(upstream.Close)
	return upstream, &hits
}

func snapshotOnlyConfig(baseURL, folder string) config.Config {
	return config.Config{
		Provider:     "balldontlie",
		PollInterval: config.Duration(5 * time.Millisecond),
		Balldontlie:  config.BalldontlieConfig{BaseURL: baseURL},
		Snapshots:    config.SnapshotSyncConfig{Enabled: true, SnapshotFolder: folder},
	}
}

func TestSnapshotOnlyWithoutKeyIsReadyAndServesStoredSnapshots(t *testing.T) {
	upstream, hits := upstreamCounter(t)
	folder := t.TempDir()
	today := gamedate.FormatDate(time.Now().UTC())
	stored := domaingames.NewTodayResponse(today, []domaingames.Game{testkit.SampleGame("stored-1")})
	if err := snapshots.NewWriter(folder, 0).WriteGamesSnapshot(today, stored); err != nil {
		t.Fatalf("seed snapshot: %v", err)
	}

	srv := New(snapshotOnlyConfig(upstream.URL, folder), nil)
	ctx, cancel := context.WithCancel(context.Background())
	srv.poller.Start(ctx)
	t.Cleanup(func() {
		cancel()
		_ = srv.poller.Stop(context.Background())
	})
	time.Sleep(100 * time.Millisecond)

	router := srv.Handler()
	if rec := testkit.Serve(router, http.MethodGet, "/ready", nil); rec.Code != http.StatusOK {
		t.Fatalf("/ready = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	if rec := testkit.Serve(router, http.MethodGet, "/games?date="+today, nil); rec.Code != http.StatusOK {
		t.Fatalf("/games = %d, want the stored snapshot (body %s)", rec.Code, rec.Body.String())
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("upstream got %d requests with no API key, want 0", got)
	}
}

func TestSnapshotOnlyDoesNotApplyWhenKeyIsSet(t *testing.T) {
	cfg := snapshotOnlyConfig("http://127.0.0.1:1", t.TempDir())
	cfg.Balldontlie.APIKey = "set"
	if snapshotOnly(cfg) {
		t.Fatal("snapshotOnly() = true with a key set")
	}
	cfg.Balldontlie.APIKey = ""
	cfg.Provider = "fixture"
	if snapshotOnly(cfg) {
		t.Fatal("snapshotOnly() = true for the fixture provider")
	}
}

func TestIdlePollerDoesNothingAndReportsAnEmptyStatus(t *testing.T) {
	var p idlePoller
	p.Start(context.Background())
	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("Stop returned %v, want nil", err)
	}
	if got := p.Status(); got != (poller.Status{}) {
		t.Fatalf("Status = %+v, want the zero status", got)
	}
}

func TestSnapshotOnlyModeTurnsSyncOffWithoutALogger(t *testing.T) {
	cfg := config.Config{Provider: "balldontlie"}
	cfg.Snapshots.Enabled = true
	if got := withSnapshotOnlyMode(cfg, nil); got.Snapshots.Enabled {
		t.Fatal("snapshot sync still on without a key")
	}
}

func TestSnapshotOnlyModeWarnsOnce(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&out, nil))
	withSnapshotOnlyMode(config.Config{Provider: "balldontlie"}, logger)
	if got := strings.Count(out.String(), "serving stored snapshots only"); got != 1 {
		t.Fatalf("warning written %d times, want 1: %q", got, out.String())
	}
}
