package snapshots

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	domaingames "github.com/preston-bernstein/nba-data-service/internal/domain/games"
)

func TestFSStoreLoadGames(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "games"), 0o750); err != nil {
		t.Fatalf("failed to create games dir: %v", err)
	}

	snap := domaingames.TodayResponse{Date: "2024-01-02", Games: []domaingames.Game{{ID: "g1"}}}
	data, _ := json.Marshal(snap)
	if err := os.WriteFile(filepath.Join(dir, "games", "2024-01-02.json"), data, 0o600); err != nil {
		t.Fatalf("failed to write games snapshot: %v", err)
	}

	store := NewFSStore(dir)
	got, err := store.LoadGames("2024-01-02")
	if err != nil {
		t.Fatalf("failed to load games: %v", err)
	}
	if got.Date != "2024-01-02" || len(got.Games) != 1 || got.Games[0].ID != "g1" {
		t.Fatalf("unexpected games snapshot: %+v", got)
	}
}

func TestFSStoreErrors(t *testing.T) {
	store := NewFSStore(t.TempDir())
	if _, err := store.LoadGames("2024-01-01"); err == nil {
		t.Fatalf("expected error for missing game snapshot")
	}
	if _, err := store.LoadGames(""); err == nil {
		t.Fatalf("expected error for empty date")
	}
	var nilStore *FSStore
	if _, err := nilStore.LoadGames("2024-01-01"); err == nil {
		t.Fatalf("expected error for nil store")
	}
}

func TestFSStoreFindGameByID(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "games"), 0o750); err != nil {
		t.Fatalf("failed to create games dir: %v", err)
	}

	snap := domaingames.TodayResponse{
		Date:  "2024-01-15",
		Games: []domaingames.Game{{ID: "game-1"}, {ID: "game-2"}},
	}
	data, _ := json.Marshal(snap)
	if err := os.WriteFile(filepath.Join(dir, "games", "2024-01-15.json"), data, 0o600); err != nil {
		t.Fatalf("failed to write snapshot: %v", err)
	}

	store := NewFSStore(dir)

	// Found case.
	g, ok := store.FindGameByID("2024-01-15", "game-2")
	if !ok {
		t.Fatalf("expected to find game-2")
	}
	if g.ID != "game-2" {
		t.Fatalf("unexpected game: %+v", g)
	}

	// Not found case.
	_, ok = store.FindGameByID("2024-01-15", "missing")
	if ok {
		t.Fatalf("expected not to find missing game")
	}

	// Missing snapshot case.
	_, ok = store.FindGameByID("2024-01-01", "game-1")
	if ok {
		t.Fatalf("expected not to find game in missing snapshot")
	}
}

func writeDay(t *testing.T, dir, date string, games []domaingames.Game) {
	t.Helper()
	// Written by hand: the Writer prunes days older than its retention, and these dates are old.
	data, err := json.Marshal(domaingames.NewTodayResponse(date, games))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "games"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "games", date+".json"), data, 0o600); err != nil {
		t.Fatalf("seed %s: %v", date, err)
	}
}

func TestLatestGamesReturnsNewestDayThatHasGames(t *testing.T) {
	dir := t.TempDir()
	writeDay(t, dir, "2024-01-01", []domaingames.Game{{ID: "old"}})
	writeDay(t, dir, "2024-01-03", []domaingames.Game{{ID: "new"}})
	writeDay(t, dir, "2024-01-04", nil) // an off day is not worth showing
	if err := os.WriteFile(filepath.Join(dir, "games", "notes.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "games", "2024-01-05.json"), []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := NewFSStore(dir).LatestGames()
	if err != nil {
		t.Fatalf("LatestGames: %v", err)
	}
	if got.Date != "2024-01-03" || len(got.Games) != 1 || got.Games[0].ID != "new" {
		t.Fatalf("got %+v, want the 2024-01-03 day", got)
	}
}

func TestLatestGamesWithNothingSavedReturnsErrNoSnapshots(t *testing.T) {
	dir := t.TempDir()
	if _, err := NewFSStore(dir).LatestGames(); !errors.Is(err, ErrNoSnapshots) {
		t.Fatalf("empty folder: err = %v, want ErrNoSnapshots", err)
	}
	writeDay(t, dir, "2024-01-04", nil)
	if _, err := NewFSStore(dir).LatestGames(); !errors.Is(err, ErrNoSnapshots) {
		t.Fatalf("only empty days: err = %v, want ErrNoSnapshots", err)
	}
	var nilStore *FSStore
	if _, err := nilStore.LatestGames(); err == nil {
		t.Fatal("nil store: want an error")
	}
}

func TestLatestGamesReportsAnUnreadableFolder(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "games"), []byte("a file, not a folder"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFSStore(dir).LatestGames(); err == nil || errors.Is(err, ErrNoSnapshots) {
		t.Fatalf("err = %v, want a read error that is not ErrNoSnapshots", err)
	}
}
