package snapshots

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	domaingames "github.com/preston-bernstein/nba-data-service/internal/domain/games"
)

// Store defines how snapshots are loaded.
type Store interface {
	LoadGames(date string) (domaingames.TodayResponse, error)
	FindGameByID(date, id string) (domaingames.Game, bool)
}

// FSStore loads snapshots from the filesystem.
type FSStore struct {
	basePath string
}

// NewFSStore constructs an FS-backed snapshot store rooted at basePath.
func NewFSStore(basePath string) *FSStore {
	return &FSStore{basePath: basePath}
}

// LoadGames reads a snapshot for the given date (YYYY-MM-DD) from disk.
// Files are expected at {basePath}/games/{date}.json with a TodayResponse payload.
func (s *FSStore) LoadGames(date string) (domaingames.TodayResponse, error) {
	var payload domaingames.TodayResponse
	if err := s.load(kindGames, date, &payload); err != nil {
		return domaingames.TodayResponse{}, err
	}
	if payload.Date == "" {
		payload.Date = date
	}
	return payload, nil
}

func (s *FSStore) load(kind snapshotKind, date string, payload any) error {
	if s == nil {
		return errors.New("snapshot store not configured")
	}
	if date == "" {
		return errors.New("snapshot date required")
	}
	path := filepath.Join(s.basePath, string(kind), fmt.Sprintf("%s.json", date))
	return readJSONFile(path, payload)
}

// FindGameByID searches the snapshot for the given date and returns the game if found.
func (s *FSStore) FindGameByID(date, id string) (domaingames.Game, bool) {
	resp, err := s.LoadGames(date)
	if err != nil {
		return domaingames.Game{}, false
	}
	for _, g := range resp.Games {
		if g.ID == id {
			return g, true
		}
	}
	return domaingames.Game{}, false
}

// ErrNoSnapshots means no saved day has any games.
var ErrNoSnapshots = errors.New("no saved games")

// LatestGames returns the newest saved day that has games. Days with no games (off days) are skipped, and so
// are files that cannot be read, so one bad file never hides the days before it.
func (s *FSStore) LatestGames() (domaingames.TodayResponse, error) {
	if s == nil {
		return domaingames.TodayResponse{}, errors.New("snapshot store not configured")
	}
	entries, err := os.ReadDir(filepath.Join(s.basePath, string(kindGames)))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return domaingames.TodayResponse{}, ErrNoSnapshots
		}
		return domaingames.TodayResponse{}, err //nolint:wrapcheck // error text is logged and shown to callers as is; wrapping changes it
	}
	dates := make([]string, 0, len(entries))
	for _, e := range entries {
		if date, ok := strings.CutSuffix(e.Name(), ".json"); ok {
			dates = append(dates, date)
		}
	}
	// YYYY-MM-DD names sort by date, so the last one is the newest.
	sort.Sort(sort.Reverse(sort.StringSlice(dates)))
	for _, date := range dates {
		if day, err := s.LoadGames(date); err == nil && len(day.Games) > 0 {
			return day, nil
		}
	}
	return domaingames.TodayResponse{}, ErrNoSnapshots
}
