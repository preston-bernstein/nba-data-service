package handlers

import (
	"errors"
	"fmt"
	"log/slog"
	nethttp "net/http"
	"net/url"
	"strings"
	"time"

	domaingames "github.com/preston-bernstein/nba-data-service/internal/domain/games"
	"github.com/preston-bernstein/nba-data-service/internal/gamedate"
	"github.com/preston-bernstein/nba-data-service/internal/poller"
	"github.com/preston-bernstein/nba-data-service/internal/snapshots"
)

type nowFunc func() time.Time

// Handler wires HTTP routes to the snapshot store.
type Handler struct {
	snaps    snapshots.Store
	logger   *slog.Logger
	now      nowFunc
	statusFn func() poller.Status
	loc      *time.Location
	latest   LatestSource
}

// LatestSource finds the newest saved day that has games.
type LatestSource interface {
	LatestGames() (domaingames.TodayResponse, error)
}

// WithLatestGames turns on GET /games/latest. Only snapshot-only mode does this: with a key the service keeps
// its window and the route stays off.
func (h *Handler) WithLatestGames(src LatestSource) *Handler {
	h.latest = src
	return h
}

// NewHandler constructs a Handler with defaults.
func NewHandler(snaps snapshots.Store, logger *slog.Logger, statusFn func() poller.Status, loc *time.Location) *Handler {
	if loc == nil {
		loc = time.UTC
	}
	return &Handler{
		snaps:    snaps,
		logger:   logger,
		now:      time.Now,
		statusFn: statusFn,
		loc:      loc,
	}
}

// Health reports the service health.
func (h *Handler) ServeHTTP(w nethttp.ResponseWriter, r *nethttp.Request) {
	switch {
	case r.URL.Path == "/health":
		h.Health(w, r)
	case r.URL.Path == "/ready":
		h.Ready(w, r)
	case r.URL.Path == "/games":
		h.GamesToday(w, r)
	case r.URL.Path == "/games/latest" && h.latest != nil:
		h.GamesLatest(w, r)
	case strings.HasPrefix(r.URL.Path, "/games/"):
		h.GameByID(w, r)
	default:
		writeError(w, r, apiError{status: nethttp.StatusNotFound, message: "not found"}, h.logger)
	}
}

func (h *Handler) Health(w nethttp.ResponseWriter, r *nethttp.Request) {
	if !requireMethod(w, r, nethttp.MethodGet, h.logger) {
		return
	}
	if err := r.Context().Err(); err != nil {
		writeError(w, r, apiError{status: nethttp.StatusServiceUnavailable, message: "shutting down"}, h.logger)
		return
	}
	resp := map[string]string{"status": "ok"}
	writeJSON(w, nethttp.StatusOK, resp, h.logger)
}

// Ready reports readiness for traffic (e.g., for Kubernetes probes).
func (h *Handler) Ready(w nethttp.ResponseWriter, r *nethttp.Request) {
	if !requireMethod(w, r, nethttp.MethodGet, h.logger) {
		return
	}
	if h.statusFn == nil {
		writeJSON(w, nethttp.StatusOK, map[string]string{"status": "ready"}, h.logger)
		return
	}
	if h.statusFn().IsReady() {
		writeJSON(w, nethttp.StatusOK, map[string]string{"status": "ready"}, h.logger)
		return
	}
	msg := h.statusFn().LastError
	if msg == "" {
		msg = "not ready"
	}
	writeError(w, r, apiError{status: nethttp.StatusServiceUnavailable, message: msg}, h.logger)
}

// GamesToday returns the snapshot of games for a requested date.
func (h *Handler) GamesToday(w nethttp.ResponseWriter, r *nethttp.Request) {
	if !requireMethod(w, r, nethttp.MethodGet, h.logger) {
		return
	}
	dateParam := r.URL.Query().Get("date")
	if dateParam == "" {
		writeError(w, r, apiError{status: nethttp.StatusBadRequest, message: "date query param required (expected YYYY-MM-DD)"}, h.logger)
		return
	}
	now := h.now().In(h.loc)
	logger := loggerFromContext(r, h.logger)

	_, err := gamedate.ParseDate(dateParam)
	if err != nil {
		writeError(w, r, apiError{status: nethttp.StatusBadRequest, message: "invalid date format (expected YYYY-MM-DD)"}, h.logger)
		return
	}
	minDate := gamedate.FormatDate(now.AddDate(0, 0, -7))
	maxDate := gamedate.FormatDate(now.AddDate(0, 0, 7))
	if dateParam < minDate || dateParam > maxDate {
		writeError(w, r, apiError{status: nethttp.StatusBadRequest, message: "date must be within 7 days of today"}, h.logger)
		return
	}

	snap, err := h.loadSnapshot(dateParam)
	if err != nil {
		writeError(w, r, apiError{status: nethttp.StatusBadGateway, message: "snapshot unavailable"}, h.logger)
		return
	}
	if logger != nil {
		logger.Info("served snapshot games", "date", snap.Date, "provider", "snapshot", "count", len(snap.Games))
	}

	payload := domaingames.NewTodayResponse(snap.Date, snap.Games)
	writeJSON(w, nethttp.StatusOK, payload, h.logger)
}

// GamesLatest returns the newest saved day that has games, whatever its age.
func (h *Handler) GamesLatest(w nethttp.ResponseWriter, r *nethttp.Request) {
	if !requireMethod(w, r, nethttp.MethodGet, h.logger) {
		return
	}
	day, err := h.latest.LatestGames()
	if errors.Is(err, snapshots.ErrNoSnapshots) {
		writeError(w, r, apiError{status: nethttp.StatusNotFound, message: "no saved games"}, h.logger)
		return
	}
	if err != nil {
		writeError(w, r, apiError{status: nethttp.StatusBadGateway, message: "snapshot unavailable"}, h.logger)
		return
	}
	if logger := loggerFromContext(r, h.logger); logger != nil {
		logger.Info("served latest saved games", "date", day.Date, "provider", "snapshot", "count", len(day.Games))
	}
	writeJSON(w, nethttp.StatusOK, domaingames.NewTodayResponse(day.Date, day.Games), h.logger)
}

// GameByID returns a specific game if present in today's snapshot.
func (h *Handler) GameByID(w nethttp.ResponseWriter, r *nethttp.Request) {
	if !requireMethod(w, r, nethttp.MethodGet, h.logger) {
		return
	}
	// Expect path: /games/{id}
	path := strings.TrimPrefix(r.URL.Path, "/games")
	if path == "" || path == "/" {
		writeError(w, r, apiError{status: nethttp.StatusBadRequest, message: "invalid game id"}, h.logger)
		return
	}

	idRaw := strings.TrimPrefix(path, "/")
	id, err := url.PathUnescape(idRaw)
	if err != nil || id == "" || id == "games" || strings.ContainsAny(id, " \t/") {
		writeError(w, r, apiError{status: nethttp.StatusBadRequest, message: "invalid game id"}, h.logger)
		return
	}

	if h.snaps == nil {
		writeError(w, r, apiError{status: nethttp.StatusBadGateway, message: "snapshot store not configured"}, h.logger)
		return
	}
	today := gamedate.FormatDate(h.now().In(h.loc))
	game, ok := h.snaps.FindGameByID(today, id)
	if !ok {
		writeError(w, r, apiError{status: nethttp.StatusNotFound, message: "game not found"}, h.logger)
		return
	}

	writeJSON(w, nethttp.StatusOK, game, h.logger)
}

func (h *Handler) loadSnapshot(date string) (domaingames.TodayResponse, error) {
	if h.snaps == nil {
		return domaingames.TodayResponse{}, errors.New("snapshot store not configured")
	}
	games, err := h.snaps.LoadGames(date)
	if err != nil {
		return domaingames.TodayResponse{}, fmt.Errorf("load games snapshot: %w", err)
	}
	return games, nil
}
