package handlers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	domaingames "github.com/preston-bernstein/nba-data-service/internal/domain/games"
	"github.com/preston-bernstein/nba-data-service/internal/snapshots"
	"github.com/preston-bernstein/nba-data-service/internal/testkit"
	"github.com/preston-bernstein/nba-data-service/internal/teststubs"
)

// refreshCall describes one request to the refresh endpoint. An empty token sends no Authorization header.
type refreshCall struct {
	method string
	path   string
	token  string
}

func callRefresh(t *testing.T, h *AdminHandler, call refreshCall) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(context.Background(), call.method, call.path, nil)
	if call.token != "" {
		req.Header.Set("Authorization", "Bearer "+call.token)
	}
	rr := httptest.NewRecorder()
	h.RefreshSnapshots(rr, req)
	return rr
}

func TestAdminRefreshRequiresAuth(t *testing.T) {
	h := NewAdminHandler(nil, nil, "secret", nil)
	rr := callRefresh(t, h, refreshCall{method: http.MethodPost, path: "/admin/snapshots/refresh", token: ""})
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
}

func TestAdminRefreshWritesSnapshot(t *testing.T) {
	writer := snapshots.NewWriter(t.TempDir(), 1)
	provider := &teststubs.StubProvider{
		Games: []domaingames.Game{{ID: "g1"}},
	}
	h := NewAdminHandler(writer, provider, "secret", nil)

	rr := callRefresh(t, h, refreshCall{method: http.MethodPost, path: "/admin/snapshots/refresh?date=2024-01-01", token: "secret"})

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
}

func TestAdminRefreshRejectsWrongMethod(t *testing.T) {
	h := NewAdminHandler(nil, nil, "secret", nil)
	rr := callRefresh(t, h, refreshCall{method: http.MethodGet, path: "/admin/snapshots/refresh", token: "secret"})
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

func TestAdminRefreshRejectsInvalidDate(t *testing.T) {
	writer := snapshots.NewWriter(t.TempDir(), 1)
	provider := &teststubs.StubProvider{
		Games: []domaingames.Game{{ID: "g1"}},
	}
	h := NewAdminHandler(writer, provider, "secret", nil)

	rr := callRefresh(t, h, refreshCall{method: http.MethodPost, path: "/admin/snapshots/refresh?date=bad-date", token: "secret"})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

func TestAdminRefreshValidatesTimezone(t *testing.T) {
	h := NewAdminHandler(snapshots.NewWriter(t.TempDir(), 1), &teststubs.StubProvider{Games: []domaingames.Game{{ID: "g1"}}}, "secret", nil)

	rr := callRefresh(t, h, refreshCall{method: http.MethodPost, path: "/admin/snapshots/refresh?tz=bad/tz", token: "secret"})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad tz, got %d", rr.Code)
	}
}

func TestAdminRefreshNoGames(t *testing.T) {
	h := NewAdminHandler(snapshots.NewWriter(t.TempDir(), 1), &teststubs.StubProvider{Games: []domaingames.Game{}}, "secret", nil)

	rr := callRefresh(t, h, refreshCall{method: http.MethodPost, path: "/admin/snapshots/refresh?date=2024-01-01", token: "secret"})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for no games, got %d", rr.Code)
	}
}

func TestAdminRefreshHandlesWriterError(t *testing.T) {
	// Base path is a file; writer will fail.
	tmpFile := filepath.Join(t.TempDir(), "notadir")
	if err := os.WriteFile(tmpFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("failed to create placeholder file: %v", err)
	}
	writer := snapshots.NewWriter(tmpFile, 1)
	h := NewAdminHandler(writer, &teststubs.StubProvider{Games: []domaingames.Game{{ID: "g1"}}}, "secret", nil)

	rr := callRefresh(t, h, refreshCall{method: http.MethodPost, path: "/admin/snapshots/refresh?date=2024-01-01", token: "secret"})
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on write failure, got %d", rr.Code)
	}
}

func TestAdminRefreshRequiresConfiguredWriterAndProvider(t *testing.T) {
	h := NewAdminHandler(nil, nil, "secret", nil)
	rr := callRefresh(t, h, refreshCall{method: http.MethodPost, path: "/admin/snapshots/refresh?date=2024-01-01", token: "secret"})
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when writer/provider missing, got %d", rr.Code)
	}
}

func TestAdminRefreshMethodNotAllowed(t *testing.T) {
	h := NewAdminHandler(nil, nil, "secret", nil)
	rr := callRefresh(t, h, refreshCall{method: http.MethodGet, path: "/admin/snapshots/refresh", token: ""})
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

func TestAdminRefreshProviderError(t *testing.T) {
	writer := snapshots.NewWriter(t.TempDir(), 1)
	provider := &teststubs.StubProvider{Err: errors.New("boom")}
	logger, buf := testkit.NewBufferLogger()
	h := NewAdminHandler(writer, provider, "secret", logger)

	rr := callRefresh(t, h, refreshCall{method: http.MethodPost, path: "/admin/snapshots/refresh?date=2024-01-01", token: "secret"})
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on provider error, got %d", rr.Code)
	}
	if buf.Len() == 0 {
		t.Fatalf("expected provider error to be logged")
	}
}

func TestAdminRefreshUnauthorizedLogsClientIP(t *testing.T) {
	logger, buf := testkit.NewBufferLogger()
	h := NewAdminHandler(nil, nil, "secret", logger)
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/admin/snapshots/refresh", nil)
	req.Header.Set("X-Forwarded-For", "192.0.2.1, 192.0.2.2")
	rr := httptest.NewRecorder()

	h.RefreshSnapshots(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
	if buf.Len() == 0 {
		t.Fatalf("expected unauthorized access to be logged")
	}
}

func TestAuthorizeHandlesEmptyToken(t *testing.T) {
	h := NewAdminHandler(nil, nil, "", nil)
	if h.authorize(httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)) {
		t.Fatalf("expected empty token to be unauthorized")
	}
}

func TestClientIPFromForwardedHeader(t *testing.T) {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("X-Forwarded-For", "1.2.3.4, 5.6.7.8")
	if got := clientIP(req); got != "1.2.3.4" {
		t.Fatalf("expected first forwarded address, got %s", got)
	}
}

func TestClientIPFallsBackToRemoteAddr(t *testing.T) {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.RemoteAddr = "9.9.9.9:1234"
	if got := clientIP(req); got != "9.9.9.9:1234" {
		t.Fatalf("expected remote addr fallback, got %s", got)
	}
}

func TestClientIPHandlesNilRequest(t *testing.T) {
	if got := clientIP(nil); got != "" {
		t.Fatalf("expected empty string for nil request, got %q", got)
	}
}

func TestAdminAuthorizeRejectsNearMissTokens(t *testing.T) {
	h := NewAdminHandler(nil, nil, "secret", nil)
	for _, header := range []string{"Bearer secre", "Bearer secrets", "bearer secret", "secret", ""} {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/", nil)
		req.Header.Set("Authorization", header)
		if h.authorize(req) {
			t.Fatalf("header %q must not authorize", header)
		}
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/", nil)
	req.Header.Set("Authorization", "Bearer secret")
	if !h.authorize(req) {
		t.Fatal("exact token must authorize")
	}
}

func TestAdminAuthorizeUsesConstantTimeCompare(t *testing.T) {
	src, err := os.ReadFile("admin.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "subtle.ConstantTimeCompare") {
		t.Fatal("admin.go must compare the token with subtle.ConstantTimeCompare")
	}
}
