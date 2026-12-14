package middleware

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLimitRequestsCapsBody(t *testing.T) {
	var readErr error
	h := LimitRequests(Limits{MaxBodyBytes: 8, MaxInFlight: 4}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, readErr = io.ReadAll(r.Body)
	}))
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/", strings.NewReader(strings.Repeat("x", 100)))
	h.ServeHTTP(httptest.NewRecorder(), req)
	if readErr == nil {
		t.Fatal("expected an error reading a body over the cap")
	}
}

func TestLimitRequestsAllowsSmallBody(t *testing.T) {
	var got string
	h := LimitRequests(Limits{MaxBodyBytes: 8, MaxInFlight: 4}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = string(b)
	}))
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/", strings.NewReader("tiny"))
	h.ServeHTTP(httptest.NewRecorder(), req)
	if got != "tiny" {
		t.Fatalf("got %q", got)
	}
}

func TestLimitRequestsRejectsWhenBusy(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	h := LimitRequests(Limits{MaxBodyBytes: 8, MaxInFlight: 1}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-release
	}))
	done := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil))
		close(done)
	}()
	<-entered

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rr.Code)
	}
	if rr.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After")
	}
	close(release)
	<-done

	// The slot is free again.
	go func() { <-entered }()
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil))
	if rr.Code == http.StatusServiceUnavailable {
		t.Fatal("slot was not released")
	}
}
