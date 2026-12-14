package middleware

import (
	"net/http"
)

// Limits bounds what one request may cost the process.
type Limits struct {
	MaxBodyBytes int64
	MaxInFlight  int
}

// LimitRequests caps the request body and the number of requests served at once.
// A request over the in-flight cap gets 503 at once, so a flood cannot queue up memory.
func LimitRequests(limits Limits, next http.Handler) http.Handler {
	slots := make(chan struct{}, limits.MaxInFlight)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.Header().Set("Retry-After", "1")
			http.Error(w, "server busy", http.StatusServiceUnavailable)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, limits.MaxBodyBytes)
		next.ServeHTTP(w, r)
	})
}
