package server

import "time"

const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second
)

// shutdownTimeout remains a var for tests to override.
var shutdownTimeout = 10 * time.Second

// Request limits. The only body the service reads is none, so the cap is small.
const (
	maxRequestBodyBytes = 1 << 10
	maxInFlightRequests = 64
)
