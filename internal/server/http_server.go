package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
)

// httpServer abstracts the HTTP server implementation for easier testing.
type httpServer interface {
	ListenAndServe() error
	Shutdown(context.Context) error
	Addr() string
	Handler() http.Handler
}

type netHTTPServer struct {
	srv      *http.Server
	listener net.Listener
}

func (s netHTTPServer) ListenAndServe() error {
	if s.listener != nil {
		return wrapServeError("serve", s.srv.Serve(s.listener))
	}
	return wrapServeError("listen and serve", s.srv.ListenAndServe())
}
func (s netHTTPServer) Shutdown(ctx context.Context) error {
	return wrapServeError("shut down", s.srv.Shutdown(ctx))
}
func (s netHTTPServer) Addr() string          { return s.srv.Addr }
func (s netHTTPServer) Handler() http.Handler { return s.srv.Handler }

func wrapServeError(what string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", what, err)
}
