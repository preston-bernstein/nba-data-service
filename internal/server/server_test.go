package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/preston-bernstein/nba-data-service/internal/config"
	domaingames "github.com/preston-bernstein/nba-data-service/internal/domain/games"
	"github.com/preston-bernstein/nba-data-service/internal/gamedate"
	"github.com/preston-bernstein/nba-data-service/internal/metrics"
	"github.com/preston-bernstein/nba-data-service/internal/poller"
	"github.com/preston-bernstein/nba-data-service/internal/providers"
	"github.com/preston-bernstein/nba-data-service/internal/providers/balldontlie"
	"github.com/preston-bernstein/nba-data-service/internal/testkit"
)

// startPollingServer builds a server on a stub provider and returns it once the poller has fetched.
func startPollingServer(t *testing.T) *Server {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())

	game := testkit.SampleGame("stub-1")
	game.StartTime = time.Now().UTC().Format(time.RFC3339)

	provider := &testkit.NotifyingProvider{
		Games:  []domaingames.Game{game},
		Notify: make(chan struct{}),
	}

	// Snapshot folder must exist for poller to write snapshots.
	snapshotFolder := t.TempDir()
	cfg := config.Config{
		PollInterval: 5 * time.Millisecond,
		Snapshots: config.SnapshotSyncConfig{
			Enabled:        false, // avoid background syncer goroutine in test
			SnapshotFolder: snapshotFolder,
		},
	}
	srv := newServerWithProvider(cfg, nil, provider)
	srv.poller.Start(ctx)

	// Stop the poller before TempDir cleanup to avoid snapshot-write races.
	t.Cleanup(func() {
		cancel()
		_ = srv.poller.Stop(context.Background())
	})

	select {
	case <-provider.Notify:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for poller to fetch")
	}

	// Wait a brief moment for the snapshot to be written.
	time.Sleep(20 * time.Millisecond)
	return srv
}

func TestServerServesHealthAndGames(t *testing.T) {
	srv := startPollingServer(t)
	router := srv.Handler()

	healthRec := testkit.Serve(router, http.MethodGet, "/health", nil)
	testkit.AssertStatus(t, healthRec, http.StatusOK)

	today := gamedate.FormatDate(time.Now().UTC())
	gameRec := testkit.Serve(router, http.MethodGet, "/games?date="+today, nil)
	testkit.AssertStatus(t, gameRec, http.StatusOK)

	var got domaingames.TodayResponse
	testkit.DecodeJSON(t, gameRec, &got)

	if len(got.Games) != 1 || got.Games[0].ID != "stub-1" {
		t.Fatalf("unexpected games %+v", got)
	}
}

func TestProviderFactoryWrapsProvider(t *testing.T) {
	cfg := config.Config{Provider: "fixture"}
	factory := newProviderFactory(nil, metrics.NewRecorder())
	provider := factory.build(cfg)
	if provider == nil {
		t.Fatalf("expected provider")
	}
}

func TestSelectProviderFallsBackToFixture(t *testing.T) {
	provider := selectProvider(config.Config{Provider: "unknown"}, nil)
	if provider == nil {
		t.Fatalf("expected provider fallback")
	}
}

func TestSelectProviderChoosesBalldontlie(t *testing.T) {
	provider := selectProvider(config.Config{
		Provider: "balldontlie",
		Balldontlie: config.BalldontlieConfig{
			BaseURL: "http://example.com",
			APIKey:  "key",
		},
	}, nil)
	if _, ok := provider.(*balldontlie.Client); !ok {
		t.Fatalf("expected balldontlie provider")
	}
}

func TestSelectProviderDefaultsToFixture(t *testing.T) {
	provider := selectProvider(config.Config{}, nil)
	if provider == nil {
		t.Fatalf("expected provider")
	}
}

func TestSelectProviderFixtureExplicit(t *testing.T) {
	provider := selectProvider(config.Config{Provider: "fixture"}, nil)
	if provider == nil {
		t.Fatalf("expected fixture provider")
	}
}

func TestNewConstructsServer(t *testing.T) {
	cfg := config.Config{
		Port:     "0",
		Provider: "fixture",
		Metrics: config.MetricsConfig{
			Enabled: false,
		},
	}
	srv := New(cfg, nil)
	if srv == nil || srv.Handler() == nil {
		t.Fatalf("expected server with handler")
	}
}

func TestNormalizeProviderName(t *testing.T) {
	if got := normalizeProviderName("Balldontlie", nil); got != "balldontlie" {
		t.Fatalf("expected lowercase raw, got %s", got)
	}
	provider := selectProvider(config.Config{Provider: "fixture"}, nil)
	if got := normalizeProviderName("", provider); got == "" || got == "provider" {
		t.Fatalf("expected derived provider name, got %s", got)
	}
	if got := normalizeProviderName("", nil); got != "provider" {
		t.Fatalf("expected fallback provider, got %s", got)
	}
}

func TestLaunchServerInvokesOnError(t *testing.T) {
	stub := &testkit.ErrHTTPServer{}
	called := make(chan error, 1)
	launchServer("http", stub, nil, func(err error) {
		called <- err
	})
	select {
	case err := <-called:
		if err == nil || err.Error() != "listen failure" {
			t.Fatalf("expected listen failure, got %v", err)
		}
	case <-time.After(50 * time.Millisecond):
		t.Fatal("expected onError to be called")
	}
}

func TestLaunchServerHandlesUnexpectedError(t *testing.T) {
	stub := &testkit.StubHTTPServer{ListenErr: errors.New("unexpected")}
	called := make(chan error, 1)
	launchServer("http", stub, nil, func(err error) {
		called <- err
	})
	select {
	case err := <-called:
		if err == nil || err.Error() != "unexpected" {
			t.Fatalf("expected unexpected error passthrough, got %v", err)
		}
	case <-time.After(50 * time.Millisecond):
		t.Fatal("expected onError to be called")
	}
}

func TestLaunchServerSuccessDoesNotCallOnError(t *testing.T) {
	stub := &testkit.StubHTTPServer{}
	called := make(chan error, 1)
	launchServer("http", stub, nil, func(err error) {
		called <- err
	})
	time.Sleep(10 * time.Millisecond)
	select {
	case err := <-called:
		t.Fatalf("did not expect onError, got %v", err)
	default:
	}
}

func TestLaunchServerLogsStartAndWarnsOnError(t *testing.T) {
	var buf syncBuffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	stub := &testkit.StubHTTPServer{AddrVal: ":1", ListenErr: errors.New("fail")}
	called := make(chan error, 1)
	launchServer("http", stub, logger, func(err error) { called <- err })
	select {
	case err := <-called:
		_ = err
	case <-time.After(50 * time.Millisecond):
		t.Fatal("expected onError to be called")
	}
	out := buf.String()
	if !strings.Contains(out, "starting http server") || !strings.Contains(out, "server failed") {
		t.Fatalf("expected log entries for start and failure, got %s", out)
	}
}

func TestLaunchServerIgnoresErrServerClosed(t *testing.T) {
	var buf syncBuffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	stub := &testkit.CloseableHTTPServer{}
	called := make(chan struct{}, 1)
	launchServer("http", stub, logger, func(err error) { called <- struct{}{} })
	time.Sleep(20 * time.Millisecond)
	select {
	case <-called:
		t.Fatalf("did not expect onError for ErrServerClosed")
	default:
	}
	if !strings.Contains(buf.String(), "starting http server") {
		t.Fatalf("expected start log, got %s", buf.String())
	}
}

func TestStartMetricsSkipsWhenNil(t *testing.T) {
	s := &Server{}
	s.startMetrics() // should no-op without panic
}

func TestStartMetricsUsesServer(t *testing.T) {
	stub := &testkit.StubHTTPServer{AddrVal: "addr", ListenErr: http.ErrServerClosed}
	s := &Server{
		metricsServer: stub,
	}
	s.startMetrics()
	time.Sleep(10 * time.Millisecond)
	if stub.ListenCount() == 0 {
		t.Fatalf("expected metrics server to start")
	}
}

func TestStartMetricsLogsWhenLoggerPresent(t *testing.T) {
	stub := &testkit.StubHTTPServer{AddrVal: "addr", ListenErr: http.ErrServerClosed}
	var buf syncBuffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	s := &Server{
		logger:        logger,
		metricsServer: stub,
	}
	s.startMetrics()
	time.Sleep(10 * time.Millisecond)
	if !strings.Contains(buf.String(), "metrics server starting") {
		t.Fatalf("expected metrics start log, got %s", buf.String())
	}
}

func TestGracefulShutdownStopsAll(t *testing.T) {
	stubSrv := &testkit.StubHTTPServer{}
	stubMetrics := &testkit.StubHTTPServer{}
	stubPoller := &testkit.StubPoller{}
	metricsStopped := 0

	s := &Server{
		httpServer:    stubSrv,
		metricsServer: stubMetrics,
		poller:        stubPoller,
		metricsStop: func(ctx context.Context) error {
			_ = ctx
			metricsStopped++
			return nil
		},
	}

	s.gracefulShutdown(context.Background())

	if metricsStopped != 1 {
		t.Fatalf("expected metricsStop called, got %d", metricsStopped)
	}
	if stubMetrics.ShutdownCalls != 1 {
		t.Fatalf("expected metrics server shutdown, got %d", stubMetrics.ShutdownCalls)
	}
	if stubPoller.StopCalls != 1 {
		t.Fatalf("expected poller stop, got %d", stubPoller.StopCalls)
	}
	if stubSrv.ShutdownCalls != 1 {
		t.Fatalf("expected http server shutdown, got %d", stubSrv.ShutdownCalls)
	}
}

func TestGracefulShutdownLogsErrors(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	stubSrv := &testkit.StubHTTPServer{ShutdownErr: errors.New("srv err")}
	stubMetrics := &testkit.StubHTTPServer{ShutdownErr: errors.New("metrics err")}
	stubPoller := &testkit.StubPoller{Err: errors.New("poller err")}

	s := &Server{
		logger:        logger,
		httpServer:    stubSrv,
		metricsServer: stubMetrics,
		poller:        stubPoller,
		metricsStop: func(ctx context.Context) error {
			_ = ctx
			return errors.New("metrics stop err")
		},
	}

	s.gracefulShutdown(context.Background())
}

func TestServerHandlesProviderErrorGracefully(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := config.Config{PollInterval: 5 * time.Millisecond}
	srv := newServerWithProvider(cfg, nil, &testkit.ErrProvider{Err: context.DeadlineExceeded})
	srv.poller.Start(ctx)

	// Give the poller a moment to attempt a fetch.
	time.Sleep(20 * time.Millisecond)

	router := srv.Handler()
	gameRec := testkit.Serve(router, http.MethodGet, "/games/unknown", nil)
	testkit.AssertStatus(t, gameRec, http.StatusNotFound)
}

func TestGracefulShutdownCallsStopAndShutdown(t *testing.T) {
	p := &testkit.StubPoller{}
	httpSrv := &testkit.StubHTTPServer{}

	srv := newServerWithDeps(config.Config{}, nil, httpSrv, p)
	srv.gracefulShutdown(context.Background())

	if p.StopCalls != 1 {
		t.Fatalf("expected poller Stop to be called once, got %d", p.StopCalls)
	}
	if httpSrv.ShutdownCalls != 1 {
		t.Fatalf("expected server Shutdown to be called once, got %d", httpSrv.ShutdownCalls)
	}
}

func TestGracefulShutdownTimesOutLongRunningShutdown(t *testing.T) {
	p := &testkit.StubPoller{}

	blocking := &testkit.BlockingHTTPServer{
		AddrVal:    ":0",
		HandlerVal: http.NewServeMux(),
		Unblock:    make(chan struct{}),
	}

	original := shutdownTimeout
	shutdownTimeout = 5 * time.Millisecond
	defer func() { shutdownTimeout = original }()

	srv := newServerWithDeps(config.Config{}, nil, blocking, p)

	start := time.Now()
	srv.gracefulShutdown(context.Background())
	elapsed := time.Since(start)

	if blocking.ShutdownCalls != 1 {
		t.Fatalf("expected server Shutdown to be called once, got %d", blocking.ShutdownCalls)
	}
	if p.StopCalls != 1 {
		t.Fatalf("expected poller Stop to be called once, got %d", p.StopCalls)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("shutdown took too long: %s", elapsed)
	}
}

func TestGracefulShutdownContinuesWhenPollerStopErrors(t *testing.T) {
	p := &testkit.StubPoller{Err: errors.New("stop failure")}
	httpSrv := &testkit.StubHTTPServer{}

	srv := newServerWithDeps(config.Config{}, nil, httpSrv, p)
	srv.gracefulShutdown(context.Background())

	if p.StopCalls != 1 {
		t.Fatalf("expected poller Stop to be called once, got %d", p.StopCalls)
	}
	if httpSrv.ShutdownCalls != 1 {
		t.Fatalf("expected server Shutdown to be called once, got %d", httpSrv.ShutdownCalls)
	}
}

type closableProvider struct{ closed bool }

func (c *closableProvider) FetchGames(ctx context.Context, date, tz string) ([]domaingames.Game, error) {
	return nil, nil
}

func (c *closableProvider) Close() {
	c.closed = true
}

type providerPoller struct {
	provider providers.GameProvider
	stop     int
}

func (p *providerPoller) Start(ctx context.Context)      {}
func (p *providerPoller) Stop(ctx context.Context) error { p.stop++; return nil }
func (p *providerPoller) Status() poller.Status          { return poller.Status{} }
func (p *providerPoller) Provider() providers.GameProvider {
	return p.provider
}

func TestGracefulShutdownClosesRateLimitedProvider(t *testing.T) {
	httpSrv := &testkit.StubHTTPServer{}
	prov := &closableProvider{}
	pp := &providerPoller{provider: prov}

	srv := newServerWithDeps(config.Config{}, nil, httpSrv, pp)

	srv.gracefulShutdown(context.Background())

	if !prov.closed {
		t.Fatalf("expected provider Close to be called")
	}
	if pp.stop != 1 {
		t.Fatalf("expected poller Stop to be called once, got %d", pp.stop)
	}
}

func TestPollerProviderReturnsNilWhenUnavailable(t *testing.T) {
	plr := &testkit.StubPoller{}
	httpSrv := &testkit.StubHTTPServer{}

	srv := newServerWithDeps(config.Config{}, nil, httpSrv, plr)

	if got := srv.pollerProvider(); got != nil {
		t.Fatalf("expected nil provider when poller does not expose it")
	}
}

func TestServerHandlerSetsRequestIDHeader(t *testing.T) {
	cfg := config.Config{
		Port:     "0",
		Provider: "fixture",
		Snapshots: config.SnapshotSyncConfig{
			SnapshotFolder: t.TempDir(),
		},
	}
	srv := New(cfg, nil)
	rr := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/health", nil)
	srv.Handler().ServeHTTP(rr, req)
	if got := rr.Header().Get("X-Request-ID"); got == "" {
		t.Fatalf("expected X-Request-ID header set by middleware")
	}
}

func TestAdminRouteMountedOnlyWithToken(t *testing.T) {
	cfg := config.Config{
		Port: "0",
		Snapshots: config.SnapshotSyncConfig{
			Enabled:        false, // avoid background syncer goroutine in test
			SnapshotFolder: t.TempDir(),
			AdminToken:     "secret",
		},
		Provider: "fixture",
	}
	srv := New(cfg, nil)
	rr := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/admin/snapshots/refresh", nil)
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected admin route mounted with 401 without token, got %d", rr.Code)
	}

	cfg.Snapshots.AdminToken = ""
	srv = New(cfg, nil)
	rr = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected admin route absent without token, got %d", rr.Code)
	}
}

func TestBuildMetricsUsesFallbackOnSetupError(t *testing.T) {
	cfg := config.Config{
		Metrics: config.MetricsConfig{Enabled: true},
	}
	orig := metricsSetup
	defer func() { metricsSetup = orig }()
	metricsSetup = func(ctx context.Context, cfg metrics.TelemetryConfig) (*metrics.Recorder, http.Handler, func(context.Context) error, error) {
		return nil, nil, nil, errors.New("boom")
	}

	rec, srv, stop := buildMetrics(cfg, slog.New(slog.DiscardHandler), nil)
	if rec == nil {
		t.Fatalf("expected recorder even on setup error")
	}
	if srv != nil || stop != nil {
		t.Fatalf("expected metrics server/shutdown nil when setup fails")
	}
}

func TestBuildMetricsSuccessPathSetsServerAndShutdown(t *testing.T) {
	orig := metricsSetup
	defer func() { metricsSetup = orig }()
	metricsSetup = func(ctx context.Context, cfg metrics.TelemetryConfig) (*metrics.Recorder, http.Handler, func(context.Context) error, error) {
		rec := metrics.NewRecorder()
		return rec, http.NewServeMux(), func(context.Context) error { return nil }, nil
	}

	rec, srv, stop := buildMetrics(config.Config{
		Metrics: config.MetricsConfig{Enabled: true, Port: "9999"},
	}, nil, nil)

	if rec == nil || srv == nil || stop == nil {
		t.Fatalf("expected recorder, server, and shutdown to be set on success")
	}
}

func TestNewServerWithMetricsHandlesSetupFailure(t *testing.T) {
	origSetup := metricsSetup
	defer func() { metricsSetup = origSetup }()

	metricsSetup = func(ctx context.Context, cfg metrics.TelemetryConfig) (*metrics.Recorder, http.Handler, func(context.Context) error, error) {
		return nil, nil, nil, errors.New("fail")
	}

	cfg := config.Config{
		Metrics:  config.MetricsConfig{Enabled: true},
		Provider: "fixture",
	}

	srv := newServerWithMetrics(cfg, nil, providers.NewRetryingProvider(nil, providers.RetryConfig{}), nil)
	if srv.metrics == nil {
		t.Fatalf("expected fallback metrics recorder even on setup failure")
	}
}

func TestNewServerWithMetricsDisabledSkipsSetup(t *testing.T) {
	cfg := config.Config{
		Metrics:  config.MetricsConfig{Enabled: false},
		Provider: "fixture",
	}

	srv := newServerWithMetrics(cfg, nil, providers.NewRetryingProvider(nil, providers.RetryConfig{}), nil)
	if srv.metrics == nil {
		t.Fatalf("expected recorder to be set even when metrics disabled")
	}
}

func TestNewServerWithMetricsUsesInjectedRecorder(t *testing.T) {
	rec, shutdown := testkit.NewRecorderWithShutdown()
	cfg := config.Config{
		Metrics:  config.MetricsConfig{Enabled: true},
		Provider: "fixture",
	}

	srv := newServerWithMetrics(cfg, nil, providers.NewRetryingProvider(nil, providers.RetryConfig{}), rec)
	if srv.metrics != rec {
		t.Fatalf("expected injected recorder to be used")
	}
	if srv.metricsStop != nil {
		if err := srv.metricsStop(context.Background()); err != nil {
			t.Fatalf("expected injected shutdown to succeed, got %v", err)
		}
	}
	_ = shutdown
}

func TestServerStartHandlesListenErrorAndStops(t *testing.T) {
	plr := &testkit.StubPoller{}
	httpSrv := &testkit.ErrHTTPServer{}

	srv := newServerWithDeps(config.Config{}, nil, httpSrv, plr)

	var wg sync.WaitGroup
	wg.Add(1)
	stopCalled := make(chan struct{})
	stop := func() {
		close(stopCalled)
		wg.Done()
	}

	srv.startServer(stop)

	select {
	case <-stopCalled:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected stop to be called on listen failure")
	}

	wg.Wait()
}

func TestStartServerLogsAndStopsOnError(t *testing.T) {
	plr := &testkit.StubPoller{}
	httpSrv := &testkit.StubHTTPServer{ListenErr: errors.New("boom"), AddrVal: ":0"}
	var buf syncBuffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	srv := newServerWithDeps(config.Config{}, logger, httpSrv, plr)
	stopCalled := make(chan struct{}, 1)
	srv.startServer(func() { stopCalled <- struct{}{} })

	select {
	case <-stopCalled:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected stop called on error")
	}
	if !strings.Contains(buf.String(), "http server starting") {
		t.Fatalf("expected start log, got %s", buf.String())
	}
}

func TestRunCancelsAndStopsComponents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	plr := &testkit.StubPoller{}
	httpSrv := &testkit.CloseableHTTPServer{}

	srv := newServerWithDeps(config.Config{}, nil, httpSrv, plr)

	done := make(chan struct{})
	go func() {
		srv.Run(ctx, cancel)
		close(done)
	}()

	// Let Start be invoked.
	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("run did not return after cancel")
	}

	if plr.StartCalls != 1 {
		t.Fatalf("expected poller Start called once, got %d", plr.StartCalls)
	}
	if plr.StopCalls != 1 {
		t.Fatalf("expected poller Stop called once, got %d", plr.StopCalls)
	}
	if httpSrv.ShutdownCalls != 1 {
		t.Fatalf("expected server Shutdown called once, got %d", httpSrv.ShutdownCalls)
	}
}

// syncBuffer is a bytes.Buffer safe for the logger goroutines these tests start while the test reads the output.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, err := b.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("write log buffer: %w", err)
	}
	return n, nil
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestBuildMetricsServerSetsTimeouts(t *testing.T) {
	cfg := config.Config{Metrics: config.MetricsConfig{Enabled: true, Port: "0"}}
	orig := metricsSetup
	defer func() { metricsSetup = orig }()
	metricsSetup = func(ctx context.Context, cfg metrics.TelemetryConfig) (*metrics.Recorder, http.Handler, func(context.Context) error, error) {
		return metrics.NewRecorder(), http.NewServeMux(), func(context.Context) error { return nil }, nil
	}

	_, srv, _ := buildMetrics(cfg, slog.New(slog.DiscardHandler), nil)
	netSrv, ok := srv.(netHTTPServer)
	if !ok {
		t.Fatal("expected a netHTTPServer")
	}
	if netSrv.srv.ReadHeaderTimeout != metricsReadHeaderTimeout || netSrv.srv.IdleTimeout != idleTimeout {
		t.Fatalf("timeouts = %v, %v", netSrv.srv.ReadHeaderTimeout, netSrv.srv.IdleTimeout)
	}
}
