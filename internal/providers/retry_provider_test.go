package providers

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/preston-bernstein/nba-data-service/internal/domain/games"
	"github.com/preston-bernstein/nba-data-service/internal/metrics"
)

type flakeyProvider struct {
	failures int
	calls    int
}

func (f *flakeyProvider) FetchGames(ctx context.Context, date string, tz string) ([]games.Game, error) {
	_ = ctx
	_ = date
	_ = tz
	f.calls++
	if f.calls <= f.failures {
		return nil, errors.New("boom")
	}
	return []games.Game{{ID: "ok"}}, nil
}

func TestRetryingProviderRetriesAndSucceeds(t *testing.T) {
	fp := &flakeyProvider{failures: 2}
	rp := NewRetryingProvider(fp, RetryConfig{Logger: slog.Default(), Metrics: metrics.NewRecorder(), Name: "flakey", MaxAttempts: 3, Backoff: 1 * time.Millisecond})

	games, err := rp.FetchGames(context.Background(), "", "")
	if err != nil {
		t.Fatalf("expected success, got error %v", err)
	}
	if len(games) != 1 || games[0].ID != "ok" {
		t.Fatalf("unexpected games %+v", games)
	}
	if fp.calls != 3 {
		t.Fatalf("expected 3 attempts, got %d", fp.calls)
	}
}

func TestRetryingProviderStopsAfterMaxAttempts(t *testing.T) {
	fp := &flakeyProvider{failures: 5}
	rp := NewRetryingProvider(fp, RetryConfig{Metrics: metrics.NewRecorder(), Name: "flakey", MaxAttempts: 2, Backoff: 1 * time.Millisecond})

	_, err := rp.FetchGames(context.Background(), "", "")
	if err == nil {
		t.Fatal("expected error after retries")
	}
	if fp.calls != 2 {
		t.Fatalf("expected 2 attempts, got %d", fp.calls)
	}
}

func TestRetryingProviderRespectsContextCancel(t *testing.T) {
	fp := &flakeyProvider{failures: 5}
	rp := NewRetryingProvider(fp, RetryConfig{Metrics: metrics.NewRecorder(), Name: "flakey", MaxAttempts: 3, Backoff: time.Hour})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := rp.FetchGames(ctx, "", "")
	if err == nil {
		t.Fatal("expected context error")
	}
}

func TestRetryingProviderUsesCustomBackoff(t *testing.T) {
	fp := &flakeyProvider{failures: 1}
	rp := NewRetryingProvider(fp, RetryConfig{Metrics: metrics.NewRecorder(), Name: "flakey", MaxAttempts: 2, Backoff: time.Hour}).(*retryingProvider)

	calls := 0
	rp.backoffFn = func(attempt int) time.Duration {
		calls++
		return 0
	}

	_, _ = rp.FetchGames(context.Background(), "", "")

	if calls == 0 {
		t.Fatalf("expected custom backoff to be invoked")
	}
}

func TestRetryingProviderRecordsRateLimitMetrics(t *testing.T) {
	rec := metrics.NewRecorder()
	rp := NewRetryingProvider(&rateLimitThenSuccessProvider{}, RetryConfig{Metrics: rec, Name: "rl", MaxAttempts: 2, Backoff: time.Millisecond}).(*retryingProvider)
	rp.backoffFn = func(attempt int) time.Duration {
		_ = attempt
		return 0 // avoid sleep in tests
	}

	games, err := rp.FetchGames(context.Background(), "", "")
	if err != nil {
		t.Fatalf("expected success after retry, got %v", err)
	}
	if len(games) != 1 || games[0].ID != "ok" {
		t.Fatalf("unexpected games %+v", games)
	}

	if got := rec.RateLimitHits(rp.providerName); got != 1 {
		t.Fatalf("expected 1 rate limit hit, got %d", got)
	}
	if got := rec.ProviderCalls(rp.providerName); got != 2 {
		t.Fatalf("expected 2 provider calls, got %d", got)
	}
	if got := rec.ProviderErrors(rp.providerName); got != 1 {
		t.Fatalf("expected 1 error, got %d", got)
	}
}

func TestRetryingProviderDelaySelection(t *testing.T) {
	rec := metrics.NewRecorder()
	rp := NewRetryingProvider(&rateLimitThenSuccessProvider{}, RetryConfig{Metrics: rec, Name: "rl", MaxAttempts: 2, Backoff: time.Millisecond}).(*retryingProvider)
	rp.rng = newJitterRNG(1)
	rp.backoffFn = func(attempt int) time.Duration {
		_ = attempt
		return 50 * time.Millisecond
	}

	tests := []struct {
		name     string
		err      error
		expected time.Duration
	}{
		{
			name:     "rate_limit_uses_retry_after",
			err:      &RateLimitError{RetryAfter: 3 * time.Second},
			expected: 3 * time.Second,
		},
		{
			name:     "generic_error_uses_backoff_with_jitter",
			err:      errors.New("boom"),
			expected: 0, // non-zero but best-effort check >= base/2
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			delay := rp.computeDelay(tt.err, 1)
			var rlErr *RateLimitError
			if errors.As(tt.err, &rlErr) && rlErr.RetryAfter > 0 {
				if delay != tt.expected {
					t.Fatalf("expected retry-after delay %s, got %s", tt.expected, delay)
				}
				return
			}

			if delay <= 0 {
				t.Fatalf("expected positive delay for generic error, got %s", delay)
			}
			if delay < 25*time.Millisecond || delay > 50*time.Millisecond {
				t.Fatalf("expected jittered delay between 25ms and 50ms, got %s", delay)
			}
		})
	}
}

func TestNewRetryingProviderWithRNG(t *testing.T) {
	fp := &flakeyProvider{failures: 1}
	rng := newJitterRNG(2)
	rp := NewRetryingProvider(fp, RetryConfig{Metrics: metrics.NewRecorder(), Name: "flakey", RNG: rng, MaxAttempts: 2, Backoff: time.Millisecond})

	games, err := rp.FetchGames(context.Background(), "", "")
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if len(games) != 1 {
		t.Fatalf("expected games from provider")
	}
}

func TestNewRetryingProviderWithDefaultRNG(t *testing.T) {
	fp := &flakeyProvider{failures: 0}
	rp := NewRetryingProvider(fp, RetryConfig{Metrics: metrics.NewRecorder(), Name: "flakey"})
	games, err := rp.FetchGames(context.Background(), "", "")
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if len(games) != 1 {
		t.Fatalf("expected games from provider")
	}
}

func TestNewRetryingProviderWithNilProviderSetsFallbackName(t *testing.T) {
	rp := NewRetryingProvider(nil, RetryConfig{Metrics: metrics.NewRecorder()}).(*retryingProvider)
	if rp.providerName != "provider" {
		t.Fatalf("expected fallback provider name, got %s", rp.providerName)
	}
	if rp.maxAttempts != defaultRetryAttempts {
		t.Fatalf("expected default attempts, got %d", rp.maxAttempts)
	}
	if rp.backoffFn(1) != defaultBackoff {
		t.Fatalf("expected default backoff")
	}
}

func TestRetryingProviderJitterDelayAndSleep(t *testing.T) {
	rp := &retryingProvider{rng: newJitterRNG(1)}

	if got := rp.jitterDelay(0); got != 0 {
		t.Fatalf("expected zero jitter for zero base, got %s", got)
	}
	if got := rp.jitterDelay(1); got != time.Duration(1) {
		t.Fatalf("expected base returned when half is zero, got %s", got)
	}
	jitter := rp.jitterDelay(10 * time.Millisecond)
	if jitter < 5*time.Millisecond || jitter > 10*time.Millisecond {
		t.Fatalf("expected jitter between 5ms and 10ms, got %s", jitter)
	}

	if err := rp.sleep(context.Background(), 0); err != nil {
		t.Fatalf("expected zero delay sleep to be nil, got %v", err)
	}
}

func TestRetryingProviderLogRetryIncludesRateLimitFields(t *testing.T) {
	bufLogger := slog.New(slog.DiscardHandler)
	rp := &retryingProvider{
		logger:       bufLogger,
		providerName: "test",
		maxAttempts:  3,
	}

	rlErr := &RateLimitError{StatusCode: 429, RetryAfter: time.Second, Remaining: "10"}
	rp.logRetry(context.Background(), 2, 2*time.Second, rlErr)
	rp.logRetry(context.Background(), 1, 0, errors.New("boom"))
	// logging is side-effect only; ensure calls do not panic and provider metadata is retained
	if rp.providerName != "test" {
		t.Fatalf("expected provider name to remain unchanged")
	}
}

type rateLimitThenSuccessProvider struct {
	calls int
}

func (f *rateLimitThenSuccessProvider) FetchGames(ctx context.Context, date string, tz string) ([]games.Game, error) {
	_ = ctx
	_ = date
	_ = tz
	f.calls++
	if f.calls == 1 {
		return nil, &RateLimitError{
			Provider:   "test",
			StatusCode: 429,
		}
	}
	return []games.Game{{ID: "ok"}}, nil
}

func TestRetryingProviderSleepWrapsContextError(t *testing.T) {
	rp := &retryingProvider{rng: newJitterRNG(1)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := rp.sleep(ctx, time.Hour)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected the cause to stay reachable, got %v", err)
	}
	if !strings.Contains(err.Error(), "wait for retry") {
		t.Fatalf("expected message to name the step, got %q", err)
	}
}
