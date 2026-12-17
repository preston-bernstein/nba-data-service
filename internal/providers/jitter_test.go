package providers

import (
	cryptorand "crypto/rand"
	"errors"
	"testing"
)

// seededJitter is a small deterministic JitterSource (splitmix64) for tests.
type seededJitter struct{ state uint64 }

func newJitterRNG(seed uint64) *seededJitter {
	return &seededJitter{state: seed}
}

func (s *seededJitter) Int63n(n int64) int64 {
	if n <= 0 {
		return 0
	}
	s.state += 0x9e3779b97f4a7c15
	z := s.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z ^= z >> 31
	return int64(z>>1) % n
}

func TestCryptoJitterStaysInRange(t *testing.T) {
	src := cryptoJitter{reader: cryptorand.Reader}
	if got := src.Int63n(0); got != 0 {
		t.Fatalf("expected 0 for a non-positive bound, got %d", got)
	}
	for i := 0; i < 200; i++ {
		if got := src.Int63n(10); got < 0 || got >= 10 {
			t.Fatalf("jitter %d outside [0, 10)", got)
		}
	}
}

func TestSeededJitterIsDeterministic(t *testing.T) {
	a, b := newJitterRNG(7), newJitterRNG(7)
	for i := 0; i < 20; i++ {
		x, y := a.Int63n(1000), b.Int63n(1000)
		if x != y || x < 0 || x >= 1000 {
			t.Fatalf("seeded jitter diverged or left range: %d vs %d", x, y)
		}
	}
	if got := a.Int63n(-1); got != 0 {
		t.Fatalf("expected 0 for a non-positive bound, got %d", got)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("no entropy") }

func TestCryptoJitterFallsBackToZeroWhenEntropyFails(t *testing.T) {
	src := cryptoJitter{reader: failingReader{}}
	if got := src.Int63n(10); got != 0 {
		t.Fatalf("expected 0 when the entropy source fails, got %d", got)
	}
}
