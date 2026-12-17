package gamedate

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseDate(t *testing.T) {
	parsed, err := ParseDate("2024-01-02")
	if err != nil {
		t.Fatalf("expected parse to succeed, got %v", err)
	}
	if got := FormatDate(parsed); got != "2024-01-02" {
		t.Fatalf("expected formatted date to round-trip, got %s", got)
	}
}

func TestFormatDateUsesLocation(t *testing.T) {
	loc := time.FixedZone("test", -5*60*60)
	value := time.Date(2024, 1, 2, 23, 0, 0, 0, loc)
	if got := FormatDate(value); got != "2024-01-02" {
		t.Fatalf("expected formatted date, got %s", got)
	}
}

func TestResolveLocationEmptyUsesUTC(t *testing.T) {
	loc := ResolveLocation("")
	if loc != time.UTC {
		t.Fatalf("expected UTC fallback, got %v", loc)
	}
}

func TestResolveLocationValidName(t *testing.T) {
	loc := ResolveLocation("America/Chicago")
	if loc.String() != "America/Chicago" {
		t.Fatalf("expected location to load, got %v", loc)
	}
}

func TestResolveLocationInvalidNameFallsBackToUTC(t *testing.T) {
	loc := ResolveLocation("Not/AZone")
	if loc != time.UTC {
		t.Fatalf("expected UTC fallback, got %v", loc)
	}
}

func TestParseDateErrorNamesWhatFailed(t *testing.T) {
	_, err := ParseDate("not-a-date")
	if err == nil {
		t.Fatal("expected a parse error")
	}
	var parseErr *time.ParseError
	if !errors.As(err, &parseErr) {
		t.Fatalf("expected the cause to stay reachable, got %v", err)
	}
	if !strings.Contains(err.Error(), "parse date") {
		t.Fatalf("expected message to name the step, got %q", err)
	}
}
