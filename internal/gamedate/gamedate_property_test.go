package gamedate

import (
	"testing"
	"time"

	"pgregory.net/rapid"
)

func dayGen() *rapid.Generator[time.Time] {
	// Days between 1900-01-01 and 2200-12-31, at any time of day.
	return rapid.Custom(func(t *rapid.T) time.Time {
		days := rapid.IntRange(0, 110000).Draw(t, "days")
		secs := rapid.IntRange(0, 86399).Draw(t, "secs")
		return time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, days).Add(time.Duration(secs) * time.Second)
	})
}

// Formatting then parsing returns the same calendar day at midnight UTC.
func TestFormatThenParseKeepsTheDay(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		day := dayGen().Draw(t, "day")
		parsed, err := ParseDate(FormatDate(day))
		if err != nil {
			t.Fatalf("a formatted date must parse: %v", err)
		}
		y1, m1, d1 := day.Date()
		y2, m2, d2 := parsed.Date()
		if y1 != y2 || m1 != m2 || d1 != d2 || parsed.Hour() != 0 {
			t.Fatalf("round trip changed the day: %v -> %v", day, parsed)
		}
	})
}

// Formatting is idempotent through a parse, and always the fixed layout width.
func TestFormatIsStableAndTenCharacters(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		text := FormatDate(dayGen().Draw(t, "day"))
		parsed, err := ParseDate(text)
		if err != nil || FormatDate(parsed) != text || len(text) != len(DateLayout) {
			t.Fatalf("format is not stable: %q (%v)", text, err)
		}
	})
}

// Later days format to lexically greater strings, so snapshot names sort by date.
func TestFormatOrderMatchesTimeOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, b := dayGen().Draw(t, "a"), dayGen().Draw(t, "b")
		fa, fb := FormatDate(a.Truncate(24*time.Hour)), FormatDate(b.Truncate(24*time.Hour))
		if a.Truncate(24*time.Hour).Before(b.Truncate(24*time.Hour)) != (fa < fb) {
			t.Fatalf("order differs: %v %v -> %s %s", a, b, fa, fb)
		}
	})
}

// Any name resolves to a usable location, and an unknown or empty name falls back to UTC.
func TestResolveLocationNeverReturnsNil(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		name := rapid.StringMatching(`[A-Za-z_/]{0,20}`).Draw(t, "name")
		loc := ResolveLocation(name)
		if loc == nil {
			t.Fatalf("nil location for %q", name)
		}
		if _, err := time.LoadLocation(name); err != nil && loc != time.UTC {
			t.Fatalf("unknown zone %q must fall back to UTC, got %v", name, loc)
		}
	})
}
