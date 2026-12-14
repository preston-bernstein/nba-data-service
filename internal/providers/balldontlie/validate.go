package balldontlie

import (
	"errors"
	"fmt"
	"time"
	"unicode"
)

// Bounds for one upstream game. They are wide enough for any real game and tight enough to stop a hostile
// or broken upstream from writing nonsense into a snapshot.
const (
	maxScore       = 500
	maxPeriod      = 20
	minSeason      = 1946
	maxSeason      = 2200
	maxTextLen     = 100
	maxAbbrevLen   = 8
	maxStatusLen   = 64
	invalidGameFmt = "balldontlie: invalid game %d: %w"
)

// validateGame rejects a game whose fields are impossible, before it is mapped or written.
func validateGame(g gameResponse) error {
	if g.ID <= 0 {
		return fmt.Errorf("balldontlie: game id %d is not positive", g.ID)
	}
	checks := []func(gameResponse) error{checkNumbers, checkTeams, checkText, checkDatetime}
	for _, check := range checks {
		if err := check(g); err != nil {
			return fmt.Errorf(invalidGameFmt, g.ID, err)
		}
	}
	return nil
}

func checkNumbers(g gameResponse) error {
	if outside(g.HomeTeamScore, 0, maxScore) || outside(g.VisitorTeamScore, 0, maxScore) {
		return fmt.Errorf("score %d-%d is out of range", g.HomeTeamScore, g.VisitorTeamScore)
	}
	if outside(g.Period, 0, maxPeriod) {
		return fmt.Errorf("period %d is out of range", g.Period)
	}
	if outside(g.Season, minSeason, maxSeason) {
		return fmt.Errorf("season %d is out of range", g.Season)
	}
	return nil
}

func outside(v, lo, hi int) bool { return v < lo || v > hi }

func checkTeams(g gameResponse) error {
	for _, t := range []teamResponse{g.HomeTeam, g.VisitorTeam} {
		if t.Abbreviation == "" || len(t.Abbreviation) > maxAbbrevLen {
			return fmt.Errorf("team abbreviation %q is empty or too long", t.Abbreviation)
		}
		for _, text := range []string{t.Abbreviation, t.City, t.Conference, t.Division, t.FullName, t.Name} {
			if err := checkPlainText(text, maxTextLen); err != nil {
				return err
			}
		}
	}
	if g.HomeTeam.Abbreviation == g.VisitorTeam.Abbreviation {
		return errors.New("a team plays itself")
	}
	return nil
}

func checkText(g gameResponse) error {
	if err := checkPlainText(g.Status, maxStatusLen); err != nil {
		return err
	}
	return checkPlainText(g.Time, maxStatusLen)
}

func checkDatetime(g gameResponse) error {
	if g.Datetime == "" {
		return nil
	}
	if _, err := time.Parse(time.RFC3339, g.Datetime); err != nil {
		return fmt.Errorf("datetime %q is not RFC 3339", g.Datetime)
	}
	return nil
}

// checkPlainText limits length and bans control characters, which would forge log lines or break JSON consumers.
func checkPlainText(s string, limit int) error {
	if len(s) > limit {
		return fmt.Errorf("text is %d bytes, over %d", len(s), limit)
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return errors.New("text holds a control character")
		}
	}
	return nil
}
