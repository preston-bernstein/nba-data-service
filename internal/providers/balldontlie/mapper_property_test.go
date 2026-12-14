package balldontlie

import (
	"fmt"
	"strings"
	"testing"

	"github.com/preston-bernstein/nba-data-service/internal/domain/games"
	"pgregory.net/rapid"
)

func teamGen() *rapid.Generator[teamResponse] {
	return rapid.Custom(func(t *rapid.T) teamResponse {
		return teamResponse{
			ID:           rapid.IntRange(1, 100).Draw(t, "id"),
			Abbreviation: rapid.StringMatching(`[A-Z]{3}`).Draw(t, "abbr"),
			Name:         rapid.String().Draw(t, "name"),
			FullName:     rapid.String().Draw(t, "full"),
			City:         rapid.String().Draw(t, "city"),
		}
	})
}

func gameGen() *rapid.Generator[gameResponse] {
	return rapid.Custom(func(t *rapid.T) gameResponse {
		return gameResponse{
			ID:               rapid.IntRange(1, 1<<30).Draw(t, "id"),
			Status:           rapid.OneOf(rapid.SampledFrom([]string{"Final", " final ", "In Progress", "Halftime", "Postponed", "Cancelled", "7:00 pm ET"}), rapid.String()).Draw(t, "status"),
			Time:             rapid.String().Draw(t, "time"),
			Period:           rapid.IntRange(0, 8).Draw(t, "period"),
			HomeTeam:         teamGen().Draw(t, "home"),
			VisitorTeam:      teamGen().Draw(t, "away"),
			HomeTeamScore:    rapid.IntRange(0, 200).Draw(t, "hs"),
			VisitorTeamScore: rapid.IntRange(0, 200).Draw(t, "vs"),
			Season:           rapid.IntRange(1946, 2100).Draw(t, "season"),
		}
	})
}

// The mapped game keeps the identity, scores and team sides of the upstream row.
func TestMapGamePreservesIdentityScoresAndSides(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := gameGen().Draw(t, "game")
		out := mapGame(in)
		if out.ID != fmt.Sprintf("%s-%d", providerName, in.ID) || out.Meta.UpstreamGameID != in.ID {
			t.Fatalf("identity lost: %+v", out)
		}
		if out.Score.Home != in.HomeTeamScore || out.Score.Away != in.VisitorTeamScore {
			t.Fatalf("scores swapped or changed: %+v", out.Score)
		}
		if out.HomeTeam.Abbreviation != in.HomeTeam.Abbreviation || out.AwayTeam.Abbreviation != in.VisitorTeam.Abbreviation {
			t.Fatalf("sides swapped: %+v / %+v", out.HomeTeam, out.AwayTeam)
		}
		if out.Status != strings.TrimSpace(in.Status) {
			t.Fatalf("status not trimmed: %q", out.Status)
		}
	})
}

// Status kind ignores case and surrounding space, and every status maps to exactly one known kind.
func TestStatusKindIsCaseAndSpaceInsensitiveAndTotal(t *testing.T) {
	known := map[games.GameStatusKind]bool{games.StatusScheduled: true, games.StatusInProgress: true, games.StatusFinal: true, games.StatusPostponed: true, games.StatusCanceled: true}
	rapid.Check(t, func(t *rapid.T) {
		status := rapid.OneOf(rapid.SampledFrom([]string{"Final", "ended", "In Progress", "Halftime", "End of Period", "Postponed", "Canceled", "Cancelled"}), rapid.String()).Draw(t, "status")
		kind := mapStatusKind(strings.TrimSpace(status))
		if !known[kind] {
			t.Fatalf("unknown kind %q for %q", kind, status)
		}
		if mapStatusKind(strings.ToUpper(strings.TrimSpace(status))) != kind {
			t.Fatalf("case changed the kind of %q", status)
		}
		if mapGame(gameResponse{Status: status}).StatusKind != kind {
			t.Fatalf("mapGame disagrees with mapStatusKind for %q", status)
		}
	})
}
