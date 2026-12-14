package balldontlie

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

func validGame() gameResponse {
	return gameResponse{
		ID: 7, Datetime: "2024-01-02T15:00:00Z", Status: "Final", Period: 4, Season: 2023,
		HomeTeam:         teamResponse{ID: 1, Abbreviation: "HTM", FullName: "Home Team"},
		VisitorTeam:      teamResponse{ID: 2, Abbreviation: "AWY", FullName: "Away Team"},
		HomeTeamScore:    110,
		VisitorTeamScore: 102,
	}
}

func TestValidateGameRejectsImpossibleFields(t *testing.T) {
	cases := map[string]func(*gameResponse){
		"zero id":            func(g *gameResponse) { g.ID = 0 },
		"negative score":     func(g *gameResponse) { g.HomeTeamScore = -1 },
		"absurd score":       func(g *gameResponse) { g.VisitorTeamScore = 100000 },
		"negative period":    func(g *gameResponse) { g.Period = -2 },
		"absurd period":      func(g *gameResponse) { g.Period = 99 },
		"season too old":     func(g *gameResponse) { g.Season = 1800 },
		"season too far":     func(g *gameResponse) { g.Season = 3000 },
		"empty home team":    func(g *gameResponse) { g.HomeTeam.Abbreviation = "" },
		"long visitor code":  func(g *gameResponse) { g.VisitorTeam.Abbreviation = "ABCDEFGHIJKL" },
		"team plays itself":  func(g *gameResponse) { g.VisitorTeam.Abbreviation = g.HomeTeam.Abbreviation },
		"long status":        func(g *gameResponse) { g.Status = strings.Repeat("x", 200) },
		"bad datetime":       func(g *gameResponse) { g.Datetime = "tomorrow-ish" },
		"control in team":    func(g *gameResponse) { g.HomeTeam.FullName = "Bad\nName" },
		"huge team name":     func(g *gameResponse) { g.HomeTeam.FullName = strings.Repeat("n", 500) },
		"control in status":  func(g *gameResponse) { g.Status = "Final\x00" },
		"negative home code": func(g *gameResponse) { g.HomeTeam.Abbreviation = "H\tM" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			g := validGame()
			mutate(&g)
			if err := validateGame(g); err == nil {
				t.Fatalf("expected %s to be rejected", name)
			}
		})
	}
}

func TestValidateGameAcceptsNormalGames(t *testing.T) {
	scheduled := validGame()
	scheduled.Status, scheduled.Datetime, scheduled.Period = "7:00 pm ET", "", 0
	scheduled.HomeTeamScore, scheduled.VisitorTeamScore = 0, 0
	for _, g := range []gameResponse{validGame(), scheduled} {
		if err := validateGame(g); err != nil {
			t.Fatalf("expected game to pass, got %v", err)
		}
	}
}

func TestFetchGamesRejectsPageWithImpossibleGame(t *testing.T) {
	body := strings.Replace(firstPageBody, `"home_team_score": 110`, `"home_team_score": -40`, 1)
	doer := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return okResponse(body), nil
	})}
	client := NewClient(Config{BaseURL: "https://example.invalid", HTTPClient: doer})
	games, err := client.FetchGames(context.Background(), "2024-01-02", "")
	if err == nil {
		t.Fatalf("expected an error, got games %+v", games)
	}
	if games != nil {
		t.Fatalf("no game may be returned from a bad page, got %+v", games)
	}
}
