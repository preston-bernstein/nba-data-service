package deploy

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var mapLine = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(=[^#]+#.+|:=.*)$`)

func TestEveryEnvMapParses(t *testing.T) {
	maps, _ := filepath.Glob("*.env.map")
	if len(maps) != 2 {
		t.Fatalf("want 2 env maps, got %v", maps)
	}
	for _, m := range maps {
		raw, err := os.ReadFile(m) //nolint:gosec // fixed repo files in a test
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			if !mapLine.MatchString(line) {
				t.Errorf("%s: bad map line %q", m, line)
			}
		}
	}
}

func TestRenderScriptNamesEveryMapAndMode(t *testing.T) {
	raw, err := os.ReadFile("../scripts/render-nas-env.sh")
	if err != nil {
		t.Fatal(err)
	}
	script := string(raw)
	for _, want := range []string{
		"deploy/ingest.env.map", "/volume1/docker/nba-data/ingest/.env", "agent:users 0600",
		"deploy/postgres.env.map", "/volume1/docker/nba-data/postgres.env", "root:root 0600",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("render-nas-env.sh does not mention %q", want)
		}
	}
}
