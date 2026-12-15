package deploy

import (
	"io/fs"
	"os"
	"regexp"
	"strings"
	"testing"
)

// gateOf maps each pack the repo uses to the gate name that scripts/gates.sh runs for it, or to a vendored
// script path. A pack with an empty gate is not wired yet; each one needs a reason in notWired.
var gateOf = map[string]string{
	"core":            "core",
	"layout":          "layout",
	"repo-governance": "repo-governance",
	"supply-chain":    "supply-chain",
	"writing":         "writing",
	"docker":          "docker",
	"github-actions":  "gha",
	"go":              "go",
	"logging":         "logging",
	"shell":           "shell",
	"core-logic":      "scripts/core-logic-validate.sh",
	"git-workflow":    "",
}

var notWired = map[string]string{
	"git-workflow": "waits for the agent-config release that fixes non-PR runs (after 1.2.2)",
}

func readRepoFile(t *testing.T, rel string) string {
	t.Helper()
	raw, err := fs.ReadFile(os.DirFS(".."), rel)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// gateRuns returns every gate name that a `gates.sh run` line in text names.
func gateRuns(text string) map[string]bool {
	found := map[string]bool{}
	for _, line := range regexp.MustCompile(`gates\.sh run ([^\n]*)`).FindAllStringSubmatch(text, -1) {
		for _, name := range strings.Fields(line[1]) {
			found[name] = true
		}
	}
	return found
}

func TestEveryWiredPackHasAGateStepInHookAndCI(t *testing.T) {
	for _, where := range []string{".githooks/pre-commit", ".github/workflows/ci.yml"} {
		runs := gateRuns(readRepoFile(t, where))
		for pack, gate := range gateOf {
			if gate == "" {
				if notWired[pack] == "" {
					t.Errorf("pack %s has no gate and no reason", pack)
				}
				continue
			}
			if !runs[gate] && (!strings.HasPrefix(gate, "scripts/") || !strings.Contains(readRepoFile(t, where), gate)) {
				t.Errorf("%s has no `gates.sh run %s` step for the %s pack", where, gate, pack)
			}
		}
	}
}

func TestObservabilityCheckRunsInHookAndCI(t *testing.T) {
	for _, where := range []string{".githooks/pre-commit", ".github/workflows/ci.yml"} {
		if !strings.Contains(readRepoFile(t, where), "obs-check.py") {
			t.Errorf("%s does not run obs-check.py (logging pack)", where)
		}
	}
}
