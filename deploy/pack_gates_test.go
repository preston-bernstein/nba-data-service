package deploy

import (
	"io/fs"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// gateOf maps each pack the repo uses to the gate name that scripts/gates.sh runs for it, or to a vendored
// script path. Add a pack here when preflight reports it.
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
	"git-workflow":    "scripts/git-workflow-validate.sh",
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
			if !runs[gate] && (!strings.HasPrefix(gate, "scripts/") || !strings.Contains(readRepoFile(t, where), gate)) {
				t.Errorf("%s has no `gates.sh run %s` step for the %s pack", where, gate, pack)
			}
		}
	}
}

// Bundle 1.3.6 made the logging gate run obs-check itself, so a separate obs-check step runs it twice.
func TestLoggingGateRunsObsCheckOnceInHookAndCI(t *testing.T) {
	for _, where := range []string{".githooks/pre-commit", ".github/workflows/ci.yml"} {
		text := readRepoFile(t, where)
		if !gateRuns(text)["logging"] {
			t.Errorf("%s does not run the logging gate", where)
		}
		if strings.Contains(text, "obs-check.py") {
			t.Errorf("%s runs obs-check.py as a second step", where)
		}
	}
}

func TestGatesPinIsNewEnoughForLoggingToRunObsCheck(t *testing.T) {
	match := regexp.MustCompile(`(?m)^GATES_VERSION=(\d+)\.(\d+)\.(\d+)$`).FindStringSubmatch(readRepoFile(t, ".gates-pin"))
	if match == nil {
		t.Fatal(".gates-pin has no GATES_VERSION")
	}
	version := 0
	for _, part := range match[1:] {
		n, err := strconv.Atoi(part)
		if err != nil {
			t.Fatal(err)
		}
		version = version*1000 + n
	}
	if version < 1003006 {
		t.Errorf("the logging gate runs obs-check only from bundle 1.3.6, pin is %s", match[0])
	}
}
