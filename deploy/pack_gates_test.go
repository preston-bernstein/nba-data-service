package deploy

import (
	"io/fs"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func readRepoFile(t *testing.T, rel string) string {
	t.Helper()
	raw, err := fs.ReadFile(os.DirFS(".."), rel)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

var (
	pinPattern      = regexp.MustCompile(`(?m)^GATES_SHA=([0-9a-f]{40})$`)
	reusablePattern = regexp.MustCompile(`uses:\s*preston-bernstein/ci-workflows/\.github/workflows/gates\.yml@([0-9a-f]{40})\b`)
	hookPattern     = regexp.MustCompile(`scripts/gates\.sh"? run --matching\b`)
)

func TestTheHookRunsEveryMatchingGate(t *testing.T) {
	if !hookPattern.MatchString(readRepoFile(t, ".githooks/pre-commit")) {
		t.Error("the pre-commit hook does not run `gates.sh run --matching`")
	}
}

func TestCICallsTheReusableGatesWorkflowAtThePinnedCommit(t *testing.T) {
	pin := pinPattern.FindStringSubmatch(readRepoFile(t, ".gates-pin"))
	if pin == nil {
		t.Fatal(".gates-pin needs GATES_SHA=<40-character commit SHA>")
	}
	calls := reusablePattern.FindAllStringSubmatch(readRepoFile(t, ".github/workflows/gates.yml"), -1)
	if len(calls) == 0 {
		t.Fatal("gates.yml does not call ci-workflows/.github/workflows/gates.yml")
	}
	for _, call := range calls {
		if call[1] != pin[1] {
			t.Errorf("gates.yml pins %s, but .gates-pin says %s", call[1], pin[1])
		}
	}
}

func TestTheGateRunnerIsPresentAndNoGateScriptIsCopied(t *testing.T) {
	if _, err := os.Stat("../scripts/gates.sh"); err != nil {
		t.Error("scripts/gates.sh is missing")
	}
	for _, name := range []string{"core-validate.sh", "go-validate.sh", "logging-check.py", "obs-check.py", "gw-check.py"} {
		if _, err := os.Stat("../scripts/" + name); err == nil {
			t.Errorf("scripts/%s is a stale copy: the bundle supplies it", name)
		}
	}
}

// Bundle 1.3.6 made the logging gate run obs-check itself, so a separate obs-check step runs it twice.
func TestNoSeparateObsCheckStepInHookOrCI(t *testing.T) {
	for _, where := range []string{".githooks/pre-commit", ".github/workflows/ci.yml", ".github/workflows/gates.yml"} {
		if strings.Contains(readRepoFile(t, where), "obs-check.py") {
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
