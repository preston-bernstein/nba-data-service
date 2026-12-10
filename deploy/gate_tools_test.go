package deploy

import (
	"os"
	"strings"
	"testing"
)

// Every curl call in the gate-tool installer must retry and set a connect timeout,
// so one network blip does not fail CI.
func TestGateToolCurlRetries(t *testing.T) {
	b, err := os.ReadFile("../scripts/gate-tools/install.sh")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.Contains(line, "curl ") || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		n++
		for _, want := range []string{"--retry 3", "--retry-all-errors", "--connect-timeout"} {
			if !strings.Contains(line, want) {
				t.Errorf("curl line lacks %s: %s", want, line)
			}
		}
	}
	if n == 0 {
		t.Fatal("no curl line found")
	}
}
