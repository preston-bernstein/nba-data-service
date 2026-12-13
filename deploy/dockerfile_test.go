package deploy

import (
	"os"
	"regexp"
	"testing"
)

// The cluster pod sets runAsUser 1000 and a read-only root. The image should agree: a numeric user, no name lookup.
func TestImageRunsAsNumericUser1000(t *testing.T) {
	raw, err := os.ReadFile("../Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	users := regexp.MustCompile(`(?m)^USER\s+(\S+)`).FindAllStringSubmatch(text, -1)
	if len(users) == 0 {
		t.Fatal("Dockerfile has no USER line")
	}
	if got := users[len(users)-1][1]; got != "1000:1000" {
		t.Fatalf("final USER = %q, want 1000:1000", got)
	}
	if !regexp.MustCompile(`adduser[^\n]*-u 1000`).MatchString(text) {
		t.Fatal("the app user is not created with uid 1000")
	}
}

// Trivy scans every Dockerfile it finds, including ones inside vendor/ after `go mod vendor`.
// Those are third-party files, so trivy.yaml skips vendor/ and keeps the repo Dockerfile in scope.
func TestTrivyConfigSkipsVendorOnly(t *testing.T) {
	raw, err := os.ReadFile("../trivy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !regexp.MustCompile(`(?m)^\s+-\s+vendor\s*$`).MatchString(text) {
		t.Fatal("trivy.yaml does not skip vendor/")
	}
	if regexp.MustCompile(`(?m)^\s+-\s+(\.|Dockerfile|deploy)\s*$`).MatchString(text) {
		t.Fatal("trivy.yaml skips the repo's own Dockerfile")
	}
}
