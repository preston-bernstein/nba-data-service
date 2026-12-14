package deploy

import (
	"os"
	"regexp"
	"testing"
)

func ciWorkflow(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// T11: a committed secret must fail CI. The scanner binary is pinned by a SHA-256 check, not a floating tag.
func TestCIRunsPinnedSecretScan(t *testing.T) {
	text := ciWorkflow(t)
	for name, pattern := range map[string]string{
		"a gitleaks run":            `gitleaks"? detect`,
		"a pinned gitleaks hash":    `GITLEAKS_SHA256:\s*[0-9a-f]{64}`,
		"a hash check":              `sha256sum -c`,
		"full history for the scan": `(?s)secret-scan:.*fetch-depth:\s*0`,
	} {
		if !regexp.MustCompile(pattern).MatchString(text) {
			t.Errorf("ci.yml has no %s", name)
		}
	}
}

// T12: the built image is scanned and the job fails on a fixable CRITICAL or HIGH finding. An SBOM is kept.
func TestCIScansImageAndKeepsSBOM(t *testing.T) {
	text := ciWorkflow(t)
	for name, pattern := range map[string]string{
		"an image build":           `docker build`,
		"a trivy image scan":       `trivy image`,
		"unfixed findings ignored": `--ignore-unfixed`,
		"severity CRITICAL,HIGH":   `--severity CRITICAL,HIGH`,
		"a failing exit code":      `--exit-code 1`,
		"a CycloneDX SBOM":         `--format cyclonedx`,
	} {
		if !regexp.MustCompile(regexp.QuoteMeta(pattern)).MatchString(text) {
			t.Errorf("ci.yml has no %s", name)
		}
	}
}

// Both new jobs hold only read access, and every action stays pinned to a full SHA.
func TestCISecurityJobsAreLeastPrivilege(t *testing.T) {
	text := ciWorkflow(t)
	for _, job := range []string{"secret-scan", "image-scan"} {
		pattern := `(?s)\n  ` + job + `:.*?permissions:\s*\n\s+contents:\s*read`
		if !regexp.MustCompile(pattern).MatchString(text) {
			t.Errorf("job %s does not set contents: read", job)
		}
	}
	for _, m := range regexp.MustCompile(`uses:\s*(\S+)@(\S+)`).FindAllStringSubmatch(text, -1) {
		if !regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(m[2]) {
			t.Errorf("action %s is not pinned to a full SHA: %s", m[1], m[2])
		}
	}
}
