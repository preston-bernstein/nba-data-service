package deploy

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The real deploy-lib sets DL_SSH_HOST=desktop-agent when sourced, so the render
// script must pick the NAS after sourcing it. This fake deploy-lib does the same
// and records which host each render would use.
const fakeDeployLib = `DL_SSH_HOST="desktop-agent"
dl_main() { for a in "$@"; do case "$a" in -*) ;; *) DL_SSH_HOST="$a" ;; esac; done; }
dl_render_env() { echo "render $3 on ${DL_SSH_HOST}"; }
`

func runRender(t *testing.T, override bool) string {
	t.Helper()
	hi := t.TempDir()
	lib := filepath.Join(hi, "tools", "deploy-lib")
	if err := os.MkdirAll(lib, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lib, "deploy-lib.sh"), []byte(fakeDeployLib), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "bash", "../scripts/render-nas-env.sh")
	if override {
		cmd = exec.CommandContext(t.Context(), "bash", "../scripts/render-nas-env.sh", "agent@nas.example")
	}
	cmd.Env = append(os.Environ(), "HOME_INFRA_DIR="+hi)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("render script failed: %v\n%s", err, out)
	}
	return string(out)
}

func TestRenderTargetsNASByDefault(t *testing.T) {
	out := runRender(t, false)
	if strings.Contains(out, "desktop-agent") || !strings.Contains(out, "on nas-agent") {
		t.Fatalf("render must target nas-agent, got:\n%s", out)
	}
}

func TestRenderHostCanBeOverridden(t *testing.T) {
	out := runRender(t, true)
	if !strings.Contains(out, "on agent@nas.example") {
		t.Fatalf("host argument ignored, got:\n%s", out)
	}
}
