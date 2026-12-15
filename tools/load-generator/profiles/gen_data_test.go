package profiles

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// genDataCommands prints the commands of make gen-data without running them.
func genDataCommands(t *testing.T, env []string, args ...string) string {
	t.Helper()
	if _, err := exec.LookPath("make"); err != nil {
		t.Skip("make is not installed")
	}
	cmd := exec.Command("make", append([]string{"-n", "-C", "..", "gen-data", "FOLLOW=0"}, args...)...)
	// A parent make passes its own variables down; keep them out.
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		switch name {
		case "MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEOVERRIDES":
			continue
		}
		cmd.Env = append(cmd.Env, kv)
	}
	cmd.Env = append(cmd.Env, env...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n gen-data: %v\n%s", err, out)
	}
	return string(out)
}

// A knob given on the command line reaches Helm, commas escaped for --set;
// the same knob only in the environment does not.
func TestGenDataForwardsCommandLineKnobs(t *testing.T) {
	out := genDataCommands(t, []string{"THREADS_PER_POD=3"},
		"PROFILE=baseline", "PODS_PER_VU=10", "DURATION_SHARES=0.5,0.5")
	for _, want := range []string{
		"--set-string 'deployment.env.PODS_PER_VU=10'",
		"--set-string 'deployment.env.DURATION_SHARES=0.5\\,0.5'",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("gen-data does not pass %s:\n%s", want, out)
		}
	}
	if strings.Contains(out, "deployment.env.THREADS_PER_POD") {
		t.Errorf("gen-data forwards THREADS_PER_POD from the environment:\n%s", out)
	}
}

// GEN_REGISTRY and GEN_TAG replace the parts of the published image, so a
// mirror or a branch build runs instead of the main image.
func TestGenDataPassesTheImageOverrides(t *testing.T) {
	out := genDataCommands(t, nil,
		"GEN_REGISTRY=registry.example.com/netcracker", "GEN_TAG=feat-x-20261215-42")
	for _, want := range []string{
		"--set-string image.repository=registry.example.com/netcracker/qubership-profiler-load-generator",
		"--set-string image.tag=feat-x-20261215-42",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("gen-data does not pass %s:\n%s", want, out)
		}
	}
}
