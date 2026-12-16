package profiles

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// startEntrypoint runs scripts/start.sh with a fake k6 that prints its
// environment and leaves a k6-ran file in dir. It returns the combined output
// and the exit error.
func startEntrypoint(t *testing.T, dir string, env []string) ([]byte, error) {
	t.Helper()
	if err := os.CopyFS(filepath.Join(dir, "profiles"), os.DirFS(".")); err != nil {
		t.Fatal(err)
	}
	fake := "#!/bin/sh\n: >k6-ran\nenv\n"
	if err := os.WriteFile(filepath.Join(dir, "k6"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	script, err := filepath.Abs("../scripts/start.sh")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", script)
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "XK6_DIR=" + dir}, env...)
	return cmd.CombinedOutput()
}

// runEntrypoint runs scripts/start.sh with the fake k6 and returns the
// variables named in keys as k6 would see them.
func runEntrypoint(t *testing.T, env []string, keys ...string) map[string]string {
	t.Helper()
	out, err := startEntrypoint(t, t.TempDir(), env)
	if err != nil {
		t.Fatalf("start.sh: %v\n%s", err, out)
	}
	got := map[string]string{}
	for _, line := range strings.Split(string(out), "\n") {
		for _, k := range keys {
			if v, ok := strings.CutPrefix(line, k+"="); ok {
				got[k] = v
			}
		}
	}
	return got
}

func TestEntrypointAppliesTheProfileUnderOverrides(t *testing.T) {
	got := runEntrypoint(t, []string{"WORKLOAD_PROFILE=baseline", "CALLS_PER_SEC=3"}, "CALLS_PER_SEC", "THREADS_PER_POD")
	if got["CALLS_PER_SEC"] != "3" {
		t.Errorf("CALLS_PER_SEC = %q, want the override 3", got["CALLS_PER_SEC"])
	}
	if got["THREADS_PER_POD"] == "" {
		t.Errorf("THREADS_PER_POD is unset, want the baseline value")
	}
}

// An empty override reaches the scenario empty, so it fails there instead of
// running at the profile's rate.
func TestEntrypointKeepsAnEmptyOverride(t *testing.T) {
	got := runEntrypoint(t, []string{"WORKLOAD_PROFILE=baseline", "CALLS_PER_SEC="}, "CALLS_PER_SEC")
	if v, ok := got["CALLS_PER_SEC"]; !ok || v != "" {
		t.Errorf("CALLS_PER_SEC = %q (set: %v), want it set and empty", v, ok)
	}
}

// start.sh checks the profile name itself; a misspelled one must stop it
// before k6 starts, even when the environment sets every knob.
func TestEntrypointRejectsAnUnknownProfile(t *testing.T) {
	dir := t.TempDir()
	out, err := startEntrypoint(t, dir, []string{"WORKLOAD_PROFILE=baselin"})
	if err == nil {
		t.Fatalf("start.sh succeeded with an unknown profile:\n%s", out)
	}
	if !strings.Contains(string(out), "known profiles") || !strings.Contains(string(out), "baseline") {
		t.Errorf("output does not list the known profiles:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(dir, "k6-ran")); err == nil {
		t.Errorf("k6 ran with an unknown profile")
	}
}
