package profiles

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// runEntrypoint runs scripts/start.sh with a fake k6 that prints its
// environment, and returns the variables named in keys as k6 would see them.
func runEntrypoint(t *testing.T, env []string, keys ...string) map[string]string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(filepath.Join(dir, "profiles"), os.DirFS(".")); err != nil {
		t.Fatal(err)
	}
	fake := "#!/bin/sh\nenv\n"
	if err := os.WriteFile(filepath.Join(dir, "k6"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	script, err := filepath.Abs("../scripts/start.sh")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", script)
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "XK6_DIR=" + dir}, env...)
	out, err := cmd.CombinedOutput()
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
