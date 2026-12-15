package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// waitStarted waits until the fake checker has set its trap and logged.
func waitStarted(t *testing.T, dir string) {
	t.Helper()
	require.Eventually(t, func() bool {
		log, _ := os.ReadFile(filepath.Join(dir, "checker.log"))
		return strings.Contains(string(log), "args:")
	}, 5*time.Second, 10*time.Millisecond)
}

// fakeChecker installs a shell script as the checker binary. It logs its
// arguments, then waits for SIGINT and exits with code.
func fakeChecker(t *testing.T, code string) {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "checker")
	script := "#!/bin/sh\ntrap 'echo report; exit " + code + "' INT\necho \"args: $*\"\nwhile :; do sleep 0.05; done\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o755))
	t.Setenv("RUNNER_CHECKER_BIN", bin)
}

func TestSupervisedCheckerReportsAViolation(t *testing.T) {
	fakeChecker(t, "1")
	dir := t.TempDir()
	c, err := startChecker([]string{"-faults-log", "$RUN_DIR/faults.jsonl", "-testid=$TESTID"}, "t5-x", dir)
	require.NoError(t, err)
	waitStarted(t, dir)

	out := c.stop()
	assert.Equal(t, 1, out.ExitCode)
	assert.Equal(t, []string{"-faults-log", dir + "/faults.jsonl", "-testid=t5-x"}, out.Args)
	assert.Contains(t, out.invalidReason(), "invariant broke")
	assert.Same(t, out, c.stop(), "a second stop returns the same outcome")

	log, err := os.ReadFile(filepath.Join(dir, "checker.log"))
	require.NoError(t, err)
	assert.Contains(t, string(log), "args: -faults-log "+dir+"/faults.jsonl")
	assert.Contains(t, string(log), "report", "SIGINT lets the checker write its report")
}

func TestSupervisedCheckerCleanRun(t *testing.T) {
	fakeChecker(t, "0")
	dir := t.TempDir()
	c, err := startChecker(nil, "t4", dir)
	require.NoError(t, err)
	waitStarted(t, dir)
	out := c.stop()
	assert.Equal(t, 0, out.ExitCode)
	assert.Empty(t, out.invalidReason())
}

func TestCheckerOutcomeWithoutAVerdict(t *testing.T) {
	assert.Contains(t, (&checkerOutcome{ExitCode: 2}).invalidReason(), "exited 2 without a verdict")
}

func TestStartCheckerReportsAMissingBinary(t *testing.T) {
	t.Setenv("RUNNER_CHECKER_BIN", filepath.Join(t.TempDir(), "absent"))
	_, err := startChecker(nil, "t4", t.TempDir())
	require.ErrorContains(t, err, "start checker")
}
