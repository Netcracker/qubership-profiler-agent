package main

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	c, err := startChecker([]string{"-faults-log", "$RUN_DIR/faults.jsonl", "-testid=$TESTID"}, "t5-x", dir, nil)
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
	c, err := startChecker(nil, "t4", dir, nil)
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
	_, err := startChecker(nil, "t4", t.TempDir(), nil)
	require.ErrorContains(t, err, "start checker")

	// When binary is looked up on PATH and missing, the error names RUNNER_CHECKER_BIN.
	t.Setenv("RUNNER_CHECKER_BIN", "definitely-missing-checker-binary")
	_, err = startChecker(nil, "t4", t.TempDir(), nil)
	require.ErrorContains(t, err, "RUNNER_CHECKER_BIN")
	assert.ErrorContains(t, err, "bin/checker")
}

func TestSupervisedCheckerKillsProcessIgnoringSIGINT(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "checker")
	script := "#!/bin/sh\ntrap '' INT\necho started\nwhile :; do sleep 0.05; done\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o755))
	t.Setenv("RUNNER_CHECKER_BIN", bin)

	dir := t.TempDir()
	c, err := startChecker(nil, "t4", dir, nil)
	require.NoError(t, err)
	c.stopTimeout = 100 * time.Millisecond
	require.Eventually(t, func() bool {
		b, _ := os.ReadFile(filepath.Join(dir, "checker.log"))
		return strings.Contains(string(b), "started")
	}, 3*time.Second, 10*time.Millisecond)

	start := time.Now()
	out := c.stop()
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.NotEqual(t, 0, out.ExitCode)
	assert.False(t, out.ExitedEarly)
}

func TestSupervisedCheckerThatExitsEarlyInvalidatesTheRun(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "checker")
	// A checker given -duration=1m ends on its own, during the hold.
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\necho done\nexit 0\n"), 0o755))
	t.Setenv("RUNNER_CHECKER_BIN", bin)
	c, err := startChecker(nil, "t4", t.TempDir(), nil)
	require.NoError(t, err)
	<-c.done

	out := c.stop()
	assert.True(t, out.ExitedEarly)
	assert.Contains(t, out.invalidReason(), "before the hold ended")
}

func TestApplyCheckerSetsTheRunVerdict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome checkerOutcome
		verdict string
		reason  string
	}{
		{"clean", checkerOutcome{ExitCode: 0}, "completed", ""},
		{"violation", checkerOutcome{ExitCode: 1}, "invalid", "invariant broke"},
		{"no verdict", checkerOutcome{ExitCode: 2}, "invalid", "exited 2 without a verdict"},
		{"early exit", checkerOutcome{ExitCode: 0, ExitedEarly: true}, "invalid", "before the hold ended"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := runResult{Verdict: "completed"}
			o := tc.outcome
			applyChecker(&res, &o)
			assert.Equal(t, tc.verdict, res.Verdict)
			assert.Same(t, &o, res.Checker, "result.json carries the outcome")
			if tc.reason == "" {
				assert.Empty(t, res.InvalidReasons)
			} else {
				require.Len(t, res.InvalidReasons, 1)
				assert.Contains(t, res.InvalidReasons[0], tc.reason)
			}
		})
	}
}

// unsetEnv removes key for one test and restores it afterwards, so the
// shell's own value cannot leak into the test.
func unsetEnv(t *testing.T, key string) {
	t.Helper()
	t.Setenv(key, "")
	require.NoError(t, os.Unsetenv(key))
}

func createRetentionPod(t *testing.T, st *stand, name string, phase corev1.PodPhase, env map[string]string) {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: st.namespace},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c"}}},
		Status:     corev1.PodStatus{Phase: phase},
	}
	for _, k := range slices.Sorted(maps.Keys(env)) {
		pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env, corev1.EnvVar{Name: k, Value: env[k]})
	}
	_, err := st.client.CoreV1().Pods(st.namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
}

func TestSupervisedCheckerGetsTheStandsRetention(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "checker")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\necho \"short=$PROFILER_RETENTION_SHORT_CLEAN_TTL normal=$PROFILER_RETENTION_NORMAL_CLEAN_TTL\"\n"), 0o755))
	t.Setenv("RUNNER_CHECKER_BIN", bin)
	unsetEnv(t, "PROFILER_RETENTION_SHORT_CLEAN_TTL")
	t.Setenv("PROFILER_RETENTION_NORMAL_CLEAN_TTL", "1h") // the runner's own environment wins

	st := fakeStand()
	for _, name := range []string{"profiler-backend-maintain-0", "profiler-backend-query-0"} {
		createRetentionPod(t, st, name, corev1.PodRunning, map[string]string{
			"PROFILER_RETENTION_SHORT_CLEAN_TTL":  "15m",
			"PROFILER_RETENTION_NORMAL_CLEAN_TTL": "30m",
			"PROFILER_TIME_BUCKET":                "1m",
		})
	}
	// The runner's own pod carries the explicit value; it must not conflict
	// with the backend's.
	createRetentionPod(t, st, "load-run-t4", corev1.PodRunning, map[string]string{
		"PROFILER_RETENTION_NORMAL_CLEAN_TTL": "1h",
	})
	// A finished pod of an older release is not the stand's retention.
	createRetentionPod(t, st, "old-job", corev1.PodSucceeded, map[string]string{
		"PROFILER_RETENTION_SHORT_CLEAN_TTL": "7d",
	})
	env, err := standRetentionEnv(context.Background(), st)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"PROFILER_RETENTION_SHORT_CLEAN_TTL": "15m"}, env)

	dir := t.TempDir()
	c, err := startChecker(nil, "t4", dir, env)
	require.NoError(t, err)
	<-c.done
	c.stop()
	log, err := os.ReadFile(filepath.Join(dir, "checker.log"))
	require.NoError(t, err)
	assert.Equal(t, "short=15m normal=1h\n", string(log))
}

func TestStandRetentionEnvRefusesConflictingPods(t *testing.T) {
	unsetEnv(t, "PROFILER_RETENTION_SHORT_CLEAN_TTL")
	st := fakeStand()
	createRetentionPod(t, st, "a", corev1.PodRunning, map[string]string{"PROFILER_RETENTION_SHORT_CLEAN_TTL": "15m"})
	createRetentionPod(t, st, "b", corev1.PodRunning, map[string]string{"PROFILER_RETENTION_SHORT_CLEAN_TTL": "2d"})
	_, err := standRetentionEnv(context.Background(), st)
	require.ErrorContains(t, err, "PROFILER_RETENTION_SHORT_CLEAN_TTL")
}
