package main

import (
	"context"
	"os"
	"path/filepath"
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

func TestSupervisedCheckerGetsTheStandsRetention(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "checker")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\necho \"short=$PROFILER_RETENTION_SHORT_CLEAN_TTL normal=$PROFILER_RETENTION_NORMAL_CLEAN_TTL\"\n"), 0o755))
	t.Setenv("RUNNER_CHECKER_BIN", bin)
	t.Setenv("PROFILER_RETENTION_NORMAL_CLEAN_TTL", "1h") // the runner's own environment wins

	st := fakeStand()
	for _, name := range []string{"profiler-backend-maintain-0", "profiler-backend-query-0"} {
		_, err := st.client.CoreV1().Pods(st.namespace).Create(context.Background(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: st.namespace},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "backend", Env: []corev1.EnvVar{
				{Name: "PROFILER_RETENTION_SHORT_CLEAN_TTL", Value: "15m"},
				{Name: "PROFILER_RETENTION_NORMAL_CLEAN_TTL", Value: "30m"},
				{Name: "PROFILER_TIME_BUCKET", Value: "1m"},
			}}}},
		}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	env, err := standRetentionEnv(context.Background(), st)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"PROFILER_RETENTION_SHORT_CLEAN_TTL":  "15m",
		"PROFILER_RETENTION_NORMAL_CLEAN_TTL": "30m",
	}, env)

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
	st := fakeStand()
	for name, ttl := range map[string]string{"a": "15m", "b": "2d"} {
		_, err := st.client.CoreV1().Pods(st.namespace).Create(context.Background(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: st.namespace},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Env: []corev1.EnvVar{
				{Name: "PROFILER_RETENTION_SHORT_CLEAN_TTL", Value: ttl},
			}}}},
		}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	_, err := standRetentionEnv(context.Background(), st)
	require.ErrorContains(t, err, "PROFILER_RETENTION_SHORT_CLEAN_TTL")
}
