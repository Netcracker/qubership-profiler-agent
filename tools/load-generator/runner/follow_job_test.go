package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func runFollowJob(t *testing.T, kubectlScript string) (string, error) {
	t.Helper()
	binDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(binDir, "kubectl"), []byte("#!/bin/sh\n"+kubectlScript), 0o755))
	cmd := exec.Command("sh", "../scripts/follow-job.sh", "profiler-load", "load-run-test")
	cmd.Env = append(os.Environ(),
		"PATH="+binDir+":"+os.Getenv("PATH"),
		"FOLLOW_POLL_INTERVAL=0.05",
		"FOLLOW_STATUS_TIMEOUT=1",
	)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestFollowJobScript(t *testing.T) {
	t.Run("exits 1 immediately on failed pod lookup", func(t *testing.T) {
		out, err := runFollowJob(t, `
echo "Error from server (Forbidden): pods is forbidden" >&2
exit 1
`)
		require.Error(t, err)
		assert.Contains(t, out, "cannot list its pods")
		assert.Contains(t, out, "Forbidden")
	})

	t.Run("ignores stderr warning beside Succeeded on stdout", func(t *testing.T) {
		out, err := runFollowJob(t, `
case "$*" in
  *"get pods"*) echo "Warning: deprecated API" >&2; printf 'Succeeded' ;;
  *"logs "*) echo "runner: t2 — verdict completed" ;;
  *"get job/"*) printf 'Complete ' ;;
esac
`)
		require.NoError(t, err, out)
		assert.Contains(t, out, "verdict completed")
	})

	t.Run("tolerates dropped log stream and transient status lookup failure", func(t *testing.T) {
		stateDir := t.TempDir()
		out, err := runFollowJob(t, `
STATE="`+stateDir+`"
case "$*" in
  *"get pods"*) printf 'Running' ;;
  *"logs "*)
    if [ ! -f "$STATE/log1" ]; then
      touch "$STATE/log1"
      echo "2026-01-01T00:00:05.123456789Z line-before-drop"
      exit 1
    fi
    case "$*" in
      *"--since-time=2026-01-01T00:00:05.123456789Z"*) echo "2026-01-01T00:00:06.000000000Z line-after-reattach" ;;
      *) echo "WRONG-SINCE-TIME: $*" ;;
    esac
    ;;
  *"get job/"*)
    if [ ! -f "$STATE/stat1" ]; then
      touch "$STATE/stat1"
      echo "temporary network error" >&2
      exit 1
    fi
    if [ ! -f "$STATE/stat2" ]; then
      touch "$STATE/stat2"
      printf ''
      exit 0
    fi
    printf 'Complete '
    ;;
esac
`)
		require.NoError(t, err, out)
		assert.Contains(t, out, "line-before-drop")
		assert.Contains(t, out, "line-after-reattach")
		assert.NotContains(t, out, "2026-01-01T00:00:05.123456789Z", "timestamp prefix should be stripped from echoed output")
		assert.NotContains(t, out, "WRONG-SINCE-TIME")
	})

	t.Run("does not advance since-time when a reconnect fails before streaming", func(t *testing.T) {
		stateDir := t.TempDir()
		out, err := runFollowJob(t, `
STATE="`+stateDir+`"
case "$*" in
  *"get pods"*) printf 'Running' ;;
  *"logs "*)
    if [ ! -f "$STATE/l1" ]; then
      touch "$STATE/l1"
      exit 1
    fi
    case "$*" in
      *"--since-time="*) echo "UNEXPECTED-SINCE-TIME" ;;
      *) echo "full-stream-after-connect-failure" ;;
    esac
    ;;
  *"get job/"*)
    if [ ! -f "$STATE/s1" ]; then
      touch "$STATE/s1"
      printf ''
      exit 0
    fi
    printf 'Complete '
    ;;
esac
`)
		require.NoError(t, err, out)
		assert.Contains(t, out, "full-stream-after-connect-failure")
		assert.NotContains(t, out, "UNEXPECTED-SINCE-TIME")
	})

	t.Run("exits 1 when status lookups keep failing past timeout", func(t *testing.T) {
		out, err := runFollowJob(t, `
case "$*" in
  *"get pods"*) printf 'Running' ;;
  *"logs "*) exit 1 ;;
  *"get job/"*) echo "connection refused" >&2; exit 1 ;;
esac
`)
		require.Error(t, err)
		assert.Contains(t, out, "may still be running")
	})

	t.Run("exits 1 on Failed Job", func(t *testing.T) {
		out, err := runFollowJob(t, `
case "$*" in
  *"get pods"*) printf 'Failed' ;;
  *"logs "*) echo "runner: aborted" ;;
  *"get job/"*) printf 'Failed ' ;;
esac
`)
		require.Error(t, err)
		assert.Contains(t, out, "job/load-run-test failed")
	})
}
