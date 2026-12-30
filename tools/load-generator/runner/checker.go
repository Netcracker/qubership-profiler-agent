package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// checkerStopTimeout is how long the checker gets to write its report after
// SIGINT before it is killed.
const checkerStopTimeout = 2 * time.Minute

// checkerOutcome is the checker part of result.json.
type checkerOutcome struct {
	Args     []string `json:"args"`
	ExitCode int      `json:"exitCode"`
	// ExitedEarly is set when the checker ended before the runner stopped
	// it: the rest of the hold went unchecked.
	ExitedEarly bool   `json:"exitedEarly,omitempty"`
	Log         string `json:"log"`
}

// supervisedChecker runs the invariant checker (doc/checker.md) next to the
// ramp. The runner stops it when the hold ends, so the checker never judges
// the stand after the load is gone.
type supervisedChecker struct {
	cmd         *exec.Cmd
	log         *os.File
	done        chan struct{}
	stopTimeout time.Duration
	waitErr     error
	outcome     *checkerOutcome
	stopOnce    sync.Once
	// stopping is set before the runner signals the checker; an exit
	// without it is an early one.
	stopping atomic.Bool
	early    bool
}

// startChecker starts the checker binary (RUNNER_CHECKER_BIN, default
// "checker" from PATH) with the spec's arguments, $TESTID and $RUN_DIR
// expanded, writing its output to checker.log in the run directory. env adds
// variables the runner's own environment does not set.
func startChecker(args []string, testid, dir string, env map[string]string) (*supervisedChecker, error) {
	bin := os.Getenv("RUNNER_CHECKER_BIN")
	if bin == "" {
		bin = "checker"
	}
	expanded := make([]string, len(args))
	for i, a := range args {
		expanded[i] = strings.NewReplacer("$TESTID", testid, "$RUN_DIR", dir).Replace(a)
	}
	logFile, err := os.Create(filepath.Join(dir, "checker.log"))
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(bin, expanded...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.Env = os.Environ()
	for _, k := range slices.Sorted(maps.Keys(env)) {
		if _, set := os.LookupEnv(k); !set {
			cmd.Env = append(cmd.Env, k+"="+env[k])
		}
	}
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		if errors.Is(err, exec.ErrNotFound) {
			return nil, fmt.Errorf("start checker %s: %w; set RUNNER_CHECKER_BIN to the checker binary (make build writes bin/checker)", bin, err)
		}
		return nil, fmt.Errorf("start checker %s: %w", bin, err)
	}
	c := &supervisedChecker{cmd: cmd, log: logFile, done: make(chan struct{}),
		stopTimeout: checkerStopTimeout,
		outcome:     &checkerOutcome{Args: expanded, Log: "checker.log"}}
	go func() {
		c.waitErr = cmd.Wait()
		c.early = !c.stopping.Load()
		close(c.done)
	}()
	return c, nil
}

// pollEarly returns the outcome if the checker has already exited on its own,
// or nil while it is still running.
func (c *supervisedChecker) pollEarly() *checkerOutcome {
	select {
	case <-c.done:
		return c.stop()
	default:
		return nil
	}
}

// stop sends SIGINT, waits for the report, and returns the outcome. Repeated
// calls return the first outcome.
func (c *supervisedChecker) stop() *checkerOutcome {
	c.stopOnce.Do(func() {
		c.stopping.Store(true)
		select {
		case <-c.done:
		default:
			_ = c.cmd.Process.Signal(syscall.SIGINT)
			timeout := c.stopTimeout
			if timeout <= 0 {
				timeout = checkerStopTimeout
			}
			select {
			case <-c.done:
			case <-time.After(timeout):
				_ = c.cmd.Process.Kill()
				<-c.done
			}
		}
		_ = c.log.Close()
		c.outcome.ExitedEarly = c.early
		c.outcome.ExitCode = 0
		var exit *exec.ExitError
		if errors.As(c.waitErr, &exit) {
			c.outcome.ExitCode = exit.ExitCode()
		} else if c.waitErr != nil {
			c.outcome.ExitCode = -1
		}
	})
	return c.outcome
}

// invalidReason returns why the checker outcome invalidates the run, or "".
// Exit 1 is a latched invariant violation. Any other exit before the runner
// stopped the checker left part of the hold unchecked, and any other
// non-zero exit means the checker could not judge the run.
func (o *checkerOutcome) invalidReason() string {
	switch {
	case o.ExitCode == 1:
		return "checker: an invariant broke during the run (see checker.log)"
	case o.ExitedEarly:
		return fmt.Sprintf("checker: exited %d before the hold ended, so the rest of the hold went unchecked "+
			"(see checker.log)", o.ExitCode)
	case o.ExitCode != 0:
		return fmt.Sprintf("checker: exited %d without a verdict (see checker.log)", o.ExitCode)
	default:
		return ""
	}
}

// applyChecker folds the checker outcome into the run result.
func applyChecker(res *runResult, o *checkerOutcome) {
	res.Checker = o
	if reason := o.invalidReason(); reason != "" {
		res.Verdict = "invalid"
		res.InvalidReasons = appendUniqueReason(res.InvalidReasons, reason)
	}
}

// retentionEnvPrefix names the backend's per-class TTLs, which the checker
// reads to know when a marker may be gone (doc/checker.md, §8.7).
const retentionEnvPrefix = "PROFILER_RETENTION_"

// standRetentionEnv collects the PROFILER_RETENTION_* values the stand's
// running pods run with, so the supervised checker judges marker TTLs by the
// retention the stand applies (an accelerated soak shrinks them to minutes).
// A variable the runner's own environment sets is skipped: the checker takes
// that value, and the runner's pod lists it too. Two pods with different
// values for one variable are an error: the checker would judge by one of
// them at random.
func standRetentionEnv(ctx context.Context, st *stand) (map[string]string, error) {
	pods, err := st.client.CoreV1().Pods(st.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("pods in %s: %w", st.namespace, err)
	}
	env := map[string]string{}
	from := map[string]string{}
	for _, p := range pods.Items {
		if p.Status.Phase != corev1.PodRunning {
			continue // a finished Job or a pod of an old release
		}
		for _, c := range p.Spec.Containers {
			for _, e := range c.Env {
				if !strings.HasPrefix(e.Name, retentionEnvPrefix) || e.Value == "" {
					continue
				}
				if _, explicit := os.LookupEnv(e.Name); explicit {
					continue
				}
				if prev, ok := env[e.Name]; ok && prev != e.Value {
					return nil, fmt.Errorf("%s is %q in pod %s but %q in pod %s; set it for the checker explicitly",
						e.Name, prev, from[e.Name], e.Value, p.Name)
				}
				env[e.Name], from[e.Name] = e.Value, p.Name
			}
		}
	}
	return env, nil
}
