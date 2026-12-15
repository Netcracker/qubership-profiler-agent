package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// checkerStopTimeout is how long the checker gets to write its report after
// SIGINT before it is killed.
const checkerStopTimeout = 2 * time.Minute

// checkerOutcome is the checker part of result.json.
type checkerOutcome struct {
	Args     []string `json:"args"`
	ExitCode int      `json:"exitCode"`
	Log      string   `json:"log"`
}

// supervisedChecker runs the invariant checker (doc/checker.md) next to the
// ramp. The runner stops it when the hold ends, so the checker never judges
// the stand after the load is gone.
type supervisedChecker struct {
	cmd     *exec.Cmd
	log     *os.File
	done    chan struct{}
	waitErr error
	outcome *checkerOutcome
}

// startChecker starts the checker binary (RUNNER_CHECKER_BIN, default
// "checker" from PATH) with the spec's arguments, $TESTID and $RUN_DIR
// expanded, writing its output to checker.log in the run directory.
func startChecker(args []string, testid, dir string) (*supervisedChecker, error) {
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
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start checker %s: %w", bin, err)
	}
	c := &supervisedChecker{cmd: cmd, log: logFile, done: make(chan struct{}),
		outcome: &checkerOutcome{Args: expanded, Log: "checker.log"}}
	go func() {
		c.waitErr = cmd.Wait()
		close(c.done)
	}()
	return c, nil
}

// stop sends SIGINT, waits for the report, and returns the outcome. A second
// call returns the first outcome.
func (c *supervisedChecker) stop() *checkerOutcome {
	select {
	case <-c.done:
	default:
		_ = c.cmd.Process.Signal(syscall.SIGINT)
		select {
		case <-c.done:
		case <-time.After(checkerStopTimeout):
			_ = c.cmd.Process.Kill()
			<-c.done
		}
	}
	_ = c.log.Close()
	c.outcome.ExitCode = 0
	var exit *exec.ExitError
	if errors.As(c.waitErr, &exit) {
		c.outcome.ExitCode = exit.ExitCode()
	} else if c.waitErr != nil {
		c.outcome.ExitCode = -1
	}
	return c.outcome
}

// invalidReason returns why the checker outcome invalidates the run, or "".
// Exit 1 is a latched invariant violation; any other non-zero exit means the
// checker could not judge the run.
func (o *checkerOutcome) invalidReason() string {
	switch o.ExitCode {
	case 0:
		return ""
	case 1:
		return "checker: an invariant broke during the run (see checker.log)"
	default:
		return fmt.Sprintf("checker: exited %d without a verdict (see checker.log)", o.ExitCode)
	}
}
