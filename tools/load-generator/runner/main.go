// Command runner orchestrates one ceiling run (doc/run-orchestration.md): it
// ramps the k6 fleet over the REST API step by step, holds each step until
// the key series flatten, judges saturation, captures pprof profiles at the
// ceiling shares, and archives the artifacts that make runs comparable.
//
// Usage:
//
//	kubectl -n profiler-load port-forward svc/cdt-loader-service 6565:6565 &
//	kubectl -n monitoring port-forward svc/vmsingle-k8s 8429:8429 &
//	kubectl -n profiler-load port-forward profiler-backend-collector-0 8081:8081 &
//	go run ./tools/load-generator/runner -spec t2-bytes.yaml -testid t2-bytes-dev -namespace profiler-load
//
// Modes:
//
//	runner -spec <file> [...]        run a ramp/soak/fault spec
//	runner -revert-faults [...]      revert stale fault state left by dead runs
//	runner stand-free -namespace ns  exit 1 while another run holds the stand Lease
//	runner fetch -testid id          download archived run artifacts from S3
//	runner sanitize-values           strip plaintext S3 credentials from Helm values YAML on stdin
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "fetch" {
		runFetch(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "stand-free" {
		runStandFree(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "sanitize-values" {
		runSanitizeValues()
		return
	}
	f, _ := parseRunFlags(flag.CommandLine, os.Args[1:]) // ExitOnError: a bad flag exits 2
	st, err := newStand(f.namespace)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: %v\n", err)
		os.Exit(2)
	}
	if f.revertFaults {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		runRevertFaults(ctx, st, f.toxiproxy)
		return
	}
	if f.specPath == "" {
		fmt.Fprintln(os.Stderr, "runner: -spec is required; see doc/run-orchestration.md")
		os.Exit(2)
	}

	// The runner Job points the run at the stand's services, whatever
	// endpoints the spec names for a laptop.
	spec, err := loadSpec(f.specPath, envSpecOverrides(f, os.Getenv))
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: %v\n", err)
		os.Exit(2)
	}
	if err := validateFaultNamespaces(spec.Faults, st.namespace); err != nil {
		fmt.Fprintf(os.Stderr, "runner: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Past the spec's own bound the run cancels itself, so the deferred
	// cleanup (fleet to 0, fault reverts, lease release) still runs.
	bound := spec.maxDuration()
	ctx, cancel := context.WithTimeoutCause(ctx, bound, fmt.Errorf(
		"the %s limit computed from ramp.levels, ramp.confirm.timeout, ramp.hold.max, and pprof in the spec ran out",
		bound))
	defer cancel()
	fmt.Printf("runner: run bound %s\n", bound)

	startedAt := time.Now()
	art, err := newArtifacts(spec, f.specPath, startedAt)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("runner: %s (testid %s) -> %s\n", spec.Run.Name, spec.Run.TestID, art.dir)
	store, err := newMinioStoreFromEnv(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: %v\n", err)
		os.Exit(1)
	}
	if store != nil {
		art.sink = newArtifactSink(store, spec.Run.TestID, art.dir)
		fmt.Printf("runner: artifacts sync to s3://%s/%s\n", store.bucket, art.sink.prefix)
	}

	r := &runner{
		spec:      spec,
		k6:        newK6Client(spec.Endpoints.K6),
		vm:        newVMClient(spec.Endpoints.VM),
		art:       art,
		stand:     st,
		baselines: map[string]float64{},
	}
	res, err := r.Run(ctx)
	// The final sync runs after the run has scaled the fleet down and
	// released the stand; it retries transient errors up to syncTimeout, and
	// an unresolved failure fails the runner.
	syncErr := art.finalSync()
	if syncErr != nil {
		fmt.Fprintf(os.Stderr, "runner: %v; the complete run directory is %s, on storage that goes with the pod\n",
			syncErr, art.dir)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: aborted: %v\n", err)
	} else {
		fmt.Println(formatRunSummary(spec.Run.Name, res))
	}
	os.Exit(runExitCode(res, err, syncErr))
}

func formatRunSummary(name string, res runResult) string {
	switch {
	case res.Verdict == "saturated":
		return fmt.Sprintf("runner: %s — verdict %s, ceiling %d VUs (saturated at %d: %v)",
			name, res.Verdict, res.CeilingLevel, res.SaturatedLevel, res.FiringDetectors)
	case res.Verdict == "invalid" && len(res.InvalidReasons) > 0:
		return fmt.Sprintf("runner: %s — verdict %s: %s",
			name, res.Verdict, strings.Join(res.InvalidReasons, "; "))
	default:
		return fmt.Sprintf("runner: %s — verdict %s", name, res.Verdict)
	}
}

// envSpecOverrides builds the specOverrides from CLI flags and the Job's
// RUNNER_*_URL environment variables.
func envSpecOverrides(f runFlags, getenv func(string) string) specOverrides {
	return specOverrides{
		TestID:     f.testid,
		HelmValues: f.helmValues,
		K6:         getenv("RUNNER_K6_URL"),
		VM:         getenv("RUNNER_VM_URL"),
		Collector:  getenv("RUNNER_COLLECTOR_URL"),
		Toxiproxy:  getenv("RUNNER_TOXIPROXY_URL"),
	}
}

// runExitCode is 0 only for a run that ended with a verdict other than
// invalid and whose artifacts reached the store.
func runExitCode(res runResult, runErr, syncErr error) int {
	if runErr != nil || syncErr != nil || res.Verdict == "invalid" {
		return 1
	}
	return 0
}

// runFlags are the flags of a run and of -revert-faults.
type runFlags struct {
	specPath, testid, helmValues, namespace, toxiproxy string
	revertFaults                                       bool
}

// parseRunFlags registers the run flags on fs and parses args. The runner
// Job's command goes through the same parser in the tests.
func parseRunFlags(fs *flag.FlagSet, args []string) (runFlags, error) {
	var f runFlags
	fs.StringVar(&f.specPath, "spec", "", "run spec YAML (required)")
	fs.BoolVar(&f.revertFaults, "revert-faults", false,
		"revert stale fault state left by dead runs, then exit; refuses while a run holds the stand lease")
	fs.StringVar(&f.toxiproxy, "toxiproxy", os.Getenv("RUNNER_TOXIPROXY_URL"),
		"toxiproxy API for -revert-faults; default RUNNER_TOXIPROXY_URL, then the URL each registry entry recorded")
	fs.StringVar(&f.testid, "testid", "", "replaces run.testid; make svt-run passes a generated one")
	fs.StringVar(&f.helmValues, "helm-values", "", "replaces helmValues; the runner Job passes the snapshot make svt-run took")
	fs.StringVar(&f.namespace, "namespace", "",
		"stand namespace holding the lease and the fault registry; default POD_NAMESPACE, then the kubeconfig namespace")
	err := fs.Parse(args)
	return f, err
}
