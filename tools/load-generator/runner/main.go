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
//	go run ./tools/load-generator/runner -spec t2-bytes.yaml
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "fetch" {
		runFetch(os.Args[2:])
		return
	}
	specPath := flag.String("spec", "", "run spec YAML (required)")
	revertFaults := flag.Bool("revert-faults", false, "revert stale fault state left by dead runs (skips the run holding the stand lease), then exit")
	testid := flag.String("testid", "", "replaces run.testid; make svt-run passes a generated one")
	namespace := flag.String("namespace", "", "stand namespace holding the lease and the fault registry; default POD_NAMESPACE, then the kubeconfig namespace")
	flag.Parse()
	st, err := newStand(*namespace)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: %v\n", err)
		os.Exit(2)
	}
	if *revertFaults {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		runRevertFaults(ctx, st)
		return
	}
	if *specPath == "" {
		fmt.Fprintln(os.Stderr, "runner: -spec is required; see doc/run-orchestration.md")
		os.Exit(2)
	}

	// The runner Job points the run at the stand's services; a spec that
	// names an endpoint keeps it.
	spec, err := loadSpec(*specPath, specOverrides{
		TestID:    *testid,
		K6:        os.Getenv("RUNNER_K6_URL"),
		VM:        os.Getenv("RUNNER_VM_URL"),
		Collector: os.Getenv("RUNNER_COLLECTOR_URL"),
		Toxiproxy: os.Getenv("RUNNER_TOXIPROXY_URL"),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Past the spec's own bound the run cancels itself, so the deferred
	// cleanup (fleet to 0, fault reverts, lease release) still runs.
	ctx, cancel := context.WithTimeout(ctx, spec.maxDuration())
	defer cancel()
	fmt.Printf("runner: run bound %s\n", spec.maxDuration())

	startedAt := time.Now()
	art, err := newArtifacts(spec, *specPath, startedAt)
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
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: aborted: %v\n", err)
		art.sync() // keep what the aborted run produced
		os.Exit(1)
	}
	fmt.Printf("runner: %s — verdict %s", spec.Run.Name, res.Verdict)
	if res.Verdict == "saturated" {
		fmt.Printf(", ceiling %d VUs (saturated at %d: %v)", res.CeilingLevel, res.SaturatedLevel, res.FiringDetectors)
	}
	fmt.Println()
	if res.Verdict == "invalid" {
		os.Exit(1)
	}
}
