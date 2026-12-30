package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

// runFetch is `runner fetch`: it copies the artifacts of one run from the
// artifacts bucket into the local runs directory, where the reports expect
// them. The ARTIFACTS_S3_* variables name the bucket and its credentials, as
// for the runner Job; make fetch-run sets them through a port-forward.
func runFetch(args []string) {
	fs := flag.NewFlagSet("fetch", flag.ExitOnError)
	testid := fs.String("testid", "", "test ID of the run to fetch (required)")
	outputs := fs.String("outputs", "runs", "directory that receives <started>-<name>/")
	_ = fs.Parse(args)
	if *testid == "" {
		fmt.Fprintln(os.Stderr, "runner fetch: -testid is required")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	store, err := newReadOnlyMinioStoreFromEnv(ctx)
	if err == nil && store == nil {
		err = fmt.Errorf("ARTIFACTS_S3_ENDPOINT is not set; point it at the stand's object store")
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner fetch: %v\n", err)
		os.Exit(2)
	}
	dirs, err := fetchRun(ctx, store, *testid, *outputs)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner fetch: %v\n", err)
		os.Exit(1)
	}
	for _, d := range dirs {
		fmt.Printf("runner fetch: %s\n", d)
	}
}
