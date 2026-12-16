package main

import (
	"context"
	"flag"
	"fmt"
	"os"
)

// runStandFree is `runner stand-free`: it exits 0 when no run holds the stand
// lease and 1 when one does. make svt-run calls it before it applies the
// stand, so a second run does not reconfigure the k6 fleet under a live one.
// The check and the apply are not atomic; the runner's own lease stays the
// guarantee.
func runStandFree(args []string) {
	fs := flag.NewFlagSet("stand-free", flag.ExitOnError)
	namespace := fs.String("namespace", "", "stand namespace; default POD_NAMESPACE, then the kubeconfig namespace")
	_ = fs.Parse(args)
	st, err := newStand(*namespace)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner stand-free: %v\n", err)
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), leaseCallTimeout)
	defer cancel()
	holder, err := st.liveHolder(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner stand-free: %v\n", err)
		os.Exit(2)
	}
	if holder != "" {
		fmt.Fprintf(os.Stderr, "runner stand-free: run %s holds the stand in %s; wait for it to end "+
			"(kubectl -n %s get lease %s)\n", holder, st.namespace, st.namespace, leaseName)
		os.Exit(1)
	}
	fmt.Printf("runner stand-free: no run holds the stand in %s\n", st.namespace)
}
