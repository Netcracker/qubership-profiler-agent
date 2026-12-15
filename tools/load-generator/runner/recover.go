// Fault-state recovery: restore whatever a dead run left behind
// (doc/run-orchestration.md, "Durable revert"). Runs standalone as
// `runner -revert-faults` and automatically in every preflight.
package main

import (
	"context"
	"fmt"
	"os"
)

// revertStaleFaults sweeps the ConfigMap load-active-faults and reverts
// every entry whose run does not hold the stand lease. It returns the number
// of reverted entries; any failure aborts, because a stand with un-reverted
// faults must not take a run.
func revertStaleFaults(ctx context.Context, st *stand) (int, error) {
	liveTestID, err := st.liveHolder(ctx)
	if err != nil {
		return 0, err
	}
	testids, err := registeredRuns(ctx, st)
	if err != nil {
		return 0, err
	}
	reverted := 0
	for _, testid := range testids {
		if testid == liveTestID {
			continue // owned by the running run; reverting it would corrupt that run
		}
		reg, err := openFaultRegistry(ctx, st, testid)
		if err != nil {
			return reverted, err
		}
		for _, e := range reg.entries() {
			if err := revertEntry(ctx, st, e); err != nil {
				return reverted, fmt.Errorf("revert %s (run %s): %w", e.FaultID, testid, err)
			}
			if err := reg.remove(e.FaultID); err != nil {
				return reverted, err
			}
			fmt.Printf("runner: reverted stale fault %s of run %s\n", e.FaultID, testid)
			reverted++
		}
	}
	return reverted, nil
}

func revertEntry(ctx context.Context, st *stand, e registryEntry) error {
	switch e.Action {
	case "scale":
		kube := &kubeClient{client: st.client}
		return kube.SetScale(ctx, e.Target.Namespace, e.Target.Kind, e.Target.Name, e.PriorReplicas)
	case "toxics":
		if e.ToxiproxyURL == "" {
			return fmt.Errorf("registry entry carries no toxiproxy URL")
		}
		toxi := newToxiClient(e.ToxiproxyURL)
		for _, name := range e.ToxicNames {
			if err := toxi.DeleteToxic(ctx, e.Target.Proxy, name); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown registry action %q", e.Action)
	}
}

// runRevertFaults is the standalone CLI mode.
func runRevertFaults(ctx context.Context, st *stand) {
	n, err := revertStaleFaults(ctx, st)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner: revert-faults: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("runner: revert-faults done, %d entr%s reverted\n", n, plural(n))
}

func plural(n int) string {
	if n == 1 {
		return "y"
	}
	return "ies"
}
