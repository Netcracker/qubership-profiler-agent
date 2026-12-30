// Fault-state recovery: restore whatever a dead run left behind
// (doc/run-orchestration.md, "Durable revert"). Runs standalone as
// `runner -revert-faults` and automatically in every preflight, in both cases
// while holding the stand lease.
package main

import (
	"context"
	"fmt"
	"os"
)

// revertStaleFaults sweeps the ConfigMap load-active-faults and reverts every
// entry. The caller holds the stand lease, so no live run owns an entry: what
// the registry holds was left by a dead attempt, an earlier attempt under the
// same test ID included. toxiproxyURL is the proxy as the recovering runner
// reaches it; empty falls back to the URL the entry recorded. It returns the
// number of reverted entries; any failure aborts, because a stand with
// un-reverted faults must not take a run.
func revertStaleFaults(ctx context.Context, st *stand, toxiproxyURL string) (int, error) {
	return revertStaleFaultsLocked(ctx, st, nil, toxiproxyURL)
}

func revertStaleFaultsLocked(ctx context.Context, st *stand, lock *standLock, toxiproxyURL string) (int, error) {
	testids, err := registeredRuns(ctx, st)
	if err != nil {
		return 0, err
	}
	reverted := 0
	for _, testid := range testids {
		reg, err := openFaultRegistry(ctx, st, testid)
		if err != nil {
			return reverted, err
		}
		for _, e := range reg.entries() {
			if reason := lock.otherHolderReason(true); reason != "" {
				return reverted, fmt.Errorf("lost stand ownership before reverting %s (run %s): %s", e.FaultID, testid, reason)
			}
			if err := revertEntry(ctx, st, e, toxiproxyURL); err != nil {
				return reverted, fmt.Errorf("revert %s (run %s): %w", e.FaultID, testid, err)
			}
			if reason := lock.otherHolderReason(true); reason != "" {
				return reverted, fmt.Errorf("lost stand ownership before removing %s (run %s) from registry: %s", e.FaultID, testid, reason)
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

func revertEntry(ctx context.Context, st *stand, e registryEntry, toxiproxyURL string) error {
	switch e.Action {
	case "scale":
		if err := checkFaultNamespace(st.namespace, e.FaultID, e.Target.Namespace); err != nil {
			return err
		}
		kube := &kubeClient{client: st.client}
		return kube.SetScale(ctx, e.Target.Namespace, e.Target.Kind, e.Target.Name, e.PriorReplicas)
	case "toxics":
		// The dead runner may have reached toxiproxy through a port-forward
		// of its own, so its URL is only the fallback.
		url := toxiproxyURL
		if url == "" {
			url = e.ToxiproxyURL
		}
		if url == "" {
			return fmt.Errorf("no toxiproxy URL: pass -toxiproxy or set endpoints.toxiproxy")
		}
		toxi := newToxiClient(url)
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

// revertFaultsUnderLease takes the stand lease like a run does and reverts
// the registry while holding it, so it refuses while a run is live instead of
// racing it.
func revertFaultsUnderLease(ctx context.Context, st *stand, toxiproxyURL string) (int, error) {
	lock, err := acquireStandLock(ctx, st, "revert-faults")
	if err != nil {
		return 0, err
	}
	defer lock.release()
	return revertStaleFaultsLocked(lock.ctx, st, lock, toxiproxyURL)
}

// runRevertFaults is the standalone CLI mode.
func runRevertFaults(ctx context.Context, st *stand, toxiproxyURL string) {
	n, err := revertFaultsUnderLease(ctx, st, toxiproxyURL)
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
