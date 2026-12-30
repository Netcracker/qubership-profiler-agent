// Stand lock: one run per stand as a technical guarantee, not a convention
// (doc/run-orchestration.md, "Stand lock"). The Lease load-stand in the stand
// namespace names the attempt that holds the stand, as <testid>/<attempt>; any
// live holder refuses the start, a retry under the same test ID included. Only
// the holder reverts stale faults, so recovery never races a live run. The
// Lease reads the same from a laptop through kubeconfig and from the runner
// Job inside the cluster, so both share one lock.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	leaseName = "load-stand"
	leaseTTL  = 90 * time.Second
	// leaseRenewDeadline is how long the holder goes on without a successful
	// renewal. Past it the lease may expire before the next try, so the run
	// stops touching the stand: another runner can take the lease at the TTL.
	leaseRenewDeadline = 60 * time.Second
	leaseCallTimeout   = 10 * time.Second
	// leaseCheckTimeout bounds cleanup ownership reads so a hanging API still
	// returns before the wall-clock TTL expires when time remains.
	leaseCheckTimeout = 5 * time.Second
)

// leaseRenewInterval is a var so whole-run takeover tests can shorten it.
var leaseRenewInterval = 30 * time.Second

// leaseNow is the clock of the lease; tests replace it.
var leaseNow = time.Now

// wallElapsed measures elapsed wall-clock time, stripping any monotonic
// reading so a suspended laptop counts sleep time against the Lease TTL.
func wallElapsed(since, now time.Time) time.Duration {
	return now.Round(0).Sub(since.Round(0))
}

// errLeaseTaken means this attempt can no longer count on the lease: it was
// deleted, names another holder, or changed between the read and the write.
var errLeaseTaken = errors.New("the run gives up the stand")

type standLock struct {
	st       *stand
	identity string
	acquired time.Time
	// ctx ends when the run must stop driving the stand: the lease was taken
	// over or went unrenewed past leaseRenewDeadline. context.Cause says which.
	ctx  context.Context
	lose context.CancelCauseFunc
	stop chan struct{}
	done chan struct{}

	mu          sync.Mutex
	lastRenewed time.Time
	lost        error
}

// leaseIdentity names one attempt of a run: two runners started with the
// same test ID still hold different identities.
func leaseIdentity(testid string) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return testid + "/" + hex.EncodeToString(b)
}

// leaseTestID returns the test ID part of a holder identity.
func leaseTestID(identity string) string {
	id, _, _ := strings.Cut(identity, "/")
	return id
}

// leaseHolder returns the holder of a live lease, or "" when the lease has
// expired or names nobody.
func leaseHolder(l *coordinationv1.Lease, now time.Time) string {
	s := l.Spec
	if s.HolderIdentity == nil || s.RenewTime == nil || s.LeaseDurationSeconds == nil {
		return ""
	}
	if !now.Before(s.RenewTime.Add(time.Duration(*s.LeaseDurationSeconds) * time.Second)) {
		return ""
	}
	return *s.HolderIdentity
}

// liveHolder returns the identity holding the stand, or "" when it is free.
func (s *stand) liveHolder(ctx context.Context) (string, error) {
	l, err := s.client.CoordinationV1().Leases(s.namespace).Get(ctx, leaseName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("lease %s/%s: %w", s.namespace, leaseName, err)
	}
	return leaseHolder(l, leaseNow()), nil
}

func leaseSpec(identity string, acquired, renewed time.Time) coordinationv1.LeaseSpec {
	ttl := int32(leaseTTL / time.Second)
	acq, ren := metav1.NewMicroTime(acquired), metav1.NewMicroTime(renewed)
	return coordinationv1.LeaseSpec{HolderIdentity: &identity, LeaseDurationSeconds: &ttl, AcquireTime: &acq, RenewTime: &ren}
}

// acquireStandLock takes the lease for a new attempt of testid and renews it
// in the background until release. A live holder is a refusal: the caller
// must not proceed and must not run fault recovery. The update carries the
// resourceVersion it read, so of two runs starting at once only one gets the
// lease. The returned lock's ctx derives from ctx and also ends when the
// lease is lost.
func acquireStandLock(ctx context.Context, st *stand, testid string) (*standLock, error) {
	leases := st.client.CoordinationV1().Leases(st.namespace)
	identity := leaseIdentity(testid)
	callCtx, cancel := context.WithTimeout(ctx, leaseCallTimeout)
	cur, err := leases.Get(callCtx, leaseName, metav1.GetOptions{})
	cancel()
	// The Lease is stamped after the read, not before it: a slow read must
	// not leave a Lease that is already stale when it is written.
	now := leaseNow()
	callCtx, cancel = context.WithTimeout(ctx, leaseCallTimeout)
	defer cancel()
	switch {
	case apierrors.IsNotFound(err):
		_, err = leases.Create(callCtx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: st.namespace},
			Spec:       leaseSpec(identity, now, now),
		}, metav1.CreateOptions{})
	case err != nil:
		return nil, fmt.Errorf("lease %s/%s: %w", st.namespace, leaseName, err)
	default:
		if holder := leaseHolder(cur, now); holder != "" {
			return nil, fmt.Errorf("stand is locked by run %q (renewed %s): one run per stand; wait for it or "+
				"inspect it with kubectl -n %s get lease %s -o yaml",
				holder, cur.Spec.RenewTime.Format(time.RFC3339), st.namespace, leaseName)
		}
		cur.Spec = leaseSpec(identity, now, now)
		_, err = leases.Update(callCtx, cur, metav1.UpdateOptions{})
	}
	if apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err) {
		return nil, fmt.Errorf("lease %s/%s changed while run %q took it: another run is starting; retry when it ends",
			st.namespace, leaseName, testid)
	}
	if err != nil {
		return nil, fmt.Errorf("lease %s/%s: %w", st.namespace, leaseName, err)
	}
	// A write that returned this late leaves too little of the TTL to renew
	// in: another runner may already see the Lease as expired.
	if took := wallElapsed(now, leaseNow()); took >= leaseRenewDeadline {
		return nil, fmt.Errorf("lease %s/%s: the write took %s, too close to the %s TTL; retry",
			st.namespace, leaseName, took.Round(time.Second), leaseTTL)
	}

	lockCtx, lose := context.WithCancelCause(ctx)
	l := &standLock{st: st, identity: identity, acquired: now, ctx: lockCtx, lose: lose,
		stop: make(chan struct{}), done: make(chan struct{}), lastRenewed: now}
	go func() {
		defer close(l.done)
		for {
			select {
			case <-l.stop:
				return
			case <-time.After(leaseRenewInterval):
				l.tick(leaseNow())
			}
		}
	}()
	return l, nil
}

// tick renews the lease once and decides whether the run still owns the
// stand. The renewal runs on its own context: a cancelled run keeps the
// lease while it reverts its faults.
func (l *standLock) tick(now time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), leaseCallTimeout)
	defer cancel()
	err := l.renew(ctx)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lost != nil {
		return
	}
	switch {
	case err == nil:
		l.lastRenewed = now
		return
	case errors.Is(err, errLeaseTaken):
		l.lost = err
	case wallElapsed(l.lastRenewed, now) >= leaseRenewDeadline:
		l.lost = fmt.Errorf("lease %s/%s not renewed for %s: %w", l.st.namespace, leaseName,
			wallElapsed(l.lastRenewed, now).Round(time.Second), err)
	default:
		fmt.Fprintf(os.Stderr, "runner: lease renewal: %v\n", err)
		return
	}
	fmt.Fprintf(os.Stderr, "runner: stopping the run: %v\n", l.lost)
	l.lose(l.lost)
}

// lostErr returns why the run lost the stand, or nil while it holds it.
func (l *standLock) lostErr() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lost
}

// otherHolderReason checks right now whether another runner holds, or may
// hold, the stand. Cleanup steps (leaveFleet, fault reverts, and registry
// updates) ask this one owner before touching stand state. When
// includeExpiredOther is true, an expired Lease naming another identity still
// yields: that run may have been killed with faults of its own registered.
// Empty string means this run may proceed.
func (l *standLock) otherHolderReason(includeExpiredOther bool) string {
	if l == nil || l.st == nil {
		return ""
	}
	l.mu.Lock()
	lastRenewed := l.lastRenewed
	l.mu.Unlock()
	timeout := leaseCheckTimeout
	if rem := leaseTTL - wallElapsed(lastRenewed, leaseNow()); rem > 0 && rem/2 < timeout {
		timeout = max(rem/2, time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cur, err := l.st.client.CoordinationV1().Leases(l.st.namespace).Get(ctx, leaseName, metav1.GetOptions{})
	now := leaseNow()
	switch {
	case apierrors.IsNotFound(err):
		return ""
	case err != nil:
		if elapsed := wallElapsed(lastRenewed, now); elapsed >= leaseTTL {
			return fmt.Sprintf("lease %s/%s unreadable after %s (>= %s TTL): %v",
				l.st.namespace, leaseName, elapsed.Round(time.Second), leaseTTL, err)
		}
		return ""
	default:
		h := ""
		if cur.Spec.HolderIdentity != nil {
			h = *cur.Spec.HolderIdentity
		}
		if h == "" || h == l.identity {
			return ""
		}
		if includeExpiredOther {
			return fmt.Sprintf("lease %s/%s names another holder %s", l.st.namespace, leaseName, h)
		}
		if live := leaseHolder(cur, now); live != "" {
			return fmt.Sprintf("lease %s/%s is held by %s", l.st.namespace, leaseName, live)
		}
		return ""
	}
}

func (l *standLock) renew(ctx context.Context) error {
	leases := l.st.client.CoordinationV1().Leases(l.st.namespace)
	cur, err := leases.Get(ctx, leaseName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("lease %s/%s is gone: %w", l.st.namespace, leaseName, errLeaseTaken)
	}
	if err != nil {
		return err
	}
	if h := cur.Spec.HolderIdentity; h == nil || *h != l.identity {
		holder := "nobody"
		if h != nil {
			holder = *h
		}
		return fmt.Errorf("lease %s/%s is held by %s, not %s: %w",
			l.st.namespace, leaseName, holder, l.identity, errLeaseTaken)
	}
	cur.Spec = leaseSpec(l.identity, l.acquired, leaseNow())
	_, err = leases.Update(ctx, cur, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) {
		return fmt.Errorf("lease %s/%s changed during renewal: %w", l.st.namespace, leaseName, errLeaseTaken)
	}
	return err
}

// release stops the renewal and deletes the lease if this attempt still
// holds it. It runs on the way out of a cancelled run, so it uses its own
// context.
func (l *standLock) release() {
	select {
	case <-l.stop:
	default:
		close(l.stop)
	}
	<-l.done
	l.lose(context.Canceled)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	leases := l.st.client.CoordinationV1().Leases(l.st.namespace)
	cur, err := leases.Get(ctx, leaseName, metav1.GetOptions{})
	if err != nil || cur.Spec.HolderIdentity == nil || *cur.Spec.HolderIdentity != l.identity {
		return
	}
	rv := cur.ResourceVersion
	if err := leases.Delete(ctx, leaseName, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{ResourceVersion: &rv},
	}); err != nil && !apierrors.IsNotFound(err) {
		fmt.Fprintf(os.Stderr, "runner: lease release: %v\n", err)
	}
}
