// Stand lock: one run per stand as a technical guarantee, not a convention
// (doc/run-orchestration.md, "Stand lock"). The Lease load-stand in the stand
// namespace names the running testid; a live foreign holder refuses the
// start, and the preflight fault recovery never touches state owned by a
// live holder. The Lease reads the same from a laptop through kubeconfig and
// from the runner Job inside the cluster, so both share one lock.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	leaseName          = "load-stand"
	leaseTTL           = 90 * time.Second
	leaseRenewInterval = 30 * time.Second
)

type standLock struct {
	st     *stand
	testid string
	cancel context.CancelFunc
	done   chan struct{}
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

// liveHolder returns the testid holding the stand, or "" when it is free.
func (s *stand) liveHolder(ctx context.Context) (string, error) {
	l, err := s.client.CoordinationV1().Leases(s.namespace).Get(ctx, leaseName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("lease %s/%s: %w", s.namespace, leaseName, err)
	}
	return leaseHolder(l, time.Now()), nil
}

func leaseSpec(testid string, acquired, renewed time.Time) coordinationv1.LeaseSpec {
	ttl := int32(leaseTTL / time.Second)
	acq, ren := metav1.NewMicroTime(acquired), metav1.NewMicroTime(renewed)
	return coordinationv1.LeaseSpec{HolderIdentity: &testid, LeaseDurationSeconds: &ttl, AcquireTime: &acq, RenewTime: &ren}
}

// acquireStandLock takes the lease and renews it in the background until
// release. A live foreign lease is a refusal: the caller must not proceed
// and must not run fault recovery. The update carries the resourceVersion
// it read, so of two runs starting at once only one gets the lease.
func acquireStandLock(ctx context.Context, st *stand, testid string) (*standLock, error) {
	leases := st.client.CoordinationV1().Leases(st.namespace)
	now := time.Now()
	cur, err := leases.Get(ctx, leaseName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		_, err = leases.Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: st.namespace},
			Spec:       leaseSpec(testid, now, now),
		}, metav1.CreateOptions{})
	case err != nil:
		return nil, fmt.Errorf("lease %s/%s: %w", st.namespace, leaseName, err)
	default:
		if holder := leaseHolder(cur, now); holder != "" && holder != testid {
			return nil, fmt.Errorf("stand is locked by run %q (renewed %s): one run per stand; wait for it or "+
				"inspect it with kubectl -n %s get lease %s -o yaml",
				holder, cur.Spec.RenewTime.Format(time.RFC3339), st.namespace, leaseName)
		}
		cur.Spec = leaseSpec(testid, now, now)
		_, err = leases.Update(ctx, cur, metav1.UpdateOptions{})
	}
	if apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err) {
		return nil, fmt.Errorf("lease %s/%s changed while run %q took it: another run is starting; retry when it ends",
			st.namespace, leaseName, testid)
	}
	if err != nil {
		return nil, fmt.Errorf("lease %s/%s: %w", st.namespace, leaseName, err)
	}

	renewCtx, cancel := context.WithCancel(ctx)
	l := &standLock{st: st, testid: testid, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(l.done)
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-time.After(leaseRenewInterval):
				if err := l.renew(renewCtx, now); err != nil {
					fmt.Fprintf(os.Stderr, "runner: lease renewal: %v\n", err)
				}
			}
		}
	}()
	return l, nil
}

func (l *standLock) renew(ctx context.Context, acquired time.Time) error {
	leases := l.st.client.CoordinationV1().Leases(l.st.namespace)
	cur, err := leases.Get(ctx, leaseName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if h := cur.Spec.HolderIdentity; h == nil || *h != l.testid {
		return fmt.Errorf("lease %s/%s is no longer held by run %q", l.st.namespace, leaseName, l.testid)
	}
	cur.Spec = leaseSpec(l.testid, acquired, time.Now())
	_, err = leases.Update(ctx, cur, metav1.UpdateOptions{})
	return err
}

// release stops the renewal and deletes the lease if this run still holds
// it. It runs on the way out of a cancelled run, so it uses its own context.
func (l *standLock) release() {
	l.cancel()
	<-l.done
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	leases := l.st.client.CoordinationV1().Leases(l.st.namespace)
	cur, err := leases.Get(ctx, leaseName, metav1.GetOptions{})
	if err != nil || cur.Spec.HolderIdentity == nil || *cur.Spec.HolderIdentity != l.testid {
		return
	}
	rv := cur.ResourceVersion
	if err := leases.Delete(ctx, leaseName, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{ResourceVersion: &rv},
	}); err != nil && !apierrors.IsNotFound(err) {
		fmt.Fprintf(os.Stderr, "runner: lease release: %v\n", err)
	}
}
