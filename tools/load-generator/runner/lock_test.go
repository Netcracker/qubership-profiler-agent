package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

var leasesResource = schema.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"}

// standWithScale is a stand whose statefulset name answers the scale
// subresource with replicas; the returned pointer follows the updates.
func standWithScale(t *testing.T, ns, name string, replicas int32) (*stand, *int32) {
	t.Helper()
	cs := fake.NewClientset()
	cs.PrependReactor("get", "statefulsets", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "scale" {
			return false, nil, nil
		}
		return true, &autoscalingv1.Scale{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: autoscalingv1.ScaleSpec{Replicas: replicas}}, nil
	})
	cs.PrependReactor("update", "statefulsets", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "scale" {
			return false, nil, nil
		}
		s := a.(k8stesting.UpdateAction).GetObject().(*autoscalingv1.Scale)
		replicas = s.Spec.Replicas
		return true, s, nil
	})
	return &stand{client: cs, namespace: "load"}, &replicas
}

func createLease(t *testing.T, st *stand, identity string, renewed time.Time) {
	t.Helper()
	_, err := st.client.CoordinationV1().Leases(st.namespace).Create(context.Background(), &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: st.namespace},
		Spec:       leaseSpec(identity, renewed, renewed),
	}, metav1.CreateOptions{})
	require.NoError(t, err)
}

func TestStandLockRefusesAnyLiveHolder(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	lock, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)

	holder, err := st.liveHolder(ctx)
	require.NoError(t, err)
	assert.Equal(t, "run-a", leaseTestID(holder))
	assert.Equal(t, lock.identity, holder)

	_, err = acquireStandLock(ctx, st, "run-b")
	require.ErrorContains(t, err, "run-a", "a live foreign lease refuses the start")
	_, err = acquireStandLock(ctx, st, "run-a")
	require.ErrorContains(t, err, "locked by run", "a second attempt under the same test ID is refused too")

	lock.release()
	holder, err = st.liveHolder(ctx)
	require.NoError(t, err)
	assert.Empty(t, holder, "release deletes the lease")
}

func TestStandLockExpiredLeaseIsTakeable(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	createLease(t, st, "dead/0000", time.Now().Add(-time.Hour))

	lock, err := acquireStandLock(ctx, st, "run-b")
	require.NoError(t, err, "an expired lease must not block the stand")
	holder, err := st.liveHolder(ctx)
	require.NoError(t, err)
	assert.Equal(t, "run-b", leaseTestID(holder))
	lock.release()
}

func TestStandLockLosesTheUpdateRace(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset()
	st := &stand{client: cs, namespace: "load"}
	createLease(t, st, "dead/0000", time.Now().Add(-time.Hour))
	// Another runner takes the expired lease between our read and our write.
	cs.PrependReactor("update", "leases", func(a k8stesting.Action) (bool, runtime.Object, error) {
		winner := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: "load"},
			Spec: leaseSpec("winner/1111", time.Now(), time.Now())}
		require.NoError(t, cs.Tracker().Update(leasesResource, winner, "load"))
		return true, nil, apierrors.NewConflict(leasesResource.GroupResource(), leaseName, nil)
	})

	_, err := acquireStandLock(ctx, st, "loser")
	require.ErrorContains(t, err, "another run is starting")
	holder, err := st.liveHolder(ctx)
	require.NoError(t, err)
	assert.Equal(t, "winner/1111", holder, "the winner keeps the lease")
}

func TestStandLockLosesTheCreateRace(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset()
	st := &stand{client: cs, namespace: "load"}
	cs.PrependReactor("create", "leases", func(a k8stesting.Action) (bool, runtime.Object, error) {
		winner := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: "load"},
			Spec: leaseSpec("winner/1111", time.Now(), time.Now())}
		require.NoError(t, cs.Tracker().Add(winner))
		return true, nil, apierrors.NewAlreadyExists(leasesResource.GroupResource(), leaseName)
	})

	_, err := acquireStandLock(ctx, st, "loser")
	require.ErrorContains(t, err, "another run is starting")
	holder, err := st.liveHolder(ctx)
	require.NoError(t, err)
	assert.Equal(t, "winner/1111", holder, "the winner keeps the lease")
}

func TestStandLockStopsTheRunOnATakeover(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	lock, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)
	defer lock.release()

	// The lease expired while the API was unreachable, and run-b took it.
	cur, err := st.client.CoordinationV1().Leases(st.namespace).Get(ctx, leaseName, metav1.GetOptions{})
	require.NoError(t, err)
	cur.Spec = leaseSpec("run-b/2222", time.Now(), time.Now())
	_, err = st.client.CoordinationV1().Leases(st.namespace).Update(ctx, cur, metav1.UpdateOptions{})
	require.NoError(t, err)

	lock.tick(time.Now())
	require.Error(t, lock.ctx.Err(), "the run stops driving the stand")
	require.ErrorIs(t, context.Cause(lock.ctx), errLeaseTaken)
	assert.ErrorContains(t, lock.lostErr(), "run-b/2222")
}

func TestStandLockStopsTheRunBeforeAnUnrenewedLeaseExpires(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset()
	st := &stand{client: cs, namespace: "load"}
	lock, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)
	defer lock.release()
	cs.PrependReactor("get", "leases", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("apiserver down")
	})

	lock.tick(lock.lastRenewed.Add(leaseRenewInterval))
	require.NoError(t, lock.ctx.Err(), "one failed renewal leaves time for the next")
	lock.tick(lock.lastRenewed.Add(leaseRenewDeadline))
	require.Error(t, lock.ctx.Err(), "past the renew deadline another runner may take the lease")
	assert.True(t, strings.Contains(lock.lostErr().Error(), "not renewed"), lock.lostErr())
}

func TestStandLockRenewMovesTheRenewTime(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	lock, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)
	defer lock.release()
	before, err := st.client.CoordinationV1().Leases(st.namespace).Get(ctx, leaseName, metav1.GetOptions{})
	require.NoError(t, err)

	time.Sleep(time.Millisecond)
	lock.tick(time.Now())
	require.NoError(t, lock.ctx.Err())
	after, err := st.client.CoordinationV1().Leases(st.namespace).Get(ctx, leaseName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Greater(t, after.Spec.RenewTime.Time, before.Spec.RenewTime.Time)
}

func TestReleaseLeavesASuccessorsLease(t *testing.T) {
	ctx, st := context.Background(), fakeStand()
	lock, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)
	leases := st.client.CoordinationV1().Leases(st.namespace)
	cur, err := leases.Get(ctx, leaseName, metav1.GetOptions{})
	require.NoError(t, err)
	cur.Spec = leaseSpec("run-b/2222", time.Now(), time.Now())
	_, err = leases.Update(ctx, cur, metav1.UpdateOptions{})
	require.NoError(t, err)

	lock.release()
	holder, err := st.liveHolder(ctx)
	require.NoError(t, err)
	assert.Equal(t, "run-b/2222", holder)
}

func TestStandLockStopsTheRunWhenTheLeaseIsDeleted(t *testing.T) {
	ctx, st := context.Background(), fakeStand()
	lock, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)
	defer lock.release()
	require.NoError(t, st.client.CoordinationV1().Leases(st.namespace).Delete(ctx, leaseName, metav1.DeleteOptions{}))

	lock.tick(time.Now())
	require.ErrorIs(t, lock.lostErr(), errLeaseTaken)
	assert.NotContains(t, lock.lostErr().Error(), "lease taken over",
		"deleted lease error must not claim another run took it")
}

// fakeLeaseClock replaces the lease clock for one test.
func fakeLeaseClock(t *testing.T) *time.Time {
	t.Helper()
	clock := time.Now()
	leaseNow = func() time.Time { return clock }
	t.Cleanup(func() { leaseNow = time.Now })
	return &clock
}

// A read that takes longer than the TTL must not leave a Lease stamped with
// the time before the read: the next runner would see it expired at once.
func TestStandLockStampsTheLeaseAfterASlowRead(t *testing.T) {
	ctx := context.Background()
	clock := fakeLeaseClock(t)
	st := fakeStand()
	slow := true
	st.client.(*fake.Clientset).PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		if slow {
			*clock = clock.Add(91 * time.Second)
			slow = false
		}
		return false, nil, nil
	})

	lock, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)
	t.Cleanup(lock.release)
	_, err = acquireStandLock(ctx, st, "run-b")
	require.ErrorContains(t, err, "locked by run", "the first runner's Lease is live on the same clock")
}

func TestStandLockRefusesAWriteThatReturnsTooLate(t *testing.T) {
	ctx := context.Background()
	clock := fakeLeaseClock(t)
	st := fakeStand()
	st.client.(*fake.Clientset).PrependReactor("create", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		*clock = clock.Add(leaseRenewDeadline)
		return false, nil, nil
	})

	_, err := acquireStandLock(ctx, st, "run-a")
	require.ErrorContains(t, err, "too close to the")
}

// k6Recorder answers the k6 REST API and records the VU targets it gets.
func k6Recorder(t *testing.T) (*k6Client, *[]string) {
	t.Helper()
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		bodies = append(bodies, req.Method+" "+req.URL.Path+" "+string(body))
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)
	return newK6Client(srv.URL), &bodies
}

func TestLeaveFleetScalesToZeroOnACancelledRun(t *testing.T) {
	ctx, st := context.Background(), fakeStand()
	lock, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)
	defer lock.release()

	k6, requests := k6Recorder(t)
	r := &runner{k6: k6}
	runCtx, cancel := context.WithCancel(context.Background())
	cancel() // a run cut short by a signal or its bound

	r.leaveFleet(runCtx, lock)
	require.Len(t, *requests, 1)
	assert.Contains(t, (*requests)[0], "PATCH /v1/status")
	assert.Contains(t, (*requests)[0], `"vus":0`)
}

func TestLeaveFleetOwnershipChecks(t *testing.T) {
	t.Run("scales to 0 after failed renewals within TTL when lease still names us", func(t *testing.T) {
		clock := fakeLeaseClock(t)
		cs := fake.NewClientset()
		st := &stand{client: cs, namespace: "load"}
		lock, err := acquireStandLock(context.Background(), st, "run-a")
		require.NoError(t, err)
		defer lock.release()

		failGets := true
		cs.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failGets {
				return true, nil, apierrors.NewServiceUnavailable("apiserver down")
			}
			return false, nil, nil
		})
		*clock = clock.Add(leaseRenewDeadline)
		lock.tick(*clock)
		require.Error(t, lock.lostErr())

		k6, requests := k6Recorder(t)
		(&runner{k6: k6}).leaveFleet(lock.ctx, lock)
		require.Len(t, *requests, 1, "still within 90s TTL so no successor could hold the lease")
		assert.Contains(t, (*requests)[0], `"vus":0`)
	})

	t.Run("scales to 0 when lease was deleted and nobody holds it", func(t *testing.T) {
		st := fakeStand()
		lock, err := acquireStandLock(context.Background(), st, "run-a")
		require.NoError(t, err)
		defer lock.release()
		require.NoError(t, st.client.CoordinationV1().Leases(st.namespace).Delete(context.Background(), leaseName, metav1.DeleteOptions{}))

		k6, requests := k6Recorder(t)
		(&runner{k6: k6}).leaveFleet(context.Background(), lock)
		require.Len(t, *requests, 1)
		assert.Contains(t, (*requests)[0], `"vus":0`)
	})

	t.Run("leaves fleet alone when another live holder took the lease even before renewal", func(t *testing.T) {
		st := fakeStand()
		lock, err := acquireStandLock(context.Background(), st, "run-a")
		require.NoError(t, err)
		defer lock.release()

		cur, err := st.client.CoordinationV1().Leases(st.namespace).Get(context.Background(), leaseName, metav1.GetOptions{})
		require.NoError(t, err)
		cur.Spec = leaseSpec("run-b/2222", time.Now(), time.Now())
		_, err = st.client.CoordinationV1().Leases(st.namespace).Update(context.Background(), cur, metav1.UpdateOptions{})
		require.NoError(t, err)

		// Even before lock.tick notices the takeover, leaveFleet checks fresh.
		require.NoError(t, lock.lostErr())
		k6, requests := k6Recorder(t)
		(&runner{k6: k6}).leaveFleet(context.Background(), lock)
		assert.Empty(t, *requests)
	})

	t.Run("leaves fleet alone when API is unreachable past wall-clock TTL", func(t *testing.T) {
		clock := fakeLeaseClock(t)
		cs := fake.NewClientset()
		st := &stand{client: cs, namespace: "load"}
		lock, err := acquireStandLock(context.Background(), st, "run-a")
		require.NoError(t, err)
		defer lock.release()

		cs.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("apiserver down")
		})
		// Strip monotonic clock to simulate a laptop that slept past TTL.
		*clock = clock.Round(0).Add(leaseTTL + time.Second)

		k6, requests := k6Recorder(t)
		(&runner{k6: k6}).leaveFleet(context.Background(), lock)
		assert.Empty(t, *requests)
	})

	t.Run("scales to 0 after one update conflict when lease still names us", func(t *testing.T) {
		cs := fake.NewClientset()
		st := &stand{client: cs, namespace: "load"}
		lock, err := acquireStandLock(context.Background(), st, "run-a")
		require.NoError(t, err)
		defer lock.release()

		conflicted := false
		cs.PrependReactor("update", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
			if !conflicted {
				conflicted = true
				return true, nil, apierrors.NewConflict(leasesResource.GroupResource(), leaseName, nil)
			}
			return false, nil, nil
		})
		lock.tick(time.Now())
		require.ErrorIs(t, lock.lostErr(), errLeaseTaken)

		k6, requests := k6Recorder(t)
		(&runner{k6: k6}).leaveFleet(lock.ctx, lock)
		require.Len(t, *requests, 1, "lease still names this run, so fleet should scale to 0")
		assert.Contains(t, (*requests)[0], `"vus":0`)
	})
}
