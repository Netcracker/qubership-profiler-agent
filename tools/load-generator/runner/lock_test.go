package main

import (
	"context"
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
	assert.True(t, after.Spec.RenewTime.After(before.Spec.RenewTime.Time))
}
