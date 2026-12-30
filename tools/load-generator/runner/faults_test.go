package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// fakeClock drives the scheduler deterministically: After() fires instantly
// while advancing the fake time, so a test runs a multi-minute schedule in
// microseconds and still observes correct ordering and timestamps.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	c.now = c.now.Add(d)
	at := c.now
	c.mu.Unlock()
	ch := make(chan time.Time, 1)
	ch <- at
	return ch
}

type fakeKube struct {
	mu       sync.Mutex
	deleted  []string
	replicas map[string]int32
	scaleLog []string
	// readyAfterPolls makes PodReady answer false this many times after a
	// delete before turning true again; negative means never ready.
	readyAfterPolls int
	pendingPolls    int
	deleteErr       error
	// onSetScale runs before every SetScale takes effect.
	onSetScale func()
}

func (k *fakeKube) key(ns, name string) string { return ns + "/" + name }

func (k *fakeKube) DeletePod(ctx context.Context, ns, pod string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.deleteErr != nil {
		return k.deleteErr
	}
	k.deleted = append(k.deleted, k.key(ns, pod))
	k.pendingPolls = k.readyAfterPolls
	return nil
}

func (k *fakeKube) PodReady(ctx context.Context, ns, pod string) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.pendingPolls < 0 {
		return false, nil
	}
	if k.pendingPolls > 0 {
		k.pendingPolls--
		return false, nil
	}
	return true, nil
}

func (k *fakeKube) GetScale(ctx context.Context, ns, kind, name string) (int32, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.replicas[k.key(ns, name)], nil
}

func (k *fakeKube) SetScale(ctx context.Context, ns, kind, name string, replicas int32) error {
	if k.onSetScale != nil {
		k.onSetScale()
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.replicas[k.key(ns, name)] = replicas
	k.scaleLog = append(k.scaleLog, fmt.Sprintf("%s=%d", k.key(ns, name), replicas))
	return nil
}

type fakeToxi struct {
	mu      sync.Mutex
	toxics  map[string][]string // proxy -> toxic names
	created []string
	deleted []string
	failOn  string // toxic name whose creation fails
}

func newFakeToxi() *fakeToxi { return &fakeToxi{toxics: map[string][]string{}} }

func (t *fakeToxi) CreateToxic(ctx context.Context, proxy, name, typ string, attrs map[string]any) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if name == t.failOn {
		return fmt.Errorf("boom on %s", name)
	}
	t.toxics[proxy] = append(t.toxics[proxy], name)
	t.created = append(t.created, name)
	return nil
}

func (t *fakeToxi) DeleteToxic(ctx context.Context, proxy, name string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	kept := t.toxics[proxy][:0]
	for _, n := range t.toxics[proxy] {
		if n != name {
			kept = append(kept, n)
		}
	}
	t.toxics[proxy] = kept
	t.deleted = append(t.deleted, name)
	return nil
}

func (t *fakeToxi) ListToxicNames(ctx context.Context, proxy string) ([]string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.toxics[proxy]...), nil
}

func testFaultRunner(t *testing.T, faults []FaultSpec, kube kubeFaults, toxi toxiFaults) (*faultRunner, *fakeClock, string) {
	t.Helper()
	dir := t.TempDir()
	log, err := newFaultLog(filepath.Join(dir, "faults.jsonl"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = log.Close() })
	reg, err := openFaultRegistry(context.Background(), fakeStand(), "test-run")
	require.NoError(t, err)
	clock := newFakeClock()
	fr := newFaultRunner(faults, log, reg, kube, toxi, clock)
	return fr, clock, dir
}

// fakeStand is a stand backed by an in-memory API server.
func fakeStand() *stand {
	return &stand{client: fake.NewClientset(), namespace: "load"}
}

// registryKeys lists the keys of the fault ConfigMap, nil when it is absent.
func registryKeys(t *testing.T, st *stand) []string {
	t.Helper()
	ids, err := registeredRuns(context.Background(), st)
	require.NoError(t, err)
	return ids
}

func readEvents(t *testing.T, dir string) []faultEvent {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "faults.jsonl"))
	require.NoError(t, err)
	var out []faultEvent
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		var ev faultEvent
		require.NoError(t, json.Unmarshal([]byte(line), &ev))
		out = append(out, ev)
	}
	return out
}

func eventSeq(events []faultEvent, faultID string) []string {
	var seq []string
	for _, ev := range events {
		if ev.FaultID == faultID || faultID == "" {
			seq = append(seq, ev.Event)
		}
	}
	return seq
}

func validated(t *testing.T, f FaultSpec) FaultSpec {
	t.Helper()
	require.NoError(t, f.validate(true))
	return f
}

func TestCrashloopIsReadyGated(t *testing.T) {
	kube := &fakeKube{readyAfterPolls: 2}
	f := validated(t, FaultSpec{
		Name: "kill-collector", At: duration(time.Minute), Action: "pod-delete",
		Target: FaultTarget{Namespace: "load", Pod: "collector-1"},
		Repeat: &FaultRepeat{Every: duration(90 * time.Second), Count: 3, ReadyTimeout: duration(5 * time.Minute)},
	})
	fr, clock, dir := testFaultRunner(t, []FaultSpec{f}, kube, nil)
	fr.start(context.Background(), clock.Now())
	fr.wait()

	require.NoError(t, fr.err())
	assert.Len(t, kube.deleted, 3, "every cycle killed the pod")
	events := readEvents(t, dir)
	// Per injection: started, ended, ready — and per-injection fault ids.
	assert.Equal(t, []string{"started", "ended", "ready"}, eventSeq(events, "kill-collector-001"))
	assert.Equal(t, []string{"started", "ended", "ready"}, eventSeq(events, "kill-collector-003"))
	// The ready event precedes the next cycle's started: the loop is gated
	// on observed recovery, not on a timer.
	var seq []string
	for _, ev := range events {
		if ev.Event == "started" || ev.Event == "ready" {
			seq = append(seq, ev.FaultID+":"+ev.Event)
		}
	}
	assert.Equal(t, []string{
		"kill-collector-001:started", "kill-collector-001:ready",
		"kill-collector-002:started", "kill-collector-002:ready",
		"kill-collector-003:started", "kill-collector-003:ready",
	}, seq)
}

func TestCrashloopReadyTimeoutFailsRecovery(t *testing.T) {
	kube := &fakeKube{readyAfterPolls: -1} // never ready again
	f := validated(t, FaultSpec{
		Name: "kill-collector", At: duration(time.Minute), Action: "pod-delete",
		Target: FaultTarget{Namespace: "load", Pod: "collector-1"},
		Repeat: &FaultRepeat{Every: duration(90 * time.Second), Count: 5, ReadyTimeout: duration(time.Minute)},
	})
	fr, clock, dir := testFaultRunner(t, []FaultSpec{f}, kube, nil)
	fr.start(context.Background(), clock.Now())
	fr.wait()

	require.Error(t, fr.err(), "a target that never turns READY is a failed recovery")
	assert.Contains(t, fr.err().Error(), "failed recovery")
	assert.Len(t, kube.deleted, 1, "injections stop after the failed recovery")
	events := readEvents(t, dir)
	assert.Contains(t, eventSeq(events, "kill-collector-001"), "error")
}

func TestScaleWritesRegistryBeforeActingAndRevertsAfter(t *testing.T) {
	kube := &fakeKube{replicas: map[string]int32{"load/minio": 1}}
	to := int32(0)
	f := validated(t, FaultSpec{
		Name: "s3-outage", At: duration(time.Minute), Action: "scale",
		Target:   FaultTarget{Namespace: "load", Kind: "statefulset", Name: "minio"},
		To:       &to,
		Duration: duration(15 * time.Minute),
		Expects:  []string{"refused-bytes"},
	})
	fr, clock, dir := testFaultRunner(t, []FaultSpec{f}, kube, nil)
	// What the registry holds when the scale-down lands is what a runner
	// killed right then leaves for recovery.
	var atFirstScale []registryEntry
	kube.onSetScale = func() {
		if atFirstScale == nil {
			reg, err := openFaultRegistry(context.Background(), fr.registry.st, "test-run")
			require.NoError(t, err)
			atFirstScale = reg.entries()
		}
	}
	fr.start(context.Background(), clock.Now())
	fr.wait()

	require.NoError(t, fr.err())
	assert.Equal(t, []string{"load/minio=0", "load/minio=1"}, kube.scaleLog, "scaled down, then reverted to the prior count")
	require.Len(t, atFirstScale, 1, "the entry is persisted before the scale-down")
	assert.Equal(t, int32(1), atFirstScale[0].PriorReplicas)
	assert.Equal(t, FaultTarget{Namespace: "load", Kind: "statefulset", Name: "minio"}, atFirstScale[0].Target)

	// Recovery from that entry restores the prior count.
	kube.scaleLog = nil
	scaled, replicas := standWithScale(t, "load", "minio", 0)
	require.NoError(t, revertEntry(context.Background(), scaled, atFirstScale[0], ""))
	assert.Equal(t, int32(1), *replicas, "recovery restores the prior replica count")
	assert.Equal(t, []string{"scheduled", "started", "revert-started", "reverted"}, eventSeq(readEvents(t, dir), ""))
	// The registry is empty again: the revert removed the entry, and with it
	// the run's key.
	assert.Empty(t, registryKeys(t, fr.registry.st), "a clean revert leaves no registry key")
}

func TestToxicsCreatedAndRevertedByPrefix(t *testing.T) {
	toxi := newFakeToxi()
	f := validated(t, FaultSpec{
		Name: "s3-slow", At: duration(time.Minute), Action: "toxics",
		Target: FaultTarget{Proxy: "s3"},
		Toxics: []ToxicSpec{
			{Type: "latency", Attributes: map[string]any{"latency": 2000}},
			{Type: "bandwidth", Attributes: map[string]any{"rate": 64}},
		},
		Duration: duration(10 * time.Minute),
	})
	fr, clock, _ := testFaultRunner(t, []FaultSpec{f}, nil, toxi)
	fr.start(context.Background(), clock.Now())
	fr.wait()

	require.NoError(t, fr.err())
	assert.Equal(t, []string{"s3-slow-0", "s3-slow-1"}, toxi.created, "toxic names carry the faultId prefix")
	assert.ElementsMatch(t, []string{"s3-slow-0", "s3-slow-1"}, toxi.deleted)
	assert.Empty(t, toxi.toxics["s3"], "the proxy is clean after the revert")
}

func TestInjectionFailureTurnsRunInvalid(t *testing.T) {
	kube := &fakeKube{deleteErr: fmt.Errorf("forbidden")}
	f := validated(t, FaultSpec{
		Name: "kill-collector", At: duration(time.Minute), Action: "pod-delete",
		Target: FaultTarget{Namespace: "load", Pod: "collector-1"},
	})
	fr, clock, _ := testFaultRunner(t, []FaultSpec{f}, kube, nil)
	fr.start(context.Background(), clock.Now())
	fr.wait()
	require.Error(t, fr.err(), "a failed injection must surface, not just land in the log")
}

func TestExpectedWindowsTrackFaultLifecycle(t *testing.T) {
	kube := &fakeKube{replicas: map[string]int32{"load/minio": 1}}
	to := int32(0)
	f := validated(t, FaultSpec{
		Name: "s3-outage", At: duration(time.Minute), Action: "scale",
		Target:   FaultTarget{Namespace: "load", Kind: "statefulset", Name: "minio"},
		To:       &to,
		Duration: duration(15 * time.Minute),
		Expects:  []string{"refused-bytes"},
		Settle:   duration(5 * time.Minute),
	})
	fr, clock, _ := testFaultRunner(t, []FaultSpec{f}, kube, nil)
	holdStart := clock.Now()
	fr.start(context.Background(), holdStart)
	fr.wait()

	// The fault ran at +1m for 15m with 5m settle: [1m, 21m] is expected.
	assert.False(t, fr.inWindow("refused-bytes", holdStart.Add(30*time.Second)),
		"before the injection nothing is expected")
	assert.True(t, fr.inWindow("refused-bytes", holdStart.Add(10*time.Minute)))
	assert.True(t, fr.inWindow("refused-bytes", holdStart.Add(20*time.Minute)), "the settle tail is expected")
	assert.False(t, fr.inWindow("refused-bytes", holdStart.Add(25*time.Minute)),
		"past the settle tail nothing is expected")
	assert.False(t, fr.inWindow("restarts", holdStart.Add(10*time.Minute)),
		"only the declared signals get windows")
}

func TestExcludeFaultWindows(t *testing.T) {
	kube := &fakeKube{replicas: map[string]int32{"load/minio": 1}}
	to := int32(0)
	f := validated(t, FaultSpec{
		Name: "s3-outage", At: duration(time.Minute), Action: "scale",
		Target:   FaultTarget{Namespace: "load", Kind: "statefulset", Name: "minio"},
		To:       &to,
		Duration: duration(15 * time.Minute),
		Expects:  []string{"refused-bytes"},
		Settle:   duration(5 * time.Minute),
	})
	fr, clock, _ := testFaultRunner(t, []FaultSpec{f}, kube, nil)
	holdStart := clock.Now()
	fr.start(context.Background(), holdStart)
	fr.wait()

	pts := []Point{
		{At: holdStart.Add(30 * time.Second), Value: 0},
		{At: holdStart.Add(10 * time.Minute), Value: 4096},
		{At: holdStart.Add(30 * time.Minute), Value: 0},
	}
	kept := excludeFaultWindows(pts, "refused-bytes", fr)
	require.Len(t, kept, 2, "the in-window sample is excluded from the detector")
	assert.Equal(t, pts[0].At, kept[0].At)
	assert.Equal(t, pts[2].At, kept[1].At)
	assert.Len(t, excludeFaultWindows(pts, "ack-errors", fr), 3,
		"other signals keep every sample")
}

// recordingProxy is a toxiproxy API that accepts every request and records
// it as "<method> <path>".
func recordingProxy(t *testing.T) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}
}

func addToxicsEntry(t *testing.T, st *stand, testid, faultID, proxy, url string) {
	t.Helper()
	reg, err := openFaultRegistry(context.Background(), st, testid)
	require.NoError(t, err)
	require.NoError(t, reg.add(registryEntry{
		FaultID: faultID, Action: "toxics",
		Target: FaultTarget{Proxy: proxy}, ToxicNames: []string{faultID + "-0"},
		ToxiproxyURL: url,
	}))
}

func TestRevertFaultsRefusesWhileARunHoldsTheLease(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	proxy, seen := recordingProxy(t)
	addToxicsEntry(t, st, "dead-run", "s3-slow", "s3", proxy.URL)
	addToxicsEntry(t, st, "live-run", "agent-cut", "agent", proxy.URL)
	live, err := acquireStandLock(ctx, st, "live-run")
	require.NoError(t, err)
	defer live.release()

	_, err = revertFaultsUnderLease(ctx, st, "")
	require.ErrorContains(t, err, "live-run", "recovery waits for the live run instead of racing it")
	assert.Empty(t, seen(), "no toxic of the live run, or of anyone, is touched")
	assert.Equal(t, []string{"dead-run", "live-run"}, registryKeys(t, st))
}

func TestRevertFaultsRevertsEveryEntryUnderTheLease(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	proxy, seen := recordingProxy(t)
	addToxicsEntry(t, st, "dead-run", "s3-slow", "s3", proxy.URL)
	addToxicsEntry(t, st, "other-run", "agent-cut", "agent", proxy.URL)

	n, err := revertFaultsUnderLease(ctx, st, "")
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Equal(t, []string{"DELETE /proxies/s3/toxics/s3-slow-0", "DELETE /proxies/agent/toxics/agent-cut-0"}, seen())
	assert.Empty(t, registryKeys(t, st), "the reverted runs' keys are gone")
	holder, err := st.liveHolder(ctx)
	require.NoError(t, err)
	assert.Empty(t, holder, "recovery releases the lease")
}

func TestPreflightRecoveryRevertsAnEarlierAttemptOfTheSameTestID(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	proxy, seen := recordingProxy(t)
	// The first attempt of run-a died with a toxic in place.
	addToxicsEntry(t, st, "run-a", "s3-slow", "s3", proxy.URL)

	retry, err := acquireStandLock(ctx, st, "run-a")
	require.NoError(t, err)
	defer retry.release()
	n, err := revertStaleFaults(retry.ctx, st, "")
	require.NoError(t, err)
	assert.Equal(t, 1, n, "a retry under the same test ID still reverts what the dead attempt left")
	assert.Equal(t, []string{"DELETE /proxies/s3/toxics/s3-slow-0"}, seen())
}

func TestRevertUsesTheRecoveringRunnersToxiproxy(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	proxy, seen := recordingProxy(t)
	// The dead runner reached toxiproxy through its own port-forward.
	addToxicsEntry(t, st, "dead-run", "s3-slow", "s3", "http://127.0.0.1:1")

	n, err := revertFaultsUnderLease(ctx, st, proxy.URL)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, []string{"DELETE /proxies/s3/toxics/s3-slow-0"}, seen())
}

func TestFaultLogLinesAreCompleteJSON(t *testing.T) {
	kube := &fakeKube{}
	f := validated(t, FaultSpec{
		Name: "kill", At: duration(time.Minute), Action: "pod-delete",
		Target: FaultTarget{Namespace: "load", Pod: "p"},
	})
	fr, clock, dir := testFaultRunner(t, []FaultSpec{f}, kube, nil)
	fr.start(context.Background(), clock.Now())
	fr.wait()
	// readEvents unmarshals every line strictly — a torn or concatenated
	// line would fail the test.
	events := readEvents(t, dir)
	require.NotEmpty(t, events)
	for _, ev := range events {
		assert.NotEmpty(t, ev.FaultID)
		assert.False(t, ev.At.IsZero())
		assert.False(t, ev.ScheduledAt.IsZero(), "scheduledAt and at are separate fields")
	}
}

func TestFaultSpecValidation(t *testing.T) {
	base := func() FaultSpec {
		return FaultSpec{Name: "ok", At: duration(time.Minute), Action: "pod-delete",
			Target: FaultTarget{Namespace: "ns", Pod: "p"}}
	}
	good := base()
	require.NoError(t, good.validate(false))
	assert.Equal(t, 5*time.Minute, good.Settle.std(), "settle defaults to 5m")

	bad := base()
	bad.Name = "Kill#1"
	assert.Error(t, bad.validate(false), "unsafe characters in the name")

	bad = base()
	bad.At = 0
	assert.Error(t, bad.validate(false), "at is required")

	bad = base()
	bad.Repeat = &FaultRepeat{Every: duration(time.Minute), Count: 2}
	bad.Duration = duration(time.Minute)
	assert.Error(t, bad.validate(false), "repeat and duration exclude each other")

	bad = base()
	bad.Expects = []string{"nonsense"}
	assert.Error(t, bad.validate(false), "expects vocabulary is closed")

	scale := FaultSpec{Name: "s", At: duration(time.Minute), Action: "scale",
		Target: FaultTarget{Namespace: "ns", Kind: "statefulset", Name: "minio"}}
	assert.Error(t, scale.validate(false), "scale needs to")

	tox := FaultSpec{Name: "t", At: duration(time.Minute), Action: "toxics",
		Target: FaultTarget{Proxy: "s3"}, Toxics: []ToxicSpec{{Type: "latency"}},
		Duration: duration(time.Minute)}
	assert.Error(t, tox.validate(false), "toxics needs endpoints.toxiproxy")
	assert.NoError(t, tox.validate(true))
}

var configMapsResource = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

func TestRegistryRetriesAConflictingUpdateAndKeepsTheOtherKey(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset()
	st := &stand{client: cs, namespace: "load"}
	_, err := cs.CoreV1().ConfigMaps("load").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: faultsConfigMap, Namespace: "load"},
		Data:       map[string]string{"run-a.json": "{}"},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	// Another run commits its key between our read and our first update.
	conflicted := false
	cs.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if conflicted {
			return false, nil, nil
		}
		conflicted = true
		cm, err := cs.Tracker().Get(configMapsResource, "load", faultsConfigMap)
		require.NoError(t, err)
		other := cm.(*corev1.ConfigMap).DeepCopy()
		other.Data["run-b.json"] = "{}"
		require.NoError(t, cs.Tracker().Update(configMapsResource, other, "load"))
		return true, nil, apierrors.NewConflict(configMapsResource.GroupResource(), faultsConfigMap, nil)
	})

	reg, err := openFaultRegistry(ctx, st, "run-c")
	require.NoError(t, err)
	require.NoError(t, reg.add(registryEntry{FaultID: "s3-outage", Action: "scale"}))
	assert.True(t, conflicted)
	assert.Equal(t, []string{"run-a", "run-b", "run-c"}, registryKeys(t, st), "the retry keeps the key the other run wrote")
}

func TestRegistryRetriesALostCreate(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset()
	st := &stand{client: cs, namespace: "load"}
	// Another run creates the ConfigMap between our read and our create.
	raced := false
	cs.PrependReactor("create", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if raced {
			return false, nil, nil
		}
		raced = true
		require.NoError(t, cs.Tracker().Add(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: faultsConfigMap, Namespace: "load"},
			Data:       map[string]string{"run-b.json": "{}"},
		}))
		return true, nil, apierrors.NewAlreadyExists(configMapsResource.GroupResource(), faultsConfigMap)
	})

	reg, err := openFaultRegistry(ctx, st, "run-c")
	require.NoError(t, err)
	require.NoError(t, reg.add(registryEntry{FaultID: "s3-outage", Action: "scale"}))
	assert.True(t, raced)
	assert.Equal(t, []string{"run-b", "run-c"}, registryKeys(t, st), "the retry updates the ConfigMap the other run created")
}

func TestAFailedRevertRefusesTheStandAndKeepsTheEntry(t *testing.T) {
	st := fakeStand()
	addToxicsEntry(t, st, "dead-run", "s3-slow", "s3", "http://127.0.0.1:1")

	_, err := revertFaultsUnderLease(context.Background(), st, "")
	require.ErrorContains(t, err, "revert s3-slow (run dead-run)")
	assert.Equal(t, []string{"dead-run"}, registryKeys(t, st), "failed revert must keep the registry entry")
}

func TestOpenFaultRegistryRejectsMalformedJSONAndUnreadableConfigMap(t *testing.T) {
	ctx := context.Background()
	st := fakeStand()
	_, err := st.client.CoreV1().ConfigMaps(st.namespace).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: faultsConfigMap, Namespace: st.namespace},
		Data:       map[string]string{"bad.json": "{not-json"},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	_, err = openFaultRegistry(ctx, st, "bad")
	require.ErrorContains(t, err, "key bad.json")

	cs := fake.NewClientset()
	cs.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("apiserver down")
	})
	_, err = registeredRuns(ctx, &stand{client: cs, namespace: "load"})
	require.ErrorContains(t, err, faultsConfigMap)
}

func TestStaleRunSkipsFaultRevertAndRegistryWriteAfterTakeover(t *testing.T) {
	for _, tc := range []struct {
		name           string
		action         string
		expiredLease   bool
	}{
		{"scale_live_successor", "scale", false},
		{"scale_expired_successor", "scale", true},
		{"toxics_live_successor", "toxics", false},
		{"toxics_expired_successor", "toxics", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st := fakeStand()
			lockA, err := acquireStandLock(ctx, st, "t7")
			require.NoError(t, err)
			defer lockA.release()

			dir := t.TempDir()
			log, err := newFaultLog(filepath.Join(dir, "faults.jsonl"))
			require.NoError(t, err)
			t.Cleanup(func() { _ = log.Close() })
			regA, err := openFaultRegistry(ctx, st, "t7")
			require.NoError(t, err)

			// Simulate run-b (same test ID t7, different attempt) taking over
			// the Lease before run-a's fault finishes, recovering run-a's entry,
			// and registering its own fault under the same key t7.
			takeOver := func() {
				cur, err := st.client.CoordinationV1().Leases(st.namespace).Get(ctx, leaseName, metav1.GetOptions{})
				require.NoError(t, err)
				ts := time.Now()
				if tc.expiredLease {
					ts = ts.Add(-time.Hour)
				}
				cur.Spec = leaseSpec("t7/newattempt", ts, ts)
				_, err = st.client.CoordinationV1().Leases(st.namespace).Update(ctx, cur, metav1.UpdateOptions{})
				require.NoError(t, err)
				// Successor registers its own active fault under the same testid.
				regB, err := openFaultRegistry(ctx, st, "t7")
				require.NoError(t, err)
				require.NoError(t, regB.add(registryEntry{
					FaultID: "successor-fault", Action: "scale",
					Target: FaultTarget{Namespace: st.namespace, Kind: "statefulset", Name: "minio"}, PriorReplicas: 1,
				}))
			}

			var kube *fakeKube
			var toxi *fakeToxi
			var f FaultSpec
			if tc.action == "scale" {
				to := int32(0)
				f = validated(t, FaultSpec{
					Name: "s3-outage", At: duration(time.Minute), Action: "scale",
					Target: FaultTarget{Namespace: st.namespace, Kind: "statefulset", Name: "minio"},
					To:     &to, Duration: duration(15 * time.Minute),
				})
				kube = &fakeKube{replicas: map[string]int32{"load/minio": 1}}
				kube.onSetScale = func() {
					if len(kube.scaleLog) == 0 {
						takeOver()
					}
				}
			} else {
				f = validated(t, FaultSpec{
					Name: "s3-slow", At: duration(time.Minute), Action: "toxics",
					Target: FaultTarget{Proxy: "s3"},
					Toxics: []ToxicSpec{{Type: "latency", Attributes: map[string]any{"latency": 100}}},
					Duration: duration(10 * time.Minute),
				})
				toxi = newFakeToxi()
			}

			clock := newFakeClock()
			var fr *faultRunner
			if tc.action == "scale" {
				fr = newFaultRunner([]FaultSpec{f}, log, regA, kube, nil, clock)
			} else {
				fr = newFaultRunner([]FaultSpec{f}, log, regA, nil, &gatingToxi{
					fakeToxi: toxi,
					onCreate: takeOver,
				}, clock)
			}
			fr.standYieldReason = func() string { return lockA.otherHolderReason(true) }

			fr.start(ctx, clock.Now())
			fr.wait()

			if tc.action == "scale" {
				assert.Equal(t, []string{"load/minio=0"}, kube.scaleLog, "stale run must not revert scale after takeover")
			} else {
				assert.Empty(t, toxi.deleted, "stale run must not delete toxics after takeover")
			}
			regAfter, err := openFaultRegistry(ctx, st, "t7")
			require.NoError(t, err)
			var ids []string
			for _, e := range regAfter.entries() {
				ids = append(ids, e.FaultID)
			}
			assert.Contains(t, ids, "successor-fault", "stale run must not erase the successor's registry entry")
		})
	}

	t.Run("takeover during revert skips registry remove", func(t *testing.T) {
		ctx := context.Background()
		st := fakeStand()
		lockA, err := acquireStandLock(ctx, st, "t7")
		require.NoError(t, err)
		defer lockA.release()

		dir := t.TempDir()
		log, err := newFaultLog(filepath.Join(dir, "faults.jsonl"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = log.Close() })
		regA, err := openFaultRegistry(ctx, st, "t7")
		require.NoError(t, err)

		to := int32(0)
		f := validated(t, FaultSpec{
			Name: "s3-outage", At: duration(time.Minute), Action: "scale",
			Target: FaultTarget{Namespace: st.namespace, Kind: "statefulset", Name: "minio"},
			To:     &to, Duration: duration(15 * time.Minute),
		})
		kube := &fakeKube{replicas: map[string]int32{"load/minio": 1}}
		var calls int
		kube.onSetScale = func() {
			calls++
			if calls == 2 {
				// Takeover occurs DURING the revert SetScale call, after the
				// pre-revert check passed and before registry.remove runs.
				cur, err := st.client.CoordinationV1().Leases(st.namespace).Get(ctx, leaseName, metav1.GetOptions{})
				require.NoError(t, err)
				cur.Spec = leaseSpec("t7/newattempt", time.Now(), time.Now())
				_, err = st.client.CoordinationV1().Leases(st.namespace).Update(ctx, cur, metav1.UpdateOptions{})
				require.NoError(t, err)
				regB, err := openFaultRegistry(ctx, st, "t7")
				require.NoError(t, err)
				require.NoError(t, regB.add(registryEntry{
					FaultID: "successor-fault", Action: "scale",
					Target: FaultTarget{Namespace: st.namespace, Kind: "statefulset", Name: "minio"}, PriorReplicas: 1,
				}))
			}
		}

		clock := newFakeClock()
		fr := newFaultRunner([]FaultSpec{f}, log, regA, kube, nil, clock)
		fr.standYieldReason = func() string { return lockA.otherHolderReason(true) }
		fr.start(ctx, clock.Now())
		fr.wait()

		regAfter, err := openFaultRegistry(ctx, st, "t7")
		require.NoError(t, err)
		var ids []string
		for _, e := range regAfter.entries() {
			ids = append(ids, e.FaultID)
		}
		assert.Contains(t, ids, "successor-fault", "post-revert ownership check must preserve successor registry entry")
	})

	t.Run("revertStaleFaultsLocked aborts before mutating stand after takeover", func(t *testing.T) {
		ctx := context.Background()
		st := fakeStand()
		// Seed a StatefulSet scaled to 0 and a stale registry entry.
		zero := int32(0)
		_, err := st.client.AppsV1().StatefulSets(st.namespace).Create(ctx, &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "minio"},
			Spec:       appsv1.StatefulSetSpec{Replicas: &zero},
		}, metav1.CreateOptions{})
		require.NoError(t, err)

		reg, err := openFaultRegistry(ctx, st, "old-run")
		require.NoError(t, err)
		require.NoError(t, reg.add(registryEntry{
			FaultID: "s3-outage", Action: "scale",
			Target: FaultTarget{Namespace: st.namespace, Kind: "statefulset", Name: "minio"}, PriorReplicas: 1,
		}))

		lockA, err := acquireStandLock(ctx, st, "run-a")
		require.NoError(t, err)
		defer lockA.release()

		// Another runner takes over the Lease before revertStaleFaultsLocked runs.
		cur, err := st.client.CoordinationV1().Leases(st.namespace).Get(ctx, leaseName, metav1.GetOptions{})
		require.NoError(t, err)
		cur.Spec = leaseSpec("run-b/attempt2", time.Now(), time.Now())
		_, err = st.client.CoordinationV1().Leases(st.namespace).Update(ctx, cur, metav1.UpdateOptions{})
		require.NoError(t, err)

		reverted, err := revertStaleFaultsLocked(ctx, st, lockA, "")
		require.ErrorContains(t, err, "lost stand ownership")
		assert.Equal(t, 0, reverted)

		// Target must remain untouched and registry entry preserved for run-b.
		ss, err := st.client.AppsV1().StatefulSets(st.namespace).Get(ctx, "minio", metav1.GetOptions{})
		require.NoError(t, err)
		assert.Equal(t, int32(0), *ss.Spec.Replicas)
		regAfter, err := openFaultRegistry(ctx, st, "old-run")
		require.NoError(t, err)
		assert.Len(t, regAfter.entries(), 1)
	})
}

func TestFaultNamespaceValidationRejectsCrossNamespaceTargets(t *testing.T) {
	to := int32(0)
	scaleOther := validated(t, FaultSpec{
		Name: "s3-outage", At: duration(time.Minute), Action: "scale",
		Target:   FaultTarget{Namespace: "other", Kind: "statefulset", Name: "minio"},
		To:       &to,
		Duration: duration(15 * time.Minute),
	})
	deleteOther := validated(t, FaultSpec{
		Name: "kill-collector", At: duration(time.Minute), Action: "pod-delete",
		Target: FaultTarget{Namespace: "other", Pod: "collector-1"},
	})
	toxicsFault := validated(t, FaultSpec{
		Name: "s3-slow", At: duration(time.Minute), Action: "toxics",
		Target:   FaultTarget{Proxy: "s3"},
		Toxics:   []ToxicSpec{{Type: "latency", Attributes: map[string]any{"latency": 100}}},
		Duration: duration(10 * time.Minute),
	})

	require.ErrorContains(t, validateFaultNamespaces([]FaultSpec{scaleOther}, "load"), `target namespace "other" does not match stand namespace "load"`)
	require.ErrorContains(t, validateFaultNamespaces([]FaultSpec{deleteOther}, "load"), `target namespace "other" does not match stand namespace "load"`)
	require.NoError(t, validateFaultNamespaces([]FaultSpec{toxicsFault}, "load"))
	require.NoError(t, validateFaultNamespaces([]FaultSpec{scaleOther, deleteOther}, ""))

	t.Run("faultRunner refuses cross-namespace scale without calling kube or registry", func(t *testing.T) {
		kube := &fakeKube{replicas: map[string]int32{"other/minio": 1}}
		fr, clock, _ := testFaultRunner(t, []FaultSpec{scaleOther}, kube, nil)
		fr.start(context.Background(), clock.Now())
		fr.wait()

		require.ErrorContains(t, fr.err(), `target namespace "other" does not match stand namespace "load"`)
		assert.Empty(t, kube.scaleLog)
		assert.Empty(t, registryKeys(t, fr.registry.st))
	})

	t.Run("faultRunner refuses cross-namespace pod-delete without calling kube", func(t *testing.T) {
		kube := &fakeKube{}
		fr, clock, _ := testFaultRunner(t, []FaultSpec{deleteOther}, kube, nil)
		fr.start(context.Background(), clock.Now())
		fr.wait()

		require.ErrorContains(t, fr.err(), `target namespace "other" does not match stand namespace "load"`)
		assert.Empty(t, kube.deleted)
	})
}

func TestRevertStaleFaultsRejectsCrossNamespaceScaleAndKeepsEntry(t *testing.T) {
	ctx := context.Background()
	scaled, replicas := standWithScale(t, "other", "minio", 0)
	st := &stand{client: scaled.client, namespace: "load"}

	reg, err := openFaultRegistry(ctx, st, "dead-run")
	require.NoError(t, err)
	require.NoError(t, reg.add(registryEntry{
		FaultID: "s3-outage", Action: "scale",
		Target:        FaultTarget{Namespace: "other", Kind: "statefulset", Name: "minio"},
		PriorReplicas: 1,
	}))

	reverted, err := revertFaultsUnderLease(ctx, st, "")
	require.ErrorContains(t, err, `target namespace "other" does not match stand namespace "load"`)
	assert.Equal(t, 0, reverted)
	assert.Equal(t, int32(0), *replicas, "scale in another namespace must not be modified")
	assert.Equal(t, []string{"dead-run"}, registryKeys(t, st), "rejected entry must remain in the ConfigMap")
	regAfter, err := openFaultRegistry(ctx, st, "dead-run")
	require.NoError(t, err)
	require.Len(t, regAfter.entries(), 1)
	assert.Equal(t, "s3-outage", regAfter.entries()[0].FaultID)
}
