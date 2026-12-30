package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type hookStore struct {
	*mapStore
	onPut func(key string)
}

func (h hookStore) Put(ctx context.Context, key, file string) error {
	if h.onPut != nil {
		h.onPut(key)
	}
	return h.mapStore.Put(ctx, key, file)
}

// fakeVM serves VictoriaMetrics /api/v1/query and /api/v1/query_range for
// whole-run orchestration tests.
func fakeVM(t *testing.T, testid string, onRange func()) *vmClient {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/v1/query":
			q := req.URL.Query().Get("query")
			var result []map[string]any
			switch {
			case strings.Contains(q, "k6_workload_info") && strings.Contains(q, fmt.Sprintf("testid=%q", testid)):
				result = []map[string]any{
					{"metric": map[string]string{"knob": "PODS_PER_VU", "value": "1"}, "value": []any{float64(time.Now().Unix()), "1"}},
				}
			default:
				result = []map[string]any{
					{"metric": map[string]string{}, "value": []any{float64(time.Now().Unix()), "100"}},
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data":   map[string]any{"resultType": "vector", "result": result},
			})
		case "/api/v1/query_range":
			if onRange != nil {
				onRange()
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data":   map[string]any{"resultType": "matrix", "result": []any{}},
			})
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(srv.Close)
	return newVMClient(srv.URL)
}

func newWholeRunRunner(t *testing.T, store objectStore, vm *vmClient, k6 *k6Client, st *stand) *runner {
	t.Helper()
	specPath := writeSpec(t, `
run:
  name: t-whole
  testid: t-whole-1
endpoints:
  k6: http://127.0.0.1:6565
  vm: http://127.0.0.1:8429
  collector: http://127.0.0.1:8081
workload:
  PODS_PER_VU: "1"
ramp:
  levels: [10]
  confirm:
    timeout: 5s
  hold:
    min: 120ms
    max: 120ms
    sample: 30ms
    plateau:
      window: 60ms
      slopeTolerance: 0.05
      series:
        ingest-bytes: sum(rate(profiler_ingest_bytes_total[1m]))
pprof:
  points: []
  seconds: 1
  profiles: []
`)
	spec, err := LoadSpec(specPath)
	require.NoError(t, err)
	spec.Outputs = t.TempDir()
	spec.Pprof.Points = nil
	spec.Pprof.Profiles = nil

	art, err := newArtifacts(spec, specPath, time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	t.Cleanup(func() { _ = art.steps.Close() })
	if store != nil {
		art.sink = newArtifactSink(store, spec.Run.TestID, art.dir)
	}
	return &runner{
		spec:      spec,
		k6:        k6,
		vm:        vm,
		art:       art,
		stand:     st,
		baselines: map[string]float64{},
	}
}

func TestRunStopsCheckerBeforeLastStepUpload(t *testing.T) {
	fakeChecker(t, "1")
	var r *runner
	var runningAtPut []bool
	store := hookStore{
		mapStore: newMapStore(),
		onPut: func(string) {
			select {
			case <-r.checker.done:
				runningAtPut = append(runningAtPut, false)
			default:
				runningAtPut = append(runningAtPut, true)
			}
		},
	}
	k6, _ := k6Recorder(t)
	r = newWholeRunRunner(t, store, fakeVM(t, "t-whole-1", nil), k6, fakeStand())
	r.spec.Checker = []string{"-x"}

	res, err := r.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "invalid", res.Verdict)
	require.NotEmpty(t, runningAtPut)
	assert.NotContains(t, runningAtPut, true, "checker must stop before the last step is uploaded")
}

func TestEndHoldStopsCheckerBeforeWaitingForFaultReverts(t *testing.T) {
	for _, action := range []string{"scale", "toxics"} {
		t.Run(action, func(t *testing.T) {
			var reverted atomic.Bool
			revertGate := make(chan struct{})
			revertBlocked := make(chan struct{})
			var closeGateOnce sync.Once
			closeGate := func() { closeGateOnce.Do(func() { close(revertGate) }) }
			// Marker file written by the fault revert only after it starts;
			// the fake checker exits 1 if it sees the marker on SIGINT,
			// proving whether the checker stayed alive into the revert.
			marker := filepath.Join(t.TempDir(), "reverted")

			bin := filepath.Join(t.TempDir(), "checker")
			script := fmt.Sprintf("#!/bin/sh\ntrap 'if [ -f %q ]; then exit 1; fi; exit 0' INT\necho started\nwhile :; do sleep 0.02; done\n", marker)
			require.NoError(t, os.WriteFile(bin, []byte(script), 0o755))
			t.Setenv("RUNNER_CHECKER_BIN", bin)

			dir := t.TempDir()
			chk, err := startChecker(nil, "t-order", dir, nil)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				b, _ := os.ReadFile(filepath.Join(dir, "checker.log"))
				return len(b) > 0
			}, 3*time.Second, 10*time.Millisecond)

			log, err := newFaultLog(filepath.Join(dir, "faults.jsonl"))
			require.NoError(t, err)
			t.Cleanup(func() { _ = log.Close() })
			reg, err := openFaultRegistry(context.Background(), fakeStand(), "t-order")
			require.NoError(t, err)

			var kube kubeFaults
			var toxi toxiFaults
			var f FaultSpec
			started := make(chan struct{})
			if action == "scale" {
				to := int32(0)
				f = validated(t, FaultSpec{
					Name: "s3-outage", At: duration(time.Millisecond), Action: "scale",
					Target: FaultTarget{Namespace: "load", Kind: "statefulset", Name: "minio"},
					To:     &to, Duration: duration(time.Hour),
				})
				var calls int
				fk := &fakeKube{replicas: map[string]int32{"load/minio": 1}}
				fk.onSetScale = func() {
					calls++
					if calls == 1 {
						close(started)
						return
					}
					// Slow revert: waits behind revertGate so endHold must
					// stop the checker before waiting on reverts, and must
					// remain blocked until the revert completes.
					close(revertBlocked)
					<-revertGate
					_ = os.WriteFile(marker, []byte("1"), 0o644)
					reverted.Store(true)
				}
				kube = fk
			} else {
				f = validated(t, FaultSpec{
					Name: "s3-slow", At: duration(time.Millisecond), Action: "toxics",
					Target:   FaultTarget{Proxy: "s3"},
					Toxics:   []ToxicSpec{{Type: "latency", Attributes: map[string]any{"latency": 100}}},
					Duration: duration(time.Hour),
				})
				toxi = &gatingToxi{
					fakeToxi: newFakeToxi(),
					onCreate: func() { close(started) },
					onDelete: func() {
						close(revertBlocked)
						<-revertGate
						_ = os.WriteFile(marker, []byte("1"), 0o644)
						reverted.Store(true)
					},
				}
			}

			fr := newFaultRunner([]FaultSpec{f}, log, reg, kube, toxi, realClock{})
			faultCtx, faultStop := context.WithCancel(context.Background())
			t.Cleanup(func() {
				faultStop()
				closeGate()
				fr.wait()
			})
			fr.start(faultCtx, time.Now())
			<-started

			r := &runner{faults: fr, faultCtx: faultCtx, faultStop: faultStop, checker: chk}
			res := runResult{Verdict: "completed"}
			endHoldDone := make(chan struct{})
			go func() {
				defer close(endHoldDone)
				r.endHold(&res)
			}()

			// Keep revertGate closed while waiting for the checker to exit:
			// this fails if endHold waits for reverts before stopping the
			// checker, and keeps the revert blocked so we can verify endHold
			// does not return early.
			select {
			case <-chk.done:
			case <-time.After(3 * time.Second):
				require.FailNow(t, "checker did not stop while fault revert was blocked")
			}
			select {
			case <-revertBlocked:
			case <-time.After(3 * time.Second):
				require.FailNow(t, "fault revert did not start after endHold cancelled faultCtx")
			}
			select {
			case <-endHoldDone:
				require.FailNow(t, "endHold returned before fault revert completed")
			case <-time.After(50 * time.Millisecond):
			}

			closeGate()
			select {
			case <-endHoldDone:
			case <-time.After(3 * time.Second):
				require.FailNow(t, "endHold did not return after fault revert completed")
			}

			assert.True(t, reverted.Load(), "endHold must wait for active fault reverts to complete")
			assert.Equal(t, "completed", res.Verdict, "checker must not observe the revert window")
			assert.Empty(t, res.InvalidReasons)
		})
	}
}

type gatingToxi struct {
	*fakeToxi
	onCreate func()
	onDelete func()
}

func (g *gatingToxi) CreateToxic(ctx context.Context, proxy, name, typ string, attrs map[string]any) error {
	err := g.fakeToxi.CreateToxic(ctx, proxy, name, typ, attrs)
	if g.onCreate != nil {
		g.onCreate()
	}
	return err
}

func (g *gatingToxi) DeleteToxic(ctx context.Context, proxy, name string) error {
	if g.onDelete != nil {
		g.onDelete()
	}
	return g.fakeToxi.DeleteToxic(ctx, proxy, name)
}

func TestRunEndsHoldEarlyOnEarlyCheckerExitWithoutDuplicateReasons(t *testing.T) {
	for _, code := range []string{"0", "2"} {
		t.Run("exit_"+code, func(t *testing.T) {
			bin := filepath.Join(t.TempDir(), "checker")
			require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\necho bad\nexit "+code+"\n"), 0o755))
			t.Setenv("RUNNER_CHECKER_BIN", bin)

			k6, _ := k6Recorder(t)
			r := newWholeRunRunner(t, newMapStore(), fakeVM(t, "t-whole-1", nil), k6, fakeStand())
			r.spec.Ramp.Hold.Min = duration(10 * time.Second)
			r.spec.Ramp.Hold.Max = duration(10 * time.Second)
			// Long sample interval: proves early checker exit wakes holdStep
			// immediately on checker.done instead of waiting for the next tick.
			r.spec.Ramp.Hold.Sample = duration(10 * time.Second)
			r.spec.Checker = []string{"-x"}

			start := time.Now()
			res, err := r.Run(context.Background())
			elapsed := time.Since(start)
			require.NoError(t, err)
			assert.Less(t, elapsed, 3*time.Second, "hold must end immediately on early checker exit")
			assert.Equal(t, "invalid", res.Verdict)
			require.NotNil(t, res.Checker)
			assert.True(t, res.Checker.ExitedEarly)
			require.Len(t, res.InvalidReasons, 1, "early checker reason must not be duplicated")
			assert.Contains(t, res.InvalidReasons[0], "exited "+code+" before the hold ended")
		})
	}
}

func TestRunDoesNotScaleNextLevelAfterEarlyCheckerExit(t *testing.T) {
	trigger := filepath.Join(t.TempDir(), "exit-checker")
	bin := filepath.Join(t.TempDir(), "checker")
	script := fmt.Sprintf("#!/bin/sh\ntrap 'exit 0' INT\nwhile [ ! -f %q ]; do sleep 0.01; done\nexit 2\n", trigger)
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o755))
	t.Setenv("RUNNER_CHECKER_BIN", bin)

	var r *runner
	var exitOnce sync.Once
	store := hookStore{
		mapStore: newMapStore(),
		onPut: func(string) {
			// Force the checker to exit while step 1's artifact upload runs,
			// before the ramp loop advances to level 20.
			exitOnce.Do(func() {
				require.NoError(t, os.WriteFile(trigger, []byte("1"), 0o644))
				select {
				case <-r.checker.done:
				case <-time.After(3 * time.Second):
					t.Errorf("checker did not exit after trigger")
				}
			})
		},
	}

	k6, requests := k6Recorder(t)
	r = newWholeRunRunner(t, store, fakeVM(t, "t-whole-1", nil), k6, fakeStand())
	r.spec.Ramp.Levels = []int{10, 20}
	r.spec.Checker = []string{"-x"}

	res, err := r.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "invalid", res.Verdict)
	assert.Equal(t, 1, res.Steps, "must not record a step for the skipped next level")
	require.NotNil(t, res.Checker)
	assert.True(t, res.Checker.ExitedEarly)
	require.Len(t, res.InvalidReasons, 1)
	assert.Contains(t, res.InvalidReasons[0], "exited 2 before the hold ended")

	var sawLevel10, sawLevel20 bool
	for _, req := range *requests {
		if strings.Contains(req, `"vus":10`) {
			sawLevel10 = true
		}
		if strings.Contains(req, `"vus":20`) {
			sawLevel20 = true
		}
	}
	assert.True(t, sawLevel10, "first ramp level must have run")
	assert.False(t, sawLevel20, "must not scale k6 up to the next VU level after early checker exit")
}

func TestRunAbortsConfirmLevelOnEarlyCheckerExit(t *testing.T) {
	trigger := filepath.Join(t.TempDir(), "exit-checker")
	bin := filepath.Join(t.TempDir(), "checker")
	script := fmt.Sprintf("#!/bin/sh\ntrap 'exit 0' INT\nwhile [ ! -f %q ]; do sleep 0.01; done\nexit 2\n", trigger)
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o755))
	t.Setenv("RUNNER_CHECKER_BIN", bin)

	var vusQueries atomic.Int32
	vmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/v1/query":
			q := req.URL.Query().Get("query")
			var result []map[string]any
			switch {
			case strings.Contains(q, "k6_workload_info"):
				result = []map[string]any{
					{"metric": map[string]string{"knob": "PODS_PER_VU", "value": "1"}, "value": []any{float64(time.Now().Unix()), "1"}},
				}
			case strings.Contains(q, "k6_vus"):
				// Return 1 VU so preflight sees the series, while confirmLevel(10)
				// stays waiting. Trigger the checker exit on the first confirmLevel
				// poll (query #2, after preflight's query #1).
				if vusQueries.Add(1) == 2 {
					_ = os.WriteFile(trigger, []byte("1"), 0o644)
				}
				result = []map[string]any{
					{"metric": map[string]string{}, "value": []any{float64(time.Now().Unix()), "1"}},
				}
			default:
				result = []map[string]any{
					{"metric": map[string]string{}, "value": []any{float64(time.Now().Unix()), "100"}},
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data":   map[string]any{"resultType": "vector", "result": result},
			})
		case "/api/v1/query_range":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data":   map[string]any{"resultType": "matrix", "result": []any{}},
			})
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(vmSrv.Close)

	k6, _ := k6Recorder(t)
	r := newWholeRunRunner(t, newMapStore(), newVMClient(vmSrv.URL), k6, fakeStand())
	r.spec.Ramp.Confirm.Timeout = duration(10 * time.Second)
	r.spec.Ramp.Hold.Sample = duration(10 * time.Second)
	r.spec.Checker = []string{"-x"}

	start := time.Now()
	res, err := r.Run(context.Background())
	elapsed := time.Since(start)
	require.NoError(t, err)
	assert.Less(t, elapsed, 3*time.Second, "confirmLevel must abort immediately on early checker exit")
	assert.Equal(t, "invalid", res.Verdict)
	require.NotNil(t, res.Checker)
	assert.True(t, res.Checker.ExitedEarly)
	require.Len(t, res.InvalidReasons, 1)
	assert.Contains(t, res.InvalidReasons[0], "exited 2 before the hold ended")
	assert.NotContains(t, res.InvalidReasons[0], "confirm-timeout")
}

func TestRunDoesNotDuplicateFaultErrorInInvalidReasons(t *testing.T) {
	k6, _ := k6Recorder(t)
	r := newWholeRunRunner(t, newMapStore(), fakeVM(t, "t-whole-1", nil), k6, fakeStand())
	r.spec.Ramp.Hold.Min = duration(3 * time.Second)
	r.spec.Ramp.Hold.Max = duration(3 * time.Second)
	r.spec.Ramp.Hold.Sample = duration(40 * time.Millisecond)
	r.spec.Faults = []FaultSpec{validated(t, FaultSpec{
		Name: "kill", At: duration(10 * time.Millisecond), Action: "pod-delete",
		Target: FaultTarget{Namespace: "load", Pod: "absent"},
	})}

	res, err := r.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "invalid", res.Verdict)
	require.Len(t, res.InvalidReasons, 1, "failed fault during hold must appear once in invalidReasons")
	assert.Contains(t, res.InvalidReasons[0], "fault kill")
}

func TestRunInterruptedDuringSeriesExportWritesNoVerdict(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	k6, _ := k6Recorder(t)
	r := newWholeRunRunner(t, newMapStore(), fakeVM(t, "t-whole-1", cancel), k6, fakeStand())

	_, err := r.Run(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.NoFileExists(t, filepath.Join(r.art.dir, "result.json"))
	assert.Equal(t, 1, runExitCode(runResult{Verdict: "completed"}, err, nil))
}

func TestRunBoundExpiryNamesSpecLimit(t *testing.T) {
	st := fakeStand()
	k6, _ := k6Recorder(t)
	r := newWholeRunRunner(t, newMapStore(), fakeVM(t, "t-whole-1", nil), k6, st)
	r.spec.Ramp.Hold.Min = duration(5 * time.Second)
	r.spec.Ramp.Hold.Max = duration(5 * time.Second)
	r.spec.Ramp.Hold.Sample = duration(40 * time.Millisecond)

	bound := 150 * time.Millisecond
	ctx, cancel := context.WithTimeoutCause(context.Background(), bound,
		fmt.Errorf("the %s limit computed from ramp.levels, ramp.confirm.timeout, ramp.hold.max, and pprof in the spec ran out", bound))
	defer cancel()

	_, err := r.Run(ctx)
	require.Error(t, err)
	assert.ErrorContains(t, err, "the 150ms limit computed from ramp.levels")
	assert.NoFileExists(t, filepath.Join(r.art.dir, "result.json"))
}

func TestRunStoppedByLeaseTakeoverWritesNoVerdict(t *testing.T) {
	orig := leaseRenewInterval
	leaseRenewInterval = 25 * time.Millisecond
	t.Cleanup(func() { leaseRenewInterval = orig })

	st := fakeStand()
	k6, _ := k6Recorder(t)
	r := newWholeRunRunner(t, newMapStore(), fakeVM(t, "t-whole-1", nil), k6, st)
	r.spec.Ramp.Hold.Min = duration(5 * time.Second)
	r.spec.Ramp.Hold.Max = duration(5 * time.Second)
	r.spec.Ramp.Hold.Sample = duration(30 * time.Millisecond)

	// Take over the Lease once the run has acquired it.
	go func() {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			cur, err := st.client.CoordinationV1().Leases(st.namespace).Get(context.Background(), leaseName, metav1.GetOptions{})
			if err == nil && cur.Spec.HolderIdentity != nil && *cur.Spec.HolderIdentity != "successor/9999" {
				cur.Spec = leaseSpec("successor/9999", time.Now(), time.Now())
				_, _ = st.client.CoordinationV1().Leases(st.namespace).Update(context.Background(), cur, metav1.UpdateOptions{})
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	_, err := r.Run(context.Background())
	require.ErrorIs(t, err, errLeaseTaken)
	assert.ErrorContains(t, err, "successor/9999")
	assert.NoFileExists(t, filepath.Join(r.art.dir, "result.json"))
}

func TestRunRefusesMismatchedImageBeforeDrivingK6(t *testing.T) {
	st := fakeStand()
	_, err := st.client.CoreV1().Pods(st.namespace).Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "profiler-backend-collector-0", Namespace: st.namespace},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:    "collector",
			Image:   "profiler-backend:dev",
			ImageID: "docker://profiler-backend@sha256:actualdigest",
			State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	t.Run("mismatch refuses before k6 and releases lease", func(t *testing.T) {
		k6, requests := k6Recorder(t)
		r := newWholeRunRunner(t, nil, fakeVM(t, "t-whole-1", nil), k6, st)
		r.spec.Images = map[string]string{"backend": "profiler-backend@sha256:expecteddigest"}

		_, err := r.Run(context.Background())
		require.ErrorContains(t, err, "images.backend pins")
		assert.Empty(t, *requests, "k6 must not be called when a pinned image mismatches")
		assert.FileExists(t, filepath.Join(r.art.dir, "images.json"))
		holder, err := st.liveHolder(context.Background())
		require.NoError(t, err)
		assert.Empty(t, holder, "lease must be released after image mismatch")
	})

	t.Run("matching digest proceeds to drive k6", func(t *testing.T) {
		k6, requests := k6Recorder(t)
		r := newWholeRunRunner(t, nil, fakeVM(t, "t-whole-1", nil), k6, st)
		r.spec.Images = map[string]string{"backend": "profiler-backend@sha256:actualdigest"}

		res, err := r.Run(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "completed", res.Verdict)
		assert.NotEmpty(t, *requests)
	})
}

func TestFormatRunSummaryIncludesInvalidReasons(t *testing.T) {
	got := formatRunSummary("t4-soak", runResult{
		Verdict:        "invalid",
		InvalidReasons: []string{"checker: an invariant broke during the run (see checker.log)", "fault: revert failed"},
	})
	assert.Equal(t, "runner: t4-soak — verdict invalid: checker: an invariant broke during the run (see checker.log); fault: revert failed", got)

	assert.Equal(t, "runner: t2-bytes — verdict completed", formatRunSummary("t2-bytes", runResult{Verdict: "completed"}))
	assert.Equal(t, "runner: t2-bytes — verdict saturated, ceiling 40 VUs (saturated at 80: [ingest-paused])",
		formatRunSummary("t2-bytes", runResult{Verdict: "saturated", CeilingLevel: 40, SaturatedLevel: 80, FiringDetectors: []string{"ingest-paused"}}))
	assert.Equal(t, 1, runExitCode(runResult{Verdict: "completed"}, errors.New("boom"), nil))
}

func TestRunAbortStopsCheckerBeforeScalingFleetToZero(t *testing.T) {
	fakeChecker(t, "0")
	var r *runner
	var checkerStoppedAtScaleZero atomic.Bool
	var sawScaleZero atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		buf := make([]byte, 1024)
		n, _ := req.Body.Read(buf)
		if strings.Contains(string(buf[:n]), `"vus":0`) {
			sawScaleZero.Store(true)
			if r != nil && r.checker != nil {
				select {
				case <-r.checker.done:
					checkerStoppedAtScaleZero.Store(true)
				default:
				}
			}
		}
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	r = newWholeRunRunner(t, newMapStore(), fakeVM(t, "t-whole-1", nil), newK6Client(srv.URL), fakeStand())
	r.spec.Ramp.Hold.Min = duration(5 * time.Second)
	r.spec.Ramp.Hold.Max = duration(5 * time.Second)
	r.spec.Ramp.Hold.Sample = duration(40 * time.Millisecond)
	r.spec.Checker = []string{"-x"}

	go func() {
		time.Sleep(120 * time.Millisecond)
		cancel()
	}()

	_, err := r.Run(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, sawScaleZero.Load(), "aborted run must still scale k6 to 0")
	assert.True(t, checkerStoppedAtScaleZero.Load(), "endHold must stop checker before leaveFleet scales k6 to 0")
}

func TestRunRejectsCrossNamespaceFaultBeforeAcquiringLease(t *testing.T) {
	st := fakeStand()
	k6, requests := k6Recorder(t)
	r := newWholeRunRunner(t, nil, fakeVM(t, "t-whole-1", nil), k6, st)
	to := int32(0)
	r.spec.Faults = []FaultSpec{validated(t, FaultSpec{
		Name: "s3-outage", At: duration(time.Minute), Action: "scale",
		Target:   FaultTarget{Namespace: "other", Kind: "statefulset", Name: "minio"},
		To:       &to,
		Duration: duration(10 * time.Minute),
	})}

	_, err := r.Run(context.Background())
	require.ErrorContains(t, err, `target namespace "other" does not match stand namespace "load"`)
	assert.Empty(t, *requests, "k6 must not be called when fault namespace validation fails")
	holder, err := st.liveHolder(context.Background())
	require.NoError(t, err)
	assert.Empty(t, holder, "lease must not be acquired when fault namespace validation fails")
}
