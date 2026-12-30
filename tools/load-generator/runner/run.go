package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// stepRecord is one steps.jsonl line (doc/run-orchestration.md).
type stepRecord struct {
	Level       int        `json:"level"`
	StartedAt   time.Time  `json:"startedAt"`
	ConfirmedAt *time.Time `json:"confirmedAt,omitempty"`
	// HoldStartedAt anchors the fault schedule: every faults[].at offset
	// counts from it (doc/run-orchestration.md, "Fault injection").
	HoldStartedAt *time.Time         `json:"holdStartedAt,omitempty"`
	EndedAt       time.Time          `json:"endedAt"`
	Verdict       string             `json:"verdict"` // ok | saturated | invalid
	Reasons       []string           `json:"reasons,omitempty"`
	Plateau       bool               `json:"plateau"`
	Measurement   map[string]float64 `json:"measurements"`
	Generator     *generatorRecord   `json:"generator,omitempty"`
	// Pprof marks the re-hold steps that exist only to capture profiles.
	Pprof string `json:"pprof,omitempty"`
}

type generatorRecord struct {
	CPUCores float64 `json:"cpuCores"`
	CPUShare float64 `json:"cpuShare"`
	Valid    bool    `json:"valid"`
}

// runResult is result.json.
type runResult struct {
	Name            string          `json:"name"`
	TestID          string          `json:"testid"`
	StartedAt       time.Time       `json:"startedAt"`
	EndedAt         time.Time       `json:"endedAt"`
	Verdict         string          `json:"verdict"` // completed | saturated | invalid
	CeilingLevel    int             `json:"ceilingLevel,omitempty"`
	SaturatedLevel  int             `json:"saturatedLevel,omitempty"`
	FiringDetectors []string        `json:"firingDetectors,omitempty"`
	InvalidReasons  []string        `json:"invalidReasons,omitempty"`
	Steps           int             `json:"steps"`
	Checker         *checkerOutcome `json:"checker,omitempty"`
}

type runner struct {
	spec *Spec
	k6   *k6Client
	vm   *vmClient
	art  *artifacts
	// stand holds the lock, the fault registry, and the pods of the run.
	stand *stand
	// checker is the supervised invariant checker; nil without a checker
	// block in the spec.
	checker *supervisedChecker
	// holdEnded is set once endHold has stopped the faults and the checker.
	holdEnded bool

	// faults executes the spec's injection schedule during the hold; nil on
	// fault-free runs. faultCtx ends the schedule when the hold is over
	// (reverts still run to completion on a detached context).
	faults    *faultRunner
	faultCtx  context.Context
	faultStop context.CancelFunc

	// baselines holds the first-ok-step mean per baseline-ratio detector.
	baselines map[string]float64
	startedAt time.Time
}

// namedQueries is every series the run samples and archives.
func (r *runner) namedQueries() map[string]string {
	qs := map[string]string{}
	for name, q := range r.spec.Ramp.Hold.Plateau.Series {
		qs[name] = q
	}
	if ing := r.spec.Ramp.Confirm.Ingest; ing.BytesPerVU > 0 {
		qs["ingest-confirm"] = ing.Query
	}
	for _, d := range r.spec.Detectors {
		qs[d.Name] = d.Query
	}
	for name, q := range r.spec.Context {
		qs[name] = q
	}
	if g := r.spec.Guard.GeneratorCPU; g.Query != "" {
		qs["generator-cpu"] = g.Query
	}
	return qs
}

func (r *runner) vusQuery() string {
	return fmt.Sprintf("max(k6_vus{testid=%q})", r.spec.Run.TestID)
}

func (r *runner) connectionsQuery() string {
	if q := r.spec.Ramp.Confirm.ConnectionsQuery; q != "" {
		return q
	}
	return "sum(profiler_ingest_active_connections)"
}

// preflight verifies the endpoints and the stale-deployment guards: the k6
// deployment must already emit k6_vus under this run's testid, and its
// workload fingerprint must equal the spec's frozen workload block
// (doc/run-orchestration.md, "Workload wiring").
func (r *runner) preflight(ctx context.Context) error {
	if _, err := r.k6.Status(ctx); err != nil {
		return fmt.Errorf("k6 REST API: %w", err)
	}
	deadline := time.Now().Add(r.spec.Ramp.Confirm.Timeout.std())
	vusSeen := false
	var lastErr error
	for {
		if !vusSeen {
			_, seen, err := r.vm.Instant(ctx, r.vusQuery())
			if err != nil {
				return fmt.Errorf("VictoriaMetrics: %w", err)
			}
			vusSeen = seen
			lastErr = fmt.Errorf("no k6_vus series with testid=%q — the k6 deployment's TESTID does not match the spec (stale deployment?)",
				r.spec.Run.TestID)
		}
		if vusSeen {
			if len(r.spec.Workload) == 0 {
				return fmt.Errorf("spec.workload is empty — the workload block is a complete freeze and is required")
			}
			fp, err := r.fetchFingerprint(ctx)
			if err != nil {
				return fmt.Errorf("VictoriaMetrics: %w", err)
			}
			incomplete, err := verifyWorkload(r.spec.Workload, fp)
			if err == nil {
				return nil
			}
			if !incomplete {
				return err // hard mismatch: waiting will not fix it
			}
			lastErr = err // knobs not exported yet: remote write lags
		}
		if time.Now().After(deadline) {
			return lastErr
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

// errCheckerExited indicates that the supervised checker exited while waiting
// to confirm a ramp level.
var errCheckerExited = errors.New("checker exited early")

// confirmLevel waits until k6 reports the target VUs and, for T3, until the
// collector holds the expected connection count. If checkerDone closes before
// confirmation finishes, it returns errCheckerExited.
func (r *runner) confirmLevel(ctx context.Context, level int, checkerDone <-chan struct{}) error {
	deadline := time.Now().Add(r.spec.Ramp.Confirm.Timeout.std())
	wantConns := float64(level * r.spec.Ramp.Confirm.ConnectionsPerVU)
	for {
		select {
		case <-checkerDone:
			return errCheckerExited
		default:
		}
		vus, seen, err := r.vm.Instant(ctx, r.vusQuery())
		if err != nil {
			return err
		}
		ok := seen && vus >= float64(level)
		if ok && wantConns > 0 {
			conns, seenConns, err := r.vm.Instant(ctx, r.connectionsQuery())
			if err != nil {
				return err
			}
			ok = seenConns && conns >= wantConns
		}
		select {
		case <-checkerDone:
			return errCheckerExited
		default:
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			if wantConns > 0 {
				return fmt.Errorf("level %d not confirmed within %s (vus=%.0f, want connections >= %.0f)",
					level, r.spec.Ramp.Confirm.Timeout.std(), vus, wantConns)
			}
			return fmt.Errorf("level %d not confirmed within %s (vus=%.0f)",
				level, r.spec.Ramp.Confirm.Timeout.std(), vus)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-checkerDone:
			return errCheckerExited
		case <-time.After(r.spec.Ramp.Hold.Sample.std()):
		}
	}
}

// holdStep samples every named series until the plateau criterion, a
// detector, the guard, or hold.max ends the hold.
func (r *runner) holdStep(ctx context.Context, level int) (stepRecord, error) {
	spec := r.spec
	rec := stepRecord{Level: level, StartedAt: time.Now(), Verdict: "ok", Measurement: map[string]float64{}}

	var checkerDone <-chan struct{}
	if r.checker != nil {
		checkerDone = r.checker.done
	}

	if err := r.k6.ScaleVUs(ctx, level); err != nil {
		return rec, err
	}
	if err := r.confirmLevel(ctx, level, checkerDone); err != nil {
		rec.EndedAt = time.Now()
		rec.Verdict = "invalid"
		if errors.Is(err, errCheckerExited) {
			if out := r.checker.pollEarly(); out != nil {
				if reason := out.invalidReason(); reason != "" {
					rec.Reasons = append(rec.Reasons, reason)
				}
			}
		} else {
			rec.Reasons = append(rec.Reasons, "confirm-timeout: "+err.Error())
		}
		return rec, nil
	}
	now := time.Now()
	rec.ConfirmedAt = &now

	queries := r.namedQueries()
	points := map[string][]Point{}
	holdStart := time.Now()
	rec.HoldStartedAt = &holdStart
	plateauW := spec.Ramp.Hold.Plateau.Window.std()
	tol := spec.Ramp.Hold.Plateau.SlopeTolerance
	ingestChecked := false
	if r.faults != nil {
		r.faults.start(r.faultCtx, holdStart)
	}

	for {
		select {
		case <-ctx.Done():
			return rec, ctx.Err()
		case <-checkerDone:
			rec.EndedAt = time.Now()
			rec.Verdict = "invalid"
			if out := r.checker.pollEarly(); out != nil {
				if reason := out.invalidReason(); reason != "" {
					rec.Reasons = append(rec.Reasons, reason)
				}
			}
			r.finishMeasurements(&rec, points, plateauW)
			return rec, nil
		case <-time.After(spec.Ramp.Hold.Sample.std()):
		}
		at := time.Now()
		for name, q := range queries {
			v, seen, err := r.vm.Instant(ctx, q)
			if err != nil {
				rec.EndedAt = time.Now()
				rec.Verdict = "invalid"
				rec.Reasons = append(rec.Reasons, fmt.Sprintf("query %s: %v", name, err))
				return rec, nil
			}
			if seen {
				points[name] = append(points[name], Point{At: at, Value: v})
			}
		}

		// Actual-vs-declared load check, once per hold, over the first full
		// plateau window after confirm: a run whose measured ingest does not
		// match the spec would describe a load the spec does not
		// (doc/run-orchestration.md, "Workload wiring").
		if ing := spec.Ramp.Confirm.Ingest; ing.BytesPerVU > 0 && !ingestChecked &&
			at.Sub(*rec.ConfirmedAt) >= plateauW {
			ingestChecked = true
			if err := checkIngest(level, ing.BytesPerVU, ing.Tolerance,
				meanOf(points["ingest-confirm"], plateauW)); err != nil {
				rec.EndedAt = time.Now()
				rec.Verdict = "invalid"
				rec.Reasons = append(rec.Reasons, err.Error())
				r.finishMeasurements(&rec, points, plateauW)
				return rec, nil
			}
		}

		// Generator guard first: past it the numbers measure the generator.
		if g := spec.Guard.GeneratorCPU; g.Query != "" && g.LimitCores > 0 {
			cores := meanOf(points["generator-cpu"], plateauW)
			share := cores / g.LimitCores
			rec.Generator = &generatorRecord{CPUCores: cores, CPUShare: share, Valid: share <= g.MaxShare}
			if !rec.Generator.Valid {
				rec.EndedAt = time.Now()
				rec.Verdict = "invalid"
				rec.Reasons = append(rec.Reasons,
					fmt.Sprintf("generator-cpu: %.2f cores is %.0f%% of the %.1f-core limit (max %.0f%%)",
						cores, share*100, g.LimitCores, g.MaxShare*100))
				r.finishMeasurements(&rec, points, plateauW)
				return rec, nil
			}
		}

		// A failed injection or revert invalidates the run: a fault run whose
		// faults misfired proves nothing.
		if r.faults != nil {
			if err := r.faults.err(); err != nil {
				rec.EndedAt = time.Now()
				rec.Verdict = "invalid"
				rec.Reasons = append(rec.Reasons, "fault: "+err.Error())
				r.finishMeasurements(&rec, points, plateauW)
				return rec, nil
			}
		}

		// A supervised checker that exited early leaves the rest of the hold
		// unchecked, so end the step immediately instead of running out a long
		// soak.
		if r.checker != nil {
			if out := r.checker.pollEarly(); out != nil {
				rec.EndedAt = time.Now()
				rec.Verdict = "invalid"
				if reason := out.invalidReason(); reason != "" {
					rec.Reasons = append(rec.Reasons, reason)
				}
				r.finishMeasurements(&rec, points, plateauW)
				return rec, nil
			}
		}

		for _, d := range spec.Detectors {
			pts := afterGrace(points[d.Name], holdStart, d.Grace.std())
			if r.faults != nil {
				// Samples inside an expected window of a same-named signal are
				// excluded; the checker's subject-scoped allowances stay the
				// authoritative judge (doc/run-orchestration.md).
				pts = excludeFaultWindows(pts, d.Name, r.faults)
			}
			if detectorFires(d, pts, plateauW, tol, r.baselines[d.Name]) {
				rec.Verdict = "saturated"
				rec.Reasons = append(rec.Reasons, d.Name)
			}
		}
		if rec.Verdict == "saturated" {
			rec.EndedAt = time.Now()
			r.finishMeasurements(&rec, points, plateauW)
			return rec, nil
		}

		held := time.Since(holdStart)
		if held >= spec.Ramp.Hold.Min.std() {
			flat := true
			for name := range spec.Ramp.Hold.Plateau.Series {
				if !isFlat(points[name], plateauW, tol) {
					flat = false
					break
				}
			}
			if flat {
				rec.Plateau = true
				rec.EndedAt = time.Now()
				r.finishMeasurements(&rec, points, plateauW)
				return rec, nil
			}
		}
		if held >= spec.Ramp.Hold.Max.std() {
			// Not a saturation signal: the plateau tolerance may be too
			// tight. Recorded as ok with plateau=false.
			rec.EndedAt = time.Now()
			r.finishMeasurements(&rec, points, plateauW)
			return rec, nil
		}
	}
}

// finishMeasurements stores the last-window means the report quotes, and the
// baselines after the first ok step.
func (r *runner) finishMeasurements(rec *stepRecord, points map[string][]Point, plateauW time.Duration) {
	for name, ps := range points {
		rec.Measurement[name] = meanOf(ps, plateauW)
	}
	if rec.Verdict == "ok" && len(r.baselines) == 0 {
		for _, d := range r.spec.Detectors {
			if d.Kind == "baseline-ratio" {
				r.baselines[d.Name] = meanOf(points[d.Name], plateauW)
			}
		}
	}
}

// capturePoint re-holds at a share of the ceiling and captures the profiles.
func (r *runner) capturePoint(ctx context.Context, ceiling int, point float64) (stepRecord, error) {
	level := int(math.Max(1, math.Round(float64(ceiling)*point)))
	rec := stepRecord{Level: level, StartedAt: time.Now(), Verdict: "ok",
		Measurement: map[string]float64{}, Pprof: fmt.Sprintf("%.0f%%", point*100)}

	if err := r.k6.ScaleVUs(ctx, level); err != nil {
		return rec, err
	}
	if err := r.confirmLevel(ctx, level, nil); err != nil {
		rec.Verdict = "invalid"
		rec.Reasons = append(rec.Reasons, "confirm-timeout: "+err.Error())
		rec.EndedAt = time.Now()
		return rec, nil
	}
	now := time.Now()
	rec.ConfirmedAt = &now

	// Let the level settle before profiling (doc/run-orchestration.md).
	select {
	case <-ctx.Done():
		return rec, ctx.Err()
	case <-time.After(r.spec.profilingSettle()):
	}
	for _, profile := range r.spec.Pprof.Profiles {
		path, err := capturePprof(ctx, r.spec.Endpoints.Collector, r.art.pprofDir(),
			profile, r.spec.Pprof.Seconds, point)
		if err != nil {
			rec.Verdict = "invalid"
			rec.Reasons = append(rec.Reasons, fmt.Sprintf("pprof %s: %v", profile, err))
			rec.EndedAt = time.Now()
			return rec, nil
		}
		fmt.Printf("runner: captured %s\n", path)
	}
	rec.EndedAt = time.Now()
	return rec, nil
}

// setupFaults wires the fault layer when the spec schedules injections:
// event log in the artifacts, durable registry in the stand, drivers per
// the actions used.
func (r *runner) setupFaults(ctx context.Context, lock *standLock) (func(), error) {
	if r.stand != nil {
		if err := validateFaultNamespaces(r.spec.Faults, r.stand.namespace); err != nil {
			return nil, err
		}
	}
	needsKube, needsToxi := false, false
	for _, f := range r.spec.Faults {
		switch f.Action {
		case "pod-delete", "scale":
			needsKube = true
		case "toxics":
			needsToxi = true
		}
	}
	log, err := newFaultLog(filepath.Join(r.art.dir, "faults.jsonl"))
	if err != nil {
		return nil, err
	}
	reg, err := openFaultRegistry(ctx, r.stand, r.spec.Run.TestID)
	if err != nil {
		return nil, err
	}
	var kube kubeFaults
	if needsKube {
		kube = &kubeClient{client: r.stand.client}
	}
	var toxi toxiFaults
	if needsToxi {
		toxi = newToxiClient(r.spec.Endpoints.Toxiproxy)
	}
	r.faults = newFaultRunner(r.spec.Faults, log, reg, kube, toxi, realClock{})
	r.faults.toxiproxyURL = r.spec.Endpoints.Toxiproxy
	r.faults.standYieldReason = func() string { return lock.otherHolderReason(true) }
	r.faultCtx, r.faultStop = context.WithCancel(ctx)
	return func() { _ = log.Close() }, nil
}

// leaveFleet scales the fleet to 0 when the run ends, whatever happened and
// even on a cancelled ctx, unless another live runner holds the stand (or the
// Lease is unreadable past its wall-clock TTL): its fleet is not ours to stop.
func (r *runner) leaveFleet(ctx context.Context, lock *standLock) {
	if reason := lock.otherHolderReason(false); reason != "" {
		fmt.Fprintf(os.Stderr, "runner: leaving the fleet as it is: %s\n", reason)
		return
	}
	scaleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := r.k6.ScaleVUs(scaleCtx, 0); err != nil {
		fmt.Fprintf(os.Stderr, "runner: scaling the fleet to 0: %v\n", err)
	}
}

func appendUniqueReason(reasons []string, reason string) []string {
	if reason == "" || slices.Contains(reasons, reason) {
		return reasons
	}
	return append(reasons, reason)
}

func mergeInvalidReasons(stepReasons, existing []string) []string {
	out := make([]string, 0, len(stepReasons)+len(existing))
	for _, r := range stepReasons {
		out = appendUniqueReason(out, r)
	}
	for _, r := range existing {
		out = appendUniqueReason(out, r)
	}
	return out
}

// Run executes the whole ramp; see doc/run-orchestration.md for the model.
func (r *runner) Run(ctx context.Context) (runResult, error) {
	r.startedAt = time.Now()
	res := runResult{Name: r.spec.Run.Name, TestID: r.spec.Run.TestID, StartedAt: r.startedAt, Verdict: "completed"}

	if r.stand != nil {
		if err := validateFaultNamespaces(r.spec.Faults, r.stand.namespace); err != nil {
			return res, err
		}
	}

	// One run per stand, enforced: a live lease refuses the start, and only
	// then is it safe to revert what dead runs left behind. From here on the
	// run uses the lock's context, which also ends when the lease is lost.
	lock, err := acquireStandLock(ctx, r.stand, r.spec.Run.TestID)
	if err != nil {
		return res, err
	}
	defer lock.release()
	ctx = lock.ctx
	wrapInterrupted := func(err error) error {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return fmt.Errorf("run interrupted: %w", context.Cause(ctx))
		}
		return err
	}
	if _, err := revertStaleFaultsLocked(ctx, r.stand, lock, r.spec.Endpoints.Toxiproxy); err != nil {
		return res, wrapInterrupted(fmt.Errorf("stale-fault recovery: %w", err))
	}
	if err := recordImages(ctx, r.stand, r.spec.Images, r.art.dir); err != nil {
		return res, wrapInterrupted(err)
	}

	if err := r.preflight(ctx); err != nil {
		return res, wrapInterrupted(err)
	}
	if len(r.spec.Faults) > 0 {
		closeLog, err := r.setupFaults(ctx, lock)
		if err != nil {
			return res, wrapInterrupted(err)
		}
		defer closeLog()
	}
	if len(r.spec.Checker) > 0 {
		env, err := standRetentionEnv(ctx, r.stand)
		if err != nil {
			return res, wrapInterrupted(fmt.Errorf("checker retention: %w", err))
		}
		chk, err := startChecker(r.spec.Checker, r.spec.Run.TestID, r.art.dir, env)
		if err != nil {
			return res, err
		}
		r.checker = chk
	}
	// LIFO teardown on error paths: endHold stops the checker and waits for
	// fault reverts BEFORE leaveFleet scales k6 to 0 (so the checker never
	// observes a drained stand and faults do not fire during scale-down), and
	// both finish before lock.release() frees the stand.
	defer r.leaveFleet(ctx, lock)
	defer r.endHold(&res)

	lastOK := 0
	for i, level := range r.spec.Ramp.Levels {
		// Check before scaling up: the checker may have exited during the
		// previous step's artifact upload, which can take up to syncTimeout.
		if r.checker != nil && r.checker.pollEarly() != nil {
			r.endHold(&res)
			break
		}
		fmt.Printf("runner: step -> %d VUs\n", level)
		rec, err := r.holdStep(ctx, level)
		if err != nil {
			return res, wrapInterrupted(err)
		}
		// The last hold is over: stop the checker and wait for fault reverts
		// before the step upload, which can take minutes.
		if rec.Verdict != "ok" || i == len(r.spec.Ramp.Levels)-1 {
			r.endHold(&res)
		}
		if err := r.art.appendStep(ctx, rec); err != nil {
			return res, wrapInterrupted(err)
		}
		res.Steps++
		fmt.Printf("runner: step %d VUs -> %s %v\n", level, rec.Verdict, rec.Reasons)

		switch rec.Verdict {
		case "ok":
			lastOK = level
		case "saturated":
			// A fault or checker failure already made the run invalid.
			if res.Verdict != "invalid" {
				res.Verdict = "saturated"
			}
			res.SaturatedLevel = level
			res.CeilingLevel = lastOK
			res.FiringDetectors = rec.Reasons
		case "invalid":
			res.Verdict = "invalid"
			res.InvalidReasons = mergeInvalidReasons(rec.Reasons, res.InvalidReasons)
		}
		if rec.Verdict != "ok" {
			break
		}
	}

	// Profile the ceiling: re-hold at the configured shares of the last
	// stable level. Without a ceiling (saturated on the first step, or the
	// ramp completed without saturation) profile the last ok level as 100%.
	profileBase := res.CeilingLevel
	if res.Verdict == "completed" {
		profileBase = lastOK
		res.CeilingLevel = 0 // no ceiling found — the ramp never saturated
	}
	if res.Verdict != "invalid" && profileBase > 0 {
		for _, point := range r.spec.Pprof.Points {
			rec, err := r.capturePoint(ctx, profileBase, point)
			if err != nil {
				return res, wrapInterrupted(err)
			}
			if err := r.art.appendStep(ctx, rec); err != nil {
				return res, wrapInterrupted(err)
			}
			if rec.Verdict != "ok" {
				res.Verdict = "invalid"
				for _, reason := range rec.Reasons {
					res.InvalidReasons = appendUniqueReason(res.InvalidReasons, reason)
				}
			}
		}
	}

	res.EndedAt = time.Now()
	if err := r.art.exportSeries(ctx, r.vm, r.namedQueries(), r.startedAt, res.EndedAt,
		r.spec.Ramp.Hold.Sample.std()); err != nil {
		fmt.Printf("runner: series export: %v\n", err)
	}
	// A run cut short by its bound, a signal, or a lost lease has no verdict:
	// a profile or a series it missed may be why a step looks fine.
	if ctx.Err() != nil {
		return res, fmt.Errorf("run interrupted: %w", context.Cause(ctx))
	}
	return res, r.art.writeResult(res)
}

// endHold stops the fault schedule, stops the checker before waiting for
// fault reverts, and folds both outcomes into res. It runs once: when the
// last hold ends, or on the way out of an aborted run.
func (r *runner) endHold(res *runResult) {
	if r.holdEnded {
		return
	}
	r.holdEnded = true
	if r.faults != nil {
		r.faultStop()
	}
	// The checker judges the stand under load only: stopping it here keeps
	// the reverts, the profiling holds, and the idle stand after the run out
	// of its view.
	var checked *checkerOutcome
	if r.checker != nil {
		fmt.Println("runner: stopping the checker")
		checked = r.checker.stop()
	}
	// Fault failures come first in the verdict: profiles must reflect a
	// fault-free stand.
	if r.faults != nil {
		fmt.Println("runner: waiting for fault reverts")
		r.faults.wait()
		if err := r.faults.err(); err != nil {
			res.Verdict = "invalid"
			res.InvalidReasons = appendUniqueReason(res.InvalidReasons, "fault: "+err.Error())
		}
	}
	if checked != nil {
		applyChecker(res, checked)
	}
}
