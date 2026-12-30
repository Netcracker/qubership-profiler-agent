package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// artifacts owns the run's output directory (doc/run-orchestration.md):
// spec + values snapshot, steps.jsonl, series/, pprof/, result.json.
type artifacts struct {
	dir   string
	steps *os.File
	// sink copies the directory to S3 after every step and at exit; nil
	// keeps the artifacts local.
	sink *artifactSink
}

func newArtifacts(spec *Spec, specPath string, startedAt time.Time) (*artifacts, error) {
	dir := filepath.Join(spec.Outputs,
		fmt.Sprintf("%s-%s", startedAt.UTC().Format("20060102T150405Z"), spec.Run.Name))
	for _, sub := range []string{"", "series", "pprof"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			return nil, err
		}
	}
	// Freeze the spec and the Helm values snapshot before the first scale.
	if err := copyFile(specPath, filepath.Join(dir, "spec.yaml")); err != nil {
		return nil, err
	}
	if spec.HelmValues != "" {
		raw, err := os.ReadFile(spec.HelmValues)
		if err != nil {
			return nil, fmt.Errorf("helmValues: %w", err)
		}
		clean, err := sanitizeValuesSnapshot(raw)
		if err != nil {
			return nil, fmt.Errorf("helmValues: %w", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "values-snapshot.yaml"), clean, 0o644); err != nil {
			return nil, fmt.Errorf("helmValues: %w", err)
		}
	}
	// A spec may name a profile instead of listing every knob; the resolved
	// map is what the run was checked against, so archive it next to the
	// spec. Profiles change over time, the archived run must not.
	if len(spec.Workload) > 0 {
		resolved, err := json.MarshalIndent(spec.Workload, "", "  ")
		if err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(dir, "workload.json"), append(resolved, '\n'), 0o644); err != nil {
			return nil, err
		}
	}
	steps, err := os.Create(filepath.Join(dir, "steps.jsonl"))
	if err != nil {
		return nil, err
	}
	return &artifacts{dir: dir, steps: steps}, nil
}

func (a *artifacts) pprofDir() string { return filepath.Join(a.dir, "pprof") }

// appendStep records one step and syncs the run directory. The sync is
// bounded by ctx, so a cancelled run stops uploading and scales the fleet
// down first; a failed sync is retried by the next one.
func (a *artifacts) appendStep(ctx context.Context, rec stepRecord) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err := a.steps.Write(append(line, '\n')); err != nil {
		return err
	}
	if err := a.steps.Sync(); err != nil {
		return err
	}
	if err := a.sync(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "runner: artifact sync, retried at the next step: %v\n", err)
	}
	return nil
}

// sync copies the run directory to the object store when one is set. Syncing
// after every step bounds what a lost pod loses to the steps since the last
// successful sync. A failed upload during the run is reported and the run
// goes on: the local files are complete, and the next sync retries what is
// missing.
func (a *artifacts) sync(ctx context.Context) error {
	if a.sink == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	return a.sink.sync(ctx, a.dir)
}

var (
	// finalSyncTimeout bounds the final upload retry loop; tests shrink it.
	finalSyncTimeout   = syncTimeout
	finalSyncRetryWait = 2 * time.Second
)

// finalSync is the last sync, after the run has left the stand. It retries
// transient store failures (such as MinIO coming back right after an outage
// revert) with a short wait up to finalSyncTimeout.
func (a *artifacts) finalSync() error {
	if a.sink == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), finalSyncTimeout)
	defer cancel()
	for {
		err := a.sink.sync(ctx, a.dir)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("artifact sync: %w", err)
		}
		fmt.Fprintf(os.Stderr, "runner: final artifact sync failed, retrying: %v\n", err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("artifact sync: %w", err)
		case <-time.After(finalSyncRetryWait):
		}
	}
}

// exportSeries archives every named query over the whole run window.
func (a *artifacts) exportSeries(ctx context.Context, vm *vmClient, queries map[string]string,
	from, to time.Time, step time.Duration) error {

	for name, q := range queries {
		raw, err := vm.Range(ctx, q, from, to, step)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if err := os.WriteFile(filepath.Join(a.dir, "series", name+".json"), raw, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// writeResult writes result.json and closes the step log. The final sync is
// left to the caller, after the run has released the stand.
func (a *artifacts) writeResult(res runResult) error {
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(a.dir, "result.json"), raw, 0o644); err != nil {
		return err
	}
	return a.steps.Close()
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}
