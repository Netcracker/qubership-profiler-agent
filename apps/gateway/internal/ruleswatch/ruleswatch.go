// Package ruleswatch connects a rules file watcher to a Collector extension.
// It applies each load to a policy, counts it, logs it, and reports the
// component status the same way for both extensions.
package ruleswatch

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.uber.org/zap"

	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/rules"
	"github.com/Netcracker/qubership-profiler-agent/apps/gateway/internal/telemetry"
)

// Options configures Start. Every field except AfterLoad is required.
type Options struct {
	Path    string
	Surface rules.Surface
	Policy  *rules.Policy
	Host    component.Host
	Logger  *zap.Logger
	Metrics *telemetry.Shared
	// AfterLoad, when set, runs after each successful load has applied the
	// rules to Policy and before the load is counted.
	AfterLoad func()
}

// Start loads the rules file into o.Policy and keeps reloading it on change.
// The first load runs before Start returns. A successful load applies the
// rules, then adds to the reload metric, then reports StatusOK if the last
// load failed. A failed load, the first one included, keeps the previous
// rules, adds to the metric, and reports a recoverable error; it does not fail
// Start. Call Close on the result from outside the callbacks.
func Start(o Options) (*rules.Watcher, error) {
	failed := false // touched only by the callbacks, which never run concurrently
	surface := zap.String("surface", string(o.Surface))
	return rules.Watch(rules.WatchOptions{
		Path:    o.Path,
		Surface: o.Surface,
		OnLoad: func(set *rules.Set) {
			o.Policy.SetFile(set)
			if o.AfterLoad != nil {
				o.AfterLoad()
			}
			o.Metrics.RulesReload(context.Background(), true)
			var discarding []int
			if !o.Policy.HasUpstream() {
				discarding = set.PassthroughPositions()
			}
			o.Logger.Info("Loaded the rules file", surface, zap.String("path", o.Path),
				zap.Int("kept", set.Kept()), zap.Int("skipped", set.Skipped()),
				zap.Int("passthrough_without_upstream", len(discarding)))
			if len(discarding) > 0 {
				o.Logger.Warn("The surface has no upstream, so these passthrough rules discard", surface,
					zap.Ints("rules", discarding))
			}
			if failed {
				failed = false
				componentstatus.ReportStatus(o.Host, componentstatus.NewEvent(componentstatus.StatusOK))
			}
		},
		OnError: func(err error) {
			o.Metrics.RulesReload(context.Background(), false)
			o.Logger.Warn("Kept the previous rules: the rules file failed to load", surface, zap.Error(err))
			failed = true
			componentstatus.ReportStatus(o.Host, componentstatus.NewRecoverableErrorEvent(err))
		},
	})
}
