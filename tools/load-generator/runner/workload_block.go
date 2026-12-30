package main

import (
	"fmt"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/Netcracker/qubership-profiler-backend/tools/load-generator/profiles"
)

// workloadBlock is the spec's frozen workload, resolved at load time to the
// complete knob map the runner checks against the deployment's fingerprint
// (doc/run-orchestration.md, "Workload wiring"). A spec writes it in one of
// two forms:
//
//   - the complete knob map, every knob verbatim;
//   - a named profile from tools/load-generator/profiles plus the knobs that
//     differ from it: {profile: baseline, overrides: {CALLS_PER_SEC: "3"}}.
//
// Knob names are upper case, so the lower-case "profile" key tells the two
// forms apart.
type workloadBlock map[string]string

func (w *workloadBlock) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("line %d: workload must be a mapping", node.Line)
	}
	structured := false
	for i := 0; i < len(node.Content); i += 2 {
		if node.Content[i].Value == "profile" {
			structured = true
		}
	}
	if !structured {
		var knobs map[string]string
		if err := node.Decode(&knobs); err != nil {
			return err
		}
		*w = knobs
		return nil
	}

	var block struct {
		Profile   string            `yaml:"profile"`
		Overrides map[string]string `yaml:"overrides"`
	}
	for i := 0; i < len(node.Content); i += 2 {
		if key := node.Content[i].Value; key != "profile" && key != "overrides" {
			return fmt.Errorf("line %d: workload: unknown key %q next to profile (only overrides may follow)",
				node.Content[i].Line, key)
		}
	}
	if err := node.Decode(&block); err != nil {
		return err
	}
	knobs, err := profiles.Load(block.Profile)
	if err != nil {
		return fmt.Errorf("line %d: %w", node.Line, err)
	}
	var unknown []string
	for k, v := range block.Overrides {
		if _, ok := knobs[k]; !ok {
			unknown = append(unknown, k)
			continue
		}
		knobs[k] = v
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return fmt.Errorf("line %d: workload overrides name knobs profile %q does not set: %s",
			node.Line, block.Profile, strings.Join(unknown, ", "))
	}
	*w = knobs
	return nil
}
