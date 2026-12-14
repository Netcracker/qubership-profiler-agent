// Package rules decides, per upload or per agent session, whether the gateway
// forwards traffic to the upstream or discards it.
//
// A rule matches an [Identity] on its namespace, service, pod, and dump type,
// and its keys combine with AND. [Load] validates a rules file without
// reference to a surface, so a file shared by both surfaces is accepted or
// rejected the same way by each. [File.For] then keeps the rules a surface
// evaluates.
package rules

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strings"
	"sync/atomic"

	"go.yaml.in/yaml/v3"
)

// Mode is what the gateway does with matched traffic.
type Mode string

const (
	// Passthrough forwards traffic to the upstream unchanged.
	Passthrough Mode = "passthrough"
	// Discard accepts traffic and drops it.
	Discard Mode = "discard"
)

// Surface is one of the two profiler listeners.
type Surface string

const (
	// Dumps is the dump upload listener. It evaluates namespace, pod, and
	// dump_type.
	Dumps Surface = "dumps"
	// TCP is the profiler agent listener. It evaluates namespace, service,
	// and pod.
	TCP Surface = "tcp"
)

// DumpTypes lists the values the dump_type key accepts.
var DumpTypes = []string{"hprof", "td", "gc", "other"}

// Match selects traffic. A nil field is an omitted key and matches anything.
// Namespace, Service, and Pod are globs in [path.Match] syntax.
type Match struct {
	Namespace *string  `mapstructure:"namespace" yaml:"namespace"`
	Service   *string  `mapstructure:"service" yaml:"service"`
	Pod       *string  `mapstructure:"pod" yaml:"pod"`
	DumpType  []string `mapstructure:"dump_type" yaml:"dump_type"`
}

// Rule maps a match to a mode.
type Rule struct {
	Match Match `mapstructure:"match" yaml:"match"`
	Mode  Mode  `mapstructure:"mode" yaml:"mode"`
}

// Value is an identity key that may be absent. An absent key differs from
// the empty string, which the glob "*" matches.
type Value struct {
	S       string
	Present bool
}

// Some returns a present value.
func Some(s string) Value { return Value{S: s, Present: true} }

// PodOf returns the pod name that pod globs match. The Java agent and
// diagtools append "_<start timestamp>" to the pod name, and a Kubernetes pod
// name cannot contain "_", so the value is raw cut at the first "_".
func PodOf(raw string) Value {
	name, _, _ := strings.Cut(raw, "_")
	return Some(name)
}

// Identity is the source of one upload or agent session.
type Identity struct {
	Namespace, Service, Pod, DumpType Value
}

type key uint8

const (
	keyNamespace key = 1 << iota
	keyService
	keyPod
	keyDumpType
)

var surfaceKeys = map[Surface]key{
	Dumps: keyNamespace | keyPod | keyDumpType,
	TCP:   keyNamespace | keyService | keyPod,
}

// rule is a validated Rule. pos is its 1-based position in its source.
type rule struct {
	pos                     int
	keys                    key
	namespace, service, pod *string
	dumpTypes               []string
	mode                    Mode
}

// File is a validated list of rules that both surfaces can share.
type File struct {
	rules []rule
}

// Load parses and validates a rules file: one YAML document whose only key is
// rules. An empty file has no rules. Errors name a rule by its 1-based
// position.
func Load(data []byte) (*File, error) {
	var doc struct {
		Rules []Rule `yaml:"rules"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	// The decoder reads one document per call; a second one is an error.
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("the file holds more than one YAML document")
		}
		return nil, err
	}
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, err
	}
	if err := rejectAliases(&root); err != nil {
		return nil, err
	}
	if err := rejectNulls(&root); err != nil {
		return nil, err
	}
	return New(doc.Rules)
}

// rejectAliases returns an error for the first anchor, alias, or merge key in
// the document. Each one can supply a null match key that rejectNulls does not
// see at the rule's own position.
func rejectAliases(n *yaml.Node) error {
	switch {
	case n.Anchor != "":
		return fmt.Errorf("line %d: YAML anchor &%s is not allowed in a rules file", n.Line, n.Anchor)
	case n.Kind == yaml.AliasNode:
		return fmt.Errorf("line %d: YAML alias *%s is not allowed in a rules file", n.Line, n.Value)
	case n.Tag == "!!merge":
		return fmt.Errorf("line %d: YAML merge key << is not allowed in a rules file", n.Line)
	}
	for _, c := range n.Content {
		if err := rejectAliases(c); err != nil {
			return err
		}
	}
	return nil
}

// rejectNulls returns an error for a rule key or a match key with a null
// value. The struct decoder turns a null into an omitted key, and an omitted
// match key matches anything.
func rejectNulls(root *yaml.Node) error {
	if len(root.Content) == 0 || root.Content[0].Kind != yaml.MappingNode {
		return nil
	}
	doc := root.Content[0].Content
	for i := 0; i+1 < len(doc); i += 2 {
		if doc[i].Value != "rules" || doc[i+1].Kind != yaml.SequenceNode {
			continue
		}
		for pos, r := range doc[i+1].Content {
			if k := nullKey(r); k != "" {
				return fmt.Errorf("rule %d: %s has no value; set one or remove the key", pos+1, k)
			}
			for j := 0; j+1 < len(r.Content); j += 2 {
				if r.Content[j].Value != "match" {
					continue
				}
				if k := nullKey(r.Content[j+1]); k != "" {
					return fmt.Errorf("rule %d: %s has no value; set one or remove the key", pos+1, k)
				}
			}
		}
	}
	return nil
}

// nullKey returns the first key of mapping m whose value is null, or "".
func nullKey(m *yaml.Node) string {
	if m.Kind != yaml.MappingNode {
		return ""
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if v := m.Content[i+1]; v.Kind == yaml.ScalarNode && v.Tag == "!!null" {
			return m.Content[i].Value
		}
	}
	return ""
}

// CheckNulls returns the error Load returns for a rule key or a match key with
// a null value, and for a null match. raw is the rules value of an extension
// config before it is decoded: a list of maps. The decoder of the Collector
// turns a null into an omitted key, and an omitted match key matches anything.
func CheckNulls(raw any) error {
	list, _ := raw.([]any)
	for pos, r := range list {
		m, _ := r.(map[string]any)
		k := nilKey(m)
		if k == "" {
			match, _ := m["match"].(map[string]any)
			k = nilKey(match)
		}
		if k != "" {
			return fmt.Errorf("rule %d: %s has no value; set one or remove the key", pos+1, k)
		}
	}
	return nil
}

// nilKey returns the first key of m in sorted order whose value is nil, or "".
func nilKey(m map[string]any) string {
	for _, k := range slices.Sorted(maps.Keys(m)) {
		if m[k] == nil {
			return k
		}
	}
	return ""
}

// New validates rules the same way Load does.
func New(rules []Rule) (*File, error) {
	f := &File{}
	for i, r := range rules {
		c, err := compile(i+1, r)
		if err != nil {
			return nil, fmt.Errorf("rule %d: %w", i+1, err)
		}
		f.rules = append(f.rules, c)
	}
	return f, nil
}

func compile(pos int, r Rule) (rule, error) {
	if r.Mode != Passthrough && r.Mode != Discard {
		return rule{}, fmt.Errorf("mode is %q; use %s or %s", r.Mode, Passthrough, Discard)
	}
	c := rule{pos: pos, mode: r.Mode, namespace: r.Match.Namespace, service: r.Match.Service, pod: r.Match.Pod}
	for _, g := range []struct {
		k    key
		name string
		p    *string
	}{{keyNamespace, "namespace", c.namespace}, {keyService, "service", c.service}, {keyPod, "pod", c.pod}} {
		if g.p == nil {
			continue
		}
		c.keys |= g.k
		if _, err := path.Match(*g.p, ""); err != nil {
			return rule{}, fmt.Errorf("%s glob %q: %w", g.name, *g.p, err)
		}
	}
	switch {
	case r.Match.DumpType == nil:
		c.dumpTypes = DumpTypes
	case len(r.Match.DumpType) == 0:
		return rule{}, errors.New("dump_type is an empty list; remove the key to match every dump type")
	default:
		c.keys |= keyDumpType
		for _, t := range r.Match.DumpType {
			if !slices.Contains(DumpTypes, t) {
				return rule{}, fmt.Errorf("dump_type %q is unknown; use one of %v", t, DumpTypes)
			}
		}
		c.dumpTypes = slices.Clone(r.Match.DumpType)
	}
	if c.keys&^surfaceKeys[Dumps] != 0 && c.keys&^surfaceKeys[TCP] != 0 {
		return rule{}, errors.New("no surface evaluates all of its keys: dumps evaluates namespace, pod, and " +
			"dump_type; tcp evaluates namespace, service, and pod")
	}
	return c, nil
}

// For returns the rules that surface s evaluates, in file order. The rest
// count as skipped.
func (f *File) For(s Surface) *Set {
	set := &Set{}
	for _, r := range f.rules {
		if r.keys&^surfaceKeys[s] != 0 {
			set.skipped++
			continue
		}
		set.rules = append(set.rules, r)
	}
	return set
}

// Set is the immutable list of rules one surface evaluates.
type Set struct {
	rules   []rule
	skipped int
}

// Kept returns the number of rules the surface evaluates.
func (s *Set) Kept() int { return len(s.rules) }

// Skipped returns the number of rules the surface does not evaluate.
func (s *Set) Skipped() int { return s.skipped }

// PassthroughPositions returns the 1-based positions of the passthrough
// rules. On a surface without an upstream, each of them discards.
func (s *Set) PassthroughPositions() []int {
	var pos []int
	for _, r := range s.rules {
		if r.mode == Passthrough {
			pos = append(pos, r.pos)
		}
	}
	return pos
}

// Inline validates the rules of an extension's own config for surface s.
// Inline rules are never shared, so a rule with a key s does not evaluate is
// an error.
func Inline(rules []Rule, s Surface) (*Set, error) {
	f, err := New(rules)
	if err != nil {
		return nil, err
	}
	for _, r := range f.rules {
		if r.keys&^surfaceKeys[s] != 0 {
			return nil, fmt.Errorf("rule %d: the %s surface does not evaluate all of its keys", r.pos, s)
		}
	}
	return f.For(s), nil
}

func (s *Set) eval(id Identity) (Mode, bool) {
	for _, r := range s.rules {
		if r.matches(id) {
			return r.mode, true
		}
	}
	return "", false
}

func (r rule) matches(id Identity) bool {
	if !glob(r.namespace, id.Namespace) || !glob(r.service, id.Service) || !glob(r.pod, id.Pod) {
		return false
	}
	if id.DumpType.Present {
		return slices.Contains(r.dumpTypes, id.DumpType.S)
	}
	return r.keys&keyDumpType == 0
}

// glob reports whether the value matches pattern p. An omitted key matches
// anything; a key the identity lacks never matches.
func glob(p *string, v Value) bool {
	if p == nil {
		return true
	}
	ok, _ := path.Match(*p, v.S) // Load validated p
	return ok && v.Present
}

// Policy evaluates the file rules, then the inline rules, then the default
// mode. It is safe for concurrent use.
type Policy struct {
	file        atomic.Pointer[Set]
	inline      *Set
	def         Mode
	hasUpstream bool
	discarded   func()
}

// NewPolicy returns a policy with no file rules. inline may be nil. On a
// surface without an upstream, a rule that selects passthrough discards
// instead, and Eval calls discarded once for each such evaluation.
func NewPolicy(def Mode, inline *Set, hasUpstream bool, discarded func()) *Policy {
	if inline == nil {
		inline = &Set{}
	}
	return &Policy{inline: inline, def: def, hasUpstream: hasUpstream, discarded: discarded}
}

// SetFile replaces the file rules.
func (p *Policy) SetFile(s *Set) { p.file.Store(s) }

// HasUpstream reports whether the surface has an upstream.
func (p *Policy) HasUpstream() bool { return p.hasUpstream }

// Eval returns the mode for the first file rule that matches id, else for
// the first inline rule, else the default mode.
func (p *Policy) Eval(id Identity) Mode {
	m, ok := Mode(""), false
	if f := p.file.Load(); f != nil {
		m, ok = f.eval(id)
	}
	if !ok {
		m, ok = p.inline.eval(id)
	}
	if !ok {
		return p.def
	}
	if m == Passthrough && !p.hasUpstream {
		p.discarded()
		return Discard
	}
	return m
}
