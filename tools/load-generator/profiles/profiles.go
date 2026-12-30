// Package profiles holds the named workload profiles of the load generator
// (docs/design/load-generator-deployment.md §6). A profile is a KEY=VALUE
// file that sets every workload knob of one scenario: scripts/start.sh
// exports it before k6 starts, and the runner resolves a spec's
// "workload: {profile, overrides}" block against the same files, embedded
// here. Profiles named query-* belong to scripts/query-scenario.js, the rest
// to scripts/scenario.js.
package profiles

import (
	"bufio"
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"strings"
)

//go:embed *.env
var files embed.FS

var (
	namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)
	keyPattern  = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
)

// Names lists the embedded profiles, sorted.
func Names() []string { return names(files) }

// Load returns the knobs of the named profile.
func Load(name string) (map[string]string, error) { return load(files, name) }

func names(fsys fs.FS) []string {
	// Glob fails only on a malformed pattern, and this one is constant.
	entries, _ := fs.Glob(fsys, "*.env")
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, strings.TrimSuffix(e, ".env"))
	}
	sort.Strings(names)
	return names
}

func load(fsys fs.FS, name string) (map[string]string, error) {
	if !namePattern.MatchString(name) {
		return nil, fmt.Errorf("workload profile %q: names use lowercase letters, digits, and hyphens", name)
	}
	data, err := fs.ReadFile(fsys, name+".env")
	if err != nil {
		return nil, fmt.Errorf("unknown workload profile %q; known: %s", name, strings.Join(names(fsys), ", "))
	}
	knobs, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("workload profile %q: %w", name, err)
	}
	return knobs, nil
}

// Parse reads KEY=VALUE lines. Blank lines and lines starting with # are
// skipped; the value is the raw text after the first =, the way start.sh
// reads it. A repeated key is an error, so a profile cannot set a knob twice
// with the later value silently winning.
func Parse(data []byte) (map[string]string, error) {
	knobs := map[string]string{}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSuffix(sc.Text(), "\r")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok || !keyPattern.MatchString(key) {
			return nil, fmt.Errorf("line %d: want KEY=VALUE with an upper-case KEY, got %q", n, line)
		}
		if _, dup := knobs[key]; dup {
			return nil, fmt.Errorf("line %d: %s is set twice", n, key)
		}
		knobs[key] = value
	}
	return knobs, sc.Err()
}
