package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"gopkg.in/yaml.v3"
)

// envSecretKeys are inline credential variables that must not land in an
// archived values snapshot; *_FILE paths are not secrets and stay.
var envSecretKeys = map[string]bool{
	"S3_ACCESS_KEY":           true,
	"S3_SECRET_KEY":           true,
	"ARTIFACTS_S3_ACCESS_KEY": true,
	"ARTIFACTS_S3_SECRET_KEY": true,
}

var envSecretKeyList = []string{
	"S3_ACCESS_KEY",
	"S3_SECRET_KEY",
	"ARTIFACTS_S3_ACCESS_KEY",
	"ARTIFACTS_S3_SECRET_KEY",
}

// sanitizeValuesSnapshot removes plaintext S3 credentials from a single-document
// Helm values YAML snapshot before it enters the load-run ConfigMap or run
// artifacts. Non-secret fields such as existingSecret, mountPath, endpoint,
// bucket, and *_FILE paths stay intact.
func sanitizeValuesSnapshot(raw []byte) ([]byte, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return raw, nil
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return raw, nil
		}
		return nil, fmt.Errorf("parse values snapshot: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, fmt.Errorf("parse values snapshot: %w", err)
		}
		return nil, fmt.Errorf("values snapshot must be a single YAML document")
	}
	if doc.Kind == 0 || len(doc.Content) == 0 {
		return raw, nil
	}
	root := resolveAlias(doc.Content[0])
	if root == nil || root.Kind != yaml.MappingNode {
		return raw, nil
	}

	for _, auth := range yamlMapLookupAll(root, "s3", "auth") {
		yamlMapDelete(auth, "accessKey", "secretKey")
	}
	for _, creds := range yamlMapLookupAll(root, "seaweedfs", "s3", "credentials") {
		walkMergedMapEntries(creds, map[*yaml.Node]bool{}, func(val *yaml.Node) {
			if val != nil && val.Kind == yaml.MappingNode {
				yamlMapDelete(val, "accessKey", "secretKey")
			}
		})
	}
	for _, minio := range yamlMapLookupAll(root, "minio") {
		yamlMapDelete(minio, "rootUser", "rootPassword")
	}
	stripEnvSecrets(root, map[*yaml.Node]bool{}, map[*yaml.Node]bool{})

	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return nil, fmt.Errorf("encode sanitized values snapshot: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("encode sanitized values snapshot: %w", err)
	}
	return out.Bytes(), nil
}

func resolveAlias(n *yaml.Node) *yaml.Node {
	for n != nil && n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	return n
}

// mergedMaps returns any mapping nodes merged into m via YAML `<<` keys.
func mergedMaps(m *yaml.Node) []*yaml.Node {
	var out []*yaml.Node
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value != "<<" {
			continue
		}
		v := resolveAlias(m.Content[i+1])
		if v == nil {
			continue
		}
		switch v.Kind {
		case yaml.MappingNode:
			out = append(out, v)
		case yaml.SequenceNode:
			for _, item := range v.Content {
				if sub := resolveAlias(item); sub != nil && sub.Kind == yaml.MappingNode {
					out = append(out, sub)
				}
			}
		}
	}
	return out
}

func walkMergedMapEntries(m *yaml.Node, visited map[*yaml.Node]bool, fn func(*yaml.Node)) {
	m = resolveAlias(m)
	if m == nil || m.Kind != yaml.MappingNode || visited[m] {
		return
	}
	visited[m] = true
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == "<<" {
			continue
		}
		fn(resolveAlias(m.Content[i+1]))
	}
	for _, sub := range mergedMaps(m) {
		walkMergedMapEntries(sub, visited, fn)
	}
}

// yamlMapLookupAll returns every mapping node reachable along keys, following
// aliases and YAML `<<` merge keys.
func yamlMapLookupAll(n *yaml.Node, keys ...string) []*yaml.Node {
	root := resolveAlias(n)
	if root == nil || root.Kind != yaml.MappingNode {
		return nil
	}
	cur := []*yaml.Node{root}
	for _, k := range keys {
		var next []*yaml.Node
		seen := map[*yaml.Node]bool{}
		for _, m := range cur {
			collectMapKey(m, k, map[*yaml.Node]bool{}, seen, &next)
		}
		cur = next
		if len(cur) == 0 {
			return nil
		}
	}
	return cur
}

func collectMapKey(m *yaml.Node, key string, visited, seen map[*yaml.Node]bool, out *[]*yaml.Node) {
	m = resolveAlias(m)
	if m == nil || m.Kind != yaml.MappingNode || visited[m] {
		return
	}
	visited[m] = true
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			if sub := resolveAlias(m.Content[i+1]); sub != nil && sub.Kind == yaml.MappingNode && !seen[sub] {
				seen[sub] = true
				*out = append(*out, sub)
			}
		}
	}
	for _, sub := range mergedMaps(m) {
		collectMapKey(sub, key, visited, seen, out)
	}
}

func yamlMapDelete(m *yaml.Node, keys ...string) {
	drop := make(map[string]bool, len(keys))
	for _, k := range keys {
		drop[k] = true
	}
	yamlMapDeleteVisited(m, drop, map[*yaml.Node]bool{})
}

func yamlMapDeleteVisited(m *yaml.Node, drop map[string]bool, visited map[*yaml.Node]bool) {
	m = resolveAlias(m)
	if m == nil || m.Kind != yaml.MappingNode || visited[m] {
		return
	}
	visited[m] = true
	kept := m.Content[:0]
	for i := 0; i+1 < len(m.Content); i += 2 {
		if drop[m.Content[i].Value] {
			continue
		}
		kept = append(kept, m.Content[i], m.Content[i+1])
	}
	m.Content = kept
	for _, sub := range mergedMaps(m) {
		yamlMapDeleteVisited(sub, drop, visited)
	}
}

func stripEnvSecrets(n *yaml.Node, visited, strippedEnvItems map[*yaml.Node]bool) {
	n = resolveAlias(n)
	if n == nil || visited[n] {
		return
	}
	visited[n] = true
	switch n.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, v := n.Content[i].Value, resolveAlias(n.Content[i+1])
			if (k == "env" || k == "extraEnv") && v != nil {
				switch v.Kind {
				case yaml.MappingNode:
					yamlMapDelete(v, envSecretKeyList...)
				case yaml.SequenceNode:
					kept := v.Content[:0]
					for _, item := range v.Content {
						m := resolveAlias(item)
						if m != nil && m.Kind == yaml.MappingNode && (isInlineSecretEnvItem(m) || strippedEnvItems[m]) {
							strippedEnvItems[m] = true
							yamlMapDelete(m, "value")
							if item.Anchor != "" {
								// Keep the now-valueless anchored node so aliases
								// elsewhere in the document stay valid YAML.
								kept = append(kept, item)
							}
							continue
						}
						kept = append(kept, item)
					}
					v.Content = kept
				default:
					stripEnvSecrets(v, visited, strippedEnvItems)
				}
			} else {
				stripEnvSecrets(v, visited, strippedEnvItems)
			}
		}
	case yaml.SequenceNode:
		for _, item := range n.Content {
			stripEnvSecrets(item, visited, strippedEnvItems)
		}
	}
}

func yamlScalarLookup(m *yaml.Node, key string, visited map[*yaml.Node]bool) (string, bool) {
	m = resolveAlias(m)
	if m == nil || m.Kind != yaml.MappingNode || visited[m] {
		return "", false
	}
	visited[m] = true
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			if v := resolveAlias(m.Content[i+1]); v != nil && v.Kind == yaml.ScalarNode {
				return v.Value, true
			}
			return "", false
		}
	}
	for _, sub := range mergedMaps(m) {
		if val, ok := yamlScalarLookup(sub, key, visited); ok {
			return val, true
		}
	}
	return "", false
}

func yamlValueNonEmpty(m *yaml.Node, key string, visited map[*yaml.Node]bool) bool {
	m = resolveAlias(m)
	if m == nil || m.Kind != yaml.MappingNode || visited[m] {
		return false
	}
	visited[m] = true
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			v := resolveAlias(m.Content[i+1])
			if v == nil || v.Tag == "!!null" {
				return false
			}
			if v.Kind == yaml.ScalarNode {
				return v.Value != ""
			}
			return true
		}
	}
	for _, sub := range mergedMaps(m) {
		if yamlValueNonEmpty(sub, key, visited) {
			return true
		}
	}
	return false
}

func isInlineSecretEnvItem(m *yaml.Node) bool {
	name, ok := yamlScalarLookup(m, "name", map[*yaml.Node]bool{})
	if !ok || !envSecretKeys[name] {
		return false
	}
	return yamlValueNonEmpty(m, "value", map[*yaml.Node]bool{})
}

// runSanitizeValues is `runner sanitize-values`: it reads a Helm values YAML
// document from stdin and writes the credential-free snapshot to stdout.
func runSanitizeValues() {
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner sanitize-values: %v\n", err)
		os.Exit(1)
	}
	clean, err := sanitizeValuesSnapshot(raw)
	if err != nil {
		fmt.Fprintf(os.Stderr, "runner sanitize-values: %v\n", err)
		os.Exit(1)
	}
	if _, err := os.Stdout.Write(clean); err != nil {
		fmt.Fprintf(os.Stderr, "runner sanitize-values: %v\n", err)
		os.Exit(1)
	}
}
