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

	if auth := yamlMapLookup(root, "s3", "auth"); auth != nil {
		yamlMapDelete(auth, "accessKey", "secretKey")
	}
	if creds := yamlMapLookup(root, "seaweedfs", "s3", "credentials"); creds != nil {
		for i := 0; i+1 < len(creds.Content); i += 2 {
			if role := resolveAlias(creds.Content[i+1]); role != nil && role.Kind == yaml.MappingNode {
				yamlMapDelete(role, "accessKey", "secretKey")
			}
		}
	}
	if minio := yamlMapLookup(root, "minio"); minio != nil {
		yamlMapDelete(minio, "rootUser", "rootPassword")
	}
	stripEnvSecrets(root, map[*yaml.Node]bool{})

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

func yamlMapLookup(n *yaml.Node, keys ...string) *yaml.Node {
	cur := resolveAlias(n)
	for _, k := range keys {
		if cur == nil || cur.Kind != yaml.MappingNode {
			return nil
		}
		var next *yaml.Node
		for i := 0; i+1 < len(cur.Content); i += 2 {
			if cur.Content[i].Value == k {
				next = resolveAlias(cur.Content[i+1])
				break
			}
		}
		cur = next
	}
	if cur == nil || cur.Kind != yaml.MappingNode {
		return nil
	}
	return cur
}

func yamlMapDelete(m *yaml.Node, keys ...string) {
	drop := make(map[string]bool, len(keys))
	for _, k := range keys {
		drop[k] = true
	}
	kept := m.Content[:0]
	for i := 0; i+1 < len(m.Content); i += 2 {
		if drop[m.Content[i].Value] {
			continue
		}
		kept = append(kept, m.Content[i], m.Content[i+1])
	}
	m.Content = kept
}

func stripEnvSecrets(n *yaml.Node, visited map[*yaml.Node]bool) {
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
					kept := v.Content[:0]
					for j := 0; j+1 < len(v.Content); j += 2 {
						if envSecretKeys[v.Content[j].Value] {
							continue
						}
						kept = append(kept, v.Content[j], v.Content[j+1])
					}
					v.Content = kept
				case yaml.SequenceNode:
					kept := v.Content[:0]
					for _, item := range v.Content {
						m := resolveAlias(item)
						if m != nil && m.Kind == yaml.MappingNode && isInlineSecretEnvItem(m) {
							continue
						}
						kept = append(kept, item)
					}
					v.Content = kept
				default:
					stripEnvSecrets(v, visited)
				}
			} else {
				stripEnvSecrets(v, visited)
			}
		}
	case yaml.SequenceNode:
		for _, item := range n.Content {
			stripEnvSecrets(item, visited)
		}
	}
}

func isInlineSecretEnvItem(m *yaml.Node) bool {
	var name string
	hasValue := false
	for i := 0; i+1 < len(m.Content); i += 2 {
		k, v := m.Content[i].Value, resolveAlias(m.Content[i+1])
		if k == "name" && v != nil {
			name = v.Value
		}
		if k == "value" && v != nil && v.Value != "" {
			hasValue = true
		}
	}
	return envSecretKeys[name] && hasValue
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
