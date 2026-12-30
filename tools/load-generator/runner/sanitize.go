package main

import (
	"bytes"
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

// sanitizeValuesSnapshot removes plaintext S3 credentials from a Helm values
// YAML document before it enters the load-run ConfigMap or run artifacts.
// Non-secret fields such as existingSecret, mountPath, endpoint, bucket, and
// *_FILE paths stay intact.
func sanitizeValuesSnapshot(raw []byte) ([]byte, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return raw, nil
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse values snapshot: %w", err)
	}
	if doc.Kind == 0 || len(doc.Content) == 0 {
		return raw, nil
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return raw, nil
	}

	if auth := yamlMapLookup(root, "s3", "auth"); auth != nil {
		yamlMapDelete(auth, "accessKey", "secretKey")
	}
	if creds := yamlMapLookup(root, "seaweedfs", "s3", "credentials"); creds != nil {
		for i := 0; i+1 < len(creds.Content); i += 2 {
			if creds.Content[i+1].Kind == yaml.MappingNode {
				yamlMapDelete(creds.Content[i+1], "accessKey", "secretKey")
			}
		}
	}
	if minio := yamlMapLookup(root, "minio"); minio != nil {
		yamlMapDelete(minio, "rootUser", "rootPassword")
	}
	stripEnvSecrets(root)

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

func yamlMapLookup(n *yaml.Node, keys ...string) *yaml.Node {
	cur := n
	for _, k := range keys {
		if cur == nil || cur.Kind != yaml.MappingNode {
			return nil
		}
		var next *yaml.Node
		for i := 0; i+1 < len(cur.Content); i += 2 {
			if cur.Content[i].Value == k {
				next = cur.Content[i+1]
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

func stripEnvSecrets(n *yaml.Node) {
	if n == nil {
		return
	}
	switch n.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, v := n.Content[i].Value, n.Content[i+1]
			if (k == "env" || k == "extraEnv") && v.Kind == yaml.MappingNode {
				kept := v.Content[:0]
				for j := 0; j+1 < len(v.Content); j += 2 {
					if envSecretKeys[v.Content[j].Value] {
						continue
					}
					kept = append(kept, v.Content[j], v.Content[j+1])
				}
				v.Content = kept
			} else {
				stripEnvSecrets(v)
			}
		}
	case yaml.SequenceNode:
		for _, item := range n.Content {
			stripEnvSecrets(item)
		}
	}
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
