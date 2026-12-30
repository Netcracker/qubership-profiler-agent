package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSanitizeValuesSnapshotStripsCredentialsAndKeepsConfig(t *testing.T) {
	input := `
s3:
  endpoint: http://minio.profiler-load.svc:9000
  bucket: profiler-data
  auth:
    existingSecret: profiler-backend-s3
    accessKey: MARKER-S3-ACCESS
    secretKey: MARKER-S3-SECRET
    mountPath: /etc/profiler/s3
seaweedfs:
  enabled: false
  s3:
    credentials:
      admin:
        accessKey: MARKER-SW-ADMIN-ACCESS
        secretKey: MARKER-SW-ADMIN-SECRET
      read:
        accessKey: MARKER-SW-READ-ACCESS
        secretKey: MARKER-SW-READ-SECRET
minio:
  rootUser: MARKER-MINIO-USER
  rootPassword: MARKER-MINIO-PASSWORD
  storageSize: 20Gi
collector:
  replicas: 3
  env:
    PROFILER_PPROF_ENABLED: "true"
    S3_ACCESS_KEY: MARKER-ENV-ACCESS
    S3_SECRET_KEY: MARKER-ENV-SECRET
    S3_SECRET_KEY_FILE: /etc/profiler/s3/secret-key
`
	gotBytes, err := sanitizeValuesSnapshot([]byte(input))
	require.NoError(t, err)
	got := string(gotBytes)

	for _, leaked := range []string{
		"MARKER-S3-ACCESS",
		"MARKER-S3-SECRET",
		"MARKER-SW-ADMIN-ACCESS",
		"MARKER-SW-ADMIN-SECRET",
		"MARKER-SW-READ-ACCESS",
		"MARKER-SW-READ-SECRET",
		"MARKER-MINIO-USER",
		"MARKER-MINIO-PASSWORD",
		"MARKER-ENV-ACCESS",
		"MARKER-ENV-SECRET",
	} {
		assert.NotContains(t, got, leaked)
	}

	for _, preserved := range []string{
		"endpoint: http://minio.profiler-load.svc:9000",
		"bucket: profiler-data",
		"existingSecret: profiler-backend-s3",
		"mountPath: /etc/profiler/s3",
		"storageSize: 20Gi",
		"replicas: 3",
		"PROFILER_PPROF_ENABLED",
		"S3_SECRET_KEY_FILE: /etc/profiler/s3/secret-key",
	} {
		assert.Contains(t, got, preserved)
	}
}

func TestSanitizeValuesSnapshotHandlesCommentOnlyAndRejectsInvalidYAML(t *testing.T) {
	comment := "# No snapshot\n"
	got, err := sanitizeValuesSnapshot([]byte(comment))
	require.NoError(t, err)
	assert.Equal(t, comment, string(got))

	_, err = sanitizeValuesSnapshot([]byte("s3: [unterminated"))
	require.Error(t, err)

	_, err = sanitizeValuesSnapshot([]byte("foo: bar\n---\ns3:\n  auth:\n    secretKey: doc2-leak\n"))
	require.ErrorContains(t, err, "single YAML document")
}

func TestSanitizeValuesSnapshotStripsListEnvAndAliases(t *testing.T) {
	input := `
sharedAuth: &auth
  accessKey: ALIAS-ACCESS
  secretKey: ALIAS-SECRET
  existingSecret: profiler-backend-s3
s3:
  auth: *auth
collector:
  extraEnv:
    - name: S3_SECRET_KEY
      value: LIST-SECRET
    - name: S3_SECRET_KEY_FILE
      value: /etc/profiler/s3/secret-key
`
	gotBytes, err := sanitizeValuesSnapshot([]byte(input))
	require.NoError(t, err)
	got := string(gotBytes)
	assert.NotContains(t, got, "ALIAS-ACCESS")
	assert.NotContains(t, got, "ALIAS-SECRET")
	assert.NotContains(t, got, "LIST-SECRET")
	assert.Contains(t, got, "existingSecret: profiler-backend-s3")
	assert.Contains(t, got, "S3_SECRET_KEY_FILE")
}

func TestSanitizeValuesSnapshotStripsMergeKeys(t *testing.T) {
	input := `
sharedAuth: &auth
  accessKey: MERGE-ACCESS
  secretKey: MERGE-SECRET
extraAuth: &auth2
  secretKey: MERGE-SECRET-2
baseEnv: &e
  S3_SECRET_KEY: MERGE-ENV-LEAK
  KEEP_VAR: ok
baseItem: &bi
  name: ARTIFACTS_S3_SECRET_KEY
  value: MERGE-LIST-LEAK
s3:
  auth:
    <<: [*auth, *auth2]
    existingSecret: my-sec
collector:
  env:
    <<: *e
    FOO: bar
  extraEnv:
    - <<: *bi
    - name: S3_SECRET_KEY_FILE
      value: /etc/profiler/s3/secret-key
`
	gotBytes, err := sanitizeValuesSnapshot([]byte(input))
	require.NoError(t, err)
	got := string(gotBytes)
	for _, secret := range []string{"MERGE-ACCESS", "MERGE-SECRET", "MERGE-SECRET-2", "MERGE-ENV-LEAK", "MERGE-LIST-LEAK"} {
		assert.NotContains(t, got, secret)
	}
	assert.Contains(t, got, "existingSecret: my-sec")
	assert.Contains(t, got, "KEEP_VAR: ok")
	assert.Contains(t, got, "FOO: bar")
	assert.Contains(t, got, "S3_SECRET_KEY_FILE")
}

func TestSanitizeValuesSnapshotPreservesValidYAMLForAnchoredExtraEnvItems(t *testing.T) {
	input := `
collector:
  extraEnv:
    - &item
      name: S3_SECRET_KEY
      value: ANCHOR-LEAK
    - name: KEEP
      value: "1"
maintain:
  extraEnv:
    - *item
`
	gotBytes, err := sanitizeValuesSnapshot([]byte(input))
	require.NoError(t, err)
	got := string(gotBytes)
	assert.NotContains(t, got, "ANCHOR-LEAK")
	assert.Contains(t, got, "KEEP")

	// Output must remain valid YAML (no dangling *item anchor reference).
	reparsed, err := sanitizeValuesSnapshot(gotBytes)
	require.NoError(t, err)
	assert.NotContains(t, string(reparsed), "ANCHOR-LEAK")
}

func TestNewArtifactsSanitizesHelmValuesSnapshot(t *testing.T) {
	snapPath := filepath.Join(t.TempDir(), "raw-values.yaml")
	require.NoError(t, os.WriteFile(snapPath, []byte(`
s3:
  bucket: profiler-data
  auth:
    accessKey: LEAK-ACCESS
    secretKey: LEAK-SECRET
seaweedfs:
  s3:
    credentials:
      admin:
        secretKey: LEAK-SW-SECRET
collector:
  replicas: 1
`), 0o600))

	specPath := writeSpec(t, minimalSpec)
	s, err := loadSpec(specPath, specOverrides{HelmValues: snapPath})
	require.NoError(t, err)
	s.Outputs = t.TempDir()

	a, err := newArtifacts(s, specPath, time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.steps.Close() })

	archived, err := os.ReadFile(filepath.Join(a.dir, "values-snapshot.yaml"))
	require.NoError(t, err)
	assert.NotContains(t, string(archived), "LEAK-ACCESS")
	assert.NotContains(t, string(archived), "LEAK-SECRET")
	assert.NotContains(t, string(archived), "LEAK-SW-SECRET")
	assert.Contains(t, string(archived), "replicas: 1")
	assert.Contains(t, string(archived), "bucket: profiler-data")
}
