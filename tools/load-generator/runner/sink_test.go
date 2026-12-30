package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mapStore is an in-memory objectStore that counts uploads.
type mapStore struct {
	objects map[string][]byte
	puts    int
}

func newMapStore() *mapStore { return &mapStore{objects: map[string][]byte{}} }

func (m *mapStore) Put(_ context.Context, key, file string) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	m.objects[key] = data
	m.puts++
	return nil
}

func (m *mapStore) List(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func (m *mapStore) Get(_ context.Context, key, file string) error {
	return os.WriteFile(file, m.objects[key], 0o644)
}

func TestSinkUploadsOnlyWhatChanged(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "20261215T120000Z-t2-bytes")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "series"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "spec.yaml"), []byte("run: {}\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "steps.jsonl"), []byte("{}\n"), 0o644))
	store := newMapStore()
	sink := newArtifactSink(store, "t2-bytes-x", dir)

	require.NoError(t, sink.sync(context.Background(), dir))
	assert.Equal(t, 2, store.puts)
	assert.Contains(t, store.objects, "t2-bytes-x/20261215T120000Z-t2-bytes/spec.yaml")

	require.NoError(t, os.WriteFile(filepath.Join(dir, "steps.jsonl"), []byte("{}\n{}\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "series", "vus.json"), []byte("[]"), 0o644))
	require.NoError(t, sink.sync(context.Background(), dir))
	assert.Equal(t, 4, store.puts, "the unchanged spec is not uploaded again")
	assert.Equal(t, "{}\n{}\n", string(store.objects["t2-bytes-x/20261215T120000Z-t2-bytes/steps.jsonl"]))
}

func TestFetchRunRestoresTheRunDirectory(t *testing.T) {
	store := newMapStore()
	store.objects["t2-bytes-x/20261215T120000Z-t2-bytes/result.json"] = []byte(`{"verdict":"completed"}`)
	store.objects["t2-bytes-x/20261215T120000Z-t2-bytes/series/vus.json"] = []byte("[]")
	store.objects["other/20261215T130000Z-t3/result.json"] = []byte("{}")
	out := t.TempDir()

	dirs, err := fetchRun(context.Background(), store, "t2-bytes-x", out)
	require.NoError(t, err)
	assert.Equal(t, []string{filepath.Join(out, "20261215T120000Z-t2-bytes")}, dirs)
	assert.FileExists(t, filepath.Join(out, "20261215T120000Z-t2-bytes", "series", "vus.json"))
	assert.NoDirExists(t, filepath.Join(out, "20261215T130000Z-t3"))

	_, err = fetchRun(context.Background(), store, "missing", out)
	require.ErrorContains(t, err, "no artifacts under missing/")
}

func TestFetchRunKeepsDotsInsideNames(t *testing.T) {
	store := newMapStore()
	store.objects["t2-x/rate-1..10/result.json"] = []byte("{}")
	store.objects["t2-x/rate-1..10/series/vus..max.json"] = []byte("[]")
	out := t.TempDir()

	dirs, err := fetchRun(context.Background(), store, "t2-x", out)
	require.NoError(t, err)
	assert.Equal(t, []string{filepath.Join(out, "rate-1..10")}, dirs)
	assert.FileExists(t, filepath.Join(out, "rate-1..10", "result.json"))
	assert.FileExists(t, filepath.Join(out, "rate-1..10", "series", "vus..max.json"))
}

func TestFetchRunRefusesAKeyOutsideTheRun(t *testing.T) {
	for _, key := range []string{"t2-x/../escape.json", "t2-x/run/./x.json", "t2-x//x.json"} {
		t.Run(key, func(t *testing.T) {
			store := newMapStore()
			store.objects[key] = []byte("{}")
			_, err := fetchRun(context.Background(), store, "t2-x", t.TempDir())
			require.ErrorContains(t, err, "leaves the run directory", key)
		})
	}
}

func TestReadOnlyMinioStoreDoesNotCreateBucket(t *testing.T) {
	var sawPut atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			sawPut.Store(true)
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	t.Setenv("ARTIFACTS_S3_ENDPOINT", srv.URL)
	t.Setenv("ARTIFACTS_S3_BUCKET", "load-runs")
	t.Setenv("ARTIFACTS_S3_ACCESS_KEY", "test-access")
	t.Setenv("ARTIFACTS_S3_SECRET_KEY", "test-secret")
	unsetEnv(t, "ARTIFACTS_S3_ACCESS_KEY_FILE")
	unsetEnv(t, "ARTIFACTS_S3_SECRET_KEY_FILE")

	store, err := newReadOnlyMinioStoreFromEnv(context.Background())
	require.NoError(t, err)
	require.NotNil(t, store)
	assert.False(t, sawPut.Load(), "fetch must not issue MakeBucket (PUT)")
}

// The checker's S3_* sit next to the artifact store's ARTIFACTS_S3_* in the
// Job; the artifact store must not read them.
func TestArtifactsS3EnvIgnoresTheCheckersS3(t *testing.T) {
	keys := t.TempDir()
	access, secret := filepath.Join(keys, "access-key"), filepath.Join(keys, "secret-key")
	require.NoError(t, os.WriteFile(access, []byte("artifacts-access\n"), 0o600))
	require.NoError(t, os.WriteFile(secret, []byte("artifacts-secret\n"), 0o600))
	t.Setenv("S3_ENDPOINT", "http://backend-s3:9000")
	t.Setenv("S3_BUCKET", "profiler-data")
	t.Setenv("S3_ACCESS_KEY", "checker-access")
	t.Setenv("S3_SECRET_KEY", "checker-secret")
	t.Setenv("ARTIFACTS_S3_ENDPOINT", "http://minio:9000")
	t.Setenv("ARTIFACTS_S3_BUCKET", "load-runs")
	t.Setenv("ARTIFACTS_S3_ACCESS_KEY_FILE", access)
	t.Setenv("ARTIFACTS_S3_SECRET_KEY_FILE", secret)
	// An inline key from the shell next to the file would fail Params.
	unsetEnv(t, "ARTIFACTS_S3_ACCESS_KEY")
	unsetEnv(t, "ARTIFACTS_S3_SECRET_KEY")

	env, err := artifactsS3Env()
	require.NoError(t, err)
	p, err := env.Params()
	require.NoError(t, err)
	assert.Equal(t, "load-runs", p.BucketName)
	assert.Equal(t, "artifacts-access", p.AccessKeyID)
	assert.Equal(t, "artifacts-secret", p.SecretAccessKey)
	assert.Equal(t, "minio:9000", p.Endpoint)
}
