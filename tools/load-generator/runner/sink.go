package main

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	kenv "github.com/kelseyhightower/envconfig"
	"github.com/minio/minio-go/v7"

	appenv "github.com/Netcracker/qubership-profiler-backend/apps/profiler-backend/pkg/envconfig"
	"github.com/Netcracker/qubership-profiler-backend/libs/s3"
)

// objectStore is the slice of S3 the artifact sink needs; production is
// minio-go, tests use a map.
type objectStore interface {
	Put(ctx context.Context, key, file string) error
	List(ctx context.Context, prefix string) ([]string, error)
	Get(ctx context.Context, key, file string) error
}

// artifactSink copies a run directory to S3 under <testid>/<run dir>/, so a
// run in a Job keeps its artifacts after the pod is gone. Each sync uploads
// only the files that changed since the last one.
type artifactSink struct {
	store  objectStore
	prefix string
	seen   map[string]fileStamp
}

type fileStamp struct {
	size int64
	mod  time.Time
}

// syncTimeout bounds one sync; a slow object store must not stall the ramp.
const syncTimeout = 2 * time.Minute

func newArtifactSink(store objectStore, testid, dir string) *artifactSink {
	return &artifactSink{store: store, prefix: testid + "/" + filepath.Base(dir) + "/", seen: map[string]fileStamp{}}
}

func (s *artifactSink) sync(ctx context.Context, dir string) error {
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		stamp := fileStamp{size: info.Size(), mod: info.ModTime()}
		if s.seen[rel] == stamp {
			return nil
		}
		if err := s.store.Put(ctx, s.prefix+filepath.ToSlash(rel), p); err != nil {
			return fmt.Errorf("upload %s: %w", rel, err)
		}
		s.seen[rel] = stamp
		return nil
	})
}

// fetchRun downloads every run stored under testid into outputs, keeping
// the run directory names, and returns the directories it wrote.
func fetchRun(ctx context.Context, store objectStore, testid, outputs string) ([]string, error) {
	keys, err := store.List(ctx, testid+"/")
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("no artifacts under %s/", testid)
	}
	dirs := map[string]bool{}
	for _, key := range keys {
		rel := strings.TrimPrefix(key, testid+"/")
		if rel == "" || strings.Contains(rel, "..") {
			continue
		}
		dst := filepath.Join(outputs, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return nil, err
		}
		if err := store.Get(ctx, key, dst); err != nil {
			return nil, fmt.Errorf("download %s: %w", key, err)
		}
		dirs[filepath.Join(outputs, strings.SplitN(rel, "/", 2)[0])] = true
	}
	out := make([]string, 0, len(dirs))
	for d := range dirs {
		out = append(out, d)
	}
	return out, nil
}

// minioStore keeps run artifacts in one bucket of the stand's object store.
type minioStore struct {
	client *minio.Client
	bucket string
}

// artifactsEnvPrefix keeps the artifact store's variables apart from the
// S3_* ones the supervised checker reads for the backend's own bucket.
const artifactsEnvPrefix = "ARTIFACTS"

// newMinioStoreFromEnv reads the backend's S3 settings under the ARTIFACTS_
// prefix (ARTIFACTS_S3_ENDPOINT, ARTIFACTS_S3_BUCKET, and so on; the runner
// Job mounts the backend's S3 Secret the way the backend does) and returns
// nil when ARTIFACTS_S3_ENDPOINT is unset: a laptop run keeps its artifacts
// locally only. The bucket is created when it is missing.
func newMinioStoreFromEnv(ctx context.Context) (*minioStore, error) {
	if os.Getenv(artifactsEnvPrefix+"_S3_ENDPOINT") == "" {
		return nil, nil
	}
	var env appenv.S3
	if err := kenv.Process(artifactsEnvPrefix, &env); err != nil {
		return nil, err
	}
	p, err := env.Params()
	if err != nil {
		return nil, err
	}
	mc, err := s3.NewClient(ctx, p)
	if err != nil {
		return nil, fmt.Errorf("artifacts bucket %s at %s: %w", p.BucketName, p.Endpoint, err)
	}
	return &minioStore{client: mc.Client, bucket: p.BucketName}, nil
}

func (m *minioStore) Put(ctx context.Context, key, file string) error {
	_, err := m.client.FPutObject(ctx, m.bucket, key, file, minio.PutObjectOptions{})
	return err
}

func (m *minioStore) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	for obj := range m.client.ListObjects(ctx, m.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			return nil, obj.Err
		}
		keys = append(keys, obj.Key)
	}
	return keys, nil
}

func (m *minioStore) Get(ctx context.Context, key, file string) error {
	return m.client.FGetObject(ctx, m.bucket, key, file, minio.GetObjectOptions{})
}
