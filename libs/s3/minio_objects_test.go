package s3

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testBucket = "test-bucket"

const bucketLocationXML = `<?xml version="1.0" encoding="UTF-8"?>` +
	`<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`

const noSuchKeyXML = `<?xml version="1.0" encoding="UTF-8"?>` +
	`<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`

const accessDeniedXML = `<?xml version="1.0" encoding="UTF-8"?>` +
	`<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`

// newFakeS3Client starts an httptest server backed by handler (answering
// bucket-location queries automatically) and returns a MinioClient pointed at
// it.
func newFakeS3Client(t *testing.T, handler http.HandlerFunc) (*MinioClient, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Has("location") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, bucketLocationXML)
			return
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)

	mc, err := NewReadOnlyClient(context.Background(), Params{
		Endpoint:        strings.TrimPrefix(srv.URL, "http://"),
		AccessKeyID:     "access",
		SecretAccessKey: "secret",
		BucketName:      testBucket,
	})
	require.NoError(t, err)
	return mc, srv
}

// cancelOnCloseTransport wraps a RoundTripper and invokes onClose when a
// matching response body is closed, deterministically hitting the window
// between minio-go LIST pages.
type cancelOnCloseTransport struct {
	base    http.RoundTripper
	onClose func(*http.Request)
}

func (tr *cancelOnCloseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := tr.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = &hookReadCloser{
		ReadCloser: resp.Body,
		onClose:    func() { tr.onClose(req) },
	}
	return resp, nil
}

type hookReadCloser struct {
	io.ReadCloser
	onClose func()
	done    atomic.Bool
}

func (h *hookReadCloser) Close() error {
	err := h.ReadCloser.Close()
	if h.done.CompareAndSwap(false, true) {
		h.onClose()
	}
	return err
}

func TestMinioClient_ListObjectsMetrics(t *testing.T) {
	reg := newTestRegistry()

	t.Run("multi-page list records one call and all objects", func(t *testing.T) {
		var pages atomic.Int32
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			if r.URL.Query().Get("continuation-token") == "" {
				pages.Add(1)
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>test-bucket</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>page-2</NextContinuationToken>
  <Contents><Key>p/a</Key><Size>10</Size></Contents>
  <Contents><Key>p/b</Key><Size>20</Size></Contents>
</ListBucketResult>`)
				return
			}
			pages.Add(1)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>test-bucket</Name>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>p/c</Key><Size>30</Size></Contents>
</ListBucketResult>`)
		})

		before := readCounts(t, reg, OperationList)
		objs, err := mc.ListObjectsWithPrefix(context.Background(), "p/")
		require.NoError(t, err)
		assert.Len(t, objs, 3)
		assert.Equal(t, int32(2), pages.Load())
		assert.Equal(t, opCounts{requests: 1, objects: 3}, readCounts(t, reg, OperationList).minus(before))
	})

	t.Run("403 under live context records one error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})

		before := readCounts(t, reg, OperationList)
		_, err := mc.ListObjectsWithPrefix(context.Background(), "p/")
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationList).minus(before))

		before = readCounts(t, reg, OperationList)
		_, err = mc.ListObjects(context.Background())
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationList).minus(before))
	})

	t.Run("context cancelled before call records nothing", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		})

		before := readCounts(t, reg, OperationList)
		_, err := mc.ListObjectsWithPrefix(cancelledContext(), "p/")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationList).minus(before))

		before = readCounts(t, reg, OperationList)
		_, err = mc.ListObjects(cancelledContext())
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationList).minus(before))
	})

	t.Run("context cancelled in flight records nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})

		before := readCounts(t, reg, OperationList)
		_, err := mc.ListObjectsWithPrefix(ctx, "p/")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationList).minus(before))
	})

	t.Run("context deadline expired in flight records nothing", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			<-release
		})

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		before := readCounts(t, reg, OperationList)
		_, err := mc.ListObjectsWithPrefix(ctx, "p/")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationList).minus(before))
	})

	t.Run("context cancelled between pages returns error and records nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		mc, srv := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>test-bucket</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>page-2</NextContinuationToken>
  <Contents><Key>p/a</Key><Size>10</Size></Contents>
</ListBucketResult>`)
		})
		c, err := minio.New(strings.TrimPrefix(srv.URL, "http://"), &minio.Options{
			Creds:  credentials.NewStaticV4("access", "secret", ""),
			Region: "us-east-1",
			Transport: &cancelOnCloseTransport{
				base: srv.Client().Transport,
				onClose: func(req *http.Request) {
					if req.URL.Query().Get("list-type") == "2" {
						cancel()
					}
				},
			},
		})
		require.NoError(t, err)
		mc = &MinioClient{Client: c, Params: Params{BucketName: testBucket}}

		before := readCounts(t, reg, OperationList)
		objs, err := mc.ListObjectsWithPrefix(ctx, "p/")
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, objs)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationList).minus(before))
	})
}

func TestMinioClient_GetObjectMetrics(t *testing.T) {
	reg := newTestRegistry()

	t.Run("success records one call and one object", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Last-Modified", time.Unix(0, 0).UTC().Format(http.TimeFormat))
			w.Header().Set("ETag", `"hello-etag"`)
			w.Header().Set("Content-Length", "5")
			_, _ = io.WriteString(w, "hello")
		})
		dir := t.TempDir()
		before := readCounts(t, reg, OperationGet)
		require.NoError(t, mc.GetObject(context.Background(), "obj.bin", dir))
		assert.Equal(t, opCounts{requests: 1, objects: 1}, readCounts(t, reg, OperationGet).minus(before))
		data, err := os.ReadFile(filepath.Join(dir, "obj.bin"))
		require.NoError(t, err)
		assert.Equal(t, "hello", string(data))
	})

	t.Run("NoSuchKey records one completed call with zero objects", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, noSuchKeyXML)
		})
		before := readCounts(t, reg, OperationGet)
		err := mc.GetObject(context.Background(), "missing.bin", t.TempDir())
		require.Error(t, err)
		assert.True(t, IsNotFound(err))
		assert.Equal(t, opCounts{requests: 1}, readCounts(t, reg, OperationGet).minus(before))
	})

	t.Run("403 records one error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		before := readCounts(t, reg, OperationGet)
		err := mc.GetObject(context.Background(), "obj.bin", t.TempDir())
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationGet).minus(before))
	})

	t.Run("cancelled before call and in flight record nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})

		before := readCounts(t, reg, OperationGet)
		err := mc.GetObject(cancelledContext(), "obj.bin", t.TempDir())
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationGet).minus(before))

		before = readCounts(t, reg, OperationGet)
		err = mc.GetObject(ctx, "obj.bin", t.TempDir())
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationGet).minus(before))
	})

	t.Run("local directory error does not count as an S3 error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		notADir := filepath.Join(t.TempDir(), "file")
		require.NoError(t, os.WriteFile(notADir, []byte("x"), 0o600))

		before := readCounts(t, reg, OperationGet)
		err := mc.GetObject(context.Background(), "obj.bin", notADir)
		require.Error(t, err)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationGet).minus(before))
	})

	t.Run("invalid bucket fails before truncating an existing destination file", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		mc.Params.BucketName = ""
		dir := t.TempDir()
		dest := filepath.Join(dir, "obj.bin")
		require.NoError(t, os.WriteFile(dest, []byte("sentinel"), 0o600))

		before := readCounts(t, reg, OperationGet)
		err := mc.GetObject(context.Background(), "obj.bin", dir)
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationGet).minus(before))
		got, readErr := os.ReadFile(dest)
		require.NoError(t, readErr)
		assert.Equal(t, "sentinel", string(got))
	})
}

func TestMinioClient_PutObjectMetrics(t *testing.T) {
	reg := newTestRegistry()
	srcFile := filepath.Join(t.TempDir(), "data.bin")
	require.NoError(t, os.WriteFile(srcFile, []byte("payload"), 0o600))

	t.Run("success records one call and one object", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"abc123"`)
			w.WriteHeader(http.StatusOK)
		})
		before := readCounts(t, reg, OperationPut)
		_, err := mc.PutObject(context.Background(), srcFile, "obj.bin")
		require.NoError(t, err)
		assert.Equal(t, opCounts{requests: 1, objects: 1}, readCounts(t, reg, OperationPut).minus(before))
	})

	t.Run("403 records one error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		before := readCounts(t, reg, OperationPut)
		_, err := mc.PutObject(context.Background(), srcFile, "obj.bin")
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationPut).minus(before))
	})

	t.Run("cancelled before call and in flight record nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})

		before := readCounts(t, reg, OperationPut)
		_, err := mc.PutObject(cancelledContext(), srcFile, "obj.bin")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationPut).minus(before))

		before = readCounts(t, reg, OperationPut)
		_, err = mc.PutObject(ctx, srcFile, "obj.bin")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationPut).minus(before))
	})

	t.Run("missing local file does not count as an S3 error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		before := readCounts(t, reg, OperationPut)
		_, err := mc.PutObject(context.Background(), filepath.Join(t.TempDir(), "absent"), "obj.bin")
		require.Error(t, err)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationPut).minus(before))
	})

	t.Run("unreadable local source after open and stat does not count as an S3 error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "entry"), []byte("x"), 0o600))
		info, statErr := os.Stat(dir)
		require.NoError(t, statErr)
		require.Positive(t, info.Size())

		before := readCounts(t, reg, OperationPut)
		_, err := mc.PutObject(context.Background(), dir, "obj.bin")
		var pathErr *os.PathError
		require.ErrorAs(t, err, &pathErr)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationPut).minus(before))
	})
}

func TestMinioClient_RemoveObjectMetrics(t *testing.T) {
	reg := newTestRegistry()

	t.Run("success records one call and one object", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
		before := readCounts(t, reg, OperationRemove)
		require.NoError(t, mc.RemoveObject(context.Background(), "obj.bin", ""))
		assert.Equal(t, opCounts{requests: 1, objects: 1}, readCounts(t, reg, OperationRemove).minus(before))
	})

	t.Run("403 records one error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		before := readCounts(t, reg, OperationRemove)
		err := mc.RemoveObject(context.Background(), "obj.bin", "")
		require.Error(t, err)
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationRemove).minus(before))
	})

	t.Run("cancelled before call and in flight record nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})

		before := readCounts(t, reg, OperationRemove)
		err := mc.RemoveObject(cancelledContext(), "obj.bin", "")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationRemove).minus(before))

		before = readCounts(t, reg, OperationRemove)
		err = mc.RemoveObject(ctx, "obj.bin", "")
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationRemove).minus(before))
	})
}

func TestMinioClient_RemoveObjectsMetrics(t *testing.T) {
	reg := newTestRegistry()
	twoObjs := []*minio.ObjectInfo{{Key: "a"}, {Key: "b"}}

	t.Run("empty list sends no request and records nothing", func(t *testing.T) {
		var calls atomic.Int32
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusOK)
		})
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), nil)
		assert.Empty(t, errs)
		assert.Zero(t, calls.Load())
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("all removed records one call and removed count", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>a</Key></Deleted>
  <Deleted><Key>b</Key></Deleted>
</DeleteResult>`)
		})
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), twoObjs)
		assert.Empty(t, errs)
		assert.Equal(t, opCounts{requests: 1, objects: 2}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("403 for bulk request records one error and no completed call", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, accessDeniedXML)
		})
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), twoObjs)
		assert.Len(t, errs, 2)
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("partial 200 refusal records removed count and one error", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>a</Key></Deleted>
  <Error><Key>b</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error>
</DeleteResult>`)
		})
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), twoObjs)
		assert.Len(t, errs, 1)
		assert.Contains(t, errs, "b")
		assert.Equal(t, opCounts{requests: 1, objects: 1, errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("partial 200 omitting a key records removed count, one error, and fails the omitted key", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>a</Key></Deleted>
</DeleteResult>`)
		})
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), twoObjs)
		assert.Len(t, errs, 1)
		assert.Contains(t, errs, "b")
		assert.Equal(t, opCounts{requests: 1, objects: 1, errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("duplicate and unsolicited Deleted entries count only outstanding requested keys", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>a</Key></Deleted>
  <Deleted><Key>a</Key></Deleted>
  <Deleted><Key>unsolicited</Key></Deleted>
</DeleteResult>`)
		})
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), twoObjs)
		assert.Len(t, errs, 1)
		assert.Contains(t, errs, "b")
		assert.Equal(t, opCounts{requests: 1, objects: 1, errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("duplicate versioned Deleted entry does not satisfy another requested version", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>a</Key><VersionId>v1</VersionId></Deleted>
  <Deleted><Key>a</Key><VersionId>v1</VersionId></Deleted>
</DeleteResult>`)
		})
		versioned := []*minio.ObjectInfo{{Key: "a", VersionID: "v1"}, {Key: "a", VersionID: "v2"}}
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), versioned)
		assert.Len(t, errs, 1)
		assert.Contains(t, errs, "a")
		assert.Equal(t, opCounts{requests: 1, objects: 1, errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("multi-batch malformed XML still reconciles unacknowledged keys across batches", func(t *testing.T) {
		var batch atomic.Int32
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			if batch.Add(1) == 1 {
				_, _ = io.WriteString(w, `<DeleteResult><broken`)
				return
			}
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>k-1000</Key></Deleted>
</DeleteResult>`)
		})
		objs := make([]*minio.ObjectInfo, 1002)
		for i := range objs {
			objs[i] = &minio.ObjectInfo{Key: "k-" + strconv.Itoa(i)}
		}
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), objs)
		assert.Equal(t, int32(2), batch.Load())
		assert.Contains(t, errs, "")
		assert.Contains(t, errs, "k-0")
		assert.NotContains(t, errs, "k-1000")
		assert.Contains(t, errs, "k-1001")
		assert.Equal(t, opCounts{requests: 1, objects: 1, errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("premature Deleted in batch 1 does not satisfy omitted key in batch 2", func(t *testing.T) {
		var batch atomic.Int32
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			if batch.Add(1) == 1 {
				var b strings.Builder
				b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
				for i := range 1000 {
					b.WriteString(`<Deleted><Key>k-` + strconv.Itoa(i) + `</Key></Deleted>`)
				}
				// Prematurely acknowledge batch 2's key inside batch 1.
				b.WriteString(`<Deleted><Key>k-1000</Key></Deleted></DeleteResult>`)
				_, _ = io.WriteString(w, b.String())
				return
			}
			// Batch 2 omits k-1000 and acknowledges only k-1001.
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>k-1001</Key></Deleted>
</DeleteResult>`)
		})
		objs := make([]*minio.ObjectInfo, 1002)
		for i := range objs {
			objs[i] = &minio.ObjectInfo{Key: "k-" + strconv.Itoa(i)}
		}
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), objs)
		assert.Equal(t, int32(2), batch.Load())
		assert.Len(t, errs, 1)
		assert.Contains(t, errs, "k-1000")
		assert.Equal(t, opCounts{requests: 1, objects: 1001, errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("unsolicited Error in batch 1 does not fail key deleted in batch 2", func(t *testing.T) {
		var batch atomic.Int32
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			if batch.Add(1) == 1 {
				var b strings.Builder
				b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
				for i := range 1000 {
					b.WriteString(`<Deleted><Key>k-` + strconv.Itoa(i) + `</Key></Deleted>`)
				}
				// Unsolicited error for batch 2's key inside batch 1.
				b.WriteString(`<Error><Key>k-1000</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error></DeleteResult>`)
				_, _ = io.WriteString(w, b.String())
				return
			}
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>k-1000</Key></Deleted>
  <Deleted><Key>k-1001</Key></Deleted>
</DeleteResult>`)
		})
		objs := make([]*minio.ObjectInfo, 1002)
		for i := range objs {
			objs[i] = &minio.ObjectInfo{Key: "k-" + strconv.Itoa(i)}
		}
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), objs)
		assert.Equal(t, int32(2), batch.Load())
		assert.Empty(t, errs)
		assert.Equal(t, opCounts{requests: 1, objects: 1002}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("cancelled after batch 1 records removed count and skips batch 2", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var batch atomic.Int32
		_, srv := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			if batch.Add(1) == 1 {
				var b strings.Builder
				b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
				for i := range 1000 {
					b.WriteString(`<Deleted><Key>k-` + strconv.Itoa(i) + `</Key></Deleted>`)
				}
				b.WriteString(`</DeleteResult>`)
				_, _ = io.WriteString(w, b.String())
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		})
		c, err := minio.New(strings.TrimPrefix(srv.URL, "http://"), &minio.Options{
			Creds:  credentials.NewStaticV4("access", "secret", ""),
			Region: "us-east-1",
			Transport: &cancelOnCloseTransport{
				base: srv.Client().Transport,
				onClose: func(req *http.Request) {
					if req.Method == http.MethodPost && req.URL.Query().Has("delete") {
						cancel()
					}
				},
			},
		})
		require.NoError(t, err)
		mc := &MinioClient{Client: c, Params: Params{BucketName: testBucket}}

		objs := make([]*minio.ObjectInfo, 1002)
		for i := range objs {
			objs[i] = &minio.ObjectInfo{Key: "k-" + strconv.Itoa(i)}
		}
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(ctx, objs)
		assert.Equal(t, int32(1), batch.Load())
		assert.Len(t, errs, 2)
		assert.ErrorIs(t, errs["k-1000"], context.Canceled)
		assert.ErrorIs(t, errs["k-1001"], context.Canceled)
		assert.Equal(t, opCounts{requests: 1, objects: 1000}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("empty 200 DeleteResult records one error and fails every key", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`)
		})
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), twoObjs)
		assert.Len(t, errs, 2)
		assert.Contains(t, errs, "a")
		assert.Contains(t, errs, "b")
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("200 refusing every object records one error and no completed call", func(t *testing.T) {
		mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Error><Key>a</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error>
  <Error><Key>b</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error>
</DeleteResult>`)
		})
		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(context.Background(), twoObjs)
		assert.Len(t, errs, 2)
		assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})

	t.Run("cancelled before call and in flight record nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release := make(chan struct{})
		defer close(release)
		mc, _ := newFakeS3Client(t, func(_ http.ResponseWriter, _ *http.Request) {
			cancel()
			<-release
		})

		before := readCounts(t, reg, OperationRemoveMany)
		errs := mc.RemoveObjects(cancelledContext(), twoObjs)
		assert.NotEmpty(t, errs)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationRemoveMany).minus(before))

		before = readCounts(t, reg, OperationRemoveMany)
		errs = mc.RemoveObjects(ctx, twoObjs)
		assert.NotEmpty(t, errs)
		assert.Equal(t, opCounts{}, readCounts(t, reg, OperationRemoveMany).minus(before))
	})
}
