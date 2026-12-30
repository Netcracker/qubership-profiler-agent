package collector

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotstore"
	"github.com/Netcracker/qubership-profiler-backend/libs/s3"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// storeAt returns an S3ObjectStore whose endpoint is addr (host:port).
func storeAt(t *testing.T, addr string) *S3ObjectStore {
	t.Helper()
	client, err := minio.New(addr, &minio.Options{
		Creds:  credentials.NewStaticV4("ak", "sk", ""),
		Region: "us-east-1", // no bucket-location request before the PUT
	})
	require.NoError(t, err)
	return NewS3ObjectStore(&s3.MinioClient{Client: client, Params: s3.Params{BucketName: "bucket"}}, "")
}

// answerNothing reads each request and holds its response until the client
// disconnects.
func answerNothing(t *testing.T) (addr string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
}

// readNothing accepts connections and never reads from them.
func readNothing(t *testing.T) (addr string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var conns []net.Conn
		for {
			conn, err := ln.Accept()
			if err != nil {
				for _, c := range conns {
					_ = c.Close()
				}
				return
			}
			conns = append(conns, conn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})
	return ln.Addr().String()
}

// TestPutReturnsAtDeadline pins that the context deadline ends a PUT that S3
// never completes, the client's internal retries included, and that the error
// is not a permanent rejection.
func TestPutReturnsAtDeadline(t *testing.T) {
	const bodySize = 12 << 20 // larger than the socket buffers, so readNothing blocks the write
	path := filepath.Join(t.TempDir(), "sealed.parquet")
	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte{1}, bodySize), 0o644))

	for name, serve := range map[string]func(*testing.T) string{
		"S3 reads the body and never answers": answerNothing,
		"S3 never reads the body":             readNothing,
	} {
		t.Run(name, func(t *testing.T) {
			store := storeAt(t, serve(t))
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			returned := make(chan error, 1)
			go func() { returned <- store.PutFile(ctx, "k", path) }()
			select {
			case err := <-returned:
				require.Error(t, err)
				assert.ErrorIs(t, ctx.Err(), context.DeadlineExceeded, "PutFile returned before the deadline: %v", err)
				assert.False(t, hotstore.IsPermanentUploadError(err), "a timeout is transient: %v", err)
			case <-time.After(20 * time.Second):
				t.Fatal("PutFile still running 20s after the call, with a 500ms deadline")
			}
		})
	}
}
