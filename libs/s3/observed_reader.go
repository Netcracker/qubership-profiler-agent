package s3

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
)

// ObservedReaderAt wraps the ranged reads of one opened S3 object and records
// each read that reaches S3 through [ObserveResult] under [OperationGet] with
// zero objects, since opening the object already counted it. It is safe for
// concurrent use when the wrapped reader is.
//
// A read at an offset outside [0, size) records nothing, because the minio
// client answers it with io.EOF without a request. After the first error (a
// NoSuchKey response included) and after Close, no later read records
// anything: the minio client keeps the first error and returns it from every
// later read without a request. A NoSuchKey error still records one completed
// call via [ObserveResult] before stopping.
type ObservedReaderAt struct {
	ctx  context.Context
	r    io.ReaderAt
	size int64

	mu     sync.Mutex
	closed bool
	failed bool
}

// NewObservedReaderAt wraps r, an object of size bytes opened under ctx.
// ctx decides whether a failed read was cancelled by the caller; see
// [ObserveResult].
func NewObservedReaderAt(ctx context.Context, r io.ReaderAt, size int64) *ObservedReaderAt {
	return &ObservedReaderAt{ctx: ctx, r: r, size: size}
}

// ReadAt implements [io.ReaderAt].
func (o *ObservedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off >= o.size || o.isStopped() {
		return o.r.ReadAt(p, off)
	}
	start := time.Now()
	n, err := o.r.ReadAt(p, off)
	if err == nil || errors.Is(err, io.EOF) {
		// The last range of an object ends in io.EOF.
		ObserveResult(o.ctx, OperationGet, start, 0, nil)
		return n, err
	}
	if o.markFailed() {
		ObserveResult(o.ctx, OperationGet, start, 0, err)
	}
	return n, err
}

// Close stops future reads from recording without suppressing the outcome of
// an in-flight read that already started. It does not close the wrapped reader.
func (o *ObservedReaderAt) Close() {
	o.mu.Lock()
	o.closed = true
	o.mu.Unlock()
}

func (o *ObservedReaderAt) isStopped() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.closed || o.failed
}

// markFailed reports whether this call is the first failure on this reader, so
// that of two concurrent reads failing with the same error only one records it
// while a concurrent Close cannot suppress an in-flight failure.
func (o *ObservedReaderAt) markFailed() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	first := !o.failed
	o.failed = true
	return first
}

// OpenedObject is an S3 object opened for ranged reads through
// [MinioClient.Open]. Each ReadAt that reaches S3 records under [OperationGet]
// via [ObservedReaderAt], and Close stops recording before closing the
// underlying minio object.
type OpenedObject struct {
	obj    *minio.Object
	reader *ObservedReaderAt
	size   int64
}

// ReadAt implements [io.ReaderAt].
func (o *OpenedObject) ReadAt(p []byte, off int64) (int, error) { return o.reader.ReadAt(p, off) }

// Size returns the object's size in bytes from the HEAD response at open time.
func (o *OpenedObject) Size() int64 { return o.size }

// Close implements [io.Closer].
func (o *OpenedObject) Close() error {
	o.reader.Close()
	return o.obj.Close()
}

// Open opens key in the client's bucket for ranged reads and verifies its
// existence and size with a Stat (HEAD) request. It records the HEAD outcome
// under [OperationGet] (counting one object on success and zero on NoSuchKey)
// and returns an [OpenedObject] whose ranged reads record under [OperationGet].
func (m *MinioClient) Open(ctx context.Context, key string) (*OpenedObject, error) {
	start := time.Now()
	obj, err := m.Client.GetObject(ctx, m.Bucket(), key, minio.GetObjectOptions{})
	if err != nil {
		ObserveResult(ctx, OperationGet, start, 0, err)
		return nil, err
	}
	// GetObject is lazy; Stat is the first round trip and surfaces a 404 of a
	// concurrently deleted key here.
	stat, err := obj.Stat()
	if err != nil {
		_ = obj.Close()
		ObserveResult(ctx, OperationGet, start, 0, err)
		return nil, err
	}
	ObserveResult(ctx, OperationGet, start, 1, nil)
	return &OpenedObject{
		obj:    obj,
		reader: NewObservedReaderAt(ctx, obj, stat.Size),
		size:   stat.Size,
	}, nil
}
