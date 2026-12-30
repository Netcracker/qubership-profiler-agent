package s3

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scriptedReaderAt answers each ReadAt with the next scripted result and
// repeats the last one once the script runs out, as a minio object replays
// its first error.
type scriptedReaderAt struct {
	results []readResult
	calls   int
}

type readResult struct {
	n   int
	err error
}

func (r *scriptedReaderAt) ReadAt(_ []byte, _ int64) (int, error) {
	i := min(r.calls, len(r.results)-1)
	r.calls++
	return r.results[i].n, r.results[i].err
}

const observedSize = 100

// readGets performs one ReadAt at each offset and returns the metric delta on
// the "get" series together with every (n, err) returned by ReadAt.
func readGets(t *testing.T, ctx context.Context, fake *scriptedReaderAt, offsets ...int64) (opCounts, []readResult) {
	t.Helper()
	reg := newTestRegistry()
	r := NewObservedReaderAt(ctx, fake, observedSize)
	before := readCounts(t, reg, OperationGet)
	got := make([]readResult, 0, len(offsets))
	for _, off := range offsets {
		n, err := r.ReadAt(make([]byte, 10), off)
		got = append(got, readResult{n: n, err: err})
	}
	return readCounts(t, reg, OperationGet).minus(before), got
}

func TestObservedReaderAt_SuccessfulReadsCountRequestsNotObjects(t *testing.T) {
	fake := &scriptedReaderAt{results: []readResult{{10, nil}}}
	counts, results := readGets(t, context.Background(), fake, 0, 10, 20)
	assert.Equal(t, opCounts{requests: 3}, counts)
	assert.Equal(t, []readResult{{10, nil}, {10, nil}, {10, nil}}, results)
}

// A read of the last byte is inside the object and reaches S3, and it ends
// in io.EOF.
func TestObservedReaderAt_ReadEndingInEOFIsASuccess(t *testing.T) {
	fake := &scriptedReaderAt{results: []readResult{{1, io.EOF}}}
	counts, results := readGets(t, context.Background(), fake, observedSize-1)
	assert.Equal(t, opCounts{requests: 1}, counts)
	assert.Equal(t, []readResult{{1, io.EOF}}, results)
}

func TestObservedReaderAt_OffsetOutsideTheObjectRecordsNothing(t *testing.T) {
	for _, c := range []struct {
		name string
		off  int64
	}{
		{"negative", -1},
		{"at size", observedSize},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := &scriptedReaderAt{results: []readResult{{0, io.EOF}}}
			counts, results := readGets(t, context.Background(), fake, c.off)
			assert.Equal(t, opCounts{}, counts)
			assert.Equal(t, []readResult{{0, io.EOF}}, results)
			assert.Equal(t, 1, fake.calls, "ReadAt(_, %d) is still delegated", c.off)
		})
	}
}

// The minio client returns the first error again from every later read of
// the object without a request, so only the first counts.
func TestObservedReaderAt_FailureCountsOncePerObject(t *testing.T) {
	err503 := errors.New("503 slow down")
	fake := &scriptedReaderAt{results: []readResult{{0, err503}}}
	counts, results := readGets(t, context.Background(), fake, 0, 10, 20)
	assert.Equal(t, opCounts{errors: 1}, counts)
	assert.Equal(t, []readResult{{0, err503}, {0, err503}, {0, err503}}, results)
	assert.Equal(t, 3, fake.calls)
}

func TestObservedReaderAt_NoSuchKeyCountsCompletedAndStops(t *testing.T) {
	gone := minio.ErrorResponse{Code: "NoSuchKey", StatusCode: 404}

	t.Run("on first read", func(t *testing.T) {
		fake := &scriptedReaderAt{results: []readResult{{0, gone}}}
		counts, results := readGets(t, context.Background(), fake, 0, 10)
		assert.Equal(t, opCounts{requests: 1}, counts)
		assert.Equal(t, []readResult{{0, gone}, {0, gone}}, results)
	})

	t.Run("after a successful read", func(t *testing.T) {
		fake := &scriptedReaderAt{results: []readResult{{10, nil}, {0, gone}}}
		counts, results := readGets(t, context.Background(), fake, 0, 10, 20)
		assert.Equal(t, opCounts{requests: 2}, counts)
		assert.Equal(t, []readResult{{10, nil}, {0, gone}, {0, gone}}, results)
	})
}

// barrierReaderAt holds two concurrent ReadAt calls until both have entered
// and then fails both, exercising ObservedReaderAt's single-failure guarantee.
type barrierReaderAt struct {
	started sync.WaitGroup
	err     error
}

func (r *barrierReaderAt) ReadAt([]byte, int64) (int, error) {
	r.started.Done()
	r.started.Wait()
	return 0, r.err
}

func TestObservedReaderAt_ConcurrentFailuresCountOnce(t *testing.T) {
	err503 := errors.New("503 slow down")
	fake := &barrierReaderAt{err: err503}
	fake.started.Add(2)

	reg := newTestRegistry()
	r := NewObservedReaderAt(context.Background(), fake, observedSize)
	before := readCounts(t, reg, OperationGet)

	var wg sync.WaitGroup
	results := make([]readResult, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			n, err := r.ReadAt(make([]byte, 10), int64(idx*10))
			results[idx] = readResult{n: n, err: err}
		}(i)
	}
	wg.Wait()

	assert.Equal(t, opCounts{errors: 1}, readCounts(t, reg, OperationGet).minus(before))
	assert.Equal(t, []readResult{{0, err503}, {0, err503}}, results)
}

func TestObservedReaderAt_FailureUnderCancelledCallerRecordsNothing(t *testing.T) {
	fake := &scriptedReaderAt{results: []readResult{{0, context.Canceled}}}
	counts, results := readGets(t, cancelledContext(), fake, 0)
	assert.Equal(t, opCounts{}, counts)
	assert.Equal(t, []readResult{{0, context.Canceled}}, results)
}

func TestObservedReaderAt_ReadAfterCloseRecordsNothing(t *testing.T) {
	reg := newTestRegistry()
	fake := &scriptedReaderAt{results: []readResult{{10, nil}}}
	r := NewObservedReaderAt(context.Background(), fake, observedSize)
	before := readCounts(t, reg, OperationGet)
	r.Close()
	n, err := r.ReadAt(make([]byte, 10), 0)
	require.NoError(t, err)
	assert.Equal(t, 10, n, "ReadAt after Close is still delegated")
	assert.Equal(t, opCounts{}, readCounts(t, reg, OperationGet).minus(before))
}

type blockingReaderAt struct {
	entered chan struct{}
	release chan struct{}
	err     error
}

func (r *blockingReaderAt) ReadAt([]byte, int64) (int, error) {
	close(r.entered)
	<-r.release
	return 0, r.err
}

func TestObservedReaderAt_ConcurrentCloseWaitsForInFlightOutcome(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want opCounts
	}{
		{"S3 error", errors.New("503 slow down"), opCounts{errors: 1}},
		{"NoSuchKey", minio.ErrorResponse{Code: "NoSuchKey", StatusCode: 404}, opCounts{requests: 1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := &blockingReaderAt{
				entered: make(chan struct{}),
				release: make(chan struct{}),
				err:     c.err,
			}
			reg := newTestRegistry()
			r := NewObservedReaderAt(context.Background(), fake, observedSize)
			before := readCounts(t, reg, OperationGet)

			readDone := make(chan readResult, 1)
			go func() {
				n, err := r.ReadAt(make([]byte, 10), 0)
				readDone <- readResult{n: n, err: err}
			}()

			<-fake.entered
			closeDone := make(chan struct{})
			go func() {
				r.Close()
				close(closeDone)
			}()

			select {
			case <-closeDone:
				t.Fatal("Close returned while an admitted ReadAt was still in flight")
			case <-time.After(20 * time.Millisecond):
			}

			close(fake.release)
			res := <-readDone
			<-closeDone

			assert.Equal(t, readResult{n: 0, err: c.err}, res)
			assert.Equal(t, c.want, readCounts(t, reg, OperationGet).minus(before))
		})
	}
}

func TestOpenedObject_ConcurrentCloseMatchesRequestsAndNeverErrors(t *testing.T) {
	reg := newTestRegistry()
	lastMod := time.Unix(0, 0).UTC().Format(http.TimeFormat)
	payload := "0123456789"
	var getRequests atomic.Int32
	mc, _ := newFakeS3Client(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Last-Modified", lastMod)
		w.Header().Set("ETag", `"etag-race"`)
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusOK)
			return
		}
		getRequests.Add(1)
		w.Header().Set("Content-Range", "bytes 0-3/10")
		w.Header().Set("Content-Length", "4")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, payload[:4])
	})

	for range 25 {
		obj, err := mc.Open(context.Background(), "obj.bin")
		require.NoError(t, err)

		before := readCounts(t, reg, OperationGet)
		getsBefore := getRequests.Load()
		start := make(chan struct{})
		var readErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, readErr = obj.ReadAt(make([]byte, 4), 0)
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = obj.Close()
		}()
		close(start)
		wg.Wait()

		delta := readCounts(t, reg, OperationGet).minus(before)
		getsDelta := getRequests.Load() - getsBefore
		if readErr == nil {
			assert.Equal(t, opCounts{requests: 1}, delta, "a completed ReadAt must record exactly one get")
			assert.Equal(t, int32(1), getsDelta)
		} else {
			assert.Equal(t, opCounts{}, delta, "a ReadAt after Close must record neither a request nor an error")
			assert.Zero(t, getsDelta)
		}
	}
}
