package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/common"
	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	"github.com/minio/minio-go/v7"
)

func (m *MinioClient) ListObjects(ctx context.Context) ([]*minio.ObjectInfo, error) {
	return m.listObjects(ctx, "")
}

func (m *MinioClient) ListObjectsWithPrefix(ctx context.Context, prefix string) ([]*minio.ObjectInfo, error) {
	return m.listObjects(ctx, prefix)
}

func (m *MinioClient) listObjects(ctx context.Context, prefix string) ([]*minio.ObjectInfo, error) {
	startTime := time.Now()
	bucketName := m.Bucket()

	var objects []*minio.ObjectInfo

	opts := minio.ListObjectsOptions{Recursive: true, Prefix: prefix}
	objectCh := m.Client.ListObjects(ctx, bucketName, opts)

	for object := range objectCh {
		if object.Err != nil {
			log.Error(ctx, object.Err, "[%s] couldn't get the list of objects with prefix %q", bucketName, prefix)
			ObserveResult(ctx, OperationList, startTime, 0, object.Err)
			return nil, object.Err
		}
		objects = append(objects, common.Ref(object))
	}
	// minio-go stops listing without emitting an error when ctx ends between
	// pages; check ctx.Err() so a truncated listing is neither returned as
	// success nor recorded as a completed call.
	if err := ctx.Err(); err != nil {
		ObserveResult(ctx, OperationList, startTime, 0, err)
		return nil, err
	}

	ts := time.Since(startTime)
	// A routine successful LIST runs on every maintain/janitor pass (every
	// minute or faster on a busy stand). DEBUG keeps steady-state volume
	// from burying real anomalies (PR 708 review #27); ObserveResult still
	// carries it as a metric for anyone watching LIST cost over time.
	log.Debug(ctx, "[%s] Got list of %d object with prefix %q in %v", bucketName, len(objects), prefix, ts)
	ObserveResult(ctx, OperationList, startTime, len(objects), nil)

	return objects, nil
}

func (m *MinioClient) GetObject(ctx context.Context, objectName, localPath string) error {
	bucketName := m.Bucket()

	startTime := time.Now()
	opts := minio.GetObjectOptions{}
	object, err := m.Client.GetObject(ctx, bucketName, objectName, opts)
	if err != nil {
		log.Error(ctx, err, "[%s] couldn't get object [%s]", bucketName, objectName)
		ObserveResult(ctx, OperationGet, startTime, 0, err)
		return err
	}
	defer object.Close()

	if err := os.MkdirAll(localPath, 0700); err != nil && !os.IsExist(err) {
		log.Error(ctx, err, "[%s] couldn't create local directory '%s'", bucketName, localPath)
		return err
	}

	localFile, err := os.Create(fmt.Sprintf("%s/%s", localPath, objectName))
	if err != nil {
		log.Error(ctx, err, "[%s] couldn't open local file '%s' for object [%s/%s]", bucketName, localFile, objectName)
		return err
	}
	defer localFile.Close()

	startTime = time.Now()
	if _, err = io.Copy(localFile, object); err != nil {
		log.Error(ctx, err, "[%s] couldn't save local file '%s' for object [%s/%s]", bucketName, localFile, objectName)
		var pathErr *os.PathError
		if !errors.As(err, &pathErr) {
			ObserveResult(ctx, OperationGet, startTime, 0, err)
		}
		return err
	}
	ObserveResult(ctx, OperationGet, startTime, 1, nil)

	fstat, err := localFile.Stat()
	if err != nil {
		log.Error(ctx, err, "[%s] couldn't get stat for local file '%s'", bucketName, localFile)
		return err
	}

	ts := time.Since(startTime)
	log.Info(ctx, "[%s] Successfully downloaded object [%s] to %s (%d Mb) in %v",
		bucketName, objectName, localFile, fstat.Size(), ts)
	return nil
}

func (m *MinioClient) PutObject(ctx context.Context, filename, objectName string) (*minio.UploadInfo, error) {
	bucketName := m.Bucket()

	object, err := os.Open(filename)
	if err != nil {
		log.Error(ctx, err, "[%s] couldn't open file '%s'", bucketName, filename)
		return nil, err
	}
	defer object.Close()

	objectStat, err := object.Stat()
	if err != nil {
		log.Error(ctx, err, "[%s] couldn't get stat for file '%s'", bucketName, filename)
		return nil, err
	}

	startTime := time.Now()
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream"}
	info, err := m.Client.PutObject(ctx, bucketName, objectName, object, objectStat.Size(), opts)
	var pathErr *os.PathError
	if err == nil || !errors.As(err, &pathErr) {
		ObserveResult(ctx, OperationPut, startTime, 1, err)
	}
	if err != nil {
		log.Error(ctx, err, "[%s] couldn't upload file '%s' [%d bytes] as object '%s'",
			bucketName, filename, objectStat.Size(), objectName)
		return nil, err
	}

	mBytes := info.Size / 1024 / 1024
	ts := time.Since(startTime)
	log.Info(ctx, "[%s] Successfully uploaded '%s' (%d Mb) in %v",
		bucketName, objectName, mBytes, ts)
	return &info, nil
}

func (m *MinioClient) RemoveObject(ctx context.Context, objectName, versionId string) error {
	startTime := time.Now()
	bucketName := m.Bucket()

	opts := minio.RemoveObjectOptions{
		GovernanceBypass: true,
		VersionID:        versionId,
	}
	err := m.Client.RemoveObject(ctx, bucketName, objectName, opts)
	ObserveResult(ctx, OperationRemove, startTime, 1, err)
	if err != nil {
		log.Error(ctx, err, "[%s] couldn't remove object [%s]", bucketName, objectName)
		return err
	}

	ts := time.Since(startTime)
	log.Info(ctx, "[%s] Successfully removed object [%s] in %v", bucketName, objectName, ts)
	return nil
}

// RemoveObjects bulk-deletes objList from the client's bucket and returns a
// map of object keys whose deletion failed.
//
// Under [OperationRemoveMany], a call that removes at least one object records
// one completed call with the removed count, and also records one error when
// S3 refused or omitted other entries in the same response. A call that removes
// no objects records one error (or nothing when ctx ended the call). An empty
// objList sends no request and records nothing.
func (m *MinioClient) RemoveObjects(ctx context.Context, objList []*minio.ObjectInfo) map[string]error {
	errs := make(map[string]error)
	if len(objList) == 0 {
		return errs
	}

	startTime := time.Now()
	bucketName := m.Bucket()

	const maxDeleteBatch = 1000
	type deleteTarget struct {
		key       string
		versionID string
	}

	removed := 0
	var firstErr error
	for start := 0; start < len(objList); start += maxDeleteBatch {
		batch := objList[start:min(start+maxDeleteBatch, len(objList))]
		if ctxErr := ctx.Err(); ctxErr != nil {
			for _, obj := range objList[start:] {
				if _, exists := errs[obj.Key]; !exists {
					errs[obj.Key] = ctxErr
				}
			}
			break
		}

		pending := make(map[deleteTarget]int, len(batch))
		ch := make(chan minio.ObjectInfo, len(batch))
		for _, obj := range batch {
			pending[deleteTarget{key: obj.Key, versionID: obj.VersionID}]++
			ch <- *obj
		}
		close(ch)
		resultCh := m.Client.RemoveObjectsWithResult(ctx, bucketName, ch, minio.RemoveObjectsOptions{GovernanceBypass: true})

		var batchReqErr error
		for res := range resultCh {
			target := deleteTarget{key: res.ObjectName, versionID: res.ObjectVersionID}
			if res.Err != nil {
				if res.ObjectName == "" {
					if batchReqErr == nil {
						batchReqErr = res.Err
					}
					log.Error(ctx, res.Err, "[%s] couldn't remove objects", bucketName)
					errs[""] = res.Err
					if firstErr == nil {
						firstErr = res.Err
					}
				} else if pending[target] > 0 {
					pending[target]--
					log.Error(ctx, res.Err, "[%s] couldn't remove object [%s]", bucketName, res.ObjectName)
					errs[res.ObjectName] = res.Err
					if firstErr == nil {
						firstErr = res.Err
					}
				}
			} else if pending[target] > 0 {
				pending[target]--
				removed++
			}
		}

		if ctxErr := ctx.Err(); ctxErr != nil {
			for _, obj := range batch {
				if pending[deleteTarget{key: obj.Key, versionID: obj.VersionID}] > 0 {
					if _, exists := errs[obj.Key]; !exists {
						errs[obj.Key] = ctxErr
					}
				}
			}
			continue
		}

		unackedErr := batchReqErr
		if unackedErr == nil {
			unackedErr = errors.New("bulk delete returned no outcome for object")
		}
		for _, obj := range batch {
			if pending[deleteTarget{key: obj.Key, versionID: obj.VersionID}] > 0 {
				if _, exists := errs[obj.Key]; !exists {
					errs[obj.Key] = unackedErr
				}
				if firstErr == nil {
					firstErr = unackedErr
				}
			}
		}
	}

	switch {
	case removed > 0:
		ObserveResult(ctx, OperationRemoveMany, startTime, removed, nil)
		if firstErr != nil {
			ObserveResult(ctx, OperationRemoveMany, startTime, 0, firstErr)
		}
	case firstErr != nil:
		ObserveResult(ctx, OperationRemoveMany, startTime, 0, firstErr)
	default:
		ObserveResult(ctx, OperationRemoveMany, startTime, 0, ctx.Err())
	}

	ts := time.Since(startTime)
	log.Info(ctx, "[%s] Successfully removed %d objects in %v", bucketName, removed, ts)
	return errs
}
