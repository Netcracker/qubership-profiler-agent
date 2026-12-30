package collector

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/Netcracker/qubership-profiler-backend/libs/collector/hotstore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestS3ObjectStorePutFileLocalErrorIsMarkedLocal(t *testing.T) {
	store := &S3ObjectStore{}
	err := store.PutFile(context.Background(), "parquet/v1/short_clean/x/missing.parquet",
		filepath.Join(t.TempDir(), "does-not-exist.parquet"))
	require.Error(t, err)
	assert.True(t, hotstore.IsLocalUploadError(err), "missing local file error: %v", err)
	assert.False(t, hotstore.IsPermanentUploadError(err), "local error must not be classified as permanent S3 rejection: %v", err)
}
