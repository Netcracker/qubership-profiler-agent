package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const collectorDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"

func standWithCollector(t *testing.T) *stand {
	t.Helper()
	st := fakeStand()
	_, err := st.client.CoreV1().Pods(st.namespace).Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "profiler-backend-collector-0", Namespace: st.namespace},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: "collector", Image: "ghcr.io/netcracker/profiler-backend:main",
			ImageID: "ghcr.io/netcracker/profiler-backend@" + collectorDigest,
			State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	return st
}

func TestRecordImagesArchivesWhatRuns(t *testing.T) {
	dir := t.TempDir()
	pinned := map[string]string{"backend": "profiler-backend@" + collectorDigest, "runner": "CHANGE-ME"}
	require.NoError(t, recordImages(context.Background(), standWithCollector(t), pinned, dir))

	raw, err := os.ReadFile(filepath.Join(dir, "images.json"))
	require.NoError(t, err)
	var got []runningImage
	require.NoError(t, json.Unmarshal(raw, &got))
	require.Len(t, got, 1)
	assert.Equal(t, "profiler-backend-collector-0", got[0].Pod)
	assert.Contains(t, got[0].ImageID, collectorDigest)
}

func TestRecordImagesRefusesAPinThatDoesNotRun(t *testing.T) {
	pinned := map[string]string{"backend": "profiler-backend@sha256:2222222222222222222222222222222222222222222222222222222222222222"}
	err := recordImages(context.Background(), standWithCollector(t), pinned, t.TempDir())
	require.ErrorContains(t, err, "images.backend pins")
}

func TestRecordImagesIgnoresAFinishedContainer(t *testing.T) {
	st := fakeStand()
	// A retained Job of an older release is the only pod with the digest.
	_, err := st.client.CoreV1().Pods(st.namespace).Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "old-job-x7k2p", Namespace: st.namespace},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: "runner", ImageID: "ghcr.io/netcracker/profiler-backend@" + collectorDigest,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
		}}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	dir := t.TempDir()
	err = recordImages(context.Background(), st, map[string]string{"backend": "profiler-backend@" + collectorDigest}, dir)
	require.ErrorContains(t, err, "no running container")

	raw, err := os.ReadFile(filepath.Join(dir, "images.json"))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"running": false`, "images.json still lists the finished container")
}
