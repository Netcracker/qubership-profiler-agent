package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// runningImage is one container of a stand pod as the kubelet reports it.
// ImageID carries the digest that actually runs, whatever tag the pod spec
// named.
type runningImage struct {
	Pod       string `json:"pod"`
	Container string `json:"container"`
	Image     string `json:"image"`
	ImageID   string `json:"imageID"`
	// Running is false for a container that has exited or not started yet,
	// such as one of a finished Job's pod: it proves nothing about what the
	// stand runs now.
	Running bool `json:"running"`
}

// standImages lists the containers of every pod in the stand namespace,
// sorted by pod and container.
func standImages(ctx context.Context, st *stand) ([]runningImage, error) {
	pods, err := st.client.CoreV1().Pods(st.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("pods in %s: %w", st.namespace, err)
	}
	var out []runningImage
	for _, p := range pods.Items {
		for _, c := range p.Status.ContainerStatuses {
			out = append(out, runningImage{Pod: p.Name, Container: c.Name, Image: c.Image, ImageID: c.ImageID,
				Running: c.State.Running != nil})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Pod != out[j].Pod {
			return out[i].Pod < out[j].Pod
		}
		return out[i].Container < out[j].Container
	})
	return out, nil
}

// checkPinnedImages refuses the run when a spec image pinned by digest
// (name@sha256:...) does not run in the stand: only running containers
// count. Entries without a digest are labels and are only archived.
func checkPinnedImages(pinned map[string]string, running []runningImage) error {
	keys := make([]string, 0, len(pinned))
	for k := range pinned {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		_, digest, ok := strings.Cut(pinned[key], "@")
		if !ok || !strings.HasPrefix(digest, "sha256:") {
			continue
		}
		found := false
		for _, r := range running {
			if !r.Running {
				continue
			}
			if strings.HasSuffix(r.ImageID, "@"+digest) || r.ImageID == digest {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("images.%s pins %s, but no running container in the stand has it; see images.json in the run "+
				"directory for what runs", key, pinned[key])
		}
	}
	return nil
}

// recordImages archives what the stand runs as images.json and checks the
// spec's pinned digests against it.
func recordImages(ctx context.Context, st *stand, pinned map[string]string, dir string) error {
	running, err := standImages(ctx, st)
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(running, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "images.json"), append(raw, '\n'), 0o644); err != nil {
		return err
	}
	return checkPinnedImages(pinned, running)
}
