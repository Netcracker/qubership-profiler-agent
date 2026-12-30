package main

import (
	"fmt"
	"os"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// stand is the Kubernetes namespace the run drives: it holds the stand lock,
// the active-fault registry, and the pods whose images the run records.
type stand struct {
	client    kubernetes.Interface
	namespace string
}

// newStand resolves the cluster the way kubectl does (KUBECONFIG or the
// default path, falling back to the in-cluster service account). The
// namespace is the flag value, else POD_NAMESPACE (the runner Job sets it),
// else the kubeconfig context's namespace.
func newStand(namespace string) (*stand, error) {
	cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{})
	cfg, err := cc.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("cannot load cluster access from the kubeconfig or the in-cluster service account: %w", err)
	}
	if namespace == "" {
		namespace = os.Getenv("POD_NAMESPACE")
	}
	if namespace == "" {
		if namespace, _, err = cc.Namespace(); err != nil {
			return nil, err
		}
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &stand{client: client, namespace: namespace}, nil
}
