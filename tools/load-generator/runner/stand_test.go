package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two runners that resolve different namespaces would take different Leases
// and drive the same fleet, so the order is part of the lock's contract.
func TestNewStandPicksTheNamespace(t *testing.T) {
	kubeconfig := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(kubeconfig, []byte(`apiVersion: v1
kind: Config
clusters:
  - name: c
    cluster: {server: "https://127.0.0.1:6443"}
users:
  - name: u
    user: {token: t}
contexts:
  - name: ctx
    context: {cluster: c, user: u, namespace: from-context}
current-context: ctx
`), 0o600))
	t.Setenv("KUBECONFIG", kubeconfig)

	cases := []struct {
		name, flag, podNamespace, want string
	}{
		{"the flag wins", "from-flag", "from-pod", "from-flag"},
		{"POD_NAMESPACE comes next", "", "from-pod", "from-pod"},
		{"the context comes last", "", "", "from-context"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.podNamespace == "" {
				unsetEnv(t, "POD_NAMESPACE")
			} else {
				t.Setenv("POD_NAMESPACE", c.podNamespace)
			}
			st, err := newStand(c.flag)
			require.NoError(t, err)
			assert.Equal(t, c.want, st.namespace)
		})
	}
}
