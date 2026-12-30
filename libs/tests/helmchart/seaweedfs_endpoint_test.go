package helmchart

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seaweedfsArgs turns the subchart on, clears the explicit endpoint that
// renderChart sets, and gives SeaweedFS the key pair the chart requires to
// match s3.auth.
var seaweedfsArgs = []string{
	"--set", "s3.endpoint=",
	"--set", "seaweedfs.enabled=true",
	"--set", "seaweedfs.s3.credentials.admin.accessKey=test",
	"--set", "seaweedfs.s3.credentials.admin.secretKey=test",
}

// perComponent replaces the all-in-one pod with the per-component workloads
// that the standalone and filer-hosted gateways run next to.
var perComponent = []string{
	"--set", "seaweedfs.allInOne.enabled=false",
	"--set", "seaweedfs.master.enabled=true",
	"--set", "seaweedfs.volume.enabled=true",
	"--set", "seaweedfs.filer.enabled=true",
}

var (
	s3EndpointLine = regexp.MustCompile(`(?m)^  s3-endpoint: "http://([^:"]+):(\d+)"\r?$`)
	s3PortLine     = regexp.MustCompile(`- name: "swfs-s3"\n\s+port: (\d+)\n`)
)

// serviceS3Port returns the swfs-s3 port of the Service named name in the
// rendered manifests. It searches that Service's own YAML document only, so a
// Service without an S3 port is reported as missing instead of borrowing the
// port of a Service rendered after it.
func serviceS3Port(manifests, name string) (string, bool) {
	header := fmt.Sprintf("\nkind: Service\nmetadata:\n  name: %s\n", name)
	for _, doc := range strings.Split(manifests, "\n---\n") {
		if !strings.Contains(doc, header) {
			continue
		}
		if m := s3PortLine.FindStringSubmatch(doc); m != nil {
			return m[1], true
		}
		return "", false
	}
	return "", false
}

// TestSeaweedfsEndpointMatchesGatewayService checks that the default
// s3-endpoint names a Service the subchart renders, on the port that Service
// exposes for S3. The subchart runs the gateway in the all-in-one pod, as a
// standalone Deployment, or inside the filer, and each mode reads its port
// from a different key.
func TestSeaweedfsEndpointMatchesGatewayService(t *testing.T) {
	tests := []struct {
		name string
		args []string
		host string
		port string
	}{
		{
			name: "all-in-one on the default port",
			host: "render-test-seaweedfs-all-in-one",
			port: "8333",
		},
		{
			name: "all-in-one on its own port",
			args: []string{"--set", "seaweedfs.allInOne.s3.port=9222", "--set", "seaweedfs.s3.port=9444"},
			host: "render-test-seaweedfs-all-in-one",
			port: "9222",
		},
		{
			name: "all-in-one inherits s3.port",
			args: []string{"--set", "seaweedfs.s3.port=9444"},
			host: "render-test-seaweedfs-all-in-one",
			port: "9444",
		},
		{
			name: "standalone gateway ignores the all-in-one port",
			args: append([]string{
				"--set", "seaweedfs.s3.enabled=true",
				"--set", "seaweedfs.s3.port=9444",
				"--set", "seaweedfs.allInOne.s3.port=9222",
			}, perComponent...),
			host: "render-test-seaweedfs-s3",
			port: "9444",
		},
		{
			// The filer stores through the all-in-one pod's master; the
			// subchart renders no master of its own with these values.
			name: "standalone gateway beside an all-in-one pod without one",
			args: []string{
				"--set", "seaweedfs.allInOne.s3.enabled=false",
				"--set", "seaweedfs.filer.enabled=true",
				"--set", "seaweedfs.s3.enabled=true",
				"--set", "global.seaweedfs.masterServer=render-test-seaweedfs-all-in-one:9333",
			},
			host: "render-test-seaweedfs-s3",
			port: "8333",
		},
		{
			name: "standalone gateway wins over a filer-hosted one",
			args: append([]string{
				"--set", "seaweedfs.s3.enabled=true",
				"--set", "seaweedfs.s3.port=9444",
				"--set", "seaweedfs.filer.s3.enabled=true",
				"--set", "seaweedfs.filer.s3.port=9555",
			}, perComponent...),
			host: "render-test-seaweedfs-s3",
			port: "9444",
		},
		{
			name: "filer-hosted gateway",
			args: append([]string{
				"--set", "seaweedfs.filer.s3.enabled=true",
				"--set", "seaweedfs.filer.s3.port=9444",
			}, perComponent...),
			host: "render-test-seaweedfs-s3",
			port: "9444",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := append(append([]string{}, seaweedfsArgs...), tt.args...)
			out := renderChart(t, args...)

			endpoint := s3EndpointLine.FindStringSubmatch(out)
			require.NotNil(t, endpoint, "the ConfigMap must carry an s3-endpoint")
			assert.Equal(t, tt.host, endpoint[1])
			assert.Equal(t, tt.port, endpoint[2])

			port, ok := serviceS3Port(out, endpoint[1])
			require.True(t, ok, "the subchart must render Service %s with an S3 port", endpoint[1])
			assert.Equal(t, endpoint[2], port, "the endpoint port must be the one the Service exposes")
		})
	}
}

// TestSeaweedfsWithoutGatewayFailsRender checks that the render stops when the
// subchart is on but no pod runs an S3 gateway, instead of pointing the
// workloads at a gateway that cannot serve. The subchart renders the s3
// Service for s3.enabled or filer.s3.enabled even without the filer, which
// both gateways need: the filer-hosted one runs in the filer pod, and the
// standalone one connects to the filer-client Service.
func TestSeaweedfsWithoutGatewayFailsRender(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{
			name: "all-in-one without its gateway",
			args: []string{"--set", "seaweedfs.allInOne.s3.enabled=false"},
		},
		{
			name: "standalone gateway without the filer",
			args: []string{
				"--set", "seaweedfs.allInOne.s3.enabled=false",
				"--set", "seaweedfs.s3.enabled=true",
			},
		},
		{
			name: "filer-hosted gateway without the filer",
			args: []string{
				"--set", "seaweedfs.allInOne.s3.enabled=false",
				"--set", "seaweedfs.filer.s3.enabled=true",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := append(append([]string{}, seaweedfsArgs...), tt.args...)
			out, err := renderChartE(t, args...)
			require.Error(t, err, "helm template must fail: %s", out)
			assert.Contains(t, out, "the subchart runs no S3 gateway")
		})
	}
}

// TestStorageValueChecksFailRender checks that the render stops, with a message
// naming the key to fix, when the storage values cannot work or carry over from
// a chart version with the built-in MinIO.
func TestStorageValueChecksFailRender(t *testing.T) {
	const mismatch = "seaweedfs.s3.credentials.admin must carry the same accessKey and secretKey as s3.auth"
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "access keys differ",
			args: append(append([]string{}, seaweedfsArgs...), "--set", "seaweedfs.s3.credentials.admin.accessKey=other"),
			want: mismatch,
		},
		{
			name: "secret keys differ",
			args: append(append([]string{}, seaweedfsArgs...), "--set", "seaweedfs.s3.credentials.admin.secretKey=other"),
			want: mismatch,
		},
		{
			// `helm upgrade --reuse-values` from a chart without the subchart
			// leaves the key unset, and Helm then enables the subchart.
			name: "seaweedfs.enabled is unset",
			args: []string{"--set", "seaweedfs.enabled=null"},
			want: "seaweedfs.enabled is not true or false",
		},
		{
			name: "built-in MinIO is still enabled",
			args: []string{"--set", "minio.enabled=true"},
			want: "minio.* values are no longer supported",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := renderChartE(t, tt.args...)
			require.Error(t, err, "helm template must fail: %s", out)
			assert.Contains(t, out, tt.want)
		})
	}
}

// TestSeaweedfsConfigSecretSource checks that a config Secret turns off the
// comparison of the inline key pairs only when the selected gateway reads it.
// A key left over from another mode must not hide a mismatch. Only the
// all-in-one pod falls back to the keys of the other modes.
func TestSeaweedfsConfigSecretSource(t *testing.T) {
	const (
		allInOneKey   = "seaweedfs.allInOne.s3.existingConfigSecret"
		standaloneKey = "seaweedfs.s3.existingConfigSecret"
		filerKey      = "seaweedfs.filer.s3.existingConfigSecret"
	)
	gateways := []struct {
		name string
		args []string
		// read lists the keys the gateway takes its config Secret from.
		read []string
	}{
		{name: "all-in-one", read: []string{allInOneKey, standaloneKey, filerKey}},
		{
			name: "standalone",
			args: append([]string{"--set", "seaweedfs.s3.enabled=true"}, perComponent...),
			read: []string{standaloneKey},
		},
		{
			name: "filer-hosted",
			args: append([]string{"--set", "seaweedfs.filer.s3.enabled=true"}, perComponent...),
			read: []string{filerKey},
		},
	}
	for _, gw := range gateways {
		for _, key := range []string{allInOneKey, standaloneKey, filerKey} {
			t.Run(gw.name+" with "+key, func(t *testing.T) {
				args := append(append([]string{}, seaweedfsArgs...), gw.args...)
				out, err := renderChartE(t, append(args,
					"--set", "seaweedfs.s3.credentials.admin.secretKey=other",
					"--set", key+"=s3-config")...)
				if slices.Contains(gw.read, key) {
					require.NoError(t, err, "helm template failed: %s", out)
					assert.Contains(t, out, "secretName: s3-config")
					return
				}
				require.Error(t, err, "helm template must fail: %s", out)
				assert.Contains(t, out, "seaweedfs.s3.credentials.admin must carry the same")
			})
		}
	}
}

// TestSeaweedfsGatewayRequiresCredentials checks that the standalone and the
// filer-hosted gateway mount the S3 identities by default. Without them
// SeaweedFS accepts anonymous requests.
func TestSeaweedfsGatewayRequiresCredentials(t *testing.T) {
	for _, gateway := range []string{"seaweedfs.s3.enabled", "seaweedfs.filer.s3.enabled"} {
		t.Run(gateway, func(t *testing.T) {
			args := append(append([]string{}, seaweedfsArgs...), "--set", gateway+"=true")
			out := renderChart(t, append(args, perComponent...)...)
			assert.Contains(t, out, "secretName: render-test-seaweedfs-s3-secret")
		})
	}
}

// TestS3ConfigChangeRollsWorkloads checks that a changed S3 setting changes the
// pod template of every long-running workload that uses it. The process reads
// these settings only at startup, so without a restart it keeps the old ones.
func TestS3ConfigChangeRollsWorkloads(t *testing.T) {
	checksum := regexp.MustCompile(`(?m)^        checksum/config: ([0-9a-f]{64})\r?$`)
	checksums := func(t *testing.T, args ...string) map[string]string {
		out := renderChart(t, append([]string{"--set", "maintain.mode=deployment"}, args...)...)
		got := map[string]string{}
		for _, doc := range strings.Split(out, "\n---\n") {
			for _, name := range []string{"collector-statefulset", "query-deployment", "maintain-deployment"} {
				if !strings.Contains(doc, "/templates/"+name+".yaml\n") {
					continue
				}
				m := checksum.FindStringSubmatch(doc)
				require.NotNil(t, m, "%s must carry the config checksum", name)
				got[name] = m[1]
			}
		}
		require.Len(t, got, 3)
		return got
	}
	base := checksums(t)
	assert.Equal(t, base, checksums(t, "--set", "image.tag=other"), "other values must not change the checksum")
	for _, arg := range []string{"s3.endpoint=http://other.test:9000", "s3.bucket=other", "s3.pathPrefix=other",
		"s3.auth.accessKey=other", "s3.auth.secretKey=other", "s3.tls.caCert=other"} {
		t.Run(arg, func(t *testing.T) {
			for name, sum := range checksums(t, "--set", arg) {
				assert.NotEqual(t, base[name], sum, "%s must roll", name)
			}
		})
	}
}

// TestDevValuesKeepSeaweedfsPod checks that the dev values render as they are,
// without overrides, and that two renders give the same SeaweedFS Deployment. Its pod template carries a checksum of the S3
// identities, so a generated key pair would replace the pod, and its emptyDir,
// on every Argo CD sync. The whole output cannot be compared: the subchart
// also renders an SFTP Secret with random passwords that no pod here mounts.
func TestDevValuesKeepSeaweedfsPod(t *testing.T) {
	const header = "\nkind: Deployment\nmetadata:\n  name: render-test-seaweedfs-all-in-one\n"
	deployment := func(t *testing.T, file string) string {
		out, err := helmTemplate(t, "-f", "../../../deploy/kind/"+file)
		require.NoError(t, err, "helm template failed: %s", out)
		for _, doc := range strings.Split(out, "\n---\n") {
			if strings.Contains(doc, header) {
				return doc
			}
		}
		require.Fail(t, "the subchart must render the all-in-one Deployment")
		return ""
	}
	for _, file := range []string{"values-kind.yaml", "values-orbstack.yaml"} {
		t.Run(file, func(t *testing.T) {
			assert.Equal(t, deployment(t, file), deployment(t, file))
		})
	}
}
