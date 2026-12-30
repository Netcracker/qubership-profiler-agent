package s3

import (
	"context"
	"crypto/x509"
	"fmt"
	"os"

	"github.com/Netcracker/qubership-profiler-agent/libs/wire/log"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/prometheus/client_golang/prometheus"
)

type MinioClient struct {
	Client *minio.Client
	Params Params
}

func NewClient(ctx context.Context, s3Params Params) (*MinioClient, error) {
	mc, err := NewReadOnlyClient(ctx, s3Params)
	if err != nil {
		return nil, err
	}
	err = mc.MakeBucket(ctx, mc.Params.BucketName)
	return mc, err
}

// NewReadOnlyClient connects like NewClient but never creates the bucket —
// for observers (the load-test invariant checker) that must not mutate the
// store they watch.
func NewReadOnlyClient(ctx context.Context, s3Params Params) (*MinioClient, error) {

	if err := s3Params.IsValid(); err != nil {
		log.Error(ctx, err, "couldn't connect to S3 storage %s", s3Params.Endpoint)
		return nil, err
	}

	tr, err := minio.DefaultTransport(s3Params.UseSSL)
	if err != nil {
		log.Error(ctx, err, "error creating the default transport layer for minio")
		return nil, err
	}
	if s3Params.UseSSL {
		tr.TLSClientConfig.InsecureSkipVerify = s3Params.InsecureSSL
		if s3Params.CAFile != "" {
			caCert, err := os.ReadFile(s3Params.CAFile)
			if err != nil {
				log.Error(ctx, err, "error loading CA certificate for minio")
				return nil, err
			}
			tr.TLSClientConfig.RootCAs = x509.NewCertPool()
			if ok := tr.TLSClientConfig.RootCAs.AppendCertsFromPEM(caCert); !ok {
				err := fmt.Errorf("parse S3 CA certificate %s: no valid PEM certificate found", s3Params.CAFile)
				log.Error(ctx, err, "error parsing the certificate for minio")
				return nil, err
			}
		}
	}
	c, err := minio.New(s3Params.Endpoint, &minio.Options{
		Creds:     credentials.NewStaticV4(s3Params.AccessKeyID, s3Params.SecretAccessKey, ""),
		Secure:    s3Params.UseSSL,
		Transport: tr,
	})
	if err != nil {
		log.Error(ctx, err, "couldn't connect to S3 storage %s", s3Params.Endpoint)
		return nil, err
	}

	mc := &MinioClient{
		Client: c,
		Params: s3Params,
	}

	RegisterMetrics(prometheus.DefaultRegisterer)

	return mc, nil
}
