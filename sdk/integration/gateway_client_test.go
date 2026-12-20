package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/sdk"
)

type kvKeyspace interface {
	Get(context.Context, *sdk.GetRequest) (*sdk.GetResponse, error)
	BatchGet(context.Context, *sdk.BatchGetRequest) (*sdk.BatchGetResponse, error)
	Scan(context.Context, *sdk.ScanRequest) (*sdk.ScanResponse, error)
	Apply(context.Context, *sdk.ApplyRequest) (*sdk.ApplyResponse, error)
}

func physicalKeyFor(keyspace string, key []byte) []byte {
	out := make([]byte, 0, len(keyspace)+1+len(key))
	out = append(out, keyspace...)
	out = append(out, 0)
	return append(out, key...)
}

func newGatewayClient(t *testing.T, roots *x509.CertPool, certificate tls.Certificate, origins ...string) *sdk.Client {
	t.Helper()
	if len(origins) == 0 {
		t.Fatal("expected a Gateway origin")
	}
	client, err := sdk.NewGatewayClient(sdk.GatewayConfig{
		Endpoint: origins[0], AdditionalEndpoints: origins[1:], OperationTimeout: 3 * time.Second,
		Credentials: sdk.Credentials{RootCAs: roots, Certificate: certificate},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}
