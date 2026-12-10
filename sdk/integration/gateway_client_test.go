package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

type kvKeyspace interface {
	Get(context.Context, *kv.GetRequest) (*kv.GetResponse, error)
	BatchGet(context.Context, *kv.BatchGetRequest) (*kv.BatchGetResponse, error)
	Scan(context.Context, *kv.ScanRequest) (*kv.ScanResponse, error)
	Apply(context.Context, *kv.ApplyRequest) (*kv.ApplyResponse, error)
}

type gatewayClient struct {
	endpoints []kvv1connect.KVServiceClient
	preferred atomic.Uint32
}

type gatewayKeyspace struct {
	client *gatewayClient
	name   string
}

func physicalKeyFor(keyspace string, key []byte) []byte {
	out := make([]byte, 0, len(keyspace)+1+len(key))
	out = append(out, keyspace...)
	out = append(out, 0)
	return append(out, key...)
}

func newGatewayClient(t *testing.T, roots *x509.CertPool, certificate tls.Certificate, origins ...string) *gatewayClient {
	t.Helper()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{certificate},
	}
	t.Cleanup(transport.CloseIdleConnections)
	httpClient := &http.Client{
		Transport: gatewayTransport{transport},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	client := new(gatewayClient)
	for _, origin := range origins {
		client.endpoints = append(client.endpoints, kvv1connect.NewKVServiceClient(httpClient, origin))
	}
	return client
}

type gatewayTransport struct{ *http.Transport }

func (t gatewayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path == kvv1connect.KVServiceApplyProcedure {
		req = req.Clone(req.Context())
		req.GetBody = nil
	}
	return t.Transport.RoundTrip(req)
}

func (s *gatewayKeyspace) Get(ctx context.Context, request *kv.GetRequest) (*kv.GetResponse, error) {
	input := proto.CloneOf(request)
	input.Keyspace = s.name
	return gatewayRead(ctx, s.client, input, kvv1connect.KVServiceClient.Get)
}

func (s *gatewayKeyspace) BatchGet(ctx context.Context, request *kv.BatchGetRequest) (*kv.BatchGetResponse, error) {
	input := proto.CloneOf(request)
	input.Keyspace = s.name
	return gatewayRead(ctx, s.client, input, kvv1connect.KVServiceClient.BatchGet)
}

func (s *gatewayKeyspace) Scan(ctx context.Context, request *kv.ScanRequest) (*kv.ScanResponse, error) {
	input := proto.CloneOf(request)
	input.Keyspace = s.name
	return gatewayRead(ctx, s.client, input, kvv1connect.KVServiceClient.Scan)
}

func (s *gatewayKeyspace) Apply(ctx context.Context, request *kv.ApplyRequest) (*kv.ApplyResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	input := proto.CloneOf(request)
	input.Keyspace = s.name
	attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	response, err := s.client.endpoints[s.client.preferred.Load()].Apply(attempt, connect.NewRequest(input))
	if err == nil {
		return response.Msg, nil
	}
	if !connect.IsWireError(err) {
		return nil, errors.Join(err, sdk.ErrUnknownCommit)
	}
	return nil, gatewayError(err)
}

func gatewayRead[Request, Response any](ctx context.Context, c *gatewayClient, input *Request,
	invoke func(kvv1connect.KVServiceClient, context.Context, *connect.Request[Request]) (*connect.Response[Response], error),
) (*Response, error) {
	first := int(c.preferred.Load())
	var last error
	for offset := range len(c.endpoints) {
		index := (first + offset) % len(c.endpoints)
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		response, err := invoke(c.endpoints[index], attempt, connect.NewRequest(input))
		cancel()
		if err == nil {
			c.preferred.Store(uint32(index))
			return response.Msg, nil
		}
		last = err
		if ctx.Err() != nil || (connect.IsWireError(err) && connect.CodeOf(err) != connect.CodeUnavailable &&
			connect.CodeOf(err) != connect.CodeDeadlineExceeded) {
			break
		}
	}
	return nil, gatewayError(last)
}

func gatewayError(err error) error {
	var envelope *connect.Error
	if !errors.As(err, &envelope) {
		return err
	}
	for _, detail := range envelope.Details() {
		value, _ := detail.Value()
		if reason, ok := value.(*kv.ErrorDetail); ok {
			switch reason.GetReason() {
			case kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT:
				return errors.Join(err, sdk.ErrUnknownCommit)
			case kv.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT:
				return errors.Join(err, sdk.ErrTransactionConflict)
			case kv.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED:
				return errors.Join(err, sdk.ErrReadViewChanged)
			case kv.ErrorReason_ERROR_REASON_CROSS_SHARD:
				return errors.Join(err, sdk.ErrCrossShard)
			}
		}
	}
	return err
}
