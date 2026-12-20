package sdk

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

type gatewaySnapshot struct {
	backend *gatewayBackend
	name    string
	token   []byte
}

func (b *gatewayBackend) openSnapshot(ctx context.Context, name string, ttl time.Duration) (snapshotReader, time.Duration, error) {
	r, err := unary(ctx, &pb.OpenSnapshotRequest{Keyspace: name, TtlMs: uint64(ttl.Milliseconds())}, b.service.OpenSnapshot)
	if err != nil {
		return nil, 0, err
	}
	if len(r.Token) == 0 || r.RemainingMs > uint64(ttl.Milliseconds()) {
		return nil, 0, invalidSnapshotResponse()
	}
	return &gatewaySnapshot{b, name, r.Token}, time.Duration(r.RemainingMs) * time.Millisecond, nil
}

func invalidSnapshotResponse() error {
	return connect.NewError(connect.CodeInternal, errors.New("invalid snapshot reply"))
}

func (s *gatewaySnapshot) Close() {}

func (s *gatewaySnapshot) release(ctx context.Context) error {
	_, err := unary(ctx, &pb.CloseSnapshotRequest{Keyspace: s.name, Token: s.token}, s.backend.service.CloseSnapshot)
	return err
}

func (s *gatewaySnapshot) Get(ctx context.Context, q *GetRequest) (*GetResponse, error) {
	r, err := unary(ctx, &pb.ReadSnapshotRequest{Token: s.token, Operation: &pb.ReadSnapshotRequest_Get{Get: q}}, s.backend.service.ReadSnapshot)
	if err != nil {
		return nil, err
	}
	if r.GetGet() == nil {
		return nil, invalidSnapshotResponse()
	}
	return r.GetGet(), nil
}

func (s *gatewaySnapshot) SnapshotBatchGet(ctx context.Context, q *BatchGetRequest) (*BatchGetResponse, error) {
	r, err := unary(ctx, &pb.ReadSnapshotRequest{Token: s.token, Operation: &pb.ReadSnapshotRequest_BatchGet{BatchGet: q}}, s.backend.service.ReadSnapshot)
	if err != nil {
		return nil, err
	}
	if r.GetBatchGet() == nil {
		return nil, invalidSnapshotResponse()
	}
	return r.GetBatchGet(), nil
}

func (s *gatewaySnapshot) Scan(ctx context.Context, q *ScanRequest) (*ScanResponse, error) {
	r, err := unary(ctx, &pb.ReadSnapshotRequest{Token: s.token, Operation: &pb.ReadSnapshotRequest_Scan{Scan: q}}, s.backend.service.ReadSnapshot)
	if err != nil {
		return nil, err
	}
	if r.GetScan() == nil {
		return nil, invalidSnapshotResponse()
	}
	return r.GetScan(), nil
}
