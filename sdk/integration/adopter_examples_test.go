package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

func reserveRequest(resource, receipt []byte, operationID string) *kv.ApplyRequest {
	return &kv.ApplyRequest{
		Checks:    []*kv.Check{adopterAbsent(resource), adopterAbsent(receipt)},
		Mutations: []*kv.Mutation{adopterPut(resource, []byte(operationID)), adopterPut(receipt, resource)},
	}
}

func adopterAbsent(key []byte) *kv.Check {
	return &kv.Check{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}
}

func adopterPut(key, value []byte) *kv.Mutation {
	return &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}
}

func nextClaim(ctx context.Context, space kvKeyspace, bounds *kv.KeyRange, receipt []byte) (*kv.ApplyRequest, error) {
	request := &kv.ScanRequest{Range: bounds, Limit: 1}
	for {
		page, err := space.Scan(ctx, request)
		if err != nil {
			return nil, err
		}
		if len(page.Records) != 0 {
			task := page.Records[0]
			return &kv.ApplyRequest{
				Checks: []*kv.Check{
					{Key: task.Key, Condition: &kv.Check_Revision{Revision: task.Revision}},
					adopterAbsent(receipt),
				},
				Mutations: []*kv.Mutation{
					{Key: task.Key, Operation: &kv.Mutation_Delete{Delete: new(kv.Delete)}},
					adopterPut(receipt, task.Key),
				},
			}, nil
		}
		if len(page.NextPageToken) == 0 {
			return nil, nil
		}
		request.PageToken = page.NextPageToken
	}
}

// reconcileReceipt is called only after an uncertain Apply. Missing stays
// uncertain; a different receipt is an operation-ID conflict.
func reconcileReceipt(ctx context.Context, space kvKeyspace, key, expected []byte) (*kv.Record, error) {
	reply, err := space.Get(ctx, &kv.GetRequest{Key: key})
	if err != nil {
		return nil, errors.Join(err, sdk.ErrUnknownCommit)
	}
	if reply.Record == nil {
		return nil, sdk.ErrUnknownCommit
	}
	if !bytes.Equal(reply.Record.Value, expected) {
		return nil, fmt.Errorf("operation ID belongs to another request: %x", key)
	}
	return reply.Record, nil
}

func (q *parityFixture) adopterExamples(t *testing.T, ctx context.Context) {
	space := q.open(t, sdk.DefaultKeyspace)
	id := "reservation-" + q.nonce
	resource := append([]byte{0x35}, "resources/bay-7"...)
	receipt := append([]byte{0xf1}, "operations/"+id...)
	request := reserveRequest(resource, receipt, id)
	if _, err := reconcileReceipt(ctx, space, receipt, resource); !errors.Is(err, sdk.ErrUnknownCommit) {
		t.Fatalf("absent receipt was reported as settled: %v", err)
	}
	applied := q.applyWithLostCommitReply(t, ctx, space, resource, request)
	record := flashlightRecord(t, ctx, space, resource, []byte(id))
	result, err := reconcileReceipt(ctx, q.open(t, sdk.DefaultKeyspace), receipt, resource)
	if err != nil || !bytes.Equal(result.GetRevision(), record.Revision) ||
		(applied != nil && !bytes.Equal(result.GetRevision(), applied)) {
		t.Fatalf("receipt did not recover the exact committed reservation: %v, %v", result, err)
	}
	flashlightRejected(t, ctx, space, reserveRequest(resource, append(bytes.Clone(receipt), '-'), id+"-rival"))
	flashlightRejected(t, ctx, space, request)
	flashlightRecord(t, ctx, space, resource, []byte(id))

	left, boundary := []byte{0x90}, []byte{0xa0}
	if rows, err := space.BatchGet(ctx, &kv.BatchGetRequest{Keys: [][]byte{left, boundary}}); err != nil || len(rows.GetResults()) != 2 {
		t.Fatalf("BatchGet across the split returned %v", err)
	}
	bounds := &kv.KeyRange{Start: []byte{0x9f}, End: []byte{0xa1}}
	page, err := space.Scan(ctx, &kv.ScanRequest{Range: bounds, Limit: 1})
	if err != nil || len(page.GetRecords()) != 0 || len(page.GetNextPageToken()) == 0 {
		t.Fatalf("fixture did not present an empty page before the queue: %v, %v", page, err)
	}
	winnerReceipt := append([]byte{0x30}, "queue-receipts/"+q.nonce+"/winner"...)
	rivalReceipt := append([]byte{0x30}, "queue-receipts/"+q.nonce+"/rival"...)
	first, err := nextClaim(ctx, space, bounds, winnerReceipt)
	if err != nil || first == nil || !bytes.Equal(first.Checks[0].Key, boundary) {
		t.Fatalf("first candidate after the empty page is not the boundary task: %v, %v", first, err)
	}
	rival, err := nextClaim(ctx, q.open(t, sdk.DefaultKeyspace), bounds, rivalReceipt)
	if err != nil || rival == nil || !bytes.Equal(rival.Checks[0].GetRevision(), first.Checks[0].GetRevision()) {
		t.Fatalf("rival did not read the same candidate revision: %v, %v", rival, err)
	}
	applied = q.applyWithLostCommitReply(t, ctx, space, winnerReceipt, first)
	flashlightRejected(t, ctx, space, rival)
	flashlightRecord(t, ctx, space, boundary, nil)
	if result, err := reconcileReceipt(ctx, space, winnerReceipt, boundary); err != nil ||
		len(result.GetRevision()) == 0 || (applied != nil && !bytes.Equal(result.GetRevision(), applied)) {
		t.Fatalf("ambiguous claim did not reconcile against its original task: %v, %v", result, err)
	}

	if _, err := reconcileReceipt(ctx, space, rivalReceipt, boundary); !errors.Is(err, sdk.ErrUnknownCommit) {
		t.Fatalf("rival populated its receipt despite losing the claim: %v", err)
	}
	next, err := nextClaim(ctx, space, bounds, rivalReceipt)
	if err != nil || next == nil || !bytes.Equal(next.Checks[0].Key, []byte{0xa0, 0}) {
		t.Fatalf("rival could not rescan and choose the next task: %v, %v", next, err)
	}
}

func (q *parityFixture) applyWithLostCommitReply(t *testing.T, ctx context.Context, space kvKeyspace, primary []byte, request *kv.ApplyRequest) []byte {
	t.Helper()
	if q.mode == "direct" {
		cut := q.wire.arm(t, primary, clusterv1connect.TransactionServiceFinishPrimaryProcedure+"/commit", false, false)
		revision := flashlightApply(t, ctx, space, request)
		if !waitWireCut(t, ctx, cut).Forwarded {
			t.Fatal("expected to drop a dispatched 2PC commit reply")
		}
		return revision
	}
	faulty, proxy := q.publicResponseDrop(t, false)
	_, err := faulty.Apply(ctx, request)
	if !errors.Is(err, sdk.ErrUnknownCommit) || proxy.calls.Load() != 1 || proxy.forwards.Load() != 1 {
		t.Fatalf("public Apply did not preserve the unknown outcome after one dispatch: %v", err)
	}
	return nil
}
