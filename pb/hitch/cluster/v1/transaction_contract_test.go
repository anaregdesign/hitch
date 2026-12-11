package clusterv1_test

import (
	"testing"

	clusterv1 "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kvv1 "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func TestOnePhaseResultRoundTrip(t *testing.T) {
	failed := &kvv1.ApplyResponse{
		Result: &kvv1.ApplyResponse_ConditionFailed{ConditionFailed: &kvv1.ConditionFailed{CheckIndex: 0}},
	}
	applied := &kvv1.ApplyResponse{
		Result: &kvv1.ApplyResponse_Applied{Applied: &kvv1.Applied{Revision: []byte{0, 255}}},
	}
	results := map[string]*clusterv1.ApplyResponse{
		"retry":                 {Result: &clusterv1.ApplyResponse_Retry{Retry: &clusterv1.OnePhaseRetry{}}},
		"failed first check":    {Result: &clusterv1.ApplyResponse_Response{Response: failed}},
		"applied with revision": {Result: &clusterv1.ApplyResponse_Response{Response: applied}},
	}
	for name, result := range results {
		t.Run(name, func(t *testing.T) {
			var decoded clusterv1.ApplyResponse
			roundTripTransactionMessage(t, result, &decoded)
			if !proto.Equal(&decoded, result) {
				t.Fatalf("decoded one-phase result %v, want %v", &decoded, result)
			}
		})
	}
}

func TestRollbackModeRoundTrip(t *testing.T) {
	for _, mode := range []clusterv1.RollbackMode{
		clusterv1.RollbackMode_ROLLBACK_MODE_UNSPECIFIED,
		clusterv1.RollbackMode_ROLLBACK_MODE_COORDINATOR,
		clusterv1.RollbackMode_ROLLBACK_MODE_IF_EXPIRED,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			request := &clusterv1.FinishPrimaryRequest{
				Decision: &clusterv1.FinishPrimaryRequest_Rollback{Rollback: &clusterv1.RollbackPrimary{Mode: mode}},
			}
			var decoded clusterv1.FinishPrimaryRequest
			roundTripTransactionMessage(t, request, &decoded)
			if rollback := decoded.GetRollback(); rollback == nil || rollback.GetMode() != mode {
				t.Fatalf("decoded rollback %v, want mode %v", rollback, mode)
			}
		})
	}
	var omitted clusterv1.RollbackPrimary
	if got := omitted.GetMode(); got != clusterv1.RollbackMode_ROLLBACK_MODE_UNSPECIFIED {
		t.Fatalf("omitted rollback mode is %v, want unspecified", got)
	}
}

func TestSecondaryResolutionKeyspaceRoundTrip(t *testing.T) {
	target := &clusterv1.ShardTarget{
		ShardId:            5,
		RangeEpoch:         2,
		MembershipVersion:  1,
		ClusterIncarnation: []byte("current"),
	}
	request := &clusterv1.ResolveLocksRequest{
		Target: target,
		Entries: []*clusterv1.ResolveLocksEntry{
			{
				Transaction: &clusterv1.TxnRef{
					Keyspace:           "prod/orders.v1",
					StartTs:            42,
					PrimaryKey:         []byte{0, 0xff},
					ClusterIncarnation: []byte("current"),
					CoordinatorId:      "gateway-a",
				},
				Keys: [][]byte{[]byte("a"), []byte("b")},
				PushedPrimaryStatus: &clusterv1.PrimaryStatus{
					State: &clusterv1.PrimaryStatus_Committed{Committed: &clusterv1.Committed{CommitTs: 88}},
				},
			},
			{
				Transaction: &clusterv1.TxnRef{
					Keyspace:           "prod/orders.v1",
					StartTs:            43,
					PrimaryKey:         []byte("p2"),
					ClusterIncarnation: []byte("current"),
					CoordinatorId:      "gateway-b",
				},
				Keys: [][]byte{[]byte("c")},
				PushedPrimaryStatus: &clusterv1.PrimaryStatus{
					State: &clusterv1.PrimaryStatus_RolledBack{RolledBack: &clusterv1.RolledBack{}},
				},
			},
			{
				Transaction: &clusterv1.TxnRef{
					Keyspace:           "prod/orders.v1",
					StartTs:            44,
					PrimaryKey:         []byte("p3"),
					ClusterIncarnation: []byte("current"),
					CoordinatorId:      "gateway-c",
				},
				Keys: [][]byte{[]byte("d")},
			},
		},
	}
	var decoded clusterv1.ResolveLocksRequest
	roundTripTransactionMessage(t, request, &decoded)
	if !proto.Equal(request, &decoded) {
		t.Fatalf("decoded namespaced batch resolution %v, want %v", &decoded, request)
	}
}

func TestGetTerminalPrimaryStatusBatchRoundTrip(t *testing.T) {
	target := &clusterv1.ShardTarget{
		ShardId:            2,
		RangeEpoch:         1,
		MembershipVersion:  1,
		ClusterIncarnation: []byte("current"),
	}
	req := &clusterv1.GetTerminalPrimaryStatusRequest{
		Target: target,
		Transactions: []*clusterv1.TxnRef{
			{Keyspace: "default", StartTs: 10, PrimaryKey: []byte("k1"), ClusterIncarnation: []byte("current")},
			{Keyspace: "default", StartTs: 11, PrimaryKey: []byte("k2"), ClusterIncarnation: []byte("current")},
		},
	}
	var decodedReq clusterv1.GetTerminalPrimaryStatusRequest
	roundTripTransactionMessage(t, req, &decodedReq)
	if !proto.Equal(req, &decodedReq) {
		t.Fatalf("decoded GetTerminalPrimaryStatusRequest %v, want %v", &decodedReq, req)
	}

	resp := &clusterv1.GetTerminalPrimaryStatusResponse{
		Results: []*clusterv1.TerminalPrimaryResult{
			{Status: &clusterv1.PrimaryStatus{State: &clusterv1.PrimaryStatus_Committed{Committed: &clusterv1.Committed{CommitTs: 20}}}},
			{},
		},
	}
	var decodedResp clusterv1.GetTerminalPrimaryStatusResponse
	roundTripTransactionMessage(t, resp, &decodedResp)
	if !proto.Equal(resp, &decodedResp) {
		t.Fatalf("decoded GetTerminalPrimaryStatusResponse %v, want %v", &decodedResp, resp)
	}
}

func TestOnePhaseAttemptAndTimestampBlockRoundTrip(t *testing.T) {
	attemptID := []byte("0123456789abcdef")
	applyReq := &clusterv1.ApplyRequest{
		Target: &clusterv1.ShardTarget{
			ShardId:            2,
			RangeEpoch:         3,
			MembershipVersion:  1,
			ClusterIncarnation: []byte("incarnation-1"),
		},
		Request: &kvv1.ApplyRequest{
			Keyspace:  "default",
			Mutations: []*kvv1.Mutation{{Key: []byte("k"), Operation: &kvv1.Mutation_PutValue{PutValue: []byte("v")}}},
		},
		Transaction: &clusterv1.TxnRef{
			Keyspace:           "default",
			PrimaryKey:         []byte("k"),
			ClusterIncarnation: []byte("incarnation-1"),
			CoordinatorId:      "gateway-a",
			AttemptId:          attemptID,
		},
		MinAfterTs: 105,
	}
	var decodedApply clusterv1.ApplyRequest
	roundTripTransactionMessage(t, applyReq, &decodedApply)
	if !proto.Equal(applyReq, &decodedApply) {
		t.Fatalf("decoded ApplyRequest %v, want %v", &decodedApply, applyReq)
	}

	tsReq := &clusterv1.AllocateTimestampRequest{Count: 64, MinAfterTs: 500}
	var decodedTsReq clusterv1.AllocateTimestampRequest
	roundTripTransactionMessage(t, tsReq, &decodedTsReq)
	if !proto.Equal(tsReq, &decodedTsReq) {
		t.Fatalf("decoded AllocateTimestampRequest %v, want %v", &decodedTsReq, tsReq)
	}

	tsResp := &clusterv1.AllocateTimestampResponse{
		FirstTimestamp:     501,
		LastTimestamp:      564,
		ClusterIncarnation: []byte("incarnation-1"),
	}
	var decodedTsResp clusterv1.AllocateTimestampResponse
	roundTripTransactionMessage(t, tsResp, &decodedTsResp)
	if !proto.Equal(tsResp, &decodedTsResp) {
		t.Fatalf("decoded AllocateTimestampResponse %v, want %v", &decodedTsResp, tsResp)
	}
}

func roundTripTransactionMessage(t *testing.T, original, decoded proto.Message) {
	t.Helper()
	data, err := proto.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(data, decoded); err != nil {
		t.Fatal(err)
	}
}
