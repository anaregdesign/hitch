//go:build leandiff

package kv

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestLeanSDK(t *testing.T) {
	var cases struct {
		Selectors []struct {
			Input string
			Name  bool
		}
		Positions []struct {
			Exclusive, OK bool
			Length        int
		}
		Ranges []struct {
			Start, Stop *byte
			Cut         byte
			Anchors     []byte
		}
		Budgets []struct {
			Count, Size int
			Code        string
		}
	}
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Selectors) != 297 || len(cases.Positions) != 10 || len(cases.Ranges) != 45 || len(cases.Budgets) != 8 {
		t.Fatal("incomplete SDK corpus")
	}
	for _, c := range cases.Selectors {
		if got := ValidKeyspace(c.Input); got != c.Name {
			t.Fatalf("Keyspace %q: Go %t, Lean %t", c.Input, got, c.Name)
		}
	}
	lo, hi := physicalPosition("app", nil), keyspaceEnd("app")
	for _, c := range cases.Positions {
		pos := scanCursor{incarnation: []byte{1}, position: physicalPosition("app", make([]byte, c.Length)), exclusive: c.Exclusive}
		tok := encodeScanCursor(pos, "app", lo, hi)
		_, err := parseScanCursor(tok, "app", lo, hi)
		if (err == nil) != c.OK || (err != nil && failureOf(err).Reason != pb.ErrorReason_ERROR_REASON_INVALID_CURSOR) {
			t.Fatalf("cursor %+v: Go error %v", c, err)
		}
	}
	for _, c := range cases.Ranges {
		bounds := &pb.KeyRange{}
		if c.Start != nil {
			bounds.Start = []byte{*c.Start}
		}
		if c.Stop != nil {
			bounds.End = []byte{*c.Stop}
		}
		edge := physicalPosition("app", []byte{c.Cut})
		h := &Coordinator{routes: testRouter{
			shardRoutes: []*cluster.ShardRoute{makeRoute(2, nil, edge), makeRoute(3, edge, nil)},
			store: scanStore{scan: func(q *cluster.ScanRequest) *cluster.ScanResponse {
				return &cluster.ScanResponse{ReadView: bytes.Repeat([]byte{byte(q.Target.ShardId)}, 32)}
			}},
		}}
		_, guards, err := GuardedScan(t.Context(), "app", bounds, h.Scan)
		if err != nil || len(guards) != len(c.Anchors) {
			t.Fatalf("bounds %v split %02x: Go %v %v, Lean %x", bounds, c.Cut, guards, err, c.Anchors)
		}
		for i, g := range guards {
			if !bytes.Equal(g.Key, []byte{c.Anchors[i]}) {
				t.Fatalf("bounds %v split %02x guard %d: Go %x Lean %02x", bounds, c.Cut, i, g.Key, c.Anchors[i])
			}
		}
	}
	for _, c := range cases.Budgets {
		q := &pb.ApplyRequest{Keyspace: "app"}
		for i := range c.Count {
			q.Mutations = append(q.Mutations, &pb.Mutation{Key: []byte{byte(i)}, Operation: &pb.Mutation_PutValue{PutValue: make([]byte, c.Size)}})
		}
		err := validateRequest(q.Keyspace, q)
		if err == nil {
			_, err = applyKeys(q)
		}
		got := "ok"
		if err != nil {
			switch failureOf(err).Code {
			case CodeInvalidArgument:
				got = "invalid_argument"
			case CodeResourceExhausted:
				got = "resource_exhausted"
			default:
				t.Fatalf("unexpected error: %v", err)
			}
		}
		if got != c.Code {
			t.Fatalf("Apply %+v: Go %s", c, got)
		}
	}
}
