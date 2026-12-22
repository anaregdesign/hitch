//go:build leandiff

package sdk

import (
	"connectrpc.com/connect"
	"encoding/json"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"os"
	"testing"
)

func TestLeanAssignmentBatch(t *testing.T) {
	var v struct {
		AssignmentCases []struct {
			Mask                     int
			Temporary, Live, Allowed bool
		}
		AssignmentChunks []struct {
			Count, Used, Extra int
			Fits               bool
		}
		AssignmentOutcomes []struct{ Attempted, Replied, OK, Confirmed bool }
	}
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.AssignmentCases) != 128 || len(v.AssignmentChunks) != 100 || len(v.AssignmentOutcomes) != 8 {
		t.Fatal("missing batch oracle")
	}
	for _, tc := range v.AssignmentCases {
		epoch := uint64(1)
		sub := Subscription{Consumer: "a", Generation: 1, ClusterIncarnation: []byte{1}, RoutingRevision: 1, ExpectedAssignmentEpoch: &epoch}
		state := &ClusterInspectResponse{Exists: true, Owner: "a", Generation: 1, Incarnation: []byte{1}, RoutingRevision: 1, Epoch: 1, LeaseUntilMillis: 1}
		if tc.Mask&1 != 0 {
			state.Incarnation[0]++
		}
		if tc.Mask&2 != 0 {
			state.RoutingRevision++
		}
		if tc.Mask&4 != 0 {
			state.Generation++
		}
		if tc.Mask&8 != 0 {
			state.Owner = "b"
		}
		if tc.Mask&16 != 0 {
			state.Epoch++
		}
		if tc.Live {
			state.LeaseUntilMillis++
		}
		err := ErrInvalidArgument
		if tc.Temporary {
			err = ErrUnavailable
		}
		if retryAssignment(sub, state, err, 1) != tc.Allowed {
			t.Fatalf("unsafe retry %+v", tc)
		}
	}
	for _, tc := range v.AssignmentChunks {
		if fitsAssignmentChunk(tc.Count, tc.Used, tc.Extra) != tc.Fits {
			t.Fatalf("charge %+v", tc)
		}
	}
	for _, tc := range v.AssignmentOutcomes {
		result := &cluster.AssignmentResult{Attempted: tc.Attempted, Confirmed: tc.Replied}
		if !tc.OK {
			result.Code = uint32(connect.CodeUnavailable)
		}
		if assignmentReply(AssignmentPosition{}, result, true).Confirmed != tc.Confirmed {
			t.Fatalf("false confirmation %+v", tc)
		}
	}
}
