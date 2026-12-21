package mvcc

import (
	"errors"
	"math"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestPrewriteSourceFenceAndReplay(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy bool
		want   uint64
	}{{"ordinary", false, 11}, {"messaging", true, 21}} {
		t.Run(tc.name, func(t *testing.T) {
			m := openPhaseTestMachine(t, &cluster.ShardTarget{
				ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("test-cluster"),
			}, &cluster.PhysicalKeyRange{End: PhysicalPosition("default", []byte("m"))})
			if tc.policy {
				messagesForTest(t, m)
			}
			prepare := func(key string) []byte {
				k := []byte(key)
				cmd, err := PrewriteCommand(&cluster.PrewriteRequest{
					Target: m.Target(), Transaction: transaction(m, "default", k, 10),
					Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{k, []byte("z")}},
					WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{put(k, []byte("x"))}},
				})
				requireNoError(t, err)
				return cmd
			}
			cmd := prepare("a")
			applyTestPut(t, m, 1, "default", []byte("b"), []byte("other"), 19)
			check := func(index uint64, cmd []byte, want uint64) {
				t.Helper()
				out, err := m.Apply(index, cmd)
				requireNoError(t, err)
				reply, err := DecodePrewrite(out)
				if want == 0 {
					if !errors.Is(err, ErrTxnConflict) {
						t.Fatalf("exhausted floor accepted: %v %v", reply, err)
					}
					return
				}
				requireNoError(t, err)
				if got := reply.GetPrepared().GetMinCommitTs(); got != want {
					t.Fatalf("minimum = %d, want %d", got, want)
				}
			}
			check(2, cmd, tc.want)
			pinTestRead(t, m, 3, math.MaxUint64, getRequest(m, "default", []byte("c")))
			check(4, cmd, tc.want)
			check(5, prepare("d"), 0)
		})
	}
}
