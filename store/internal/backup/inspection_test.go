package backup

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestVerifyLiveRequiresEveryRangeAndRechecksLayout(t *testing.T) {
	boundary := mvcc.PhysicalPosition("default", []byte{0x80})
	manifest := Manifest{Incarnation: []byte("old-incarnation!"), Shards: []Shard{
		{Route: &cluster.ShardRoute{Target: &cluster.ShardTarget{ShardId: 7}, Range: &cluster.PhysicalKeyRange{End: boundary}},
			ImageDigest: mvcc.ImageDigest{Records: 1, LogicalHash: sha256.Sum256([]byte("left"))}},
		{Route: &cluster.ShardRoute{Target: &cluster.ShardTarget{ShardId: 3}, Range: &cluster.PhysicalKeyRange{Start: boundary}},
			ImageDigest: mvcc.ImageDigest{Records: 2, LogicalHash: sha256.Sum256([]byte("right"))}},
	}}
	requested := []byte("new-incarnation!")
	seeds := map[uint64]string{1: "https://a", 2: "https://b", 3: "https://c"}
	plan, err := LayoutForRestore(manifest)
	if err != nil {
		t.Fatal(err)
	}
	expected := BootstrapDigest(requested, seeds, plan.Splits, plan.Digest[:])
	for _, test := range []struct {
		name, failure string
	}{
		{"matches by physical interval rather than source ID", ""},
		{"incomplete map", "complete backup range map"},
		{"wrong incarnation", "incarnation does not match"},
		{"extra Keyspace record", "digest mismatch"},
		{"missing record", "digest mismatch"},
		{"changed value", "digest mismatch"},
		{"unavailable shard", "no shard quorum"},
		{"layout changes after digest", "Catalog changed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			reads, inspected := 0, 0
			layout := func(context.Context) (LiveLayout, error) {
				reads++
				live := LiveLayout{Incarnation: expected[:16]}
				for i, shard := range manifest.Shards {
					route := &cluster.ShardRoute{Target: &cluster.ShardTarget{
						ClusterIncarnation: expected[:16], ShardId: uint64(i + 2), RangeEpoch: 1, MembershipVersion: 1,
					}, Range: proto.CloneOf(shard.Route.Range)}
					for id := uint64(1); id <= 3; id++ {
						route.Replicas = append(route.Replicas, &cluster.ShardReplica{
							ReplicaId: id, Store: &cluster.StoreEndpoint{StoreId: id, Origin: seeds[id]},
						})
					}
					live.Routes = append(live.Routes, route)
				}
				switch test.name {
				case "incomplete map":
					live.Routes = live.Routes[:1]
				case "wrong incarnation":
					live.Incarnation = manifest.Incarnation
				case "layout changes after digest":
					if reads > 1 {
						live.Routes[0].Target.RangeEpoch++
					}
				}
				return live, nil
			}
			digest := func(_ context.Context, route *cluster.ShardRoute) (mvcc.LogicalDigest, error) {
				inspected++
				want := manifest.Shards[route.Target.ShardId-2].ImageDigest
				result := mvcc.LogicalDigest{Records: want.Records, SHA256: want.LogicalHash}
				if inspected == 2 {
					switch test.name {
					case "extra Keyspace record":
						result.Records++
					case "missing record":
						result.Records--
					case "changed value":
						result.SHA256[0]++
					case "unavailable shard":
						return mvcc.LogicalDigest{}, errors.New("no shard quorum")
					}
				}
				return result, nil
			}
			report, err := VerifyLive(t.Context(), manifest, requested, seeds, layout, digest)
			if test.failure == "" {
				if err != nil || len(report.Digests) != 2 || reads != 2 || inspected != 2 {
					t.Fatalf("restore was not fully verified: %+v, %v", report, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.failure) || len(report.Digests) != 0 {
				t.Fatalf("accepted mismatched or unavailable state: %+v, %v", report, err)
			}
		})
	}
}
