package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	InspectionLayoutPath = "/operator/restore/layout"
	InspectionDigestPath = "/operator/restore/digest"
	InspectionMaxReply   = 8 << 20
	InspectionTimeout    = 90 * time.Second
)

type LiveLayout struct {
	Incarnation []byte
	Routes      []*cluster.ShardRoute
}

type DigestRequest struct {
	Target *cluster.ShardTarget
	Range  *cluster.PhysicalKeyRange
}

type LiveReport struct {
	Incarnation []byte
	Digests     []mvcc.LogicalDigest
}

// VerifyLive checks one complete range map and each served digest, then
// requires the unchanged map on a second quorum read. The caller must keep
// the deployment isolated from all writes and topology changes.
func VerifyLive(ctx context.Context, manifest Manifest, requested []byte, seeds map[uint64]string,
	layout func(context.Context) (LiveLayout, error),
	digest func(context.Context, *cluster.ShardRoute) (mvcc.LogicalDigest, error),
) (LiveReport, error) {
	if bytes.Equal(requested, manifest.Incarnation) {
		return LiveReport{}, errors.New("restore requires a fresh incarnation input")
	}
	plan, err := LayoutForRestore(manifest)
	if err != nil {
		return LiveReport{}, err
	}
	expected := BootstrapDigest(requested, seeds, plan.Splits, plan.Digest[:])
	start, err := layout(ctx)
	if err != nil {
		return LiveReport{}, fmt.Errorf("discover live Catalog: %w", err)
	}
	if !bytes.Equal(start.Incarnation, expected[:16]) {
		return LiveReport{}, errors.New("live Catalog incarnation does not match the restore inputs and verified cut")
	}
	if len(start.Routes) != len(manifest.Shards) || len(start.Routes) == 0 {
		return LiveReport{}, errors.New("live Catalog does not contain the complete backup range map")
	}
	ids := make(map[uint64]bool, len(start.Routes))
	for i, route := range start.Routes {
		target := route.GetTarget()
		if !bytes.Equal(target.GetClusterIncarnation(), expected[:16]) || target.GetShardId() <= 1 ||
			target.GetRangeEpoch() == 0 || target.GetMembershipVersion() == 0 || ids[target.ShardId] ||
			!proto.Equal(route.GetRange(), manifest.Shards[i].Route.GetRange()) {
			return LiveReport{}, fmt.Errorf("live Catalog range %d differs from the verified cut", i)
		}
		ids[target.ShardId] = true
		stores := make(map[uint64]bool, len(seeds))
		replicas := make(map[uint64]bool, len(seeds))
		if len(route.Replicas) != len(seeds) {
			return LiveReport{}, fmt.Errorf("live shard %d has unexpected membership", target.ShardId)
		}
		for _, replica := range route.Replicas {
			store, id := replica.GetStore().GetStoreId(), replica.GetReplicaId()
			if id == 0 || replicas[id] || stores[store] || seeds[store] == "" ||
				replica.GetLearner() || replica.GetStore().GetOrigin() != seeds[store] {
				return LiveReport{}, fmt.Errorf("live shard %d does not have the requested restore placement", target.ShardId)
			}
			stores[store], replicas[id] = true, true
		}
	}
	report := LiveReport{Incarnation: expected[:16]}
	for i, route := range start.Routes {
		actual, err := digest(ctx, route)
		if err != nil {
			return LiveReport{}, fmt.Errorf("inspect live shard %d: %w", route.Target.ShardId, err)
		}
		want := manifest.Shards[i].ImageDigest
		if actual.Records != want.Records || actual.SHA256 != want.LogicalHash {
			return LiveReport{}, fmt.Errorf("live shard %d digest mismatch: records=%d want=%d sha256=%x want=%x",
				route.Target.ShardId, actual.Records, want.Records, actual.SHA256, want.LogicalHash)
		}
		report.Digests = append(report.Digests, actual)
	}
	end, err := layout(ctx)
	if err != nil {
		return LiveReport{}, fmt.Errorf("recheck live Catalog: %w", err)
	}
	if !bytes.Equal(end.Incarnation, start.Incarnation) ||
		!slices.EqualFunc(start.Routes, end.Routes, func(a, b *cluster.ShardRoute) bool { return proto.Equal(a, b) }) {
		return LiveReport{}, errors.New("live Catalog changed during restore verification")
	}
	if err := ctx.Err(); err != nil {
		return LiveReport{}, err
	}
	return report, nil
}
