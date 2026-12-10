package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestRestoreMigratedFormat1CutOrderReversingThreeStores(t *testing.T) {
	srcDir := t.TempDir()
	incarnation := []byte("format1-incarn!!")
	binaryKey := []byte{0x48, 0x00, 0xff}

	stores := []*cluster.StoreEndpoint{
		{StoreId: 1, Origin: "https://127.0.0.1:18441"},
		{StoreId: 2, Origin: "https://127.0.0.1:18442"},
		{StoreId: 3, Origin: "https://127.0.0.1:18443"},
	}
	splits := [][]byte{{0, 0, 0, 1, 0x80}, {0, 0, 0, 2}}
	var routes []*cluster.ShardRoute
	var repID uint64
	for i := 0; i <= len(splits); i++ {
		bounds := &cluster.PhysicalKeyRange{}
		if i > 0 {
			bounds.Start = splits[i-1]
		}
		if i < len(splits) {
			bounds.End = splits[i]
		}
		var reps []*cluster.ShardReplica
		for _, st := range stores {
			repID++
			reps = append(reps, &cluster.ShardReplica{ReplicaId: repID, Store: st})
		}
		routes = append(routes, &cluster.ShardRoute{
			Target: &cluster.ShardTarget{
				ClusterIncarnation: incarnation, ShardId: uint64(i + 2), RangeEpoch: 1, MembershipVersion: 1,
			},
			Range: bounds, Replicas: reps,
		})
	}

	addField := func(dst, b []byte) []byte {
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(b)))
		return append(dst, b...)
	}
	meta := append(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, 4), 9), incarnation...)
	cat := append([]byte("hitch-catalog-v2\x00"), binary.BigEndian.AppendUint64(nil, 9)...)
	cat = binary.BigEndian.AppendUint64(cat, 25)
	cat = append(cat, 1)
	cat = addField(cat, nil)
	cat = addField(addField(cat, []byte{1, 0}), meta)
	for _, r := range routes {
		rb, _ := proto.MarshalOptions{Deterministic: true}.Marshal(r)
		cat = addField(addField(cat, binary.BigEndian.AppendUint64([]byte{1, 1}, r.Target.ShardId)), rb)
	}
	for _, st := range stores {
		sb, _ := proto.MarshalOptions{Deterministic: true}.Marshal(st)
		cat = addField(addField(cat, binary.BigEndian.AppendUint64([]byte{1, 2}, st.StoreId)), sb)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "catalog.bin"), cat, 0o600); err != nil {
		t.Fatal(err)
	}

	type rec struct {
		ks  uint32
		key []byte
		ts  uint64
		val []byte
	}
	items := []rec{
		{1, binaryKey, 10, []byte("from-ks1-low")},
		{1, []byte{0xc0, 'u'}, 12, []byte("from-ks1-high")},
		{2, binaryKey, 14, []byte("from-ks2")},
	}
	clusterSum := sha256.New()
	var shards []backup.Shard
	for _, route := range routes {
		var buf bytes.Buffer
		buf.WriteString("hitch-logical-shard\x02")
		recSum := sha256.New()
		var count uint64
		for _, it := range items {
			addr := append(binary.BigEndian.AppendUint32(nil, it.ks), it.key...)
			if !mvcc.LegacyContains(route.Range.Start, route.Range.End, addr) {
				continue
			}
			count++
			recSum.Write(addField(nil, addr))
			recSum.Write(addField(nil, it.val))
			clusterSum.Write(addField(nil, addr))
			clusterSum.Write(addField(nil, it.val))
			buf.WriteByte('i')
			buf.Write(addField(nil, addr))
			var ts [8]byte
			binary.BigEndian.PutUint64(ts[:], it.ts)
			buf.Write(ts[:])
			buf.Write(addField(nil, it.val))
		}
		name := filepath.Join(srcDir, "shard-"+string(rune('0'+route.Target.ShardId))+".bin")
		raw := buf.Bytes()
		if err := os.WriteFile(name, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		shards = append(shards, backup.Shard{
			Route: route,
			Image: backup.Artifact{
				Index: 10, Term: 2,
				Voters: []uint64{route.Replicas[0].ReplicaId, route.Replicas[1].ReplicaId, route.Replicas[2].ReplicaId},
				File:   filepath.Base(name), Bytes: uint64(len(raw)), SHA256: sha256.Sum256(raw),
			},
			ImageDigest: mvcc.ImageDigest{
				Records: count, LogicalHash: [32]byte(recSum.Sum(nil)), DecisionHash: sha256.Sum256(nil),
			},
		})
	}
	manifest := backup.Manifest{
		Format: 1, CutID: "node-migrate-cut", Incarnation: incarnation, Timestamp: 25,
		CreatedAt: time.Unix(1_700_000_000, 0).UTC(),
		Catalog: backup.Artifact{
			Index: 9, Term: 2, Voters: []uint64{1, 2, 3},
			File: "catalog.bin", Bytes: uint64(len(cat)), SHA256: sha256.Sum256(cat),
		},
		Shards:      shards,
		LogicalHash: [32]byte(clusterSum.Sum(nil)),
	}
	mb, _ := json.MarshalIndent(manifest, "", "  ")
	if err := os.WriteFile(filepath.Join(srcDir, "manifest.json"), append(mb, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}

	// Reverse numeric order: 1 -> "zeta", 2 -> "alpha" (so "alpha\x00" < "zeta\x00\x80").
	migratedDir := filepath.Join(t.TempDir(), "migrated")
	migratedManifest, err := backup.Migrate(t.Context(), backup.MigrateOptions{
		SourceDir: srcDir,
		DestDir:   migratedDir,
		Mappings: []backup.KeyspaceMapping{
			{SourceID: 1, TargetKeyspace: "zeta"},
			{SourceID: 2, TargetKeyspace: "alpha"},
		},
	})
	if err != nil {
		t.Fatalf("Migrate failed: %v", err)
	}

	f := newQualificationCluster(t, "off", false, "")
	seeds := make(map[uint64]string, 3)
	for _, p := range f.stores[1:4] {
		p.cfg.RestoreBackupDir = migratedDir
		seeds[p.ID] = p.origin
		f.start(p.ID)
	}

	// Verify live restore across all 3 restored shards (ShardIds 2, 3, 4).
	for _, shardID := range []uint64{2, 3, 4} {
		_ = f.leader(shardID)
	}
	catLeader := f.leader(catalogGroupID)
	inc, liveRoutes, err := catLeader.node.catalog.InspectionRoutes(f.ctx, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	report, err := backup.VerifyLive(
		f.ctx, *migratedManifest, f.stores[1].cfg.Incarnation, seeds,
		func(context.Context) (backup.LiveLayout, error) {
			return backup.LiveLayout{Incarnation: inc, Routes: liveRoutes}, nil
		},
		func(ctx context.Context, route *cluster.ShardRoute) (mvcc.LogicalDigest, error) {
			leader := f.leader(route.Target.ShardId)
			r := leader.node.localReplica(route.Target.ShardId)
			if err := r.raft.QuorumReadBarrier(ctx); err != nil {
				return mvcc.LogicalDigest{}, err
			}
			d, _, err := r.shardState.InspectDigest(ctx, route.Target, route.Range)
			return d, err
		},
	)
	if err != nil {
		t.Fatalf("VerifyLive after Format-1 -> Format-2 migration failed: %v", err)
	}
	if len(report.Digests) != 3 {
		t.Fatalf("expected 3 verified shard digests, got %d", len(report.Digests))
	}

	// Read back every migrated record from its new Format-2 shard!
	checkGet := func(shardID uint64, ks string, key []byte, want string) {
		t.Helper()
		leader := f.leader(shardID)
		target := leader.node.localReplica(shardID).shardState.Target()
		api := clusterv1connect.NewStoreKVServiceClient(f.client(leader, f.writer), leader.origin)
		resp, err := api.Get(f.ctx, connect.NewRequest(&cluster.GetRequest{
			Target:  target,
			Request: &kv.GetRequest{Keyspace: ks, Key: key},
		}))
		if err != nil {
			t.Fatalf("Get(%s, %x) on shard %d failed: %v", ks, key, shardID, err)
		}
		if got := string(resp.Msg.GetResponse().GetRecord().GetValue()); got != want {
			t.Fatalf("Get(%s, %x) = %q, want %q", ks, key, got, want)
		}
	}
	// Splits are ["alpha\x00", "zeta\x00\x80"]:
	// Shard 2: [nil, "alpha\x00") -> 0 records
	// Shard 3: ["alpha\x00", "zeta\x00\x80") -> ("alpha", binaryKey) AND ("zeta", binaryKey)
	// Shard 4: ["zeta\x00\x80", nil) -> ("zeta", 0xc0'u')
	checkGet(3, "alpha", binaryKey, "from-ks2")
	checkGet(3, "zeta", binaryKey, "from-ks1-low")
	checkGet(4, "zeta", []byte{0xc0, 'u'}, "from-ks1-high")
}
