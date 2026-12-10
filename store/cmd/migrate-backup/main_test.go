package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

func TestMigrateBackupCLI(t *testing.T) {
	srcDir := t.TempDir()
	incarnation := []byte("0123456789abcdef")

	stores := []*cluster.StoreEndpoint{
		{StoreId: 1, Origin: "https://store-1:8443"},
		{StoreId: 2, Origin: "https://store-2:8443"},
		{StoreId: 3, Origin: "https://store-3:8443"},
	}
	route := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ClusterIncarnation: incarnation, ShardId: 2, RangeEpoch: 1, MembershipVersion: 1},
		Range:  &cluster.PhysicalKeyRange{},
		Replicas: []*cluster.ShardReplica{
			{ReplicaId: 1, Store: stores[0]},
			{ReplicaId: 2, Store: stores[1]},
			{ReplicaId: 3, Store: stores[2]},
		},
	}
	appendField := func(dst, b []byte) []byte {
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(b)))
		return append(dst, b...)
	}
	meta := append(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, 2), 3), incarnation...)
	routeBytes, _ := proto.MarshalOptions{Deterministic: true}.Marshal(route)
	cat := append([]byte("hitch-catalog-v2\x00"), binary.BigEndian.AppendUint64(nil, 5)...)
	cat = binary.BigEndian.AppendUint64(cat, 10)
	cat = append(cat, 1)
	cat = appendField(cat, nil)
	cat = appendField(appendField(cat, []byte{1, 0}), meta)
	cat = appendField(appendField(cat, binary.BigEndian.AppendUint64([]byte{1, 1}, 2)), routeBytes)
	for _, st := range stores {
		sb, _ := proto.MarshalOptions{Deterministic: true}.Marshal(st)
		cat = appendField(appendField(cat, binary.BigEndian.AppendUint64([]byte{1, 2}, st.StoreId)), sb)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "catalog.bin"), cat, 0o600); err != nil {
		t.Fatal(err)
	}

	addr := append(binary.BigEndian.AppendUint32(nil, 1), []byte("hello")...)
	val := []byte("world")
	recSum := sha256.New()
	recSum.Write(appendField(nil, addr))
	recSum.Write(appendField(nil, val))

	var shardBuf bytes.Buffer
	shardBuf.WriteString("hitch-logical-shard\x02")
	shardBuf.WriteByte('i')
	shardBuf.Write(appendField(nil, addr))
	var ts [8]byte
	binary.BigEndian.PutUint64(ts[:], 7)
	shardBuf.Write(ts[:])
	shardBuf.Write(appendField(nil, val))
	shardRaw := shardBuf.Bytes()
	if err := os.WriteFile(filepath.Join(srcDir, "shard-2.bin"), shardRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	logicalHash := [32]byte(recSum.Sum(nil))
	manifest := backup.Manifest{
		Format:      1,
		CutID:       "cli-cut",
		Incarnation: incarnation,
		Timestamp:   10,
		CreatedAt:   time.Unix(1_700_000_000, 0).UTC(),
		Catalog: backup.Artifact{
			Index: 5, Term: 1, Voters: []uint64{1, 2, 3},
			File: "catalog.bin", Bytes: uint64(len(cat)), SHA256: sha256.Sum256(cat),
		},
		Shards: []backup.Shard{{
			Route: route,
			Image: backup.Artifact{
				Index: 5, Term: 1, Voters: []uint64{1, 2, 3},
				File: "shard-2.bin", Bytes: uint64(len(shardRaw)), SHA256: sha256.Sum256(shardRaw),
			},
			ImageDigest: mvcc.ImageDigest{
				Records: 1, LogicalHash: logicalHash, DecisionHash: sha256.Sum256(nil),
			},
		}},
		LogicalHash: logicalHash,
	}
	mb, _ := json.MarshalIndent(manifest, "", "  ")
	if err := os.WriteFile(filepath.Join(srcDir, "manifest.json"), append(mb, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}

	destDir := filepath.Join(t.TempDir(), "migrated")
	env := map[string]string{
		"HITCH_MIGRATE_SOURCE_DIR":   srcDir,
		"HITCH_MIGRATE_DEST_DIR":     destDir,
		"HITCH_MIGRATE_KEYSPACE_MAP": "1=default",
	}
	lookupEnv := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) {
			v, ok := m[k]
			return v, ok
		}
	}
	var stdout bytes.Buffer
	if err := run(t.Context(), nil, lookupEnv(env), &stdout); err != nil {
		t.Fatalf("env-configured run failed: %v", err)
	}
	verified, err := backup.Load(t.Context(), destDir)
	if err != nil {
		t.Fatalf("Load migrated output failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "Migrated backup cut cli-cut to format 2 with 1 shards") ||
		!strings.HasSuffix(strings.TrimSpace(stdout.String()), hexHash(verified.Manifest.LogicalHash)) {
		t.Fatalf("unexpected output: %q", stdout.String())
	}

	if err := run(t.Context(), []string{"--source", srcDir}, lookupEnv(env), &stdout); err == nil ||
		!strings.Contains(err.Error(), "rejects command-line arguments") {
		t.Fatalf("accepted command-line arguments: %v", err)
	}
	if err := run(t.Context(), nil, lookupEnv(map[string]string{"HITCH_MIGRATE_SOURCE_DIR": srcDir}), &stdout); err == nil {
		t.Fatal("accepted missing HITCH_MIGRATE_DEST_DIR")
	}
}

func hexHash(sum [32]byte) string {
	const hex = "0123456789abcdef"
	out := make([]byte, 64)
	for i, b := range sum {
		out[2*i] = hex[b>>4]
		out[2*i+1] = hex[b&0x0f]
	}
	return "logical_sha256=" + string(out)
}
