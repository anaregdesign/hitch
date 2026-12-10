package backup

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type format1RecordSpec struct {
	keyspaceID uint32
	key        []byte
	timestamp  uint64
	value      []byte
}

type format1DecisionSpec struct {
	compact      bool
	mode         byte
	keyspaceID   uint32
	startTs      uint64
	commitTs     uint64 // 0 => rolled back
	minimum      uint64
	primaryKey   []byte
	participants [][]byte
	coordinator  string
	attemptID    []byte
}

type format1CutSpec struct {
	incarnation []byte
	timestamp   uint64
	splits      [][]byte // 4-byte BE keyspace_id + key
	records     []format1RecordSpec
	decisions   []format1DecisionSpec
}

func appendBytesField(dst, val []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(val)))
	return append(dst, val...)
}

func encodeLegacyTxnProto(ksID uint32, startTs uint64, primaryKey, incarnation []byte, coordinator string, attemptID []byte) []byte {
	var b []byte
	if ksID != 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(ksID))
	}
	if startTs != 0 {
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, startTs)
	}
	if len(primaryKey) != 0 {
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendBytes(b, primaryKey)
	}
	if len(incarnation) != 0 {
		b = protowire.AppendTag(b, 4, protowire.BytesType)
		b = protowire.AppendBytes(b, incarnation)
	}
	if coordinator != "" {
		b = protowire.AppendTag(b, 5, protowire.BytesType)
		b = protowire.AppendString(b, coordinator)
	}
	if len(attemptID) != 0 {
		b = protowire.AppendTag(b, 6, protowire.BytesType)
		b = protowire.AppendBytes(b, attemptID)
	}
	return b
}

func encodeFormat1PrimaryKey(ksID uint32, primaryKey []byte, startTs uint64, coordinator string, attemptID []byte) []byte {
	out := binary.BigEndian.AppendUint32([]byte{'p'}, ksID)
	for _, c := range primaryKey {
		if c == 0 {
			out = append(out, 0, 0xff)
		} else {
			out = append(out, c)
		}
	}
	out = append(out, 0, 0)
	if startTs != 0 {
		return binary.BigEndian.AppendUint64(out, startTs)
	}
	sum := sha256.Sum256(appendBytesField(appendBytesField(nil, []byte(coordinator)), attemptID))
	out = append(out, 1)
	return append(out, sum[:]...)
}

func encodeFormat1Decision(t *testing.T, incarnation []byte, d format1DecisionSpec) (pos, key, val []byte) {
	t.Helper()
	pos = append(binary.BigEndian.AppendUint32(nil, d.keyspaceID), d.primaryKey...)
	key = encodeFormat1PrimaryKey(d.keyspaceID, d.primaryKey, d.startTs, d.coordinator, d.attemptID)
	txnBytes := encodeLegacyTxnProto(d.keyspaceID, d.startTs, d.primaryKey, incarnation, d.coordinator, d.attemptID)

	var status *cluster.PrimaryStatus
	if d.commitTs != 0 {
		status = &cluster.PrimaryStatus{
			State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: d.commitTs}},
		}
		if d.mode == 1 {
			status.OnePhaseResult = &kv.ApplyResponse{
				Result: &kv.ApplyResponse_Applied{Applied: &kv.Applied{
					Revision: mvcc.Revision(incarnation, d.commitTs),
				}},
			}
		}
	} else {
		status = &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_RolledBack{RolledBack: &cluster.RolledBack{}}}
	}
	statusBytes, err := proto.MarshalOptions{Deterministic: true}.Marshal(status)
	if err != nil {
		t.Fatal(err)
	}
	manifest := &cluster.PrimaryPrewrite{ParticipantKeys: d.participants}
	manifestBytes, err := proto.MarshalOptions{Deterministic: true}.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var reqHash [32]byte
	reqHash[0] = 0xab

	if d.compact {
		val = []byte{2, d.mode}
		if d.mode == 1 {
			val = append(val, reqHash[:]...)
		}
		val = appendBytesField(val, txnBytes)
		val = appendBytesField(val, statusBytes)
		if d.mode == 2 && d.commitTs != 0 {
			val = append(val, manifestBytes...)
		} else if d.startTs == 0 && d.commitTs == 0 {
			val = binary.AppendUvarint(val, d.minimum)
		}
		return pos, key, val
	}

	val = binary.BigEndian.AppendUint64([]byte{1, d.mode}, d.minimum)
	val = append(val, reqHash[:]...)
	val = appendBytesField(val, txnBytes)
	val = appendBytesField(val, manifestBytes)
	val = appendBytesField(val, statusBytes)
	return pos, key, val
}

func buildFormat1CatalogSnapshot(t *testing.T, index, timestamp uint64, incarnation []byte, routes []*cluster.ShardRoute) []byte {
	t.Helper()
	stores := []*cluster.StoreEndpoint{
		{StoreId: 1, Origin: "https://store-1:8443"},
		{StoreId: 2, Origin: "https://store-2:8443"},
		{StoreId: 3, Origin: "https://store-3:8443"},
	}
	type kvRow struct{ k, v []byte }
	var rows []kvRow

	maxShard := uint64(len(routes) + 1)
	maxReplica := uint64(len(routes) * 3)
	metaVal := binary.BigEndian.AppendUint64(nil, maxShard)
	metaVal = binary.BigEndian.AppendUint64(metaVal, maxReplica)
	metaVal = append(metaVal, incarnation...)
	rows = append(rows, kvRow{[]byte{1, 0}, metaVal})

	for _, r := range routes {
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, kvRow{binary.BigEndian.AppendUint64([]byte{1, 1}, r.Target.ShardId), b})
	}
	for _, s := range stores {
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, kvRow{binary.BigEndian.AppendUint64([]byte{1, 2}, s.StoreId), b})
	}
	phaseBytes, err := json.Marshal(struct {
		Through   uint64
		Certified uint64
	}{Through: timestamp, Certified: timestamp})
	if err != nil {
		t.Fatal(err)
	}
	rows = append(rows, kvRow{[]byte{1, 4}, phaseBytes})
	slices.SortFunc(rows, func(a, b kvRow) int { return bytes.Compare(a.k, b.k) })

	out := append([]byte("hitch-catalog-v2\x00"), binary.BigEndian.AppendUint64(nil, index)...)
	out = binary.BigEndian.AppendUint64(out, timestamp)
	out = append(out, 1) // BarrierCommand
	out = appendBytesField(out, nil)
	for _, row := range rows {
		out = appendBytesField(appendBytesField(out, row.k), row.v)
	}
	return out
}

func writeFormat1CutFixture(t *testing.T, dir string, spec format1CutSpec) Manifest {
	t.Helper()
	stores := []*cluster.StoreEndpoint{
		{StoreId: 1, Origin: "https://store-1:8443"},
		{StoreId: 2, Origin: "https://store-2:8443"},
		{StoreId: 3, Origin: "https://store-3:8443"},
	}
	var routes []*cluster.ShardRoute
	var nextReplica uint64
	for i := 0; i <= len(spec.splits); i++ {
		shardID := uint64(i + 2)
		bounds := &cluster.PhysicalKeyRange{}
		if i > 0 {
			bounds.Start = bytes.Clone(spec.splits[i-1])
		}
		if i < len(spec.splits) {
			bounds.End = bytes.Clone(spec.splits[i])
		}
		var replicas []*cluster.ShardReplica
		for _, st := range stores {
			nextReplica++
			replicas = append(replicas, &cluster.ShardReplica{ReplicaId: nextReplica, Store: proto.CloneOf(st)})
		}
		routes = append(routes, &cluster.ShardRoute{
			Target: &cluster.ShardTarget{
				ClusterIncarnation: bytes.Clone(spec.incarnation),
				ShardId:            shardID,
				RangeEpoch:         1,
				MembershipVersion:  1,
			},
			Range:    bounds,
			Replicas: replicas,
		})
	}

	catBytes := buildFormat1CatalogSnapshot(t, 12, spec.timestamp, spec.incarnation, routes)
	if err := os.WriteFile(filepath.Join(dir, catalogName), catBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	manifest := Manifest{
		Format:      1,
		CutID:       "format1-cut",
		Incarnation: bytes.Clone(spec.incarnation),
		Timestamp:   spec.timestamp,
		CreatedAt:   time.Unix(1_700_000_000, 0).UTC(),
		Catalog: Artifact{
			Index:  12,
			Term:   3,
			Voters: []uint64{1, 2, 3},
			File:   catalogName,
			Bytes:  uint64(len(catBytes)),
			SHA256: sha256.Sum256(catBytes),
		},
	}

	type rawRec struct {
		addr []byte
		ts   uint64
		val  []byte
	}
	type rawDec struct {
		pos []byte
		k   []byte
		v   []byte
	}
	var recs []rawRec
	for _, r := range spec.records {
		addr := append(binary.BigEndian.AppendUint32(nil, r.keyspaceID), r.key...)
		recs = append(recs, rawRec{addr: addr, ts: r.timestamp, val: r.value})
	}
	slices.SortFunc(recs, func(a, b rawRec) int { return bytes.Compare(a.addr, b.addr) })

	var decs []rawDec
	for _, d := range spec.decisions {
		pos, k, v := encodeFormat1Decision(t, spec.incarnation, d)
		decs = append(decs, rawDec{pos: pos, k: k, v: v})
	}
	slices.SortFunc(decs, func(a, b rawDec) int { return bytes.Compare(a.k, b.k) })

	clusterSum := sha256.New()
	for _, route := range routes {
		var buf bytes.Buffer
		buf.WriteString("hitch-logical-shard\x02")
		recSum, decSum := sha256.New(), sha256.New()
		var recCount, decCount uint64

		for _, r := range recs {
			if !mvcc.LegacyContains(route.Range.Start, route.Range.End, r.addr) {
				continue
			}
			recCount++
			recSum.Write(appendBytesField(nil, r.addr))
			recSum.Write(appendBytesField(nil, r.val))
			clusterSum.Write(appendBytesField(nil, r.addr))
			clusterSum.Write(appendBytesField(nil, r.val))

			buf.WriteByte('i')
			buf.Write(appendBytesField(nil, r.addr))
			var ts [8]byte
			binary.BigEndian.PutUint64(ts[:], r.ts)
			buf.Write(ts[:])
			buf.Write(appendBytesField(nil, r.val))
		}
		for _, d := range decs {
			if !mvcc.LegacyContains(route.Range.Start, route.Range.End, d.pos) {
				continue
			}
			decCount++
			decSum.Write(appendBytesField(nil, d.k))
			decSum.Write(appendBytesField(nil, d.v))

			buf.WriteByte('p')
			buf.Write(appendBytesField(nil, d.k))
			buf.Write(appendBytesField(nil, d.v))
		}

		name := shardFile(route.Target.ShardId)
		raw := buf.Bytes()
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		voters := []uint64{route.Replicas[0].ReplicaId, route.Replicas[1].ReplicaId, route.Replicas[2].ReplicaId}
		manifest.Shards = append(manifest.Shards, Shard{
			Route: route,
			Image: Artifact{
				Index:  25,
				Term:   4,
				Voters: voters,
				File:   name,
				Bytes:  uint64(len(raw)),
				SHA256: sha256.Sum256(raw),
			},
			ImageDigest: mvcc.ImageDigest{
				Records:      recCount,
				LogicalHash:  [32]byte(recSum.Sum(nil)),
				Decisions:    decCount,
				DecisionHash: [32]byte(decSum.Sum(nil)),
			},
		})
	}
	copy(manifest.LogicalHash[:], clusterSum.Sum(nil))
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, manifestName), append(manifestBytes, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestParseMapping(t *testing.T) {
	valid := []struct {
		spec string
		id   uint32
		name string
	}{
		{"1=default", 1, "default"},
		{"2=secondary", 2, "secondary"},
		{"17=app/v2.1_a-b", 17, "app/v2.1_a-b"},
		{"4294967295=0", 4294967295, "0"},
	}
	for _, tc := range valid {
		got, err := ParseMapping(tc.spec)
		if err != nil || got.SourceID != tc.id || got.TargetKeyspace != tc.name {
			t.Fatalf("ParseMapping(%q) = %+v, %v", tc.spec, got, err)
		}
	}

	for _, bad := range []string{
		"", "1", "=default", "1=", "0=default", "+1=default", "-1=default", "01=default",
		"4294967296=default", "1=-bad", "1=bad:colon", "1=bad space", "1=bad,comma",
		"1=" + strings.Repeat("a", 65),
	} {
		if got, err := ParseMapping(bad); err == nil {
			t.Fatalf("ParseMapping(%q) unexpectedly succeeded: %+v", bad, got)
		}
	}
}

func TestMigrateFormat1OrderPreservingAndOrderReversing(t *testing.T) {
	incarnation := []byte("0123456789abcdef")
	binaryKey := []byte{0x48, 0x00, 0xff}
	attempt1 := []byte("attempt-00000001")
	attempt2 := []byte("attempt-00000002")

	srcDir := t.TempDir()
	writeFormat1CutFixture(t, srcDir, format1CutSpec{
		incarnation: incarnation,
		timestamp:   50,
		splits: [][]byte{
			{0, 0, 0, 1, 0x80},
			{0, 0, 0, 1, 0x9a},
			{0, 0, 0, 3}, // mapped to "0" in reverse case => MinPhysicalPosition ("0\x00"), omitted as interior split
		},
		records: []format1RecordSpec{
			{keyspaceID: 1, key: binaryKey, timestamp: 10, value: nil},
			{keyspaceID: 1, key: []byte{0x49, 'c'}, timestamp: 20, value: []byte("legacy 2PC lower")},
			{keyspaceID: 1, key: []byte{0xa5, 'c'}, timestamp: 20, value: []byte("legacy 2PC upper")},
			{keyspaceID: 1, key: []byte{0xc2, 'b'}, timestamp: 12, value: []byte("source upper shard")},
			{keyspaceID: 2, key: binaryKey, timestamp: 15, value: []byte("source namespace 2")},
			{keyspaceID: 3, key: []byte{'z'}, timestamp: 18, value: []byte("min keyspace record")},
		},
		decisions: []format1DecisionSpec{
			{
				compact: false, mode: 2, keyspaceID: 1, startTs: 19, commitTs: 20, minimum: 20,
				primaryKey: []byte{0x49, 'c'}, participants: [][]byte{{0x49, 'c'}, {0xa5, 'c'}},
				coordinator: "coord-1",
			},
			{
				compact: true, mode: 1, keyspaceID: 2, commitTs: 15, minimum: 15,
				primaryKey: binaryKey, coordinator: "coord-1", attemptID: attempt1,
			},
			{
				compact: true, mode: 0, keyspaceID: 1, commitTs: 0, minimum: 25,
				primaryKey: []byte{0xa2, 'p'}, coordinator: "coord-1", attemptID: attempt2,
			},
		},
	})

	// 1. Order-preserving mapping: 1=default, 2=secondary, 3=zero-space.
	presDest := filepath.Join(t.TempDir(), "preserved")
	presManifest, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: srcDir,
		DestDir:   presDest,
		Mappings: []KeyspaceMapping{
			{1, "default"},
			{2, "secondary"},
			{3, "zero-space"},
		},
	})
	if err != nil {
		t.Fatalf("order-preserving Migrate failed: %v", err)
	}
	if presManifest.Format != 2 || len(presManifest.Shards) != 4 {
		t.Fatalf("unexpected preserved manifest: format=%d shards=%d", presManifest.Format, len(presManifest.Shards))
	}
	if got := []uint64{presManifest.Shards[0].Records, presManifest.Shards[1].Records, presManifest.Shards[2].Records, presManifest.Shards[3].Records}; !slices.Equal(got, []uint64{2, 0, 3, 1}) {
		t.Fatalf("unexpected preserved shard record counts: %v", got)
	}
	if _, err := os.Stat(filepath.Join(presDest, ".staging")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging directory was not cleaned up: %v", err)
	}
	if _, err := Load(t.Context(), presDest); err != nil {
		t.Fatalf("Load(presDest) failed: %v", err)
	}

	// 2. Order-reversing mapping: 1=zeta, 2=alpha, 3=0.
	// Note: "0\x00" == MinPhysicalPosition so 3's empty split is omitted as interior!
	// Interior splits become ["zeta\x00\x80", "zeta\x00\x9a"] (3 shards):
	// Shard 0 [nil, "zeta\x00\x80"): "0\x00z", "alpha\x00<binaryKey>", "zeta\x00<binaryKey>", "zeta\x00\x49c" => 4 records, 2 decisions!
	// Shard 1 ["zeta\x00\x80", "zeta\x00\x9a"): 0 records, 0 decisions!
	// Shard 2 ["zeta\x00\x9a", nil): "zeta\x00\xa5c", "zeta\x00\xc2b" => 2 records, 1 decision!
	revDest := filepath.Join(t.TempDir(), "reversed")
	revManifest, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: srcDir,
		DestDir:   revDest,
		Mappings: []KeyspaceMapping{
			{1, "zeta"},
			{2, "alpha"},
			{3, "0"},
		},
	})
	if err != nil {
		t.Fatalf("order-reversing Migrate failed: %v", err)
	}
	if revManifest.Format != 2 || len(revManifest.Shards) != 3 {
		t.Fatalf("unexpected reversed manifest: format=%d shards=%d", revManifest.Format, len(revManifest.Shards))
	}
	if got := []uint64{revManifest.Shards[0].Records, revManifest.Shards[1].Records, revManifest.Shards[2].Records}; !slices.Equal(got, []uint64{4, 0, 2}) {
		t.Fatalf("unexpected reversed shard record counts: %v", got)
	}
	if gotDec := []uint64{revManifest.Shards[0].Decisions, revManifest.Shards[1].Decisions, revManifest.Shards[2].Decisions}; !slices.Equal(gotDec, []uint64{2, 0, 1}) {
		t.Fatalf("unexpected reversed shard decision counts: %v", gotDec)
	}
	if _, err := Load(t.Context(), revDest); err != nil {
		t.Fatalf("Load(revDest) failed: %v", err)
	}

	// 3. Explicit HITCH_MIGRATE_SPLITS repartitioning across prefix-adjacent Keyspaces.
	adjDest := filepath.Join(t.TempDir(), "prefix-adjacent")
	adjManifest, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: srcDir,
		DestDir:   adjDest,
		Mappings: []KeyspaceMapping{
			{1, "app"},
			{2, "app-2"},
			{3, "app/v2"},
		},
		SplitsExplicit: true,
		Splits: [][]byte{
			mvcc.PhysicalPosition("app", []byte{0x80}),
			mvcc.PhysicalPosition("app-2", nil),
			mvcc.PhysicalPosition("app/v2", nil),
		},
	})
	if err != nil {
		t.Fatalf("explicit splits Migrate failed: %v", err)
	}
	// Byte order: "app\x00..." < "app-2\x00..." < "app/v2\x00..." (0x00 < '-' (0x2d) < '/' (0x2f))
	// Shard 0 [nil, "app\x00\x80"): "app" keys 0x48.., 0x49c => 2 records
	// Shard 1 ["app\x00\x80", "app-2\x00"): "app" keys 0xa5c, 0xc2b => 2 records
	// Shard 2 ["app-2\x00", "app/v2\x00"): "app-2" binaryKey => 1 record
	// Shard 3 ["app/v2\x00", nil): "app/v2" 'z' => 1 record
	if got := []uint64{adjManifest.Shards[0].Records, adjManifest.Shards[1].Records, adjManifest.Shards[2].Records, adjManifest.Shards[3].Records}; !slices.Equal(got, []uint64{2, 2, 1, 1}) {
		t.Fatalf("unexpected prefix-adjacent shard record counts: %v", got)
	}
	if _, err := Load(t.Context(), adjDest); err != nil {
		t.Fatalf("Load(adjDest) failed: %v", err)
	}
}

func TestMigrateDecimalFallbackAndCollisionRules(t *testing.T) {
	incarnation := []byte("0123456789abcdef")
	srcDir := t.TempDir()
	// Numeric 1, 2, 17 -> decimal ASCII "1", "2", "17", which sort into byte order "1", "17", "2"!
	writeFormat1CutFixture(t, srcDir, format1CutSpec{
		incarnation: incarnation,
		timestamp:   40,
		splits: [][]byte{
			{0, 0, 0, 2},
			{0, 0, 0, 17},
		},
		records: []format1RecordSpec{
			{keyspaceID: 1, key: []byte("a"), timestamp: 5, value: []byte("one")},
			{keyspaceID: 2, key: []byte("b"), timestamp: 6, value: []byte("two")},
			{keyspaceID: 17, key: []byte("c"), timestamp: 7, value: []byte("seventeen")},
		},
	})

	decDest := filepath.Join(t.TempDir(), "decimal")
	decManifest, err := Migrate(t.Context(), MigrateOptions{
		SourceDir:       srcDir,
		DestDir:         decDest,
		DecimalFallback: true,
	})
	if err != nil {
		t.Fatalf("decimal fallback Migrate failed: %v", err)
	}
	// Translated splits sorted in byte order: ["17\x00", "2\x00"] => 3 shards:
	// Shard 0 [nil, "17\x00"): "1\x00a" => 1
	// Shard 1 ["17\x00", "2\x00"): "17\x00c" => 1
	// Shard 2 ["2\x00", nil): "2\x00b" => 1
	if len(decManifest.Shards) != 3 ||
		!bytes.Equal(decManifest.Shards[1].Route.Range.Start, mvcc.PhysicalPosition("17", nil)) ||
		!bytes.Equal(decManifest.Shards[2].Route.Range.Start, mvcc.PhysicalPosition("2", nil)) {
		t.Fatalf("unexpected decimal fallback shard boundaries: %+v", decManifest.Shards)
	}
	if got := []uint64{decManifest.Shards[0].Records, decManifest.Shards[1].Records, decManifest.Shards[2].Records}; !slices.Equal(got, []uint64{1, 1, 1}) {
		t.Fatalf("unexpected decimal shard record counts: %v", got)
	}
	if _, err := Load(t.Context(), decDest); err != nil {
		t.Fatalf("Load(decDest) failed: %v", err)
	}

	// Explicit 1=17 colliding with decimal fallback for needed ID 17 must fail closed!
	collDest := filepath.Join(t.TempDir(), "collision")
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir:       srcDir,
		DestDir:         collDest,
		DecimalFallback: true,
		Mappings:        []KeyspaceMapping{{1, "17"}},
	}); err == nil || !strings.Contains(err.Error(), `target Keyspace collision on "17"`) {
		t.Fatalf("expected collision between explicit 1=17 and decimal 17, got %v", err)
	}
	if _, err := os.Stat(collDest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed collision check left destination directory: %v", err)
	}
}

func TestMigrateRejectsUnmappedAndCorruptInputs(t *testing.T) {
	incarnation := []byte("fedcba9876543210")
	srcDir := t.TempDir()
	writeFormat1CutFixture(t, srcDir, format1CutSpec{
		incarnation: incarnation,
		timestamp:   30,
		splits: [][]byte{
			{0, 0, 0, 1, 0x80},
			{0, 0, 0, 99, 0x10}, // source shard boundary ID 99 must also be covered
		},
		records: []format1RecordSpec{
			{keyspaceID: 1, key: []byte("k1"), timestamp: 5, value: []byte("v1")},
			{keyspaceID: 2, key: []byte("k2"), timestamp: 6, value: []byte("v2")},
		},
		decisions: []format1DecisionSpec{
			{
				compact: false, mode: 2, keyspaceID: 3, startTs: 10, commitTs: 11, minimum: 11,
				primaryKey: []byte("p3"), participants: [][]byte{[]byte("p3")}, coordinator: "c1",
			},
		},
	})

	// Unmapped source shard boundary (keyspace_id 99 missing) fails closed without leaving destination.
	unmappedBoundDest := filepath.Join(t.TempDir(), "unmapped-bound")
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: srcDir,
		DestDir:   unmappedBoundDest,
		Mappings:  []KeyspaceMapping{{1, "default"}, {2, "secondary"}, {3, "txns"}},
	}); err == nil || !strings.Contains(err.Error(), "unmapped keyspace_id 99") {
		t.Fatalf("expected unmapped boundary keyspace_id 99 rejection, got %v", err)
	}
	if _, err := os.Stat(unmappedBoundDest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed boundary migration left destination directory: %v", err)
	}

	// Unmapped live record (keyspace_id 2 missing) fails closed without leaving destination.
	unmappedRecDest := filepath.Join(t.TempDir(), "unmapped-rec")
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: srcDir,
		DestDir:   unmappedRecDest,
		Mappings:  []KeyspaceMapping{{1, "default"}, {3, "txns"}, {99, "b99"}},
	}); err == nil || !strings.Contains(err.Error(), "unmapped keyspace_id 2") {
		t.Fatalf("expected unmapped keyspace_id 2 rejection, got %v", err)
	}
	if _, err := os.Stat(unmappedRecDest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed migration left destination directory: %v", err)
	}

	// Unmapped terminal decision (keyspace_id 3 missing) fails closed without leaving destination.
	unmappedDecDest := filepath.Join(t.TempDir(), "unmapped-dec")
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: srcDir,
		DestDir:   unmappedDecDest,
		Mappings:  []KeyspaceMapping{{1, "default"}, {2, "secondary"}, {99, "b99"}},
	}); err == nil || !strings.Contains(err.Error(), "unmapped keyspace_id 3") {
		t.Fatalf("expected unmapped keyspace_id 3 rejection, got %v", err)
	}
	if _, err := os.Stat(unmappedDecDest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed migration left destination directory: %v", err)
	}

	// Duplicate source and duplicate target rejected.
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: srcDir, DestDir: filepath.Join(t.TempDir(), "d1"),
		Mappings: []KeyspaceMapping{{1, "a"}, {1, "b"}},
	}); err == nil {
		t.Fatal("accepted duplicate source keyspace_id")
	}
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: srcDir, DestDir: filepath.Join(t.TempDir(), "d2"),
		Mappings: []KeyspaceMapping{{1, "a"}, {2, "a"}},
	}); err == nil {
		t.Fatal("accepted duplicate target Keyspace")
	}

	// >32 translated source boundaries rejected unless overridden by HITCH_MIGRATE_SPLITS.
	manySplitsSrc := t.TempDir()
	var splits33 [][]byte
	for i := byte(1); i <= 33; i++ {
		splits33 = append(splits33, []byte{0, 0, 0, 1, i})
	}
	writeFormat1CutFixture(t, manySplitsSrc, format1CutSpec{
		incarnation: incarnation,
		timestamp:   30,
		splits:      splits33,
		records:     []format1RecordSpec{{keyspaceID: 1, key: []byte("k1"), timestamp: 5, value: []byte("v1")}},
	})
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: manySplitsSrc,
		DestDir:   filepath.Join(t.TempDir(), "many-fail"),
		Mappings:  []KeyspaceMapping{{1, "default"}},
	}); err == nil || !strings.Contains(err.Error(), "exceed maximum of 32") {
		t.Fatalf("expected >32 translated splits rejection, got %v", err)
	}
	manyOverrideDest := filepath.Join(t.TempDir(), "many-override")
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir:      manySplitsSrc,
		DestDir:        manyOverrideDest,
		Mappings:       []KeyspaceMapping{{1, "default"}},
		SplitsExplicit: true,
		Splits:         [][]byte{mvcc.PhysicalPosition("default", []byte{0x80})},
	}); err != nil {
		t.Fatalf("explicit HITCH_MIGRATE_SPLITS override failed: %v", err)
	}

	// Corrupt Format-1 shard file rejected before writing destination.
	corruptSrc := t.TempDir()
	writeFormat1CutFixture(t, corruptSrc, format1CutSpec{
		incarnation: incarnation,
		timestamp:   30,
		splits:      [][]byte{{0, 0, 0, 1, 0x80}},
		records:     []format1RecordSpec{{keyspaceID: 1, key: []byte("k1"), timestamp: 5, value: []byte("v1")}},
	})
	shardPath := filepath.Join(corruptSrc, "shard-2.bin")
	rawShard, err := os.ReadFile(shardPath)
	if err != nil {
		t.Fatal(err)
	}
	rawShard[len(rawShard)-1] ^= 0xff
	if err := os.WriteFile(shardPath, rawShard, 0o600); err != nil {
		t.Fatal(err)
	}
	corruptDest := filepath.Join(t.TempDir(), "corrupt-dest")
	if _, err := Migrate(t.Context(), MigrateOptions{
		SourceDir: corruptSrc,
		DestDir:   corruptDest,
		Mappings:  []KeyspaceMapping{{1, "default"}},
	}); err == nil {
		t.Fatal("accepted corrupted Format-1 shard image")
	}
	if _, err := os.Stat(corruptDest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt migration left destination directory: %v", err)
	}
}
