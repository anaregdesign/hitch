package mvcc

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
)

func TestCreateSortedRestoreInvariantsAndCorruptionRejection(t *testing.T) {
	sourceDir := filepath.Join(t.TempDir(), "source")
	source := openTestMachine(t, sourceDir)
	applyTestPut(t, source, 1, "default", []byte("alpha"), []byte("v1"), 2)
	applyTestPut(t, source, 2, "default", []byte("omega"), []byte("v2"), 4)

	rawSnap, err := source.Snapshot(2)
	requireNoError(t, err)

	assertNoLeftoverRestoreStages := func(t *testing.T, dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		requireNoError(t, err)
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "state-restore-") && entry.Name() != string(mustReadFile(t, filepath.Join(dir, "CURRENT"))) {
				t.Fatalf("leftover unpublished restore stage directory: %s", entry.Name())
			}
		}
	}

	t.Run("rejects checksum mismatch before publishing generation", func(t *testing.T) {
		dstDir := filepath.Join(t.TempDir(), "dst-bad-sum")
		dst := openTestMachine(t, dstDir)
		beforeCurrent := mustReadFile(t, filepath.Join(dstDir, "CURRENT"))
		badSum := sha256.Sum256(append(bytes.Clone(rawSnap), 0xff))
		err := dst.RestoreFrom(t.Context(), 2, bytes.NewReader(rawSnap), badSum)
		if !errors.Is(err, errCorrupt) {
			t.Fatalf("RestoreFrom with bad digest = %v, want errCorrupt", err)
		}
		if got := mustReadFile(t, filepath.Join(dstDir, "CURRENT")); !bytes.Equal(got, beforeCurrent) || dst.Applied() != 0 {
			t.Fatalf("bad digest mutated active generation (%q vs %q, applied=%d)", got, beforeCurrent, dst.Applied())
		}
		assertNoLeftoverRestoreStages(t, dstDir)
	})

	t.Run("rejects out-of-order snapshot keys and missing stateKey", func(t *testing.T) {
		dstDir := filepath.Join(t.TempDir(), "dst-bad-order")
		dst := openTestMachine(t, dstDir)
		targetBytes, err := deterministic.Marshal(source.Target())
		requireNoError(t, err)
		rangeBytes, err := deterministic.Marshal(source.Bounds())
		requireNoError(t, err)

		// Missing stateKey stream.
		var missingState bytes.Buffer
		_, _ = missingState.Write(binary.BigEndian.AppendUint64([]byte(snapshotMagic), 2))
		requireNoError(t, writeSnapshotRecord(&missingState, targetKey, targetBytes))
		requireNoError(t, writeSnapshotRecord(&missingState, rangeKey, rangeBytes))
		requireNoError(t, writeSnapshotRecord(&missingState, addressKey(indexFamily, "default", []byte("alpha")), []byte{1}))
		if err := dst.Restore(2, missingState.Bytes()); !errors.Is(err, errCorrupt) {
			t.Fatalf("Restore without stateKey = %v, want errCorrupt", err)
		}

		// Out-of-order data keys after stateKey.
		var unordered bytes.Buffer
		_, _ = unordered.Write(binary.BigEndian.AppendUint64([]byte(snapshotMagic), 2))
		requireNoError(t, writeSnapshotRecord(&unordered, targetKey, targetBytes))
		requireNoError(t, writeSnapshotRecord(&unordered, rangeKey, rangeBytes))
		requireNoError(t, writeSnapshotRecord(&unordered, stateKey, (state{applied: 2, readFence: 4, mutations: 2, lastCommit: 4}).encode()))
		requireNoError(t, writeSnapshotRecord(&unordered, addressKey(indexFamily, "default", []byte("z")), []byte{1}))
		requireNoError(t, writeSnapshotRecord(&unordered, addressKey(indexFamily, "default", []byte("a")), []byte{1}))
		if err := dst.Restore(2, unordered.Bytes()); !errors.Is(err, errCorrupt) {
			t.Fatalf("Restore with unordered keys = %v, want errCorrupt", err)
		}

		// State ahead of Raft snapshot index.
		var stateAhead bytes.Buffer
		_, _ = stateAhead.Write(binary.BigEndian.AppendUint64([]byte(snapshotMagic), 2))
		requireNoError(t, writeSnapshotRecord(&stateAhead, targetKey, targetBytes))
		requireNoError(t, writeSnapshotRecord(&stateAhead, rangeKey, rangeBytes))
		requireNoError(t, writeSnapshotRecord(&stateAhead, stateKey, (state{applied: 5, readFence: 4}).encode()))
		if err := dst.Restore(2, stateAhead.Bytes()); !errors.Is(err, errCorrupt) {
			t.Fatalf("Restore with state ahead of index = %v, want errCorrupt", err)
		}
		assertNoLeftoverRestoreStages(t, dstDir)
	})

	t.Run("advances stateKey applied index in single CreateSorted pass", func(t *testing.T) {
		targetBytes, err := deterministic.Marshal(source.Target())
		requireNoError(t, err)
		rangeBytes, err := deterministic.Marshal(source.Bounds())
		requireNoError(t, err)

		var lagged bytes.Buffer
		_, _ = lagged.Write(binary.BigEndian.AppendUint64([]byte(snapshotMagic), 7))
		requireNoError(t, writeSnapshotRecord(&lagged, targetKey, targetBytes))
		requireNoError(t, writeSnapshotRecord(&lagged, rangeKey, rangeBytes))
		requireNoError(t, writeSnapshotRecord(&lagged, stateKey, (state{
			applied:     3,
			readFence:   4,
			mutations:   1,
			lastCommit:  4,
			lastOutcome: []byte("stale-outcome"),
		}).encode()))
		key := []byte("alpha")
		requireNoError(t, writeSnapshotRecord(&lagged, addressKey(indexFamily, "default", key), []byte{1}))
		requireNoError(t, writeSnapshotRecord(&lagged, keyedTimestamp(versionFamily, "default", key, 4), append([]byte{0}, []byte("v1")...)))

		dstDir := filepath.Join(t.TempDir(), "dst-advance")
		dst := openTestMachine(t, dstDir)
		requireNoError(t, dst.Restore(7, lagged.Bytes()))
		if dst.Applied() != 7 {
			t.Fatalf("dst.Applied() = %d, want 7", dst.Applied())
		}
		requireNoError(t, dst.Close())
		reopened := openTestMachine(t, dstDir)
		if reopened.Applied() != 7 {
			t.Fatalf("reopened Applied() = %d, want 7", reopened.Applied())
		}
	})

	t.Run("injects index==0 seedKey in sorted order and rejects conflicting seed", func(t *testing.T) {
		step := testSplitStep(source, []byte("m"))
		proof, err := source.ProveSplit(t.Context(), step)
		requireNoError(t, err)
		applyTopologyTest(t, source, 3, proof.Command)
		seed, err := source.SplitSeed(t.Context(), step.GetChild())
		requireNoError(t, err)
		seedDigest := sha256.Sum256(seed)

		childDir := filepath.Join(t.TempDir(), "child")
		child, err := Open(childDir, step.GetChild().Target, step.GetChild().Range, telemetry.TarpDatabase{})
		requireNoError(t, err)
		t.Cleanup(func() { _ = child.Close() })

		requireNoError(t, child.Restore(0, seed))
		ok, err := child.HasSeedDigest(seedDigest)
		requireNoError(t, err)
		if !ok {
			t.Fatal("HasSeedDigest = false after index==0 CreateSorted restore")
		}
		// Idempotent replay succeeds.
		requireNoError(t, child.Restore(0, seed))

		// Conflicting split seed digest at index==0 fails with errCorrupt.
		otherDigest := seedDigest
		otherDigest[0] ^= 0xff
		if err := child.RestoreFrom(t.Context(), 0, bytes.NewReader(seed), otherDigest); !errors.Is(err, errCorrupt) {
			t.Fatalf("conflicting seed digest = %v, want errCorrupt", err)
		}
	})
}

func TestCachePoolDecouplesMaxRecordBytesAcrossApplyAndCreateSorted(t *testing.T) {
	// Configure a 256 KiB total CachePool budget — smaller than MaxValueBytes (512 KiB)
	// and 32x smaller than maxRecordSize (8 MiB).
	const tinyPoolBudget = 256 << 10
	pool, err := tarp.NewCachePool(tarp.CachePoolOptions{TotalBudgetBytes: tinyPoolBudget})
	requireNoError(t, err)
	t.Cleanup(pool.Close)

	var metrics telemetry.Tarp
	metrics.SetCachePool(pool)

	target := &cluster.ShardTarget{
		ShardId:            2,
		RangeEpoch:         1,
		MembershipVersion:  1,
		ClusterIncarnation: bytes.Repeat([]byte{0x11}, 16),
	}
	bounds := &cluster.PhysicalKeyRange{}
	src, err := Open(filepath.Join(t.TempDir(), "src"), target, bounds, metrics.Database("data", "state"))
	requireNoError(t, err)
	defer func() { _ = src.Close() }()

	// Apply a multi-mutation batch totaling > 3 MiB with individual values of MaxValueBytes (512 KiB).
	applyReq := singlePut(src, "default", []byte("big-0"), bytes.Repeat([]byte{0xa0}, MaxValueBytes), 1)
	for i := 1; i < 6; i++ {
		applyReq.Request.Mutations = append(applyReq.Request.Mutations, &kv.Mutation{
			Key:       []byte(fmt.Sprintf("big-%d", i)),
			Operation: &kv.Mutation_PutValue{PutValue: bytes.Repeat([]byte{byte(0xa0 + i)}, MaxValueBytes)},
		})
	}
	cmd, err := ApplyCommand(applyReq, 2)
	requireNoError(t, err)
	out, err := src.Apply(1, cmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out))

	// Snapshot and restore via CreateSorted into a second Machine sharing the same tiny CachePool.
	snap, err := src.Snapshot(1)
	requireNoError(t, err)
	dst, err := Open(filepath.Join(t.TempDir(), "dst"), target, bounds, metrics.Database("data", "state"))
	requireNoError(t, err)
	defer func() { _ = dst.Close() }()

	requireNoError(t, dst.Restore(1, snap))

	for i := range 6 {
		key := []byte(fmt.Sprintf("big-%d", i))
		want := bytes.Repeat([]byte{byte(0xa0 + i)}, MaxValueBytes)
		query := getRequest(dst, "default", key)
		pin := pinTestRead(t, dst, uint64(2+i), uint64(4+i), query)
		got, err := pin.Get(t.Context(), query)
		requireNoError(t, err)
		if !bytes.Equal(got.GetResponse().GetRecord().GetValue(), want) {
			t.Fatalf("key %q readback len=%d, want %d", key, len(got.GetResponse().GetRecord().GetValue()), len(want))
		}
	}

	pm := pool.Metrics()
	if pm.ValueBytes+pm.PageBytes > pm.TotalBudgetBytes {
		t.Fatalf("cache pool exceeded budget: value=%d + page=%d > total=%d", pm.ValueBytes, pm.PageBytes, pm.TotalBudgetBytes)
	}
	if pm.ActiveDBs != 2 {
		t.Fatalf("ActiveDBs = %d, want 2", pm.ActiveDBs)
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	requireNoError(t, err)
	return raw
}
