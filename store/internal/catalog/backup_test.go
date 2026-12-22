package catalog

import (
	"bytes"
	"errors"
	"math"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestOnlineBackupPinsIdempotencyLeaseExpiryAndPersistence(t *testing.T) {
	f := openTestCatalog(t)

	// Advance timestamp high water so BeginOnlineBackup must allocate strictly above it.
	for range 5 {
		if _, err := Timestamp(f.apply([]byte{AllocateCommand})); err != nil {
			t.Fatalf("allocate timestamp: %v", err)
		}
	}

	id1 := bytes.Repeat([]byte{0x11}, BackupIDBytes)
	id2 := bytes.Repeat([]byte{0x22}, BackupIDBytes)

	begin := func(incarnation, backupID []byte, ttlMs, nowMs uint64) (*cluster.BeginOnlineBackupResponse, error) {
		cmd, err := BeginOnlineBackupCommand(&cluster.BeginOnlineBackupRequest{
			ClusterIncarnation: incarnation,
			BackupId:           backupID,
			TtlMs:              ttlMs,
		}, nowMs)
		if err != nil {
			return nil, err
		}
		return DecodeBeginOnlineBackup(f.apply(cmd))
	}
	renew := func(backupID []byte, cut, ttlMs, nowMs uint64) (*cluster.RenewOnlineBackupResponse, error) {
		cmd, err := RenewOnlineBackupCommand(&cluster.RenewOnlineBackupRequest{
			ClusterIncarnation: testIncarnation,
			BackupId:           backupID,
			ExpectedBackupTs:   cut,
			TtlMs:              ttlMs,
		}, nowMs)
		if err != nil {
			return nil, err
		}
		return DecodeRenewOnlineBackup(f.apply(cmd))
	}
	release := func(backupID []byte, cut, nowMs uint64) error {
		cmd, err := ReleaseOnlineBackupCommand(&cluster.ReleaseOnlineBackupRequest{
			ClusterIncarnation: testIncarnation,
			BackupId:           backupID,
			ExpectedBackupTs:   cut,
		}, nowMs)
		if err != nil {
			return err
		}
		_, err = DecodeReleaseOnlineBackup(f.apply(cmd))
		return err
	}

	// Reject wrong incarnation and malformed backup IDs / zero TTL.
	if _, err := begin([]byte("wrong-incarnat!!"), id1, 10_000, 1_000); !errors.Is(err, ErrIncarnation) {
		t.Fatalf("wrong incarnation error = %v, want ErrIncarnation", err)
	}
	if _, err := begin(testIncarnation, []byte("short"), 10_000, 1_000); !errors.Is(err, ErrInvalid) {
		t.Fatalf("short backup_id error = %v, want ErrInvalid", err)
	}
	if _, err := begin(testIncarnation, id1, 0, 1_000); !errors.Is(err, ErrInvalid) {
		t.Fatalf("zero ttl_ms error = %v, want ErrInvalid", err)
	}

	// Begin first backup pin: allocates backup_ts = 6 (> highWater = 5).
	r1, err := begin(testIncarnation, id1, 10_000, 1_000)
	if err != nil {
		t.Fatalf("begin id1: %v", err)
	}
	if got := r1.GetPin(); got.GetBackupTs() != 6 || got.GetExpiresUnixMs() != 11_000 || got.GetLeaseRemainingMs() != 10_000 {
		t.Fatalf("pin1 = %+v, want backup_ts=6 expires=11000 remaining=10000", got)
	}

	// Idempotent retry of id1 at now=2500 returns the exact same backup_ts without advancing highWater.
	r1Retry, err := begin(testIncarnation, id1, 10_000, 2_500)
	if err != nil {
		t.Fatalf("begin id1 retry: %v", err)
	}
	if got := r1Retry.GetPin(); got.GetBackupTs() != 6 || got.GetExpiresUnixMs() != 11_000 || got.GetLeaseRemainingMs() != 8_500 {
		t.Fatalf("pin1 retry = %+v, want backup_ts=6 expires=11000 remaining=8500", got)
	}

	// Subsequent timestamp allocation advances strictly past backup_ts=6 to 7, then second pin gets 8.
	ts, err := Timestamp(f.apply([]byte{AllocateCommand}))
	if err != nil || ts != 7 {
		t.Fatalf("post-pin allocate = (%d, %v), want (7, nil)", ts, err)
	}
	r2, err := begin(testIncarnation, id2, 30_000, 3_000)
	if err != nil {
		t.Fatalf("begin id2: %v", err)
	}
	if r2.GetPin().GetBackupTs() != 8 {
		t.Fatalf("pin2 backup_ts = %d, want 8", r2.GetPin().GetBackupTs())
	}

	// MinActiveBackupTs tracks the minimum across active pins (min(6, 8) = 6) and ReconcileStore propagates it.
	if got := f.machine.MinActiveBackupTs(3_000); got != 6 {
		t.Fatalf("MinActiveBackupTs = %d, want 6", got)
	}
	recCmd, err := ReconcileCommand(&cluster.ReconcileStoreRequest{
		StoreId:             1,
		ClusterIncarnation:  testIncarnation,
		AppliedBackupHoldTs: 6,
		Capabilities:        testStoreCapabilities(),
	})
	if err != nil {
		t.Fatalf("ReconcileCommand: %v", err)
	}
	recResp, err := DecodeReconcile(f.apply(recCmd))
	if err != nil || recResp.GetMinActiveBackupTs() != 6 {
		t.Fatalf("ReconcileStore = (%+v, %v), want MinActiveBackupTs=6", recResp, err)
	}
	if f.machine.AppliedBackupHoldChanged(1, 6) {
		t.Fatalf("AppliedBackupHoldChanged(1, 6) = true after recording hold=6")
	}

	// Renew id1 before expiry extends its lease.
	renewed, err := renew(id1, r1.Pin.BackupTs, 10_000, 5_000)
	if err != nil || renewed.GetPin().GetExpiresUnixMs() != 15_000 {
		t.Fatalf("renew id1 = (%+v, %v), want expires=15000", renewed, err)
	}

	// Snapshot + reopen preserves active backup pins and applied holds.
	appliedIdx, err := f.machine.Applied()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := f.machine.Snapshot(appliedIdx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	restoredDir := filepath.Join(t.TempDir(), "restored")
	restored, err := Open(restoredDir, []byte("catalog-test"), false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatalf("Open restored: %v", err)
	}
	defer restored.Close()
	if err := restored.Restore(appliedIdx, snap); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	status, err := restored.OnlineBackupStatus(testIncarnation, nil, 5_000)
	if err != nil || status.GetMinActiveBackupTs() != 6 || len(status.GetActivePins()) != 2 {
		t.Fatalf("restored status = (%+v, %v), want floor=6 and 2 active pins", status, err)
	}

	// At now=15_000, id1 expires! Renewing id1 deterministically fails with ErrBackupPinExpired and reclaims id1,
	// advancing min_active_backup_ts from 6 to 8 (id2).
	if !f.machine.HasExpiredBackupPins(15_000) {
		t.Fatalf("HasExpiredBackupPins(15_000) = false, want true")
	}
	if _, err := renew(id1, r1.Pin.BackupTs, 10_000, 15_000); !errors.Is(err, ErrBackupPinExpired) {
		t.Fatalf("expired renew error = %v, want ErrBackupPinExpired", err)
	}
	if got := f.machine.MinActiveBackupTs(15_000); got != 8 {
		t.Fatalf("MinActiveBackupTs after id1 expiry = %d, want 8", got)
	}

	// Releasing id2 clears the last pin; repeating ReleaseOnlineBackup is idempotent.
	if err := release(id2, r2.Pin.BackupTs, 16_000); err != nil {
		t.Fatalf("release id2: %v", err)
	}
	if err := release(id2, r2.Pin.BackupTs, 16_001); err != nil {
		t.Fatalf("idempotent second release id2: %v", err)
	}
	if got := f.machine.MinActiveBackupTs(16_001); got != 0 {
		t.Fatalf("MinActiveBackupTs after releasing all pins = %d, want 0", got)
	}

	// Reuse an expired ID. Neither a missing cut nor delayed RPCs belonging
	// to the earlier cut may change the new lease or its retention floor.
	replacement, err := begin(testIncarnation, id1, 1_000, 17_000)
	if err != nil || replacement.GetPin().GetBackupTs() <= r1.Pin.BackupTs {
		t.Fatalf("reuse id1: %v, %v", replacement, err)
	}
	for _, tc := range []struct {
		cut  uint64
		want error
	}{{0, ErrInvalid}, {r1.Pin.BackupTs, ErrBackupPinExpired}} {
		if _, err := renew(id1, tc.cut, 60_000, 17_001); !errors.Is(err, tc.want) {
			t.Fatalf("renew cut %d = %v, want %v", tc.cut, err, tc.want)
		}
		if err := release(id1, tc.cut, 17_002); !errors.Is(err, tc.want) {
			t.Fatalf("release cut %d = %v, want %v", tc.cut, err, tc.want)
		}
	}
	status, err = f.machine.OnlineBackupStatus(testIncarnation, id1, 17_003)
	if err != nil || len(status.GetActivePins()) != 1 || status.ActivePins[0].ExpiresUnixMs != 18_000 ||
		status.GetMinActiveBackupTs() != replacement.Pin.BackupTs {
		t.Fatalf("stale RPCs changed replacement pin: %v, %v", status, err)
	}
}

func TestOnlineBackupBackgroundReclaimWithoutCoordinatorContact(t *testing.T) {
	f := openTestCatalog(t)
	id := bytes.Repeat([]byte{0xAB}, BackupIDBytes)
	cmd, err := BeginOnlineBackupCommand(&cluster.BeginOnlineBackupRequest{
		ClusterIncarnation: testIncarnation,
		BackupId:           id,
		TtlMs:              5_000,
	}, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeBeginOnlineBackup(f.apply(cmd)); err != nil {
		t.Fatal(err)
	}
	if got := f.machine.MinActiveBackupTs(12_000); got != 1 {
		t.Fatalf("active MinActiveBackupTs = %d, want 1", got)
	}

	// Simulate crashed backup coordinator: only Store background ReclaimExpiredBackups runs at t=15_000.
	reclaimCmd, err := ReclaimExpiredBackupsCommand(testIncarnation, 15_000)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeReclaimExpiredBackups(f.apply(reclaimCmd)); err != nil {
		t.Fatalf("DecodeReclaimExpiredBackups: %v", err)
	}
	if f.machine.HasExpiredBackupPins(15_000) || f.machine.MinActiveBackupTs(0) != 0 {
		t.Fatalf("persisted pin remained after background reclaim: floor=%d", f.machine.MinActiveBackupTs(0))
	}
}

func TestBeginOnlineBackupAtLastRestorableCut(t *testing.T) {
	f := openTestCatalog(t)
	if err := f.machine.BootstrapTimestamp(math.MaxUint64 - 3); err != nil {
		t.Fatal(err)
	}
	begin := func(id byte, now, ttl uint64) (*cluster.OnlineBackupPin, error) {
		cmd, err := BeginOnlineBackupCommand(&cluster.BeginOnlineBackupRequest{
			ClusterIncarnation: testIncarnation, BackupId: bytes.Repeat([]byte{id}, BackupIDBytes), TtlMs: ttl,
		}, now)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := DecodeBeginOnlineBackup(f.apply(cmd))
		return resp.GetPin(), err
	}
	const last = math.MaxUint64 - 2
	if pin, err := begin(1, 1000, 5000); err != nil || pin.GetBackupTs() != last {
		t.Fatalf("last fresh pin = %v, %v", pin, err)
	}
	if pin, err := begin(2, 1001, 5000); !errors.Is(err, ErrExhausted) || pin != nil {
		t.Fatalf("unrestorable cut = %v, %v", pin, err)
	}
	// A valid retry, even with another TTL, is a lookup, not a renewal.
	if pin, err := begin(1, 1002, 7000); err != nil || pin.GetBackupTs() != last ||
		pin.GetExpiresUnixMs() != 6000 || pin.GetLeaseRemainingMs() != 4998 {
		t.Fatalf("active retry = %v, %v", pin, err)
	}
	if pin, err := begin(1, 6000, 5000); !errors.Is(err, ErrExhausted) || pin != nil {
		t.Fatalf("expired ID must acquire a new cut, got %v, %v", pin, err)
	}
	if high := f.machine.TimestampHighWater(); high != last {
		t.Fatalf("high-water changed to %d", high)
	}
	if ts, err := Timestamp(f.apply([]byte{AllocateCommand})); err != nil || ts != last+1 {
		t.Fatalf("reserved successor = %d, %v", ts, err)
	}
}

func TestReplayLegacyBeginAtExhaustion(t *testing.T) {
	f := openTestCatalog(t)
	if err := f.machine.BootstrapTimestamp(math.MaxUint64 - 2); err != nil {
		t.Fatal(err)
	}
	id := bytes.Repeat([]byte{0x88}, BackupIDBytes)
	// Replaying the old command must still install its original hold,
	// including when an older replica has already persisted the result.
	legacy, err := makeBackupCommand(backupCommandInput{
		Kind: backupKindBegin, ClusterIncarnation: testIncarnation,
		BackupID: id, NowUnixMs: 1000, TTLMs: 5000,
	})
	if err != nil || bytes.Contains(legacy, []byte("require_successor")) {
		t.Fatalf("invalid legacy command: %q, %v", legacy, err)
	}
	const cut = math.MaxUint64 - 1
	for range 2 {
		resp, err := DecodeBeginOnlineBackup(f.apply(legacy))
		if err != nil || resp.GetPin().GetBackupTs() != cut {
			t.Fatalf("legacy replay = %v, %v", resp, err)
		}
	}
	retry, err := BeginOnlineBackupCommand(&cluster.BeginOnlineBackupRequest{
		ClusterIncarnation: testIncarnation, BackupId: id, TtlMs: 5000,
	}, 1001)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := DecodeBeginOnlineBackup(f.apply(retry)); !errors.Is(err, ErrExhausted) || resp.GetPin() != nil {
		t.Fatalf("returned unrestorable legacy pin = %v, %v", resp, err)
	}
	if f.machine.TimestampHighWater() != cut || f.machine.MinActiveBackupTs(1002) != cut {
		t.Fatal("retry modified legacy allocation")
	}
}

func TestBootstrapTopicDecisions(t *testing.T) {
	f := openTestCatalog(t)
	p, err := messaging.Parse("[]")
	if err != nil {
		t.Fatal(err)
	}
	q := &cluster.ChangeTopicRequest{Incarnation: bytes.Repeat([]byte{0xff}, 16), Keyspace: "shop", TopicId: "events", OperationId: "create",
		Definition: []byte(`{"keyspace":"shop","id":"events","partitions":257,"publishers":["app"],"groups":{"audit":["r"]},"retention_bytes":4194304,"retain_until_ack":true}`)}
	pending, err := new(messaging.Registry).Begin(p, q)
	if err != nil {
		t.Fatal(err)
	}
	f.machine.ConfigureMessaging(p)
	if f.machine.BootstrapCut(12, pending) == nil {
		t.Fatal("accepted pending registry")
	}
	current := pending.Finish(true)
	if err := f.machine.BootstrapCut(12, current); err != nil {
		t.Fatal(err)
	}
	if err := f.machine.BootstrapCut(12, current); err != nil {
		t.Fatal(err)
	}
	if f.machine.BootstrapCut(12, pending.Finish(false)) == nil {
		t.Fatal("overwrote restored decisions")
	}
	if ts, err := Timestamp(f.apply([]byte{AllocateCommand})); err != nil || ts <= 12 {
		t.Fatal(ts, err)
	}
	idx, err := f.machine.Applied()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := f.machine.Snapshot(idx)
	if err != nil {
		t.Fatal(err)
	}
	dest, err := Open(t.TempDir(), []byte("catalog-test"), false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer dest.Close()
	if err := dest.Restore(idx, snap); err != nil {
		t.Fatal(err)
	}
	receipt, ok, err := dest.Topics().Completed(q)
	if err != nil || !ok || !receipt.Accepted || dest.Topics().Serial != 1 {
		t.Fatal("lost restored decision", err)
	}
}
