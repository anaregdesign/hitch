package catalog

import (
	"bytes"
	"errors"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func TestExplicitSnapshotIsImmutableAndIndependentOfBackups(t *testing.T) {
	f := openTestCatalog(t)
	id := bytes.Repeat([]byte{7}, 16)
	request := &cluster.OpenSnapshotRequest{ClusterIncarnation: testIncarnation, SnapshotId: id, Keyspace: "orders", TtlMs: 60000}
	open := func(owner string, now uint64) (*cluster.OpenSnapshotResponse, error) {
		cmd, err := OpenSnapshotCommand(request, owner, now)
		if err != nil {
			t.Fatal(err)
		}
		return DecodeOpenSnapshot(f.apply(cmd))
	}
	request.TtlMs++
	if _, err := open("one", 300); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized lease %v", err)
	}
	request.TtlMs--
	res, err := open("one", 1000)
	if err != nil {
		t.Fatal(err)
	}
	l := res.Lease
	if l.ReadTs != 1 || l.ExpiresUnixMs != 61000 {
		t.Fatal(l)
	}
	if _, err := open("another", 1500); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("another owner reused id: %v", err)
	}
	twice, err := open("one", 2000)
	if err != nil || !proto.Equal(twice.Lease, l) || twice.RemainingMs != 59000 {
		t.Fatalf("retry=%v, %v", twice, err)
	}
	if f.machine.SnapshotRemaining("another", l, 2500) != 0 || f.machine.SnapshotRemaining("one", l, 999) != 0 {
		t.Fatal("owner/clock check failed")
	}
	cmd, err := BeginOnlineBackupCommand(&cluster.BeginOnlineBackupRequest{ClusterIncarnation: testIncarnation, BackupId: id, TtlMs: 90000}, 3000)
	if err != nil {
		t.Fatal(err)
	}
	backup, err := DecodeBeginOnlineBackup(f.apply(cmd))
	if err != nil || backup.GetPin().GetBackupTs() != 2 || f.machine.MinActiveBackupTs(3001) != 1 {
		t.Fatalf("common floor: %v, %v", backup, err)
	}
	status, err := f.machine.OnlineBackupStatus(testIncarnation, nil, 3002)
	if err != nil || len(status.GetActivePins()) != 1 || status.ActivePins[0].BackupTs != 2 {
		t.Fatalf("operator listing leaked reader: %v, %v", status, err)
	}
	idx, err := f.machine.Applied()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := f.machine.Snapshot(idx)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(t.TempDir(), []byte("snapshot-test"), false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if err := recovered.Restore(idx, snap); err != nil {
		t.Fatal(err)
	}
	if recovered.SnapshotRemaining("one", l, 60999) != 1 || recovered.SnapshotRemaining("one", l, 61000) != 0 || recovered.MinActiveBackupTs(61000) != 2 {
		t.Fatal("restored reader expiry did not preserve backup")
	}
	closeLease := func(owner string, x *cluster.SnapshotLease) error {
		cmd, err := CloseSnapshotCommand(x, owner, 4000)
		if err != nil {
			t.Fatal(err)
		}
		_, err = DecodeCloseSnapshot(f.apply(cmd))
		return err
	}
	forged := proto.CloneOf(l)
	forged.Keyspace = "other"
	if err := closeLease("one", forged); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("forged release: %v", err)
	}
	if err := closeLease("another", l); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("foreign release: %v", err)
	}
	for range 2 {
		if err := closeLease("one", l); err != nil {
			t.Fatal(err)
		}
	}
	if f.machine.MinActiveBackupTs(4000) != 2 || f.machine.SnapshotRemaining("one", l, 4000) != 0 {
		t.Fatal("releasing reader disturbed backup")
	}
	again, err := open("one", 5000)
	if err != nil || again.Lease.ReadTs <= l.ReadTs || f.machine.SnapshotRemaining("one", l, 5000) > 0 {
		t.Fatalf("reader ID reuse: %v, %v", again, err)
	}
	cmd, err = ReclaimExpiredBackupsCommand(testIncarnation, 65000)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeReclaimExpiredBackups(f.apply(cmd)); err != nil {
		t.Fatal(err)
	}
	if f.machine.HasExpiredBackupPins(65000) || f.machine.SnapshotRemaining("one", again.Lease, 5200) > 0 {
		t.Fatal("expired reader resurrected")
	}
}
