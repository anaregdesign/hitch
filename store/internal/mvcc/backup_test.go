package mvcc

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"path/filepath"
	"testing"
	"testing/iotest"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func TestBackupDigestRequiresCompleteOrderedRecords(t *testing.T) {
	first, second := PhysicalPosition("default", []byte{0}), PhysicalPosition("default", []byte{0, 0xff})
	bounds := &cluster.PhysicalKeyRange{Start: first, End: PhysicalPosition("secondary", nil)}
	record := func(key []byte) []byte {
		raw := binary.BigEndian.AppendUint64(appendField([]byte{'i'}, key), 1)
		return appendField(raw, []byte("value"))
	}
	header := []byte(backupMagic)
	image := append(append(bytes.Clone(header), record(first)...), record(second)...)
	clusterHash := sha256.New()
	result, err := BackupDigest(t.Context(), iotest.OneByteReader(bytes.NewReader(image)), bounds, 1, clusterHash)
	requireNoError(t, err)
	if result.Records != 2 || result.LogicalHash != [32]byte(clusterHash.Sum(nil)) {
		t.Fatalf("unexpected ordered digest: %+v", result)
	}
	for _, invalid := range []struct {
		name string
		rows []byte
	}{
		{"duplicate key", append(record(first), record(first)...)},
		{"out of order", append(record(second), record(first)...)},
		{"exclusive upper bound", record(PhysicalPosition("secondary", []byte("outside")))},
		{"oversized field", binary.BigEndian.AppendUint32([]byte{'i'}, math.MaxUint32)},
		{"trailing family", append(record(first), 0xff)},
		{"empty terminal decision", append(record(first), 'p', 0, 0, 0, 0)},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			raw := append(bytes.Clone(header), invalid.rows...)
			if _, err := BackupDigest(t.Context(), bytes.NewReader(raw), bounds, 1, nil); err == nil {
				t.Fatal("invalid image accepted")
			}
		})
	}
	for prefix := len(header) + 1; prefix < len(image); prefix++ {
		if prefix == len(header)+len(record(first)) {
			continue // The first complete row is itself a valid image.
		}
		if _, err := BackupDigest(t.Context(), bytes.NewReader(image[:prefix]), bounds, 1, nil); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncation at %d: want unexpected EOF, got %v", prefix, err)
		}
	}
}

func TestBackupRetainsSettledDecisionsAndFencesTheirIncarnation(t *testing.T) {
	sourceDir := filepath.Join(t.TempDir(), "source")
	source := openTestMachine(t, sourceDir)
	route := source.Route()
	applyTestPut(t, source, 1, "ks7", []byte("same-key"), []byte("seven"), 1)
	applyTestPut(t, source, 2, "ks8", []byte("same-key"), []byte("eight"), 3)
	txn := transaction(source, "ks7", []byte("absent"), 5)
	prepare, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target: source.Target(), Transaction: txn,
		Primary: &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{txn.PrimaryKey}},
		WriteSet: &cluster.TxnWriteSet{Checks: []*cluster.IndexedCheck{{
			Check: &kv.Check{Key: txn.PrimaryKey, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}},
		}}},
	})
	requireNoError(t, err)
	outcome, err := source.Apply(3, prepare)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))
	requireNoError(t, source.Close())
	if _, err := WriteBackup(t.Context(), sourceDir, route, io.Discard); err == nil {
		t.Fatal("backup accepted an unresolved primary intent")
	}

	source = openTestMachine(t, sourceDir)
	finish, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{
		Target: source.Target(), Transaction: txn,
		Decision: &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 6}},
	}, false)
	requireNoError(t, err)
	outcome, err = source.Apply(4, finish)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))
	requireNoError(t, source.Close())
	var image bytes.Buffer
	cut, err := WriteBackup(t.Context(), sourceDir, route, &image)
	requireNoError(t, err)
	if cut.Records != 2 || cut.Decisions != 3 || cut.Index != 4 || cut.MaxTimestamp != 6 {
		t.Fatalf("backup cut omitted live values or terminal results: %+v", cut.ImageDigest)
	}
	digest, err := BackupDigest(t.Context(), bytes.NewReader(image.Bytes()), route.Range, 6, nil)
	requireNoError(t, err)
	if digest != cut.ImageDigest {
		t.Fatal("backup verification did not reproduce the logical and decision digests")
	}

	next := proto.CloneOf(route)
	next.Target.ClusterIncarnation = []byte("fresh-incarnation")
	next.Target.ShardId++
	targetDir := filepath.Join(t.TempDir(), "target")
	restored, err := Open(targetDir, next.Target, next.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	staged, err := restored.PrepareBackup(t.Context(), bytes.NewReader(image.Bytes()), next, 6, sha256.Sum256(image.Bytes()), digest)
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, staged.Close()) })
	before, err := restored.PinFencedRead(5)
	requireNoError(t, err)
	requireNoError(t, before.Close())
	requireNoError(t, staged.Publish())
	if _, err := restored.PinFencedRead(5); !errors.Is(err, ErrReadTooOld) {
		t.Fatalf("logical restore admitted a timestamp older than its available history: %v", err)
	}
	if restored.Applied() != 0 {
		t.Fatal("restored application did not start with a fresh Raft index")
	}
	if restored.PhaseFloor() != 6 {
		t.Fatalf("fresh logical incarnation did not seal starts through the source cut: %d", restored.PhaseFloor())
	}
	snapshot, err := restored.db.Snapshot()
	requireNoError(t, err)
	persisted, err := loadPrimary(t.Context(), snapshot, txn)
	requireNoError(t, err)
	if persisted == nil || persisted.status.GetCommitted().GetCommitTs() != 6 {
		t.Fatal("settled primary decision did not survive restore")
	}
	requireNoError(t, snapshot.Close())
	old := &cluster.GetPrimaryStatusRequest{Target: next.Target, Transaction: txn}
	_, err = restored.PinFencedRead(7)
	requireNoError(t, err)
	command, err := ReadFenceCommand(7, old)
	requireNoError(t, err)
	outcome, err = restored.Apply(1, command)
	requireNoError(t, err)
	if err := CheckOutcome(outcome); !errors.Is(err, ErrIncarnation) {
		t.Fatalf("prior incarnation's primary request was not fenced: %v", err)
	}
	request := getRequest(restored, "ks8", []byte("same-key"))
	pin := pinTestRead(t, restored, 2, 8, request)
	record, err := pin.Get(t.Context(), request)
	requireNoError(t, err)
	if got := record.GetResponse().GetRecord(); string(got.GetValue()) != "eight" ||
		!bytes.Equal(got.GetRevision(), Revision(next.Target.ClusterIncarnation, 4)) {
		t.Fatalf("restored value did not use the fresh incarnation's revision: %v", got)
	}
	requireNoError(t, pin.Close())
	requireNoError(t, restored.Close())
	roundTrip, err := WriteBackup(t.Context(), targetDir, next, io.Discard)
	requireNoError(t, err)
	if roundTrip.ImageDigest != digest {
		t.Fatal("restored shard differs in content or retained decisions")
	}
}
