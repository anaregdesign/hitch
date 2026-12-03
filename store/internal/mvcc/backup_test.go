package mvcc

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func TestBackupRetainsSettledDecisionsAndFencesTheirIncarnation(t *testing.T) {
	sourceDir := filepath.Join(t.TempDir(), "source")
	source := openTestMachine(t, sourceDir)
	route := source.Route()
	applyTestPut(t, source, 1, 7, []byte("same-key"), []byte("seven"), 1)
	applyTestPut(t, source, 2, 8, []byte("same-key"), []byte("eight"), 3)
	txn := transaction(source, 7, []byte("absent"), 5)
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
	if _, err := ReadBackup(t.Context(), sourceDir, route); err == nil {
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
	cut, err := ReadBackup(t.Context(), sourceDir, route)
	requireNoError(t, err)
	if cut.Records != 2 || cut.Decisions != 3 || cut.Index != 4 || cut.MaxTimestamp != 6 {
		t.Fatalf("backup cut omitted live values or terminal results: %+v", cut.ImageDigest)
	}
	digest, err := BackupDigest(cut.Image, route.Range, 6, io.Discard)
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
	seed, err := RestoreSeed(cut.Image, next, 6)
	requireNoError(t, err)
	requireNoError(t, restored.Restore(0, seed))
	if _, err := restored.PinFencedRead(5); !errors.Is(err, ErrReadTooOld) {
		t.Fatalf("logical restore admitted a timestamp older than its available history: %v", err)
	}
	if restored.Applied() != 0 {
		t.Fatal("restored application did not start with a fresh Raft index")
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
	request := getRequest(restored, 8, []byte("same-key"))
	pin := pinTestRead(t, restored, 2, 8, request)
	record, err := pin.Get(t.Context(), request)
	requireNoError(t, err)
	if got := record.GetResponse().GetRecord(); string(got.GetValue()) != "eight" ||
		!bytes.Equal(got.GetRevision(), Revision(next.Target.ClusterIncarnation, 4)) {
		t.Fatalf("restored value did not use the fresh incarnation's revision: %v", got)
	}
	requireNoError(t, pin.Close())
	requireNoError(t, restored.Close())
	roundTrip, err := ReadBackup(t.Context(), targetDir, next)
	requireNoError(t, err)
	if roundTrip.ImageDigest != digest {
		t.Fatal("restored shard differs in content or retained decisions")
	}
}
