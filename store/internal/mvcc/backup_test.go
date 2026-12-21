package mvcc

import (
	"bytes"
	"context"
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

func TestBackupDigestRecordFrames(t *testing.T) {
	address := PhysicalPosition("a", []byte("b"))
	for _, tc := range []struct {
		family byte
		want   []byte
	}{
		{0, []byte{0, 0, 0, 3, 'a', 0, 'b', 0, 0, 0, 1, 'c'}},
		{topicFamily, []byte{0, 0, 0, 5, 0, 'm', 'a', 0, 'b', 0, 0, 0, 1, 'c'}},
		{outboxFamily, []byte{0, 0, 0, 5, 0, 'n', 'a', 0, 'b', 0, 0, 0, 1, 'c'}},
	} {
		var frame bytes.Buffer
		DigestBackupRecord(&frame, MessageBackupAddress(uint32(tc.family), address), []byte("c"))
		if !bytes.Equal(frame.Bytes(), tc.want) {
			t.Errorf("family %x frame = %x, want %x", tc.family, frame.Bytes(), tc.want)
		}
	}
}

func TestBackupDigestRequiresCompleteOrderedRecords(t *testing.T) {
	first, second := PhysicalPosition("default", []byte{0}), PhysicalPosition("default", []byte{0, 0xff})
	bounds := &cluster.PhysicalKeyRange{Start: first, End: PhysicalPosition("secondary", nil)}
	record := func(key []byte) []byte {
		raw := binary.BigEndian.AppendUint64(appendField([]byte{'i'}, key), 1)
		return appendField(raw, []byte("value"))
	}
	header := []byte(backupMagic)
	if _, err := BackupDigest(t.Context(), bytes.NewBufferString("hitch-logical-shard\x04"), bounds, 1, nil); err == nil {
		t.Fatal("accepted a shard image with the former Group encoding")
	}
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

func TestOnlineBackupExportRestoreAndIncarnationFencing(t *testing.T) {
	sourceDir := filepath.Join(t.TempDir(), "source")
	source := openTestMachine(t, sourceDir)
	route := source.Route()
	applyTestPut(t, source, 1, "ks7", []byte("same-key"), []byte("seven"), 1)
	applyTestPut(t, source, 2, "ks8", []byte("same-key"), []byte("eight"), 3)

	backupID := bytes.Repeat([]byte{0x42}, 16)
	const backupTs = uint64(6)
	exportReq := &cluster.ExportBackupRangeRequest{
		Target:        source.Target(),
		BackupId:      backupID,
		BackupTs:      backupTs,
		PhysicalRange: &cluster.PhysicalKeyRange{},
		MaxChunkBytes: 64,
	}
	fenceCmd, err := BackupReadFenceCommand(exportReq)
	requireNoError(t, err)
	outcome, err := source.Apply(3, fenceCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	// Post-fence 1PC and 2PC writes proceed unblocked and must not appear in the backup cut.
	applyTestPut(t, source, 4, "ks8", []byte("same-key"), []byte("after-cut"), 9)
	applyTestPut(t, source, 5, "ks9", []byte("new-after-cut"), []byte("invisible"), 10)
	postFenceTxn := transaction(source, "ks7", []byte("post-fence-intent"), 7)
	postPrep, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target:      source.Target(),
		Transaction: postFenceTxn,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{postFenceTxn.PrimaryKey}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{
			Key: postFenceTxn.PrimaryKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("future")},
		}}},
	})
	requireNoError(t, err)
	outcome, err = source.Apply(6, postPrep)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	pinA, err := source.OpenBackupExport(exportReq)
	requireNoError(t, err)
	defer func() { requireNoError(t, pinA.Close()) }()
	// Concurrent export pin at the same backupTs (e.g. stream retry or adjacent subrange) must succeed.
	pinB, err := source.OpenBackupExport(exportReq)
	requireNoError(t, err)
	requireNoError(t, pinB.Close())

	resolverCalls := 0
	ctx := WithPrimaryResolver(t.Context(), func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		resolverCalls++
		return nil, errors.New("unexpected primary resolution for post-fence intent")
	})

	var image bytes.Buffer
	_, err = image.WriteString(BackupShardMagic)
	requireNoError(t, err)
	complete, err := pinA.Export(ctx, exportReq.MaxChunkBytes, func(batch *cluster.BackupRecordBatch) error {
		for _, rec := range batch.GetRecords() {
			address := PhysicalPosition(rec.GetKeyspace(), rec.GetLogicalKey())
			if err := WriteBackupRecord(&image, address, rec.GetCommitTs(), rec.GetValue()); err != nil {
				return err
			}
		}
		return nil
	})
	requireNoError(t, err)
	if resolverCalls != 0 {
		t.Fatalf("expected 0 primary resolutions for post-fence intent, got %d", resolverCalls)
	}
	if complete.GetRecordCount() != 2 || len(complete.GetCoveredEnd()) != 0 {
		t.Fatalf("unexpected backup export completion: %+v", complete)
	}
	digest, err := BackupDigest(t.Context(), bytes.NewReader(image.Bytes()), route.Range, backupTs, nil)
	requireNoError(t, err)
	if !bytes.Equal(digest.LogicalHash[:], complete.GetRangeSha256()) {
		t.Fatalf("export sha256 %x != backup digest %x", complete.GetRangeSha256(), digest.LogicalHash)
	}
	requireNoError(t, source.Close())

	next := proto.CloneOf(route)
	next.Target.ClusterIncarnation = []byte("fresh-incarnation")
	next.Target.ShardId++
	targetDir := filepath.Join(t.TempDir(), "target")
	restored, err := Open(targetDir, next.Target, next.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	staged, err := restored.PrepareBackup(t.Context(), bytes.NewReader(image.Bytes()), next, backupTs, sha256.Sum256(image.Bytes()), digest)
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
	if restored.PhaseFloor() != backupTs {
		t.Fatalf("fresh logical incarnation did not seal starts through the source cut: %d", restored.PhaseFloor())
	}
	old := &cluster.GetPrimaryStatusRequest{Target: next.Target, Transaction: postFenceTxn}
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
}

func TestOnlineBackupSelectiveIntentResolutionAndRangeClipping(t *testing.T) {
	split := PhysicalPosition("ks2", nil)
	rightBounds := &cluster.PhysicalKeyRange{Start: split, End: PhysicalPosition("ks5", nil)}
	target := &cluster.ShardTarget{
		ShardId:            2,
		RangeEpoch:         1,
		MembershipVersion:  1,
		ClusterIncarnation: []byte("0123456789abcdef"),
	}
	machine, err := Open(filepath.Join(t.TempDir(), "shard"), target, rightBounds, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer func() { requireNoError(t, machine.Close()) }()

	applyTestPut(t, machine, 1, "ks2", []byte("keep"), []byte("v1"), 1)
	applyTestPut(t, machine, 2, "ks2", []byte("to-delete"), []byte("old"), 2)
	applyTestPut(t, machine, 3, "ks3", []byte("committed-after-cut"), []byte("before"), 3)
	applyTestPut(t, machine, 4, "ks4", []byte("rolled-back"), []byte("stable"), 4)

	prewriteSecondary := func(index uint64, ks string, key []byte, startTs uint64, mut *kv.Mutation, check *kv.Check) *cluster.TxnRef {
		txn := &cluster.TxnRef{
			ClusterIncarnation: target.ClusterIncarnation,
			Keyspace:           ks,
			PrimaryKey:         append([]byte("primary-"), byte('0'+index)),
			StartTs:            startTs,
			CoordinatorId:      "gateway-1",
		}
		ws := &cluster.TxnWriteSet{}
		if mut != nil {
			ws.Mutations = []*kv.Mutation{mut}
		}
		if check != nil {
			ws.Checks = []*cluster.IndexedCheck{{RequestIndex: 0, Check: check}}
		}
		cmd, err := PrewriteCommand(&cluster.PrewriteRequest{
			Target:      target,
			Transaction: txn,
			WriteSet:    ws,
		})
		requireNoError(t, err)
		out, err := machine.Apply(index, cmd)
		requireNoError(t, err)
		requireNoError(t, CheckOutcome(out))
		return txn
	}

	// 1) Brand-new key prewritten before backupTs and committed at commit_ts = 8 <= backupTs (10).
	txnNewPut := prewriteSecondary(5, "ks2", []byte("brand-new"), 6, &kv.Mutation{
		Key: []byte("brand-new"), Operation: &kv.Mutation_PutValue{PutValue: []byte("from-2pc")},
	}, nil)
	// 2) Delete prewritten before backupTs and committed at commit_ts = 9 <= backupTs (10).
	txnDel := prewriteSecondary(6, "ks2", []byte("to-delete"), 6, &kv.Mutation{
		Key: []byte("to-delete"), Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}},
	}, nil)
	// 3) Put prewritten before backupTs and committed at commit_ts = 12 > backupTs (10).
	txnLateCommit := prewriteSecondary(7, "ks3", []byte("committed-after-cut"), 6, &kv.Mutation{
		Key: []byte("committed-after-cut"), Operation: &kv.Mutation_PutValue{PutValue: []byte("after")},
	}, nil)
	// 4) Put prewritten before backupTs and rolled back.
	txnAbort := prewriteSecondary(8, "ks4", []byte("rolled-back"), 6, &kv.Mutation{
		Key: []byte("rolled-back"), Operation: &kv.Mutation_PutValue{PutValue: []byte("aborted")},
	}, nil)
	// 5) ReadSet check-only intent (mutation == nil) with start_ts < backupTs: must NOT call resolver.
	_ = prewriteSecondary(9, "ks2", []byte("keep"), 6, nil, &kv.Check{
		Key: []byte("keep"), Condition: &kv.Check_Revision{Revision: Revision(target.ClusterIncarnation, 1)},
	})
	// 6) Intent with start_ts >= backupTs (10): must NOT call resolver.
	_ = prewriteSecondary(10, "ks3", []byte("late-start"), 10, &kv.Mutation{
		Key: []byte("late-start"), Operation: &kv.Mutation_PutValue{PutValue: []byte("skip")},
	}, nil)

	const backupTs = uint64(10)
	backupID := bytes.Repeat([]byte{0x77}, 16)

	// Start outside [ks2, ks5) must fail with ErrWrongShard.
	badReq := &cluster.ExportBackupRangeRequest{
		Target:        target,
		BackupId:      backupID,
		BackupTs:      backupTs,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition("ks1", nil)},
	}
	badCmd, err := BackupReadFenceCommand(badReq)
	requireNoError(t, err)
	badOut, err := machine.Apply(11, badCmd)
	requireNoError(t, err)
	if err := CheckOutcome(badOut); !errors.Is(err, ErrWrongShard) {
		t.Fatalf("expected ErrWrongShard for out-of-bounds start, got %v", err)
	}

	req := &cluster.ExportBackupRangeRequest{
		Target:        target,
		BackupId:      backupID,
		BackupTs:      backupTs,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: split},
	}
	fenceCmd, err := BackupReadFenceCommand(req)
	requireNoError(t, err)
	out, err := machine.Apply(12, fenceCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out))

	// Pending pre-cut mutating intent surfaces PendingIntentError.
	pinPending, err := machine.OpenBackupExport(req)
	requireNoError(t, err)
	pendingCtx := WithPrimaryResolver(t.Context(), func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Pending{Pending: &cluster.Pending{}}}, nil
	})
	var pendingErr *PendingIntentError
	if _, err := pinPending.Export(pendingCtx, 0, func(*cluster.BackupRecordBatch) error { return nil }); !errors.As(err, &pendingErr) {
		t.Fatalf("expected PendingIntentError, got %v", err)
	}
	requireNoError(t, pinPending.Close())

	// Once terminal primary statuses are returned, only the 4 pre-cut mutating intents are queried.
	queried := make(map[string]int)
	resolvedCtx := WithPrimaryResolver(t.Context(), func(_ context.Context, txn *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		queried[string(txn.GetPrimaryKey())]++
		switch {
		case bytes.Equal(txn.GetPrimaryKey(), txnNewPut.GetPrimaryKey()):
			return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: 8}}}, nil
		case bytes.Equal(txn.GetPrimaryKey(), txnDel.GetPrimaryKey()):
			return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: 9}}}, nil
		case bytes.Equal(txn.GetPrimaryKey(), txnLateCommit.GetPrimaryKey()):
			return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: 12}}}, nil
		case bytes.Equal(txn.GetPrimaryKey(), txnAbort.GetPrimaryKey()):
			return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_RolledBack{RolledBack: &cluster.RolledBack{}}}, nil
		default:
			return nil, errors.New("unexpected primary lookup for non-blocking intent")
		}
	})

	pin, err := machine.OpenBackupExport(req)
	requireNoError(t, err)
	defer func() { requireNoError(t, pin.Close()) }()
	if !bytes.Equal(pin.Route().GetRange().GetStart(), split) || !bytes.Equal(pin.Route().GetRange().GetEnd(), rightBounds.End) {
		t.Fatalf("unexpected clipped route: %+v", pin.Route().GetRange())
	}
	got := make(map[string]string)
	complete, err := pin.Export(resolvedCtx, 0, func(batch *cluster.BackupRecordBatch) error {
		for _, rec := range batch.GetRecords() {
			got[rec.GetKeyspace()+"/"+string(rec.GetLogicalKey())] = string(rec.GetValue())
		}
		return nil
	})
	requireNoError(t, err)
	if len(queried) != 4 {
		t.Fatalf("expected exactly 4 pre-cut mutating intents resolved, got %d", len(queried))
	}
	if !bytes.Equal(complete.GetCoveredEnd(), rightBounds.End) || complete.GetRecordCount() != 4 {
		t.Fatalf("unexpected complete summary: %+v", complete)
	}
	want := map[string]string{
		"ks2/brand-new":           "from-2pc",
		"ks2/keep":                "v1",
		"ks3/committed-after-cut": "before",
		"ks4/rolled-back":         "stable",
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("key %s: got %q, want %q", k, got[k], v)
		}
	}

	// Advancing readFloor past backupTs rejects subsequent backup exports at backupTs with ErrReadTooOld.
	pruneCmd, err := ReadFloorCommand(target, 15)
	requireNoError(t, err)
	out, err = machine.Apply(13, pruneCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(out))
	out, err = machine.Apply(14, fenceCmd)
	requireNoError(t, err)
	if err := CheckOutcome(out); !errors.Is(err, ErrReadTooOld) {
		t.Fatalf("expected ErrReadTooOld after readFloor advanced past backupTs, got %v", err)
	}
}
