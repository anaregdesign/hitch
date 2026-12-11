package mvcc

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

func TestSplitThenMergePreservesMVCCReceiptsAndWatermarks(t *testing.T) {
	leftDir := filepath.Join(t.TempDir(), "left")
	left := openTestMachine(t, leftDir)

	keyA := []byte{'a', '1'}
	boundary := []byte{'m', 0}
	keyR1 := []byte{'r', '1'}
	keyR2 := []byte{'r', '2'}
	keyR3 := []byte{'r', '3'}

	// Write initial versions across both future halves.
	applyTestPut(t, left, 1, "default", keyA, []byte("left-v1"), 2)
	applyTestPut(t, left, 2, "default", keyR1, []byte("right-v1"), 4)

	source := left.Route()
	rightInitial := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{
			ShardId:            7,
			RangeEpoch:         1,
			MembershipVersion:  1,
			ClusterIncarnation: source.Target.ClusterIncarnation,
		},
		Range: &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", boundary)},
	}
	splitStep := &cluster.TopologyStep{
		Id:         topologyID(left, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT),
		Source:     source,
		Assignment: &cluster.TopologyStep_Child{Child: rightInitial},
	}
	fenceProof, err := left.ProveSplit(t.Context(), splitStep)
	requireNoError(t, err)
	applyTopologyTest(t, left, 3, fenceProof.Command)

	rightDir := filepath.Join(t.TempDir(), "right")
	right, err := Open(rightDir, rightInitial.Target, rightInitial.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, right.Close()) })
	_, _, err = left.SeedSplitChild(t.Context(), rightInitial, right, nil)
	requireNoError(t, err)

	// Execute both 1PC and 2PC transactions on the right child, plus watermark raises.
	onePhaseReq := singlePut(right, "default", keyR1, []byte("right-v2-1pc"), 10)
	onePhaseTxn := proto.CloneOf(onePhaseReq.Transaction)
	onePhaseCmd, err := ApplyCommand(onePhaseReq, 12)
	requireNoError(t, err)
	outcome, err := right.Apply(1, onePhaseCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	twoPhaseTxn := transaction(right, "default", keyR2, 15)
	prewriteCmd, err := PrewriteCommand(&cluster.PrewriteRequest{
		Target:      right.Target(),
		Transaction: twoPhaseTxn,
		Primary:     &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{keyA, keyR2, keyR3}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{
			put(keyR2, []byte("right-v1-2pc")),
			put(keyR3, []byte("right-sec-2pc")),
		}},
	})
	requireNoError(t, err)
	outcome, err = right.Apply(2, prewriteCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	mergeChange := &cluster.TopologyChangeId{
		RequestId:          bytes.Repeat([]byte{0x44}, 16),
		ClusterIncarnation: source.Target.ClusterIncarnation,
	}
	buildMergeAssignment := func() *cluster.MergeAssignment {
		lRoute := left.Route()
		rRoute := right.Route()
		fencedRight := proto.CloneOf(rRoute)
		fencedRight.Target.RangeEpoch++
		merged := proto.CloneOf(lRoute)
		merged.Target.RangeEpoch = max(lRoute.Target.RangeEpoch, fencedRight.Target.RangeEpoch) + 1
		merged.Range.End = bytes.Clone(rRoute.Range.End)
		return &cluster.MergeAssignment{
			LeftTarget:  lRoute,
			RightSource: fencedRight,
			MergedRoute: merged,
		}
	}

	fenceMergeStep := &cluster.TopologyStep{
		Id: &cluster.TopologyStepId{
			Change: mergeChange,
			Kind:   cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE,
		},
		Source:     right.Route(),
		Assignment: &cluster.TopologyStep_Merge{Merge: buildMergeAssignment()},
	}

	// Open 2PC intent must block merge fencing with ErrMergeNotQuiesced.
	if _, err := right.ProveMergeFence(t.Context(), fenceMergeStep); !errors.Is(err, ErrMergeNotQuiesced) {
		t.Fatalf("expected ErrMergeNotQuiesced with open intent, got %v", err)
	}

	// Commit the 2PC primary and resolve secondary intent keyR3, leaving workFamily non-empty.
	finishCmd, err := FinishPrimaryCommand(&cluster.FinishPrimaryRequest{
		Target:      right.Target(),
		Transaction: twoPhaseTxn,
		Decision:    &cluster.FinishPrimaryRequest_Commit{Commit: &cluster.CommitPrimary{CommitTs: 18}},
	}, false)
	requireNoError(t, err)
	outcome, err = right.Apply(3, finishCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	committed18 := &cluster.PrimaryStatus{
		State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: 18}},
	}
	resolveCmd, err := ResolveCommand(&cluster.ResolveLocksRequest{
		Target: right.Target(),
		Entries: []*cluster.ResolveLocksEntry{{
			Transaction: twoPhaseTxn,
			Keys:        [][]byte{keyR3},
		}},
	}, committed18)
	requireNoError(t, err)
	outcome, err = right.Apply(4, resolveCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	// Even with zero open intents on right, pending workFamily item must block merge fencing!
	if _, err := right.ProveMergeFence(t.Context(), fenceMergeStep); !errors.Is(err, ErrMergeNotQuiesced) {
		t.Fatalf("expected ErrMergeNotQuiesced while recovery work remains, got %v", err)
	}

	completeCmd, err := RecoveryCompleteCommand(right.Target(), twoPhaseTxn)
	requireNoError(t, err)
	outcome, err = right.Apply(5, completeCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	// Advance watermarks on right higher than left so monotonic absorption is exercised.
	floorCmd, err := ReadFloorCommand(right.Target(), 8)
	requireNoError(t, err)
	outcome, err = right.Apply(6, floorCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	termFloorCmd, err := PhaseSealCommand(right.Target(), 7)
	requireNoError(t, err)
	outcome, err = right.Apply(7, termFloorCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	fenceCmd, err := ReadFenceCommand(25, getRequest(right, "default", keyR1))
	requireNoError(t, err)
	outcome, err = right.Apply(8, fenceCmd)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	// Now right is quiesced; ProveMergeFence succeeds and seals right.
	mergeAssign := buildMergeAssignment()
	fenceMergeStep.Source = right.Route()
	fenceMergeStep.Assignment = &cluster.TopologyStep_Merge{Merge: mergeAssign}

	provedMergeCmd, err := right.ProveMergeFence(t.Context(), fenceMergeStep)
	requireNoError(t, err)
	applyTopologyTest(t, right, 9, provedMergeCmd)
	if !right.MergeFenced() {
		t.Fatal("expected right shard to report MergeFenced after FENCE_MERGE_SOURCE")
	}

	// Reads and writes against the fenced merge source must reject with ErrStaleTarget.
	if _, err := right.PinFencedRead(25); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("expected fenced read pin to reject with ErrStaleTarget, got %v", err)
	}
	rejectedPut, err := ApplyCommand(singlePut(right, "default", keyR1, []byte("after-fence"), 30), 31)
	requireNoError(t, err)
	outcome, err = right.Apply(10, rejectedPut)
	requireNoError(t, err)
	if err := CheckOutcome(outcome); !errors.Is(err, ErrStaleTarget) {
		t.Fatalf("expected fenced write to reject with ErrStaleTarget, got %v", err)
	}

	// Verify Raft snapshot + restore preserves mergeFenced and ExportMergeSource.
	snapBytes, err := right.Snapshot(10)
	requireNoError(t, err)
	rightFollower, err := Open(filepath.Join(t.TempDir(), "right-follower"), rightInitial.Target, rightInitial.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, rightFollower.Close()) })
	requireNoError(t, rightFollower.Restore(10, snapBytes))
	if !rightFollower.MergeFenced() {
		t.Fatal("restored follower lost MergeFenced state")
	}

	// Export sealed merge source in tiny chunks to exercise multi-chunk staging.
	var frames []*cluster.ExportMergeSourceResponse
	err = rightFollower.ExportMergeSource(t.Context(), &cluster.ExportMergeSourceRequest{
		SourceTarget: mergeAssign.RightSource.Target,
		LeftTarget:   mergeAssign.LeftTarget.Target,
		MaxChunkBytes: 1, // force 1 entry per batch
	}, func(frame *cluster.ExportMergeSourceResponse) error {
		frames = append(frames, proto.CloneOf(frame))
		return nil
	})
	requireNoError(t, err)
	if len(frames) < 4 {
		t.Fatalf("expected header + multiple batches + complete, got %d frames", len(frames))
	}
	header := frames[0].GetHeader()
	complete := frames[len(frames)-1].GetComplete()
	if header == nil || complete == nil {
		t.Fatalf("missing header or complete frame: %+v", frames)
	}

	absorbStep := &cluster.TopologyStep{
		Id: &cluster.TopologyStepId{
			Change: mergeChange,
			Kind:   cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE,
		},
		Source:     mergeAssign.LeftTarget,
		Assignment: &cluster.TopologyStep_Merge{Merge: mergeAssign},
	}

	// Stage first batch, then restart from startEntry == 0 to verify clean retry idempotency!
	firstBatch := frames[1].GetBatch().GetEntries()
	stage0, err := StageMergeChunkCommand(absorbStep, header, 0, firstBatch)
	requireNoError(t, err)
	outcome, err = left.Apply(4, stage0)
	requireNoError(t, err)
	requireNoError(t, CheckOutcome(outcome))

	nextIdx := uint64(5)
	var offset uint64
	for i := 1; i < len(frames)-1; i++ {
		entries := frames[i].GetBatch().GetEntries()
		var hdr *cluster.MergeSourceHeader
		if offset == 0 {
			hdr = header
		}
		stageCmd, err := StageMergeChunkCommand(absorbStep, hdr, offset, entries)
		requireNoError(t, err)
		outcome, err = left.Apply(nextIdx, stageCmd)
		requireNoError(t, err)
		requireNoError(t, CheckOutcome(outcome))
		nextIdx++
		offset += uint64(len(entries))
	}

	// Corrupted digest must reject with ErrMergeMismatch without mutating left's route.
	badComplete := proto.CloneOf(complete)
	badComplete.PayloadSha256 = make([]byte, sha256.Size)
	badCommitCmd, err := CommitMergeAbsorbCommand(absorbStep, badComplete)
	requireNoError(t, err)
	outcome, err = left.Apply(nextIdx, badCommitCmd)
	requireNoError(t, err)
	if err := CheckOutcome(outcome); !errors.Is(err, ErrMergeMismatch) {
		t.Fatalf("expected ErrMergeMismatch on bad digest, got %v", err)
	}
	nextIdx++

	commitCmd, err := CommitMergeAbsorbCommand(absorbStep, complete)
	requireNoError(t, err)
	applyTopologyTest(t, left, nextIdx, commitCmd)
	nextIdx++

	// Verify merged route, monotonic watermarks, MVCC point/historical reads, and 1PC/2PC receipts!
	mergedRoute := left.Route()
	if !proto.Equal(mergedRoute, mergeAssign.MergedRoute) {
		t.Fatalf("merged route mismatch: got %v want %v", mergedRoute, mergeAssign.MergedRoute)
	}
	if left.FenceFloor() < 25 || left.PhaseFloor() < 7 {
		t.Fatalf("watermarks did not advance monotonically: fenceFloor=%d phaseFloor=%d", left.FenceFloor(), left.PhaseFloor())
	}
	if _, err := left.PinFencedRead(7); !errors.Is(err, ErrReadTooOld) {
		t.Fatalf("merged shard did not inherit right readFloor=8: %v", err)
	}

	// Read keys across both halves at ts=25..28.
	for i, tc := range []struct {
		key  []byte
		want string
	}{
		{keyA, "left-v1"},
		{keyR1, "right-v2-1pc"},
		{keyR2, "right-v1-2pc"},
		{keyR3, "right-sec-2pc"},
	} {
		req := getRequest(left, "default", tc.key)
		pin := pinTestRead(t, left, nextIdx, 25+uint64(i), req)
		nextIdx++
		resp, err := pin.Get(t.Context(), req)
		requireNoError(t, err)
		if got := string(resp.GetResponse().GetRecord().GetValue()); got != tc.want {
			t.Fatalf("key %q value = %q, want %q", tc.key, got, tc.want)
		}
	}

	// Verify historical read at ts=8 still returns pre-1PC right-v1.
	histReq := getRequest(left, "default", keyR1)
	pin := pinTestRead(t, left, nextIdx, 8, histReq)
	nextIdx++
	histResp, err := pin.Get(t.Context(), histReq)
	requireNoError(t, err)
	if got := string(histResp.GetResponse().GetRecord().GetValue()); got != "right-v1" {
		t.Fatalf("historical keyR1 at ts=8 = %q, want right-v1", got)
	}

	// Verify both 1PC and 2PC terminal receipts survived absorption on left!
	onePhaseStatusReq := &cluster.GetPrimaryStatusRequest{
		Target:      left.Target(),
		Transaction: onePhaseTxn,
	}
	pin = pinTestRead(t, left, nextIdx, 30, onePhaseStatusReq)
	nextIdx++
	onePhaseStatus, err := pin.PrimaryStatus(t.Context(), onePhaseStatusReq)
	requireNoError(t, err)
	if onePhaseStatus.GetStatus().GetCommitted().GetCommitTs() != 12 {
		t.Fatalf("1PC terminal receipt lost across merge: %+v", onePhaseStatus)
	}

	// Re-submitting the 1PC AttemptId against merged left must return the original receipt idempotently.
	replayReq := proto.CloneOf(onePhaseReq)
	replayReq.Target = left.Target()
	replayCmd, err := ApplyCommand(replayReq, 40)
	requireNoError(t, err)
	replayOut, err := left.Apply(nextIdx, replayCmd)
	requireNoError(t, err)
	nextIdx++
	replayResp := new(cluster.ApplyResponse)
	requireNoError(t, CheckOutcome(replayOut))
	requireNoError(t, proto.Unmarshal(replayOut[1:], replayResp))
	wantRev := Revision(onePhaseTxn.ClusterIncarnation, 12)
	if !bytes.Equal(replayResp.GetResponse().GetApplied().GetRevision(), wantRev) {
		t.Fatalf("1PC AttemptId replay revision = %x, want %x", replayResp.GetResponse().GetApplied().GetRevision(), wantRev)
	}

	statuses, err := left.TerminalPrimaryBatch(t.Context(), left.Target(), []*cluster.TxnRef{twoPhaseTxn})
	requireNoError(t, err)
	if len(statuses) != 1 || statuses[0].GetCommitted().GetCommitTs() != 18 {
		t.Fatalf("2PC terminal receipt lost across merge: %+v", statuses)
	}
}

func TestExpireMergeQuiesceRecordsDurableRejectionWithoutFencing(t *testing.T) {
	right := openTestMachine(t, filepath.Join(t.TempDir(), "right"))
	incarnation := right.Target().ClusterIncarnation
	leftRoute := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 1, RangeEpoch: 2, MembershipVersion: 1, ClusterIncarnation: incarnation},
		Range:  &cluster.PhysicalKeyRange{End: PhysicalPosition("default", []byte{'m', 0})},
	}
	rightSource := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: incarnation},
		Range:  &cluster.PhysicalKeyRange{Start: PhysicalPosition("default", []byte{'m', 0})},
	}
	rightMachine, err := Open(filepath.Join(t.TempDir(), "right2"), rightSource.Target, rightSource.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	t.Cleanup(func() {
		requireNoError(t, right.Close())
		requireNoError(t, rightMachine.Close())
	})
	fencedRight := proto.CloneOf(rightSource)
	fencedRight.Target.RangeEpoch = 2
	merged := proto.CloneOf(leftRoute)
	merged.Target.RangeEpoch = 3
	merged.Range.End = nil
	step := &cluster.TopologyStep{
		Id: &cluster.TopologyStepId{
			Change: &cluster.TopologyChangeId{RequestId: bytes.Repeat([]byte{0x55}, 16), ClusterIncarnation: incarnation},
			Kind:   cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE,
		},
		Source: rightSource,
		Assignment: &cluster.TopologyStep_Merge{Merge: &cluster.MergeAssignment{
			LeftTarget:  leftRoute,
			RightSource: fencedRight,
			MergedRoute: merged,
		}},
	}
	expireCmd, err := rightMachine.ExpireMergeQuiesce(step)
	requireNoError(t, err)
	outcome, err := rightMachine.Apply(1, expireCmd)
	requireNoError(t, err)
	if err := CheckOutcome(outcome); !errors.Is(err, ErrMergeQuiesceExpired) {
		t.Fatalf("expected ErrMergeQuiesceExpired, got %v", err)
	}
	if rightMachine.MergeFenced() {
		t.Fatal("ExpireMergeQuiesce must not fence the shard")
	}
	decided, err := rightMachine.MergeOutcome(step)
	if !decided || !errors.Is(err, ErrMergeQuiesceExpired) {
		t.Fatalf("expected durable ErrMergeQuiesceExpired outcome, got decided=%v err=%v", decided, err)
	}
}
