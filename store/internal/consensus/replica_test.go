package consensus

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type testApp struct {
	db         *tarp.DB
	restores   atomic.Uint64
	applyCount atomic.Uint64
}

var (
	testAppliedKey = []byte("applied")
	testValueKey   = []byte("value")
)

func openTestApp(dir string) (*testApp, error) {
	db, err := tarp.Open(dir, tarp.Options{})
	return &testApp{db: db}, err
}

func (app *testApp) applied() (uint64, error) {
	data, err := app.db.Get(testAppliedKey)
	if errors.Is(err, tarp.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(data), nil
}

func (app *testApp) apply(index uint64, value []byte) ([]byte, error) {
	previous, err := app.applied()
	if err != nil {
		return nil, err
	}
	if previous+1 != index {
		return nil, fmt.Errorf("application index %d follows %d", index, previous)
	}
	app.applyCount.Add(1)
	batch := &tarp.WriteBatch{}
	batch.Put(testAppliedKey, binary.BigEndian.AppendUint64(nil, index))
	if len(value) != 0 {
		batch.Put(testValueKey, value)
	}
	return value, app.db.Apply(batch)
}

func (app *testApp) snapshot(index uint64) ([]byte, error) {
	applied, err := app.applied()
	if err != nil || index != applied {
		return nil, fmt.Errorf("snapshot at index %d, applied %d (%v)", index, applied, err)
	}
	value, _ := app.db.Get(testValueKey)
	return value, nil
}

func (app *testApp) restore(index uint64, value []byte) error {
	batch := &tarp.WriteBatch{}
	batch.Put(testAppliedKey, binary.BigEndian.AppendUint64(nil, index))
	batch.Put(testValueKey, value)
	if err := app.db.Apply(batch); err != nil {
		return err
	}
	app.restores.Add(1)
	return nil
}

func (app *testApp) value() string {
	bytes, _ := app.db.Get(testValueKey)
	return string(bytes)
}

type testReplica struct {
	group *Replica
	app   *testApp
}

type testNetwork struct {
	mu        sync.RWMutex
	nodes     map[uint64]*testReplica
	blocked   map[uint64]bool
	holdLog   map[uint64]bool
	delivered map[uint64]*raftpb.Message
	messages  chan *raftpb.Message
}

func (n *testNetwork) send(messages []*raftpb.Message) {
	for _, message := range messages {
		select {
		case n.messages <- message:
		default:
		}
	}
}

func (n *testNetwork) deliver(ctx context.Context, message *raftpb.Message) {
	n.mu.RLock()
	from := n.nodes[message.GetFrom()]
	to := n.nodes[message.GetTo()]
	drop := n.blocked[message.GetFrom()] || n.blocked[message.GetTo()]
	if kind := message.GetType(); kind == raftpb.MsgApp || kind == raftpb.MsgSnap {
		drop = drop || n.holdLog[message.GetTo()]
	}
	n.mu.RUnlock()
	if from == nil || to == nil {
		return
	}
	if drop {
		if message.GetType() == raftpb.MsgSnap {
			from.group.ReportSnapshot(message.GetTo(), false)
		}
		return
	}
	stepCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if message.GetType() == raftpb.MsgSnap {
		success := to.group.Install(stepCtx, message) == nil
		from.group.ReportSnapshot(message.GetTo(), success)
		if success {
			n.mu.Lock()
			n.delivered[message.GetTo()] = message
			n.mu.Unlock()
		}
		return
	}
	_ = to.group.Step(stepCtx, message)
}

func (n *testNetwork) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case message := <-n.messages:
			n.deliver(ctx, message)
		}
	}
}

func (n *testNetwork) isolate(id uint64, blocked bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[id] = blocked
}

func (n *testNetwork) holdReplication(id uint64, blocked bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.holdLog == nil {
		n.holdLog = make(map[uint64]bool)
	}
	n.holdLog[id] = blocked
}

func (n *testNetwork) leader(exclude uint64) uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for id, replica := range n.nodes {
		if id != exclude && !n.blocked[id] && replica.group.IsLeader() {
			return id
		}
	}
	return 0
}

func waitForTest(t *testing.T, session context.Context, description string, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-session.Done():
			t.Fatalf("waiting for %s: %v", description, session.Err())
		case <-ticker.C:
		}
	}
}

func TestTermFencedProposalCannotApplyInLaterLeadership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.db.Close() })
	group, err := Open(Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(root, "raft"),
		Apply: app.apply, Restore: app.restore, Snapshot: app.snapshot, RecoverApplied: app.applied,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "initial leader term", group.IsLeader)
	first, err := group.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Inject the intervening leadership term, then let this replica become
	// leader again. A queued expiry must retain the term that observed it.
	if err := group.Step(ctx, &raftpb.Message{
		Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Term: proto.Uint64(first.GetTerm() + 1),
	}); err != nil {
		t.Fatal(err)
	}
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "replacement leader term", group.IsLeader)
	second, err := group.Status(ctx)
	if err != nil || second.GetTerm() <= first.GetTerm() {
		t.Fatalf("expected newer leader term, got %v, %v", second.GetTerm(), err)
	}
	if _, err := group.ProposeIfTerm(ctx, first.GetTerm(), []byte("expired under the old leader")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("stale term proposal error = %v", err)
	}
	const current = "qualified under the new leader"
	if _, err := group.ProposeIfTerm(ctx, second.GetTerm(), []byte(current)); err != nil {
		t.Fatal(err)
	}
	if got := app.value(); got != current {
		t.Fatalf("applied value = %q", got)
	}
}

func TestProposalWindowDoesNotBlockRaftAndExpires(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var applied atomic.Uint64
	group, err := Open(Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: t.TempDir(), Tick: 10 * time.Millisecond,
		Apply: func(index uint64, command []byte) ([]byte, error) {
			applied.Store(index)
			return command, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "single voter leadership", group.IsLeader)

	windowCtx, end := context.WithCancel(ctx)
	defer end()
	entered := make(chan *ProposalWindow, 1)
	release := make(chan struct{})
	defer close(release)
	finished := make(chan error, 1)
	go func() {
		finished <- group.WithProposalWindow(windowCtx, func(w *ProposalWindow) error {
			entered <- w
			<-release
			_, err := w.Propose([]byte("late fence"))
			return err
		})
	}()
	var window *ProposalWindow
	select {
	case window = <-entered:
	case err := <-finished:
		t.Fatalf("admission window failed to open: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	index := applied.Load()
	if _, err := group.Propose(ctx, []byte("foreground")); !errors.Is(err, ErrProposalWindow) {
		t.Fatalf("foreground proposal was not deferred: %v", err)
	}
	if err := group.QuorumReadBarrier(ctx); err != nil || applied.Load() != index {
		t.Fatalf("window blocked a quorum read or allowed unrelated apply: %v", err)
	}
	if got, err := window.Propose([]byte("fence")); err != nil || string(got) != "fence" {
		t.Fatalf("window did not allow its own proposal: %q, %v", got, err)
	}
	end()
	if got, err := group.Propose(ctx, []byte("foreground resumed")); err != nil || string(got) != "foreground resumed" {
		t.Fatalf("context expiry did not release foreground writes: %q, %v", got, err)
	}
	if _, err := window.Propose([]byte("late fence")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled window admitted a fence: %v", err)
	}
}

func TestAuthenticatedPeerCannotStepAfterRemoval(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.db.Close() })
	group, err := Open(Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(root, "raft"),
		Apply: app.apply, Restore: app.restore, Snapshot: app.snapshot, RecoverApplied: app.applied,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "the single voter to become leader", group.IsLeader)
	change := func(kind raftpb.ConfChangeType) {
		t.Helper()
		err := group.Change(ctx, &raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{
			{Type: kind.Enum(), NodeId: proto.Uint64(2)},
		}})
		if err != nil {
			t.Fatal(err)
		}
	}
	change(raftpb.ConfChangeAddLearnerNode)
	if err := group.CheckPeer(ctx, 2, raftpb.MsgSnap, false); err != nil {
		t.Fatal(err)
	}
	change(raftpb.ConfChangeRemoveNode)

	state, err := group.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	packet := &raftpb.Message{Type: raftpb.MsgVote.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(state.GetTerm() + 1)}
	if err := group.StepVerified(ctx, packet, false); !errors.Is(err, ErrPeerNotMember) {
		t.Fatalf("retired vote error = %v", err)
	}
	packet.Type = raftpb.MsgSnap.Enum()
	packet.Snapshot = &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(group.Applied() + 1), Term: proto.Uint64(state.GetTerm() + 1),
	}}
	if err := group.InstallVerified(ctx, packet, false); !errors.Is(err, ErrPeerNotMember) {
		t.Fatalf("staged snapshot from retired peer error = %v", err)
	}
	after, err := group.Status(ctx)
	if err != nil || after.GetTerm() != state.GetTerm() || !group.IsLeader() {
		t.Fatalf("rejected retired messages changed the group state: %v", err)
	}
}

func TestVerifiedBatchRechecksAppliedMembershipBetweenSteps(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.db.Close() })
	group, err := Open(Config{
		ID: 1, InitialVoters: []uint64{1, 2}, Dir: filepath.Join(root, "raft"), Tick: time.Hour,
		Apply: app.apply, Restore: app.restore, Snapshot: app.snapshot, RecoverApplied: app.applied,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	if err := group.CheckPeer(ctx, 2, raftpb.MsgApp, false); err != nil {
		t.Fatal(err)
	}
	status, err := group.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	term := status.GetTerm() + 1
	applied := group.Applied()
	remove, err := proto.Marshal(&raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{
		{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(2)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	batch := []*raftpb.Message{
		{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(term),
			Index: proto.Uint64(applied), LogTerm: proto.Uint64(status.GetTerm()), Commit: proto.Uint64(applied + 1),
			Entries: []*raftpb.Entry{{Type: raftpb.EntryConfChangeV2.Enum(), Term: proto.Uint64(term), Index: proto.Uint64(applied + 1), Data: remove}}},
		{Type: raftpb.MsgVote.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(term + 1)},
	}
	if err := group.StepVerifiedBatch(ctx, batch, false); !errors.Is(err, ErrPeerNotMember) {
		t.Fatalf("second message from removed voter returned %v", err)
	}
	status, err = group.Status(ctx)
	if err != nil || status.GetTerm() != term || group.Applied() != applied+1 {
		t.Fatalf("durable removal or rejected voter's term changed: %v, index %d, err %v", status, group.Applied(), err)
	}
}

func TestCheckpointTimingObservesOnlyAttemptedPhases(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.db.Close() })
	type sample struct {
		phase CheckpointPhase
		ok    bool
	}
	samples := make(chan sample, 5)
	var failCapture atomic.Bool
	captureError := errors.New("snapshot capture failed")
	group, err := Open(Config{
		ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(root, "raft"), SnapshotEvery: 1000,
		Apply: app.apply, Restore: app.restore, RecoverApplied: app.applied,
		Snapshot: func(index uint64) ([]byte, error) {
			if failCapture.Load() {
				return nil, captureError
			}
			return app.snapshot(index)
		},
		CheckpointTiming: func(phase CheckpointPhase, _ time.Duration, ok bool) {
			samples <- sample{phase, ok}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "leader for checkpoint", group.IsLeader)
	if _, err := group.Propose(ctx, []byte("initial checkpoint value")); err != nil {
		t.Fatal(err)
	}
	if err := group.ForceSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := group.ForceSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := group.Propose(ctx, []byte("next checkpoint value")); err != nil {
		t.Fatal(err)
	}
	failCapture.Store(true)
	if err := group.ForceSnapshot(ctx); !errors.Is(err, captureError) {
		t.Fatalf("failed checkpoint error = %v", err)
	}
	var seen []sample
	for len(samples) != 0 {
		seen = append(seen, <-samples)
	}
	want := []sample{{CheckpointCapture, true}, {CheckpointPersist, true}, {CheckpointCapture, false}}
	if !slices.Equal(seen, want) {
		t.Fatalf("checkpoint observations = %v, want %v", seen, want)
	}
}

func TestPristineLearnerStartsFromSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.db.Close() })
	outbound := make(chan *raftpb.Message, 8)
	replica, err := Open(Config{
		ID: 2, Dir: filepath.Join(root, "raft"),
		Apply: app.apply, Restore: app.restore, Snapshot: app.snapshot, RecoverApplied: app.applied,
		Send: func(messages []*raftpb.Message) {
			for _, message := range messages {
				outbound <- message
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replica.Close() })
	step := func(message *raftpb.Message) {
		t.Helper()
		message.From, message.To, message.Term = proto.Uint64(1), proto.Uint64(2), proto.Uint64(1)
		if err := replica.StepVerified(ctx, message, true); err != nil {
			t.Fatal(err)
		}
	}
	next := func() *raftpb.Message {
		t.Helper()
		select {
		case received := <-outbound:
			return received
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil
		}
	}
	historical, err := proto.Marshal(&raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(2)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	step(&raftpb.Message{Type: raftpb.MsgApp.Enum(), Commit: proto.Uint64(1),
		Entries: []*raftpb.Entry{{Type: raftpb.EntryConfChangeV2.Enum(), Index: proto.Uint64(1), Term: proto.Uint64(1), Data: historical}},
	})
	step(&raftpb.Message{Type: raftpb.MsgApp.Enum(), Index: proto.Uint64(7)})
	if response := next(); response.GetType() != raftpb.MsgAppResp || !response.GetReject() || response.GetIndex() != 7 {
		t.Fatalf("unexpected pristine append response: %v", response)
	}
	step(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), Commit: proto.Uint64(7), Context: []byte("read index")})
	if response := next(); response.GetType() != raftpb.MsgHeartbeatResp || len(response.GetContext()) != 0 {
		t.Fatalf("pristine heartbeat participated in a read quorum: %v", response)
	}
	if replica.Applied() != 0 || app.applyCount.Load() != 0 {
		t.Fatal("pristine learner applied history without initial membership")
	}
	snapshot := &raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(1),
		Snapshot: &raftpb.Snapshot{
			Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(7), Term: proto.Uint64(1),
				ConfState: &raftpb.ConfState{Voters: []uint64{1}},
			},
			Data: []byte("checkpoint"),
		},
	}
	if err := replica.InstallVerified(ctx, snapshot, true); !errors.Is(err, ErrSnapshotStale) {
		t.Fatalf("snapshot without learner: %v", err)
	}
	snapshot.Snapshot.Metadata.ConfState.Learners = []uint64{2}
	if err := replica.InstallVerified(ctx, snapshot, true); err != nil {
		t.Fatal(err)
	}
	_, command := encodeProposal([]byte("live append"))
	step(&raftpb.Message{Type: raftpb.MsgApp.Enum(), Index: proto.Uint64(7), LogTerm: proto.Uint64(1), Commit: proto.Uint64(8),
		Entries: []*raftpb.Entry{{Type: raftpb.EntryNormal.Enum(), Index: proto.Uint64(8), Term: proto.Uint64(1), Data: command}},
	})
	waitForTest(t, ctx, "learner to apply history after snapshot", func() bool { return replica.Applied() == 8 })
	if got := app.value(); got != "live append" {
		t.Fatalf("learner value = %q", got)
	}
}

func TestQuorumElectionSnapshotCatchupAndRestart(t *testing.T) {
	session, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	n := &testNetwork{
		nodes: make(map[uint64]*testReplica), blocked: make(map[uint64]bool),
		delivered: make(map[uint64]*raftpb.Message), messages: make(chan *raftpb.Message, 4096),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		n.run(session)
	}()
	defer func() {
		cancel()
		<-done
		for _, replica := range n.nodes {
			if err := replica.group.Close(); err != nil {
				t.Errorf("close replica: %v", err)
			}
			if err := replica.app.db.Close(); err != nil {
				t.Errorf("close application: %v", err)
			}
		}
	}()
	root := t.TempDir()
	peers := []uint64{1, 2, 3}
	start := func(id uint64) *testReplica {
		app, err := openTestApp(filepath.Join(root, fmt.Sprintf("app-%d", id)))
		if err != nil {
			t.Fatal(err)
		}
		cfg := Config{
			ID: id, Dir: filepath.Join(root, fmt.Sprintf("replica-%d", id)), InitialVoters: peers, Tick: 20 * time.Millisecond,
			ElectionTicks: 30, HeartbeatTicks: 2, SnapshotEvery: 4, Send: n.send,
			Apply: app.apply, Snapshot: app.snapshot, Restore: app.restore, RecoverApplied: app.applied,
		}
		group, err := Open(cfg)
		if err != nil {
			_ = app.db.Close()
			t.Fatal(err)
		}
		replica := &testReplica{group: group, app: app}
		n.mu.Lock()
		n.nodes[id] = replica
		n.mu.Unlock()
		return replica
	}
	for _, id := range peers {
		start(id)
	}
	var firstLeader uint64
	waitForTest(t, session, "an elected leader", func() bool {
		firstLeader = n.leader(0)
		return firstLeader != 0
	})
	propose := func(input string) {
		t.Helper()
		waitForTest(t, session, "proposal "+input, func() bool {
			id := n.leader(0)
			if id == 0 {
				return false
			}
			ctx, cancel := context.WithTimeout(session, 3*time.Second)
			defer cancel()
			got, err := n.nodes[id].group.Propose(ctx, []byte(input))
			// This fixture assigns the same value on every retry. A bounded
			// attempt can outlive leadership or wait for Raft to deliver it.
			if errors.Is(err, ErrNotLeader) || errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, context.DeadlineExceeded) {
				return false
			}
			if err != nil || string(got) != input {
				t.Fatalf("propose %q through %d: %q %v", input, id, got, err)
			}
			return true
		})
	}
	propose("initial")
	for _, id := range peers {
		waitForTest(t, session, fmt.Sprintf("initial commit at replica %d", id), func() bool {
			return n.nodes[id].app.value() == "initial"
		})
	}
	firstLeader = n.leader(0)
	if firstLeader == 0 {
		waitForTest(t, session, "leader before isolation", func() bool {
			firstLeader = n.leader(0)
			return firstLeader != 0
		})
	}
	lagging := firstLeader%3 + 1
	n.holdReplication(lagging, true)
	propose("waiting for follower apply")
	follower := n.nodes[lagging]
	readDone := make(chan error, 1)
	go func() { readDone <- follower.group.QuorumReadBarrier(session) }()
	waitForTest(t, session, "follower read index ahead of durable apply", func() bool {
		var awaiting bool
		if err := follower.group.call(session, func() error {
			awaiting = follower.group.hasReadAheadOfApply()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return awaiting
	})
	select {
	case err := <-readDone:
		t.Fatalf("follower completed read barrier without applying the read index: %v", err)
	default:
	}
	n.holdReplication(lagging, false)
	if err := <-readDone; err != nil || follower.app.value() != "waiting for follower apply" {
		t.Fatalf("follower read barrier did not wait for durable value: %v", err)
	}
	leader := n.nodes[firstLeader].group
	if err := leader.Change(session, &raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{
		{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(4)},
	}}); err != nil {
		t.Fatal(err)
	}
	for range 2 { // Force once and verify the same-index retry.
		if err := leader.ForceSnapshot(session); err != nil {
			t.Fatal(err)
		}
	}
	if err := leader.call(session, func() error {
		snapshot, err := leader.storage.Snapshot()
		if err != nil {
			return err
		}
		meta := snapshot.GetMetadata()
		journalIndex, err := leader.journal.snapshotIndex()
		if err != nil {
			return err
		}
		if meta.GetIndex() != leader.Applied() || journalIndex != meta.GetIndex() ||
			!slices.Contains(meta.GetConfState().GetLearners(), uint64(4)) {
			return errors.New("forced snapshot omitted the durable configuration")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	n.isolate(lagging, true)
	for i := 0; i < 13; i++ {
		propose(fmt.Sprintf("value-%d", i))
	}
	n.isolate(lagging, false)
	waitForTest(t, session, "lagging follower restored by a Raft snapshot", func() bool {
		replica := n.nodes[lagging]
		n.mu.RLock()
		delivered := n.delivered[lagging] != nil
		n.mu.RUnlock()
		return delivered && replica.app.restores.Load() > 0 && replica.app.value() == "value-12"
	})
	n.mu.RLock()
	snapshot := n.delivered[lagging]
	n.mu.RUnlock()
	if err := n.nodes[lagging].group.Install(session, snapshot); err != nil && !errors.Is(err, ErrSnapshotStale) {
		t.Fatalf("retry installed snapshot: %v", err)
	}
	if value := n.nodes[lagging].app.value(); value != "value-12" {
		t.Fatalf("snapshot retry regressed value to %q", value)
	}

	waitForTest(t, session, "leader before quorum loss", func() bool {
		firstLeader = n.leader(0)
		return firstLeader != 0
	})
	n.isolate(firstLeader, true)
	readCtx, stopRead := context.WithTimeout(session, 70*time.Millisecond)
	readErr := n.nodes[firstLeader].group.QuorumReadBarrier(readCtx)
	stopRead()
	if !errors.Is(readErr, context.DeadlineExceeded) && !errors.Is(readErr, ErrNotLeader) {
		t.Fatalf("isolated replica completed a read barrier: %v", readErr)
	}
	ctx, stop := context.WithTimeout(session, 70*time.Millisecond)
	_, err := n.nodes[firstLeader].group.Propose(ctx, []byte("minority-write"))
	stop()
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrOutcomeUnknown) && !errors.Is(err, ErrNotLeader) {
		t.Fatalf("isolated leader unexpectedly acknowledged a write: %v", err)
	}
	var secondLeader uint64
	waitForTest(t, session, "new majority leader", func() bool {
		secondLeader = n.leader(firstLeader)
		return secondLeader != 0
	})
	propose("after-failover")
	n.isolate(firstLeader, false)
	for _, id := range peers {
		waitForTest(t, session, fmt.Sprintf("replica %d after healing", id), func() bool {
			return n.nodes[id].app.value() == "after-failover"
		})
	}

	n.mu.Lock()
	previous := n.nodes
	n.nodes = make(map[uint64]*testReplica)
	n.mu.Unlock()
	for _, id := range peers {
		if err := previous[id].group.Close(); err != nil {
			t.Fatal(err)
		}
		if err := previous[id].app.db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range peers {
		if got := start(id).app.value(); got != "after-failover" {
			t.Fatalf("restored replica %d has %q", id, got)
		}
	}
	waitForTest(t, session, "leader after restarting all Stores", func() bool { return n.leader(0) != 0 })
	propose("after-restart")
}

func TestRecoverApplicationAroundDurableApply(t *testing.T) {
	for _, failAfterWrite := range []bool{false, true} {
		t.Run(fmt.Sprintf("written=%t", failAfterWrite), func(t *testing.T) {
			session, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			root := t.TempDir()
			app, err := openTestApp(filepath.Join(root, "app"))
			if err != nil {
				t.Fatal(err)
			}
			defer app.db.Close()
			crash := errors.New("injected crash around durable apply")
			cfg := Config{
				ID: 1, Dir: filepath.Join(root, "replica"), InitialVoters: []uint64{1}, Tick: 10 * time.Millisecond,
				Snapshot: app.snapshot, Restore: app.restore, RecoverApplied: app.applied,
				Apply: func(index uint64, input []byte) ([]byte, error) {
					if string(input) != "persistent" {
						return app.apply(index, input)
					}
					if failAfterWrite {
						if _, err := app.apply(index, input); err != nil {
							return nil, err
						}
					}
					return nil, crash
				},
			}
			failed, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer failed.Close()
			if err := failed.Campaign(session); err != nil {
				t.Fatal(err)
			}
			waitForTest(t, session, "single-voter leader", failed.IsLeader)
			if _, err := failed.Propose(session, []byte("persistent")); !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("proposal after a failed apply must be ambiguous: %v", err)
			}
			if err := failed.Close(); !errors.Is(err, crash) {
				t.Fatalf("close after injected failure: %v", err)
			}
			cfg.Apply = app.apply
			reopened, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			waitForTest(t, session, "committed entry replay", func() bool {
				return reopened.Applied() == 2 && app.value() == "persistent"
			})
			if got := app.applyCount.Load(); got != 2 {
				t.Fatalf("application executed %d entries, want 2", got)
			}
		})
	}
}

func TestUncommittedJournalEntryIsNotAppliedOnRestart(t *testing.T) {
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	defer app.db.Close()
	cfg := Config{
		ID: 1, Dir: filepath.Join(root, "replica"), InitialVoters: []uint64{1, 2, 3}, Tick: 10 * time.Millisecond,
		Apply: app.apply, Snapshot: app.snapshot, Restore: app.restore, RecoverApplied: app.applied,
	}
	j, _, _, err := openJournal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, framed := encodeProposal([]byte("uncommitted"))
	if err := j.saveReady(raft.Ready{
		HardState: &raftpb.HardState{Term: new(uint64(1)), Vote: new(uint64(1))},
		Entries:   []*raftpb.Entry{{Term: new(uint64(1)), Index: new(uint64(1)), Data: framed}},
	}); err != nil {
		_ = j.db.Close()
		t.Fatal(err)
	}
	if err := j.db.Close(); err != nil {
		t.Fatal(err)
	}
	group, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	status, err := group.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if status.GetCommit() != 0 || group.Applied() != 0 || app.applyCount.Load() != 0 {
		t.Fatalf("an uncommitted entry was applied: %+v", status)
	}
	if got := app.value(); got != "" {
		t.Fatalf("uncommitted value is visible: %q", got)
	}
}

func TestReadyPersistenceTimingRecordsOneSamplePerJournalAttempt(t *testing.T) {
	type sample struct {
		kind ReadyPersistKind
		ok   bool
	}
	var observed []sample
	j, _, _, err := openJournal(Config{
		ID: 1, Dir: filepath.Join(t.TempDir(), "raft"), InitialVoters: []uint64{1},
		ReadyPersistTiming: func(kind ReadyPersistKind, _ time.Duration, ok bool) {
			observed = append(observed, sample{kind, ok})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.db.Close()

	if err := j.saveReady(raft.Ready{Messages: []*raftpb.Message{{}}}); err != nil {
		t.Fatal(err)
	}
	if err := j.saveReady(raft.Ready{
		Entries:   []*raftpb.Entry{{Term: new(uint64(1)), Index: new(uint64(1))}},
		HardState: &raftpb.HardState{Term: new(uint64(1)), Vote: new(uint64(1))},
	}); err != nil {
		t.Fatal(err)
	}
	if err := j.saveReady(raft.Ready{HardState: &raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}}); err != nil {
		t.Fatal(err)
	}
	if err := j.saveApplied(1, nil); err != nil {
		t.Fatal(err)
	}
	if err := j.saveReady(raft.Ready{
		Snapshot: &raftpb.Snapshot{
			Data: []byte("checkpoint"),
			Metadata: &raftpb.SnapshotMetadata{
				Term: new(uint64(1)), Index: new(uint64(2)), ConfState: &raftpb.ConfState{Voters: []uint64{1}},
			},
		},
		Entries: []*raftpb.Entry{{Term: new(uint64(1)), Index: new(uint64(3))}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := j.saveReady(raft.Ready{Entries: []*raftpb.Entry{{Index: new(uint64(5))}}}); err == nil {
		t.Fatal("journal accepted an entry after a gap")
	}
	want := []sample{
		{ReadyPersistEntries, true}, {ReadyPersistHardState, true},
		{ReadyPersistSnapshot, true}, {ReadyPersistEntries, false},
	}
	if !slices.Equal(observed, want) {
		t.Fatalf("Ready persistence samples = %+v, want %+v", observed, want)
	}
}

func TestRejectUnsupportedJournalBeforeUpdatingRecords(t *testing.T) {
	cfg := Config{ID: 1, Dir: t.TempDir(), InitialVoters: []uint64{1}}
	j, _, _, err := openJournal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	unsupported := []byte{journalVersion + 1, 0xff}
	frame := make([]byte, frameHeader)
	if err := addJournalOps(&frame, []journalOp{{key: journalKey, value: unsupported}}, maxFrameBytes); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(j.db.commit(frame), j.db.Close()); err != nil {
		t.Fatal(err)
	}
	if j, _, _, err := openJournal(cfg); err == nil {
		_ = j.db.Close()
		t.Fatal("unsupported format was opened")
	}
	db, err := openWAL(t.Context(), filepath.Join(cfg.Dir, "log"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	data, err := db.Get(journalKey)
	if err != nil || string(data) != string(unsupported) {
		t.Fatalf("unsupported format marker changed to %x (%v)", data, err)
	}
}

func TestReopenMissingJournalDoesNotResetReplica(t *testing.T) {
	cfg := Config{
		ID: 1, Dir: t.TempDir(), InitialVoters: []uint64{1, 2, 3},
		Apply: func(uint64, []byte) ([]byte, error) { return nil, nil },
	}
	first, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	logDir := filepath.Join(cfg.Dir, "log")
	if err := os.RemoveAll(logDir); err != nil {
		t.Fatal(err)
	}
	cfg.RequireExisting = true
	if reopened, err := Open(cfg); err == nil {
		_ = reopened.Close()
		t.Fatal("initialized replica recreated its missing Raft journal")
	}
	if _, err := os.Stat(logDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing journal directory was recreated or changed: %v", err)
	}
}

func TestRecoverMembershipNewerThanSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	defer app.db.Close()
	cfg := Config{
		ID: 1, Dir: filepath.Join(root, "replica"), InitialVoters: []uint64{1}, Tick: 10 * time.Millisecond,
		Apply: app.apply, RecoverApplied: app.applied,
	}
	group, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "leader before membership change", group.IsLeader)
	if err := group.Change(ctx, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: new(uint64(2))}},
		Context: []byte("add learner"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	status, err := reopened.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := status.Config.Learners[2]; !ok {
		t.Fatalf("reopened configuration omitted the durable learner: %v", status.Config)
	}
}

func TestWorkerSplitReadWakeupAndUncleanLaggingJournalAppliedReconcile(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	defer app.db.Close()

	blockApply := make(chan struct{})
	applyBlocked := make(chan struct{}, 1)
	var gateOnce sync.Once
	var batches atomic.Int64
	applyBatch := func(entries []CommittedEntry) ([][]byte, error) {
		batches.Add(1)
		for _, e := range entries {
			if string(e.Command) == "gated" {
				gateOnce.Do(func() {
					applyBlocked <- struct{}{}
					<-blockApply
				})
			}
		}
		out := make([][]byte, len(entries))
		for i, e := range entries {
			res, err := app.apply(e.Index, e.Command)
			if err != nil {
				return nil, err
			}
			out[i] = res
		}
		return out, nil
	}

	cfg := Config{
		ID: 1, Dir: filepath.Join(root, "replica"), InitialVoters: []uint64{1}, Tick: 10 * time.Millisecond,
		ApplyBatch: applyBatch, Snapshot: app.snapshot, Restore: app.restore, RecoverApplied: app.applied,
	}
	group, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "single-voter leader", group.IsLeader)

	proposeDone := make(chan error, 1)
	go func() {
		_, err := group.Propose(ctx, []byte("gated"))
		proposeDone <- err
	}()
	<-applyBlocked

	// While ApplyBatch is blocked on "gated", the RawNode loop remains responsive:
	// Status succeeds immediately and QuorumLeaderTerm/QuorumReadBarrier complete
	// ReadIndex negotiation (hasReadAheadOfApply) without waiting for ApplyBatch,
	// while still holding completion until state.Index <= Applied for linearizability.
	statusCtx, stopStatus := context.WithTimeout(ctx, 250*time.Millisecond)
	status, err := group.Status(statusCtx)
	stopStatus()
	if err != nil || status.GetCommit() < 2 {
		t.Fatalf("RawNode loop Status blocked behind ApplyBatch: status=%+v err=%v", status, err)
	}

	termDone := make(chan readResult, 1)
	go func() {
		term, err := group.QuorumLeaderTerm(ctx)
		termDone <- readResult{term: term, err: err}
	}()
	barrierDone := make(chan error, 1)
	go func() { barrierDone <- group.QuorumReadBarrier(ctx) }()
	waitForTest(t, ctx, "ReadIndex accepted while ApplyBatch is blocked", group.hasReadAheadOfApply)
	select {
	case res := <-termDone:
		t.Fatalf("QuorumLeaderTerm returned before gated ApplyBatch completed: %+v", res)
	case err := <-barrierDone:
		t.Fatalf("QuorumReadBarrier returned before gated ApplyBatch completed: %v", err)
	default:
	}
	close(blockApply)
	if err := <-proposeDone; err != nil {
		t.Fatalf("gated proposal failed: %v", err)
	}
	if res := <-termDone; res.err != nil || res.term == 0 {
		t.Fatalf("QuorumLeaderTerm after ApplyBatch wakeup failed: %+v", res)
	}
	if err := <-barrierDone; err != nil {
		t.Fatalf("QuorumReadBarrier after ApplyBatch wakeup failed: %v", err)
	}

	if err := group.Change(ctx, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: new(uint64(2))}},
	}); err != nil {
		t.Fatal(err)
	}
	membershipApplied := group.Applied()
	const concurrent = 16
	var wg sync.WaitGroup
	errs := make(chan error, concurrent)
	for i := range concurrent {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := group.Propose(ctx, []byte(fmt.Sprintf("item-%d", i)))
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	finalApplied := group.Applied()
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate an unclean crash before clean shutdown's saveApplied by rewinding
	// journal diskState.Applied to the last persisted membership while the state DB
	// holds finalApplied. ConfState and Applied are stored in the same record.
	j, _, _, err := openJournal(Config{ID: 1, Dir: cfg.Dir, RequireExisting: true})
	if err != nil {
		t.Fatal(err)
	}
	rewound := j.state
	rewound.Applied = membershipApplied
	batch := j.newBatch()
	if err := j.write(batch, rewound); err != nil {
		_ = j.close()
		t.Fatal(err)
	}
	if err := j.close(); err != nil {
		t.Fatal(err)
	}

	beforeCount := app.applyCount.Load()
	cfg.RequireExisting = true
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Applied() != finalApplied {
		t.Fatalf("reopened Applied() = %d, want %d", reopened.Applied(), finalApplied)
	}
	if app.applyCount.Load() != beforeCount {
		t.Fatalf("reconciled journal re-applied already durable entries (%d -> %d)", beforeCount, app.applyCount.Load())
	}
}

func TestConcurrentReadBarriersCoalesceReadIndexAndPreserveCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	peers := []uint64{1, 2, 3}
	var heartbeats atomic.Int64
	n := &testNetwork{
		nodes:     make(map[uint64]*testReplica),
		blocked:   make(map[uint64]bool),
		holdLog:   make(map[uint64]bool),
		delivered: make(map[uint64]*raftpb.Message),
		messages:  make(chan *raftpb.Message, 1024),
	}
	send := func(messages []*raftpb.Message) {
		for _, msg := range messages {
			if msg.GetType() == raftpb.MsgHeartbeat {
				heartbeats.Add(1)
			}
		}
		n.send(messages)
	}
	pumpCtx, stopPump := context.WithCancel(ctx)
	defer stopPump()
	go func() {
		for {
			select {
			case <-pumpCtx.Done():
				return
			case msg := <-n.messages:
				n.deliver(pumpCtx, msg)
			}
		}
	}()
	for _, id := range peers {
		app, err := openTestApp(filepath.Join(root, fmt.Sprintf("app-%d", id)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = app.db.Close() })
		group, err := Open(Config{
			ID: id, Dir: filepath.Join(root, fmt.Sprintf("raft-%d", id)), InitialVoters: peers,
			Tick: 20 * time.Millisecond, ElectionTicks: 25, HeartbeatTicks: 5,
			Send: send, Apply: app.apply, Snapshot: app.snapshot, Restore: app.restore, RecoverApplied: app.applied,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = group.Close() })
		n.mu.Lock()
		n.nodes[id] = &testReplica{group: group, app: app}
		n.mu.Unlock()
	}

	var leaderID uint64
	waitForTest(t, ctx, "elected leader", func() bool {
		leaderID = n.leader(0)
		return leaderID != 0
	})
	leader := n.nodes[leaderID].group
	waitForTest(t, ctx, "leader initial commit", func() bool {
		_, err := leader.Propose(ctx, []byte("seed"))
		return err == nil
	})

	holdEntered := make(chan struct{})
	releaseHold := make(chan struct{})
	unblockHold := sync.OnceFunc(func() { close(releaseHold) })
	defer unblockHold()
	holdDone := make(chan error, 1)
	go func() {
		holdDone <- leader.call(ctx, func() error {
			close(holdEntered)
			<-releaseHold
			return nil
		})
	}()
	<-holdEntered

	const readers = 32
	errs := make(chan error, readers)
	for i := range readers {
		go func(i int) {
			if i%2 == 0 {
				errs <- leader.QuorumReadBarrier(ctx)
				return
			}
			term, err := leader.QuorumLeaderTerm(ctx)
			if err == nil && term == 0 {
				err = errors.New("zero leader term")
			}
			errs <- err
		}(i)
	}
	waitForTest(t, ctx, "all concurrent reads queued", func() bool {
		return len(leader.requests) >= readers
	})
	heartbeats.Store(0)
	unblockHold()
	if err := <-holdDone; err != nil {
		t.Fatal(err)
	}
	for range readers {
		if err := <-errs; err != nil {
			t.Fatalf("coalesced quorum read failed: %v", err)
		}
	}
	if sent := heartbeats.Load(); sent > 6 {
		t.Fatalf("expected coalesced ReadIndex heartbeats (<= 6), got %d for %d concurrent reads", sent, readers)
	}

	// Verify canceled reads clean up readBatches without leaking entries.
	n.isolate(leaderID, true)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			shortCtx, stop := context.WithTimeout(ctx, 30*time.Millisecond)
			defer stop()
			_ = leader.QuorumReadBarrier(shortCtx)
		}()
	}
	wg.Wait()
	if err := leader.call(ctx, func() error {
		leader.readsMu.Lock()
		defer leader.readsMu.Unlock()
		if len(leader.reads) != 0 || len(leader.readBatches) != 0 {
			return fmt.Errorf("leaked read state: reads=%d batches=%d", len(leader.reads), len(leader.readBatches))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	n.isolate(leaderID, false)

	// Verify peer steps enqueue onto peerSteps without blocking when requests is saturated.
	hold2Entered := make(chan struct{})
	releaseHold2 := make(chan struct{})
	unblockHold2 := sync.OnceFunc(func() { close(releaseHold2) })
	defer unblockHold2()
	go func() {
		_ = leader.call(ctx, func() error {
			close(hold2Entered)
			<-releaseHold2
			return nil
		})
	}()
	<-hold2Entered
	filled := 0
fillLoop:
	for range requestQueueCap {
		select {
		case leader.requests <- func() {}:
			filled++
		default:
			break fillLoop
		}
	}
	if filled != requestQueueCap {
		t.Fatalf("filled %d request slots, want %d", filled, requestQueueCap)
	}
	followerID := uint64(1)
	if followerID == leaderID {
		followerID = 2
	}
	stepDone := make(chan error, 1)
	go func() {
		stepDone <- leader.StepVerified(ctx, &raftpb.Message{
			Type: raftpb.MsgHeartbeatResp.Enum(),
			From: proto.Uint64(followerID),
			To:   proto.Uint64(leaderID),
			Term: proto.Uint64(leader.term.Load()),
		}, false)
	}()
	waitForTest(t, ctx, "peer step queued while client requests saturated", func() bool {
		return len(leader.peerSteps) == 1
	})
	unblockHold2()
	if err := <-stepDone; err != nil {
		t.Fatalf("StepVerified under full request queue failed: %v", err)
	}
}

func TestAppendDrainsQueuedEntriesWithoutWaitingForMore(t *testing.T) {
	for _, role := range []raft.StateType{raft.StateLeader, raft.StateFollower} {
		t.Run(role.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stripe := &storeJournalStripe{queue: make(chan journalWrite)}
				g := &Replica{
					journal:  &journal{shared: &StoreJournal{}, stripe: stripe, deferCommitOnly: true},
					storage:  &logStorage{MemoryStorage: raft.NewMemoryStorage()},
					appendCh: make(chan appendTask, 2), appendDone: make(chan struct{}),
				}
				g.raftState.Store(uint32(role))
				if role == raft.StateLeader {
					queueUnrelatedProposals(t, g)
				}
				var replies []uint64
				g.cfg = Config{ID: 1, Tick: 50 * time.Millisecond, Send: func(msgs []*raftpb.Message) {
					for _, m := range msgs {
						replies = append(replies, m.GetIndex())
					}
				}}
				queue := func(index uint64) {
					g.appendCh <- appendTask{msg: &raftpb.Message{
						Entries:   []*raftpb.Entry{{Term: new(uint64(1)), Index: &index}},
						Responses: []*raftpb.Message{{Type: raftpb.MsgAppResp.Enum(), To: new(uint64(2)), Index: &index}},
					}}
				}

				start := time.Now()
				go g.appendLoop()
				defer close(g.appendCh)
				queue(1)
				first := <-stripe.queue
				// Hold the first WAL sync so two more entries are ready together.
				queue(2)
				queue(3)
				if len(replies) != 0 {
					t.Errorf("replied before first WAL sync: %v", replies)
				}
				first.done <- nil
				second := <-stripe.queue
				if !slices.Equal(replies, []uint64{1}) || g.durableLastIndex.Load() != 1 {
					t.Errorf("before second WAL sync: replies=%v durable=%d", replies, g.durableLastIndex.Load())
				}
				if !second.batchable {
					t.Error("streaming append no longer eligible for shared WAL coalescing")
				}
				second.done <- nil
				synctest.Wait()
				if !slices.Equal(replies, []uint64{1, 2, 3}) || g.durableLastIndex.Load() != 3 {
					t.Errorf("after second WAL sync: replies=%v durable=%d", replies, g.durableLastIndex.Load())
				}
				if elapsed := time.Since(start); elapsed != 0 {
					t.Errorf("append waited %v for additional entries", elapsed)
				}
			})
		})
	}
}

func TestLeaderApplyDrainsQueuedEntriesWithoutWaitingForMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &Replica{journal: &journal{}, applyCh: make(chan applyItem, 2), applyDone: make(chan struct{})}
		g.raftState.Store(uint32(raft.StateLeader))
		g.stateLeader.Store(true)
		queueUnrelatedProposals(t, g)
		var batches []int
		g.cfg.ApplyBatch = func(entries []CommittedEntry) ([][]byte, error) {
			batches = append(batches, len(entries))
			return nil, nil
		}
		for _, index := range []uint64{1, 2} {
			g.applyCh <- applyItem{entries: []CommittedEntry{{Index: index}}, ids: []proposalID{{}}}
		}
		go g.applyLoop()
		defer close(g.applyCh)
		synctest.Wait()
		if !slices.Equal(batches, []int{2}) || g.Applied() != 2 {
			t.Fatalf("before any timer fires: batches=%v applied=%d", batches, g.Applied())
		}
	})
}

// These proposals have callers but cannot reach the storage workers yet.
func queueUnrelatedProposals(t *testing.T, g *Replica) {
	t.Helper()
	g.requests = make(chan func(), 1)
	if _, err := g.EnqueueOrderedProposals(t.Context(), make([]OrderedCommand, 4)); err != nil {
		t.Fatal(err)
	}
}

func TestAsyncStorageWritesCoalescesConcurrentProposalsAndPreservesBackupCut(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	root := t.TempDir()
	peers := []uint64{1, 2, 3}
	n := &testNetwork{
		nodes:     make(map[uint64]*testReplica),
		blocked:   make(map[uint64]bool),
		holdLog:   make(map[uint64]bool),
		delivered: make(map[uint64]*raftpb.Message),
		messages:  make(chan *raftpb.Message, 4096),
	}
	pumpCtx, stopPump := context.WithCancel(ctx)
	defer stopPump()
	go func() {
		for {
			select {
			case <-pumpCtx.Done():
				return
			case first := <-n.messages:
				byTarget := map[uint64][]*raftpb.Message{first.GetTo(): {first}}
			drainMsgs:
				for range 31 {
					select {
					case next := <-n.messages:
						byTarget[next.GetTo()] = append(byTarget[next.GetTo()], next)
					default:
						break drainMsgs
					}
				}
				for target, msgs := range byTarget {
					if len(msgs) == 1 || msgs[0].GetType() == raftpb.MsgSnap {
						for _, m := range msgs {
							n.deliver(pumpCtx, m)
						}
						continue
					}
					var normal []*raftpb.Message
					flushNormal := func() {
						if len(normal) == 0 {
							return
						}
						n.mu.Lock()
						node := n.nodes[target]
						n.mu.Unlock()
						if node != nil {
							_ = node.group.StepVerifiedBatch(pumpCtx, normal, false)
						}
						normal = nil
					}
					for _, m := range msgs {
						if m.GetType() == raftpb.MsgSnap {
							flushNormal()
							n.deliver(pumpCtx, m)
							continue
						}
						normal = append(normal, m)
					}
					flushNormal()
				}
			}
		}
	}()

	journals := make(map[uint64]*StoreJournal, len(peers))
	dirs := make(map[uint64]string, len(peers))
	applyBatches := make(map[uint64]*atomic.Int64, len(peers))
	for _, id := range peers {
		storeRoot := filepath.Join(root, fmt.Sprintf("store-%d", id))
		if err := os.MkdirAll(storeRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		sj, err := OpenStoreJournal(storeRoot, true, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		journals[id] = sj
		t.Cleanup(func() { _ = sj.Close() })

		app, err := openTestApp(filepath.Join(storeRoot, "app"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = app.db.Close() })

		batches := new(atomic.Int64)
		applyBatches[id] = batches
		raftDir := filepath.Join(storeRoot, fmt.Sprintf("raft-%d", id))
		dirs[id] = raftDir
		group, err := Open(Config{
			ID:             id,
			Dir:            raftDir,
			InitialVoters:  peers,
			Tick:           20 * time.Millisecond,
			ElectionTicks:  25,
			HeartbeatTicks: 5,
			StoreJournal:   sj,
			Send:           n.send,
			ApplyBatch: func(entries []CommittedEntry) ([][]byte, error) {
				batches.Add(1)
				out := make([][]byte, len(entries))
				for i, e := range entries {
					res, err := app.apply(e.Index, e.Command)
					if err != nil {
						return nil, err
					}
					out[i] = res
				}
				return out, nil
			},
			Snapshot:       app.snapshot,
			Restore:        app.restore,
			RecoverApplied: app.applied,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = group.Close() })
		n.mu.Lock()
		n.nodes[id] = &testReplica{group: group, app: app}
		n.mu.Unlock()
	}

	var leaderID uint64
	waitForTest(t, ctx, "elected leader", func() bool {
		leaderID = n.leader(0)
		return leaderID != 0
	})
	leader := n.nodes[leaderID].group
	waitForTest(t, ctx, "seed proposal", func() bool {
		_, err := leader.Propose(ctx, []byte("seed"))
		return err == nil
	})
	applyBatches[leaderID].Store(0)

	const (
		writers     = 24
		perWriter   = 4
		totalWrites = writers * perWriter
		readers     = 8
	)
	var writeWG sync.WaitGroup
	writeErrs := make(chan error, totalWrites)
	stopReads := make(chan struct{})
	var readWG sync.WaitGroup
	readErrs := make(chan error, readers*32)

	for range readers {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			for {
				select {
				case <-stopReads:
					return
				default:
				}
				if err := leader.QuorumReadBarrier(ctx); err != nil {
					readErrs <- err
					return
				}
			}
		}()
	}

	for w := range writers {
		writeWG.Add(1)
		go func(w int) {
			defer writeWG.Done()
			for i := range perWriter {
				if _, err := leader.Propose(ctx, []byte(fmt.Sprintf("w-%d-%d", w, i))); err != nil {
					writeErrs <- err
					return
				}
			}
		}(w)
	}
	writeWG.Wait()
	close(stopReads)
	readWG.Wait()
	close(writeErrs)
	close(readErrs)

	for err := range writeErrs {
		t.Fatalf("concurrent write failed: %v", err)
	}
	for err := range readErrs {
		t.Fatalf("concurrent QuorumReadBarrier failed: %v", err)
	}
	if got := applyBatches[leaderID].Load(); got >= totalWrites {
		t.Fatalf("expected ApplyBatch coalescing (< %d batches), got %d", totalWrites, got)
	}

	expected := leader.Applied()
	waitForTest(t, ctx, "followers catch up", func() bool {
		for _, id := range peers {
			if n.nodes[id].group.Applied() < expected {
				return false
			}
		}
		return true
	})

	stopPump()
	for _, id := range peers {
		if err := n.nodes[id].group.Close(); err != nil {
			t.Fatalf("close replica %d: %v", id, err)
		}
		if err := journals[id].Close(); err != nil {
			t.Fatalf("close store journal %d: %v", id, err)
		}
	}
	for _, id := range peers {
		cut, err := InspectCut(ctx, dirs[id], id)
		if err != nil {
			t.Fatalf("InspectCut replica %d after AsyncStorageWrites close: %v", id, err)
		}
		if cut.Index != expected {
			t.Fatalf("InspectCut replica %d index = %d, want %d", id, cut.Index, expected)
		}
	}
}

func TestCrashReopenReconcilesDeferredCommitAndCompactsCleanly(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	appDir := filepath.Join(root, "app")
	repDir := filepath.Join(root, "raft-1")

	app, err := openTestApp(appDir)
	if err != nil {
		t.Fatal(err)
	}
	defer app.db.Close()

	var (
		deferredCommits atomic.Int64
		postQuorumMaxNs atomic.Int64
	)
	openShared := func() *StoreJournal {
		t.Helper()
		sj, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		return sj
	}

	sj := openShared()
	cfg := Config{
		ID:             1,
		Dir:            repDir,
		StoreJournal:   sj,
		InitialVoters:  []uint64{1},
		Tick:           10 * time.Millisecond,
		SnapshotEvery:  8,
		Apply:          app.apply,
		Snapshot:       app.snapshot,
		Restore:        app.restore,
		RecoverApplied: app.applied,
		JournalWriteTiming: func(kind JournalWriteKind, synced bool) {
			if kind == JournalWriteHardStateCommitOnly && !synced {
				deferredCommits.Add(1)
			}
		},
		ProposalTiming: func(sample ProposalTimings) {
			ns := sample.PostQuorumPersist.Nanoseconds()
			for {
				cur := postQuorumMaxNs.Load()
				if ns <= cur || postQuorumMaxNs.CompareAndSwap(cur, ns) {
					break
				}
			}
		},
	}
	group, err := Open(cfg)
	if err != nil {
		_ = sj.Close()
		t.Fatal(err)
	}
	if err := group.Campaign(ctx); err != nil {
		_ = group.Close()
		_ = sj.Close()
		t.Fatal(err)
	}
	waitForTest(t, ctx, "single-voter leader", group.IsLeader)

	for i := range 5 {
		if _, err := group.Propose(ctx, []byte(fmt.Sprintf("v-%d", i))); err != nil {
			_ = group.Close()
			_ = sj.Close()
			t.Fatal(err)
		}
	}
	if deferredCommits.Load() == 0 {
		_ = group.Close()
		_ = sj.Close()
		t.Fatal("expected Commit-only HardState writes to be deferred")
	}
	if postQuorumMaxNs.Load() != 0 {
		_ = group.Close()
		_ = sj.Close()
		t.Fatalf("expected direct post-quorum apply dispatch (post_quorum_persist=0), got %dns", postQuorumMaxNs.Load())
	}

	finalApplied := group.Applied()
	if err := group.Close(); err != nil {
		_ = sj.Close()
		t.Fatal(err)
	}

	// Simulate an abrupt SIGKILL before flushApplied where durable state DB holds
	// finalApplied while StoreJournal HardState.Commit and Applied still sit at 1.
	j, _, _, err := openJournal(Config{ID: 1, Dir: repDir, StoreJournal: sj, RequireExisting: true})
	if err != nil {
		_ = sj.Close()
		t.Fatal(err)
	}
	rewound := j.state
	rewound.Applied = 1
	rewoundHard, err := proto.Marshal(&raftpb.HardState{
		Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(1)),
	})
	if err != nil {
		_ = j.close()
		_ = sj.Close()
		t.Fatal(err)
	}
	rewound.HardState = rewoundHard
	if err := j.write(j.newBatch(), rewound); err != nil {
		_ = j.close()
		_ = sj.Close()
		t.Fatal(err)
	}
	if err := j.close(); err != nil {
		_ = sj.Close()
		t.Fatal(err)
	}

	// Reopening must reconcile Commit from RecoverApplied without re-applying entries.
	beforeApplies := app.applyCount.Load()
	cfg.RequireExisting = true
	reopened, err := Open(cfg)
	if err != nil {
		_ = sj.Close()
		t.Fatal(err)
	}
	if reopened.Applied() != finalApplied || reopened.committed.Load() != finalApplied {
		_ = reopened.Close()
		_ = sj.Close()
		t.Fatalf("reopened Applied=%d Committed=%d, want %d", reopened.Applied(), reopened.committed.Load(), finalApplied)
	}
	if app.applyCount.Load() != beforeApplies {
		_ = reopened.Close()
		_ = sj.Close()
		t.Fatalf("reopen re-executed already-applied entries (%d -> %d)", beforeApplies, app.applyCount.Load())
	}

	// Drive proposals past SnapshotEvery to verify compaction folds the reconciled Commit cleanly.
	if err := reopened.Campaign(ctx); err != nil {
		_ = reopened.Close()
		_ = sj.Close()
		t.Fatal(err)
	}
	waitForTest(t, ctx, "reopened leader", reopened.IsLeader)
	for i := range 10 {
		if _, err := reopened.Propose(ctx, []byte(fmt.Sprintf("post-crash-%d", i))); err != nil {
			_ = reopened.Close()
			_ = sj.Close()
			t.Fatal(err)
		}
	}
	afterCompaction := reopened.Applied()
	if err := reopened.Close(); err != nil {
		_ = sj.Close()
		t.Fatal(err)
	}
	if err := sj.Close(); err != nil {
		t.Fatal(err)
	}

	cut, err := InspectCut(ctx, repDir, 1)
	if err != nil || cut.Index != afterCompaction {
		t.Fatalf("InspectCut after reconciled compaction = (%+v, %v), want index %d", cut, err, afterCompaction)
	}

	// Verify corruption guard: if state DB applied index exceeds StoreJournal Last, Open must reject.
	sj2 := openShared()
	defer sj2.Close()
	j2, _, _, err := openJournal(Config{ID: 1, Dir: repDir, StoreJournal: sj2, RequireExisting: true})
	if err != nil {
		t.Fatal(err)
	}
	corrupt := j2.state
	corrupt.Last = afterCompaction - 1
	corrupt.Applied = min(corrupt.Applied, corrupt.Last)
	corruptHard, err := proto.Marshal(&raftpb.HardState{
		Term: new(uint64(2)), Vote: new(uint64(1)), Commit: new(corrupt.Last),
	})
	if err != nil {
		_ = j2.close()
		t.Fatal(err)
	}
	corrupt.HardState = corruptHard
	if err := j2.write(j2.newBatch(), corrupt); err != nil {
		_ = j2.close()
		t.Fatal(err)
	}
	if err := j2.close(); err != nil {
		t.Fatal(err)
	}
	cfg.StoreJournal = sj2
	if bad, err := Open(cfg); err == nil {
		_ = bad.Close()
		t.Fatal("Open accepted state DB applied index ahead of durable StoreJournal Last")
	}
}

func TestSharedReplicaReplaysMembershipAfterApplicationRecovery(t *testing.T) {
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	defer app.db.Close()
	shared, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close()
	cfg := Config{
		ID: 1, Dir: filepath.Join(root, "raft-1"), InitialVoters: []uint64{1},
		StoreJournal: shared, RecoverApplied: app.applied, Apply: app.apply,
	}
	j, _, _, err := openJournal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	change, err := proto.Marshal(&raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: new(uint64(2))}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := j.saveAppendBatch([]*raftpb.Message{{
		Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(1)),
		Entries: []*raftpb.Entry{
			{Term: new(uint64(1)), Index: new(uint64(1))},
			{Term: new(uint64(1)), Index: new(uint64(2)), Type: raftpb.EntryConfChangeV2.Enum(), Data: change},
		},
	}}, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := j.saveAppendBatch([]*raftpb.Message{{
		Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(2)),
	}}, false); err != nil {
		t.Fatal(err)
	}
	// Application publication preceded the WAL write combining its index and
	// new ConfState. The successful app mutations cannot run again.
	for index := uint64(1); index <= 2; index++ {
		if _, err := app.apply(index, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.close(); err != nil {
		t.Fatal(err)
	}
	cfg.RequireExisting = true
	group, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	waitForTest(t, ctx, "replayed configuration to apply", func() bool { return group.Applied() == 2 })
	status, err := group.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := status.Config.Learners[2]; !ok {
		t.Fatalf("replay did not restore learner 2: %v", status.Config)
	}
	if got := app.applyCount.Load(); got != 2 {
		t.Fatalf("application executed %d entries, want 2", got)
	}
}

func TestRestartFlushesRecoveredAppliedForInspectCut(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared=%t", shared), func(t *testing.T) {
			root := t.TempDir()
			app, err := openTestApp(filepath.Join(root, "app"))
			if err != nil {
				t.Fatal(err)
			}
			defer app.db.Close()
			store, err := OpenStoreJournal(root, shared, telemetry.TarpDatabase{})
			if err != nil {
				t.Fatal(err)
			}
			if store != nil {
				defer store.Close()
			}
			cfg := Config{
				ID: 1, Dir: filepath.Join(root, "raft-1"), InitialVoters: []uint64{1},
				StoreJournal: store, RecoverApplied: app.applied, Apply: app.apply, Tick: time.Hour,
			}
			j, _, _, err := openJournal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			const value = "committed before crash"
			_, data := encodeProposal([]byte(value))
			if _, _, err := j.saveAppendBatch([]*raftpb.Message{{
				Term: new(uint64(1)), Commit: new(uint64(1)),
				Entries: []*raftpb.Entry{{Term: new(uint64(1)), Index: new(uint64(1)), Data: data}},
			}}, false); err != nil {
				_ = j.close()
				t.Fatal(err)
			}
			// The application published index 1 before the crash. The WAL
			// already has Commit = Last = 1, but still has Applied = 0.
			_, err = app.apply(1, []byte(value))
			if err := errors.Join(err, j.close()); err != nil {
				t.Fatal(err)
			}
			cfg.RequireExisting = true
			group, err := Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := group.Close(); err != nil {
				t.Fatal(err)
			}
			if store != nil {
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if group.Applied() != 1 || app.applyCount.Load() != 1 || app.value() != value {
				t.Fatalf("applied=%d calls=%d value=%q", group.Applied(), app.applyCount.Load(), app.value())
			}
			cut, err := InspectCut(t.Context(), cfg.Dir, cfg.ID)
			if err != nil || cut.Index != 1 || cut.Term != 1 {
				t.Fatalf("cut after restart without further writes = %+v, %v", cut, err)
			}
		})
	}
}

func TestSharedReplicaFinishesInterruptedSnapshot(t *testing.T) {
	const index = uint64(3)
	for _, tc := range []struct{ recovered, commit uint64 }{
		{0, index}, {index, index},
		{index + 1, index}, {index + 1, index + 1},
	} {
		t.Run(fmt.Sprintf("recovered=%d/commit=%d", tc.recovered, tc.commit), func(t *testing.T) {
			root := t.TempDir()
			app, err := openTestApp(filepath.Join(root, "app"))
			if err != nil {
				t.Fatal(err)
			}
			defer app.db.Close()
			shared, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
			if err != nil {
				t.Fatal(err)
			}
			defer shared.Close()
			cfg := Config{
				ID: 1, Dir: filepath.Join(root, "raft-1"), InitialVoters: []uint64{1},
				StoreJournal: shared, RecoverApplied: app.applied, Apply: app.apply,
				Snapshot: app.snapshot, Restore: app.restore, Tick: time.Hour,
			}
			j, _, _, err := openJournal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			data := []byte("new snapshot")
			if _, err := j.saveAppendSnapshot(&raftpb.Message{
				Term: new(uint64(2)), Commit: new(tc.commit),
				Entries: []*raftpb.Entry{{Term: new(uint64(2)), Index: new(index + 1)}},
				Snapshot: &raftpb.Snapshot{
					Data: data,
					Metadata: &raftpb.SnapshotMetadata{
						Index: new(index), Term: new(uint64(2)),
						ConfState: &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}},
					},
				},
			}); err != nil {
				t.Fatal(err)
			}
			if tc.recovered >= index {
				if err := app.restore(index, data); err != nil {
					t.Fatal(err)
				}
			}
			if tc.recovered > index {
				if _, err := app.apply(tc.recovered, nil); err != nil {
					t.Fatal(err)
				}
			}
			if err := j.close(); err != nil {
				t.Fatal(err)
			}
			cfg.RequireExisting = true
			group, err := Open(cfg)
			if tc.recovered > index {
				if err == nil {
					_ = group.Close()
					t.Fatal("an unfinished snapshot accepted a marker in its suffix")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer group.Close()
			if group.Applied() != index || app.value() != string(data) || app.restores.Load() != 1 {
				t.Fatalf("recovered applied=%d value=%q restores=%d", group.Applied(), app.value(), app.restores.Load())
			}
			status, err := group.Status(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := status.Config.Learners[2]; !ok {
				t.Fatalf("snapshot did not restore learner 2: %v", status.Config)
			}
		})
	}
}
