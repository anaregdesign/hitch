package consensus

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anaregdesign/tarp"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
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
	group *Group
	app   *testApp
}

type testNetwork struct {
	mu        sync.RWMutex
	nodes     map[uint64]*testReplica
	blocked   map[uint64]bool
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
			ID: id, Dir: filepath.Join(root, fmt.Sprintf("replica-%d", id)), Peers: peers, Tick: 20 * time.Millisecond,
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
				ID: 1, Dir: filepath.Join(root, "replica"), Peers: []uint64{1}, Tick: 10 * time.Millisecond,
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
		ID: 1, Dir: filepath.Join(root, "replica"), Peers: []uint64{1, 2, 3}, Tick: 10 * time.Millisecond,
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

func TestRejectUnsupportedJournalBeforeUpdatingRecords(t *testing.T) {
	cfg := Config{ID: 1, Dir: t.TempDir(), Peers: []uint64{1}}
	j, _, _, err := openJournal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	unsupported := []byte{journalVersion + 1, 0xff}
	if err := errors.Join(j.db.Put(journalKey, unsupported), j.db.Close()); err != nil {
		t.Fatal(err)
	}
	if j, _, _, err := openJournal(cfg); err == nil {
		_ = j.db.Close()
		t.Fatal("unsupported format was opened")
	}
	db, err := tarp.Open(filepath.Join(cfg.Dir, "log"), tarp.Options{MaxRecordBytes: 8 << 20})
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
		ID: 1, Dir: t.TempDir(), Peers: []uint64{1, 2, 3},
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
		ID: 1, Dir: filepath.Join(root, "replica"), Peers: []uint64{1}, Tick: 10 * time.Millisecond,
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
