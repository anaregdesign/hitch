package consensus

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestPipelineRejectsBarriersAndQueuePressure(t *testing.T) {
	g := &Replica{cfg: Config{ID: 1}, appendCh: make(chan appendTask, 1)}
	g.stateLeader.Store(true)
	g.term.Store(5)
	g.durableTerm.Store(5)
	g.durableVote.Store(1)
	msg := &raftpb.Message{
		Type: raftpb.MsgStorageAppend.Enum(), To: proto.Uint64(raft.LocalAppendThread), From: proto.Uint64(1),
		Entries:   []*raftpb.Entry{{Term: proto.Uint64(5), Type: raftpb.EntryNormal.Enum()}},
		Responses: []*raftpb.Message{{Type: raftpb.MsgAppResp.Enum(), To: proto.Uint64(1)}},
	}
	peer := &raftpb.Message{From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(5), Type: raftpb.MsgApp.Enum(), Entries: msg.Entries}
	for _, tc := range []struct {
		name   string
		change func(*raftpb.Message, *raftpb.Message)
	}{
		{"vote", func(m, _ *raftpb.Message) { m.Term, m.Vote = proto.Uint64(5), proto.Uint64(2) }},
		{"term", func(m, _ *raftpb.Message) { m.Term, m.Vote = proto.Uint64(6), proto.Uint64(1) }},
		{"membership", func(m, _ *raftpb.Message) { m.Entries[0].Type = raftpb.EntryConfChangeV2.Enum() }},
		{"snapshot", func(m, _ *raftpb.Message) {
			m.Snapshot = &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(2)}}
		}},
		{"prior entry", func(m, _ *raftpb.Message) { m.Entries[0].Term = proto.Uint64(4) }},
		{"follower ack", func(m, _ *raftpb.Message) { m.Responses[0].To = proto.Uint64(2) }},
		{"vote response", func(m, _ *raftpb.Message) { m.Responses[0].Type = raftpb.MsgVoteResp.Enum() }},
		{"different peer term", func(_, p *raftpb.Message) { p.Term = proto.Uint64(4) }},
		{"empty append", func(_, p *raftpb.Message) { p.Entries = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, p := proto.CloneOf(msg), proto.CloneOf(peer)
			tc.change(m, p)
			if g.tryPipelineAppend(m, []*raftpb.Message{p}) || len(g.appendCh) != 0 {
				t.Fatal("barrier used early append")
			}
		})
	}
	heartbeat := proto.CloneOf(peer)
	heartbeat.Type, heartbeat.Entries = raftpb.MsgHeartbeat.Enum(), nil
	if g.tryPipelineAppend(msg, []*raftpb.Message{peer, heartbeat}) || len(g.appendCh) != 0 {
		t.Fatal("mixed append and heartbeat traffic used early append")
	}
	offer := func() bool { return g.tryPipelineAppend(msg, []*raftpb.Message{peer}) }
	g.durableVote.Store(2)
	if offer() {
		t.Fatal("accepted without durable self-vote")
	}
	g.durableVote.Store(1)
	g.durableTerm.Store(4)
	if offer() {
		t.Fatal("accepted with stale durable term")
	}
	g.durableTerm.Store(5)
	g.stateLeader.Store(false)
	if offer() {
		t.Fatal("accepted while following")
	}
	g.stateLeader.Store(true)
	if !offer() || offer() || len(g.appendCh) != 1 || (<-g.appendCh).msg != msg {
		t.Fatal("expected exactly one ordered append with responses intact")
	}
}

func TestPipelineSyncsWhileTransportBlockedButWaitsForQuorum(t *testing.T) {
	const proposal = "hold peer submission"
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	n := &testNetwork{nodes: make(map[uint64]*testReplica), messages: make(chan *raftpb.Message, 4096)}
	blocked, release := make(chan uint64, 1), make(chan struct{})
	var hold sync.Once
	send := func(messages []*raftpb.Message) {
		for _, m := range messages {
			if m.GetType() != raftpb.MsgApp {
				continue
			}
			for _, entry := range m.GetEntries() {
				_, command, err := decodeProposal(entry.GetData())
				if err != nil || string(command) != proposal {
					continue
				}
				hold.Do(func() {
					blocked <- entry.GetIndex()
					select {
					case <-release:
					case <-ctx.Done():
					}
				})
			}
		}
		n.send(messages)
	}
	done := make(chan struct{})
	go func() { defer close(done); n.run(ctx) }()
	defer func() {
		cancel()
		<-done
		for _, node := range n.nodes {
			if err := node.group.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	voters := []uint64{1, 2, 3}
	for _, id := range voters {
		// Campaign and confirm the term explicitly. A periodic heartbeat in
		// the proposal's Ready would correctly disable early journal dispatch.
		g, err := Open(Config{
			ID: id, Dir: t.TempDir(), InitialVoters: voters, Tick: time.Hour, Send: send,
			Apply: func(_ uint64, cmd []byte) ([]byte, error) { return cmd, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		n.mu.Lock()
		n.nodes[id] = &testReplica{group: g}
		n.mu.Unlock()
	}
	if err := n.nodes[1].group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "leader", func() bool { return n.leader(0) != 0 })
	leader := n.nodes[n.leader(0)].group
	if _, err := leader.QuorumLeaderTerm(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "caught up group", func() bool {
		index := leader.durableLastIndex.Load()
		if index == 0 || leader.durableTerm.Load() != leader.term.Load() {
			return false
		}
		for _, node := range n.nodes {
			if node.group.Applied() != index {
				return false
			}
		}
		return true
	})
	result := make(chan error, 1)
	go func() { _, err := leader.Propose(ctx, []byte(proposal)); result <- err }()
	select {
	case index := <-blocked:
		waitForTest(t, ctx, "local sync while transport blocked", func() bool { return leader.durableLastIndex.Load() >= index })
		if leader.Applied() >= index || leader.committed.Load() >= index {
			t.Fatal("entry became visible without a majority")
		}
		select {
		case err := <-result:
			t.Fatalf("proposal returned before quorum: %v", err)
		default:
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
