package consensus

import (
	"path/filepath"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestSharedJournalDefersOnlyResponseFreeCommit(t *testing.T) {
	root := t.TempDir()
	shared, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close()
	j, _, _, err := openJournal(Config{
		ID: 1, Dir: filepath.Join(root, "raft-1"), InitialVoters: []uint64{1},
		StoreJournal: shared, RecoverApplied: func() (uint64, error) { return 0, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	requireCommit := func(want uint64) {
		t.Helper()
		hard := &raftpb.HardState{}
		if err := proto.Unmarshal(j.state.HardState, hard); err != nil {
			t.Fatal(err)
		}
		if hard.GetCommit() != want || j.durableCommit != want {
			t.Fatalf("journal commit %d, durable commit %d, want %d", hard.GetCommit(), j.durableCommit, want)
		}
	}
	appendBatch := func(msgs ...*raftpb.Message) {
		t.Helper()
		if _, _, err := j.saveAppendBatch(msgs, false); err != nil {
			t.Fatal(err)
		}
	}
	appendBatch(&raftpb.Message{
		Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(1)),
		Entries: []*raftpb.Entry{
			{Term: new(uint64(1)), Index: new(uint64(1))},
			{Term: new(uint64(1)), Index: new(uint64(2))},
			{Term: new(uint64(1)), Index: new(uint64(3))},
			{Term: new(uint64(1)), Index: new(uint64(4))},
		},
	})
	commitOnly := &raftpb.Message{Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(2))}
	appendBatch(commitOnly)
	requireCommit(1)
	if pending := j.pendingCommit.Load(); pending != 2 {
		t.Fatalf("pending commit %d, want 2", pending)
	}
	conflict := &raftpb.Message{Entries: []*raftpb.Entry{{Term: new(uint64(2)), Index: new(uint64(2))}}}
	if _, _, err := j.saveAppendBatch([]*raftpb.Message{conflict}, false); err == nil {
		t.Fatal("append replaced a committed entry whose Commit is pending")
	}
	response := &raftpb.Message{Type: raftpb.MsgAppResp.Enum(), To: new(uint64(2))}
	appendBatch(&raftpb.Message{Responses: []*raftpb.Message{response}})
	requireCommit(2)
	appendBatch(&raftpb.Message{
		Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(3)),
		Responses: []*raftpb.Message{response},
	})
	requireCommit(3)
	appendBatch(&raftpb.Message{
		Term: new(uint64(2)), Vote: new(uint64(2)), Commit: new(uint64(3)),
		Entries: []*raftpb.Entry{{Term: new(uint64(2)), Index: new(uint64(4))}},
	})
	requireCommit(3)
	var hard raftpb.HardState
	if err := proto.Unmarshal(j.state.HardState, &hard); err != nil {
		t.Fatal(err)
	}
	if hard.GetTerm() != 2 || hard.GetVote() != 2 {
		t.Fatalf("term and vote were not durable: %v", &hard)
	}
	appendBatch(&raftpb.Message{
		Term: new(uint64(2)), Vote: new(uint64(2)), Commit: new(uint64(4)),
	})
	requireCommit(3)
	if err := j.flushApplied(); err != nil {
		t.Fatal(err)
	}
	requireCommit(4)
}
