package consensus

import (
	"path/filepath"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestInspectCutRejectsDurableTrailingEntryWithoutCommitNotification(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft")
	j, _, _, err := openJournal(Config{ID: 1, Dir: dir, InitialVoters: []uint64{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	entries := []*raftpb.Entry{
		{Term: new(uint64(1)), Index: new(uint64(1))},
		{Term: new(uint64(1)), Index: new(uint64(2))},
	}
	if err := j.saveReady(raft.Ready{
		Entries: entries, HardState: &raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))},
	}); err != nil {
		t.Fatal(err)
	}
	if err := j.saveApplied(1, nil); err != nil {
		t.Fatal(err)
	}
	if err := j.db.Close(); err != nil {
		t.Fatal(err)
	}
	if cut, err := InspectCut(t.Context(), dir, 1); err == nil {
		t.Fatalf("an older cut ignored a durable newer entry: %+v", cut)
	}
	j, _, _, err = openJournal(Config{ID: 1, Dir: dir, RequireExisting: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := j.saveReady(raft.Ready{HardState: &raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(2))}}); err != nil {
		t.Fatal(err)
	}
	if err := j.saveApplied(2, nil); err != nil {
		t.Fatal(err)
	}
	if err := j.db.Close(); err != nil {
		t.Fatal(err)
	}
	cut, err := InspectCut(t.Context(), dir, 1)
	if err != nil || cut.Index != 2 || cut.Term != 1 {
		t.Fatalf("durably applied cut could not be captured: %+v, %v", cut, err)
	}
}
