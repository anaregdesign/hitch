package consensus

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"

	"github.com/anaregdesign/tarp"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// CutPosition is the durable applied position and membership of a stopped replica.
type CutPosition struct {
	Index uint64
	Term  uint64
	Conf  *raftpb.ConfState
}

// InspectCut reads an initialized Raft journal without starting a replica.
func InspectCut(ctx context.Context, dir string, replicaID uint64) (_ CutPosition, err error) {
	db, err := tarp.OpenExisting(ctx, filepath.Join(dir, "log"), tarp.Options{MaxRecordBytes: 8 << 20})
	if err != nil {
		return CutPosition{}, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	raw, err := db.Get(journalKey)
	if err != nil {
		return CutPosition{}, err
	}
	if len(raw) == 0 || (raw[0] != journalVersion && raw[0] != streamedJournalVersion) {
		return CutPosition{}, errors.New("unsupported Raft journal at backup cut")
	}
	var state diskState
	if err := json.Unmarshal(raw[1:], &state); err != nil {
		return CutPosition{}, err
	}
	var hard raftpb.HardState
	if err := proto.Unmarshal(state.HardState, &hard); err != nil {
		return CutPosition{}, err
	}
	// A stale follower can carry a newer, already acknowledged entry without
	// its leader's commit notification. Such a suffix disqualifies this cut.
	if replicaID != state.ID || state.Applied == 0 || state.Applied != hard.GetCommit() || state.Applied != state.Last {
		return CutPosition{}, errors.New("Raft replica has no matching committed and applied backup position")
	}
	var metadata raftpb.SnapshotMetadata
	if err := proto.Unmarshal(state.Snapshot, &metadata); err != nil {
		return CutPosition{}, err
	}
	term := metadata.GetTerm()
	if metadata.GetIndex() > state.Applied {
		return CutPosition{}, errors.New("Raft snapshot is ahead of the backup cut")
	}
	if metadata.GetIndex() != state.Applied {
		entryBytes, err := db.Get(entryKey(state.Applied))
		if err != nil {
			return CutPosition{}, err
		}
		var entry raftpb.Entry
		if err := proto.Unmarshal(entryBytes, &entry); err != nil {
			return CutPosition{}, err
		}
		if entry.GetIndex() != state.Applied {
			return CutPosition{}, errors.New("Raft entry does not match the applied backup index")
		}
		term = entry.GetTerm()
	}
	conf := new(raftpb.ConfState)
	if err := proto.Unmarshal(state.ConfState, conf); err != nil {
		return CutPosition{}, err
	}
	if term == 0 || !containsVoter(conf, replicaID) ||
		len(conf.VotersOutgoing) != 0 || len(conf.Learners) != 0 || len(conf.LearnersNext) != 0 {
		return CutPosition{}, errors.New("backup requires a stable voter configuration")
	}
	return CutPosition{Index: state.Applied, Term: term, Conf: conf}, nil
}

func containsVoter(conf *raftpb.ConfState, replicaID uint64) bool {
	for _, voter := range conf.GetVoters() {
		if voter == replicaID {
			return true
		}
	}
	return false
}
