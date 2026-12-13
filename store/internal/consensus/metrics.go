package consensus

import "time"

// ProposalTimings decomposes a completed local Raft proposal into bounded phases:
//   - Queue: caller submission until RawNode.Propose admission;
//   - Quorum: RawNode.Propose until Ready.CommittedEntries surfaces the quorum-committed,
//     locally stabilized entry on the RawNode loop;
//   - PostQuorumPersist: Ready.CommittedEntries surfacing until applyCh dispatch
//     (captures appendCh queueing and post-quorum journal persistence when coupled);
//   - Commit: Quorum + PostQuorumPersist (total accepted-to-applyCh duration);
//   - Apply: applyCh dispatch until state-machine batch completion;
//   - ApplySync: elapsed time inside ApplyBatch / Apply, including state persistence.
type ProposalTimings struct {
	Queue             time.Duration
	Quorum            time.Duration
	PostQuorumPersist time.Duration
	Commit            time.Duration
	Apply             time.Duration
	ApplySync         time.Duration
}

// JournalWriteKind classifies Raft journal persistence attempts on leaders and followers.
type JournalWriteKind uint8

const (
	JournalWriteEntries JournalWriteKind = iota
	JournalWriteHardStateMustSync
	JournalWriteHardStateCommitOnly
	JournalWriteConfState
	JournalWriteApplied
	JournalWriteSnapshot
	JournalWriteCompact
)

// StoreWALTrigger identifies why a shared StoreJournal batch exited coalescing and synced.
type StoreWALTrigger uint8

const (
	StoreWALTriggerImmediate StoreWALTrigger = iota
	StoreWALTriggerUrgent
	StoreWALTriggerTarget
	StoreWALTriggerTimer
)

// StoreWALRequestSample records the additive queue, coalesce, and sync phases for one StoreJournal request.
type StoreWALRequestSample struct {
	Batchable bool
	Queue     time.Duration
	Coalesce  time.Duration
	Sync      time.Duration
}

// StoreWALBatchSample summarizes one durable batch Apply in StoreJournal.
type StoreWALBatchSample struct {
	Trigger  StoreWALTrigger
	Requests []StoreWALRequestSample
	Sync     time.Duration
	OK       bool
}

// StoreWALObserver receives one sample per StoreJournal batch Apply.
type StoreWALObserver func(StoreWALBatchSample)

// OperationalState reports atomic indicators without waiting on the replica's
// event loop. Leadership counters count transitions observed on this replica.
type OperationalState struct {
	Leader             uint64
	Committed          uint64
	Applied            uint64
	Elections          uint64
	LeaderLosses       uint64
	MaxReplicaLag      uint64
	SnapshotInProgress bool
}

func (g *Replica) OperationalState() OperationalState {
	return OperationalState{
		Leader: g.Leader(), Committed: g.committed.Load(), Applied: g.Applied(),
		Elections: g.elections.Load(), LeaderLosses: g.leaderLosses.Load(),
		MaxReplicaLag: g.replicaLag.Load(), SnapshotInProgress: g.snapshotting.Load(),
	}
}
