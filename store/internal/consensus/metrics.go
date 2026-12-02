package consensus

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
