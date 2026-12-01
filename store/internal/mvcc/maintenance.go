package mvcc

import (
	"context"

	"github.com/anaregdesign/tarp"
)

type MaintenanceStats struct {
	Generation string
	Storage    tarp.Stats
	Intents    uint64
}

func (m *Machine) MaintenanceStats() MaintenanceStats {
	m.mu.Lock()
	db, generation, intents := m.db, m.generation, m.state.intents
	m.mu.Unlock()
	if db == nil {
		return MaintenanceStats{}
	}
	return MaintenanceStats{Generation: generation, Storage: db.Stats(), Intents: intents}
}

// CompactKeyOrder uses Tarp's concurrent checkpoint path. Holding the
// state-machine lock only to capture the handle lets Raft apply while Tarp
// copies the checkpoint. Restore or close can invalidate a captured handle.
func (m *Machine) CompactKeyOrder(ctx context.Context) (tarp.CompactResult, error) {
	m.mu.Lock()
	db := m.db
	m.mu.Unlock()
	if db == nil {
		return tarp.CompactResult{}, tarp.ErrClosed
	}
	return db.Compact(ctx, tarp.WithKeyOrder())
}
