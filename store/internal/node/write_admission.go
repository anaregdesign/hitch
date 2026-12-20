package node

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

var (
	errPersistenceBacklog = errors.New("persistence backlog, dispatch not admitted")
	errDiskReserve        = errors.New("disk reserve, dispatch not admitted")
)

// Sample volume headroom at most 100 ms or 64 MiB of projected work apart.
// Keep charges across samples until the corresponding RPC is finished.
// Only new foreground operations compete for this budget.
type writeAdmission struct {
	mu            sync.Mutex
	sampled       time.Time
	credit        uint64
	spent         uint64
	inflight      uint64
	diskRejected  atomic.Uint64
	queueRejected [mvcc.PressureLimit]atomic.Uint64
}

func (a *writeAdmission) reserve(now time.Time, dir string, reserve, charge uint64, space func(string) (uint64, error)) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sampled.IsZero() || now.Sub(a.sampled) >= 100*time.Millisecond || a.spent >= 64<<20 {
		free, err := space(dir)
		a.sampled, a.credit, a.spent = now, 0, 0
		if err == nil && free >= reserve && free-reserve >= a.inflight {
			a.credit = free - reserve - a.inflight
		}
	}
	if charge > a.credit {
		a.diskRejected.Add(1)
		return false
	}
	a.credit -= charge
	a.spent += charge
	a.inflight += charge
	return true
}

func (a *writeAdmission) finish(charge uint64) {
	a.mu.Lock()
	a.inflight -= charge
	a.mu.Unlock()
}

func (a *writeAdmission) checkBacklog(debt mvcc.PersistenceDebt) error {
	reasons := debt.Pressure()
	if reasons == 0 {
		return nil
	}
	a.queueRejected[reasons].Add(1)
	return connect.NewError(connect.CodeResourceExhausted, errPersistenceBacklog)
}

func (n *Node) admitWrite(m *mvcc.Machine, size int) (func(), error) {
	if err := n.admission.checkBacklog(m.PersistenceDebt()); err != nil {
		return nil, err
	}
	// Estimate local journal and materialized bytes plus fixed metadata.
	// Replication and other users of this volume can still consume space.
	charge := 2*uint64(size) + 4096
	reserve := uint64(defaultMinFreeBytes)
	if o := n.operations; o != nil && o.options.MinFreeBytes != 0 {
		reserve = o.options.MinFreeBytes
	}
	if !n.admission.reserve(time.Now(), n.cfg.DataDir, reserve, charge, filesystemFree) {
		return nil, connect.NewError(connect.CodeResourceExhausted, errDiskReserve)
	}
	return func() { n.admission.finish(charge) }, nil
}
