package mvcc

import (
	"crypto/sha256"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

// SnapshotFenced is a hint for choosing a quorum read barrier over a new
// Raft entry. The actual pin always verifies the fence again under lock.
func (m *Machine) SnapshotFenced(ts uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return ts != 0 && m.state.readFence >= ts
}

// PinSnapshotRead rechecks the current owner, the historical floor and the
// replicated fence under the apply lock. Multiple concurrent requests can
// use the same cut. No request replaces another request's capture slot.
func (m *Machine) PinSnapshotRead(ts uint64, req proto.Message) (*ReadPin, error) {
	command, err := ReadFenceCommand(ts, req)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	switch q := req.(type) {
	case *cluster.GetRequest:
		err = m.checkGet(q)
	case *cluster.BatchGetRequest:
		err = m.checkBatchGet(q)
	case *cluster.ScanRequest:
		err = m.checkScan(q)
	default:
		return nil, ErrInvalid
	}
	if err != nil {
		return nil, err
	}
	if ts < m.state.readFloor {
		return nil, ErrReadTooOld
	}
	if ts > m.state.readFence {
		return nil, ErrStaleTarget
	}
	m.readMu.Lock()
	defer m.readMu.Unlock()
	if len(m.readPins)+len(m.currentPins) >= maxReadPins {
		return nil, ErrTooLarge
	}
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return nil, err
	}
	p := &ReadPin{m: m, timestamp: ts, hash: sha256.Sum256(command), snapshot: snapshot}
	if m.currentPins == nil {
		m.currentPins = make(map[*ReadPin]struct{})
	}
	m.currentPins[p] = struct{}{}
	return p, nil
}
