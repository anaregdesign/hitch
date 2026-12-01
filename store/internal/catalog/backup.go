package catalog

import (
	"bytes"
	"context"
	"errors"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

// BackupState reports the applied topology and oracle state at a stopped Store.
type BackupState struct {
	Index       uint64
	Timestamp   uint64
	Incarnation []byte
	Routes      []*cluster.ShardRoute
	Snapshot    []byte
}

func ReadBackup(ctx context.Context, directory string) (_ BackupState, err error) {
	db, err := tarp.OpenExisting(ctx, directory, tarp.Options{})
	if err != nil {
		return BackupState{}, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	raw, err := db.Get(formatKey)
	if err != nil {
		return BackupState{}, err
	}
	if !bytes.HasPrefix(raw, format) {
		return BackupState{}, errors.New("unsupported catalog format at backup cut")
	}
	clock := &Clock{db: db}
	if err := clock.load(raw[len(format):], true); err != nil {
		return BackupState{}, err
	}
	if clock.topology == nil || clock.applied == 0 {
		return BackupState{}, errors.New("catalog is not initialized at backup cut")
	}
	for _, op := range clock.topology.operations {
		if op.status.State == inProgress || (op.step != nil && op.outstanding()) {
			return BackupState{}, errors.New("catalog still has unfinished topology work")
		}
	}
	state := BackupState{
		Index: clock.applied, Timestamp: clock.value, Incarnation: bytes.Clone(clock.topology.incarnation),
	}
	for _, route := range clock.topology.ordered {
		state.Routes = append(state.Routes, proto.CloneOf(route))
	}
	state.Snapshot, err = clock.Snapshot(clock.applied)
	return state, err
}

// BootstrapTimestamp seeds a fresh catalog Raft group above the backup cut.
// Index and election state start over in the new incarnation.
func (c *Clock) BootstrapTimestamp(floor uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applied != 0 || c.topology == nil || (c.value != 0 && c.value != floor) {
		return errors.New("timestamp floor requires a fresh catalog")
	}
	return c.persist(0, floor, 0, nil, c.topology, false)
}
