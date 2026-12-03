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
	machine := &Machine{db: db}
	if err := machine.load(raw[len(format):], true); err != nil {
		return BackupState{}, err
	}
	if err := settledTopology(ctx, machine.topology, machine.applied); err != nil {
		return BackupState{}, err
	}
	state := BackupState{
		Index: machine.applied, Timestamp: machine.timestampHighWater, Incarnation: bytes.Clone(machine.topology.incarnation),
	}
	for _, route := range machine.topology.ordered {
		state.Routes = append(state.Routes, proto.CloneOf(route))
	}
	state.Snapshot, err = machine.Snapshot(machine.applied)
	return state, err
}

func settledTopology(ctx context.Context, topology *topology, applied uint64) error {
	if topology == nil || applied == 0 {
		return errors.New("catalog is not initialized")
	}
	for _, op := range topology.operations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if op.status.State == inProgress || (op.step != nil && op.outstanding()) {
			return errors.New("catalog still has unfinished topology work")
		}
	}
	return nil
}

// InspectionRoutes returns the complete map from one immutable catalog state.
func (c *Machine) InspectionRoutes(ctx context.Context, maxBytes int) ([]byte, []*cluster.ShardRoute, error) {
	c.mu.Lock()
	topology, applied := c.topology, c.applied
	c.mu.Unlock()
	if err := settledTopology(ctx, topology, applied); err != nil {
		return nil, nil, err
	}
	var routes []*cluster.ShardRoute
	for _, route := range topology.ordered {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		maxBytes -= proto.Size(route)
		if maxBytes < 0 {
			return nil, nil, errors.New("catalog range map exceeds inspection limit")
		}
		copy := proto.CloneOf(route)
		copy.LeaderReplicaId = 0
		routes = append(routes, copy)
	}
	return bytes.Clone(topology.incarnation), routes, nil
}

// BootstrapTimestamp seeds a fresh catalog Raft group above the backup cut.
// Index and election state start over in the new incarnation.
func (c *Machine) BootstrapTimestamp(floor uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applied != 0 || c.topology == nil || (c.timestampHighWater != 0 && c.timestampHighWater != floor) {
		return errors.New("timestamp floor requires a fresh catalog")
	}
	next := *c.topology
	if floor != 0 {
		next.phase = &phaseSeal{PhaseFloor: PhaseFloor{Through: floor, Certified: floor}}
	}
	return c.persist(0, floor, 0, nil, &next, false)
}
