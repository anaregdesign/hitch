package catalog

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

const maxTopologyCommand = 128 << 10

var topologyErrors = []error{
	nil, ErrInvalid, ErrIncarnation, ErrAlreadyExists, ErrNotFound,
	ErrStoreNotRegistered, ErrBusy, ErrStale, ErrUnauthorized, ErrExhausted,
	ErrAutomaticDisabled, ErrAutomaticBudget, ErrAutomaticCooldown,
	ErrProtocolUnsupported, ErrProtocolDowngrade, ErrBackupPinExpired,
}

// BootstrapTopology installs the provisioned data map before any metadata Raft
// operation. Reopening an existing incarnation retains its applied map.
func (c *Machine) BootstrapTopology(incarnation []byte, routes []*cluster.ShardRoute, stores []*cluster.StoreEndpoint) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(incarnation) == 0 || len(incarnation) > 128 {
		return ErrInvalid
	}
	if c.topology != nil {
		if !bytes.Equal(c.topology.incarnation, incarnation) {
			return ErrIncarnation
		}
		return nil
	}
	if c.applied != 0 {
		return errors.New("cannot bootstrap topology after applying catalog entries")
	}
	t := newTopology(incarnation)
	for _, store := range stores {
		if err := t.register(proto.CloneOf(store)); err != nil {
			return err
		}
	}
	for _, original := range routes {
		route := proto.CloneOf(original)
		id := route.GetTarget().GetShardId()
		if id <= 1 || t.routes[id] != nil {
			return ErrInvalid
		}
		route.LeaderReplicaId = 0
		t.shardIDs = max(t.shardIDs, id)
		for _, replica := range route.Replicas {
			t.replicaIDs = max(t.replicaIDs, replica.GetReplicaId())
		}
		t.routes[id] = route
	}
	if err := t.validate(); err != nil {
		return err
	}
	return c.persist(c.applied, c.timestampHighWater, c.command, c.outcome, t, false)
}

// Lookup returns the active shard covering this physical position.
func (c *Machine) Lookup(physical []byte) *cluster.ShardRoute {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lookup(physical)
}

// TryLookup reads a local applied route without waiting for catalog apply.
// The result is a routing hint and can lag the current catalog.
func (c *Machine) TryLookup(physical []byte) *cluster.ShardRoute {
	if !c.mu.TryLock() {
		return nil
	}
	defer c.mu.Unlock()
	return c.lookup(physical)
}

func (c *Machine) lookup(physical []byte) *cluster.ShardRoute {
	if c.topology == nil || !validPhysicalKey(physical) {
		return nil
	}
	return proto.CloneOf(c.topology.lookup(physical))
}

func (c *Machine) Route(shardID uint64) *cluster.ShardRoute {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return nil
	}
	return proto.CloneOf(c.topology.routes[shardID])
}

func (c *Machine) Routes() []*cluster.ShardRoute {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return nil
	}
	routes := make([]*cluster.ShardRoute, 0, len(c.topology.ordered))
	for _, route := range c.topology.ordered {
		routes = append(routes, proto.CloneOf(route))
	}
	return routes
}

func (c *Machine) Store(storeID uint64) *cluster.StoreEndpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return nil
	}
	return proto.CloneOf(c.topology.stores[storeID])
}

func (c *Machine) Stores() []*cluster.StoreEndpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return nil
	}
	stores := make([]*cluster.StoreEndpoint, 0, len(c.topology.stores))
	for _, id := range slices.Sorted(maps.Keys(c.topology.stores)) {
		stores = append(stores, proto.CloneOf(c.topology.stores[id]))
	}
	return stores
}

func (c *Machine) Operation(id *cluster.TopologyChangeId) (*cluster.TopologyChange, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	op, err := c.operation(id)
	if err != nil {
		return nil, err
	}
	return proto.CloneOf(op.status), nil
}

// Step reports the stored phase even when a split has already been published.
func (c *Machine) Step(id *cluster.TopologyChangeId) (*cluster.TopologyStep, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	op, err := c.operation(id)
	if err != nil {
		return nil, err
	}
	return proto.CloneOf(op.step), nil
}

// SeedRetained reports if any live child replica still needs a split seed.
func (c *Machine) SeedRetained(id *cluster.TopologyChangeId) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	op, err := c.operation(id)
	if err != nil {
		return false, err
	}
	return op.step != nil && ((op.status.State == inProgress && op.step.Id.Kind == fenceParent) || op.outstanding()), nil
}

func (c *Machine) operation(id *cluster.TopologyChangeId) (*operation, error) {
	if c.topology == nil {
		return nil, ErrNotFound
	}
	key, err := c.topology.changeKey(id)
	if err != nil {
		return nil, err
	}
	if op := c.topology.operations[key]; op != nil {
		return op, nil
	}
	return nil, ErrNotFound
}

func (c *Machine) Assigned(storeID uint64) (*cluster.TopologyStep, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil || c.topology.stores[storeID] == nil {
		return nil, ErrStoreNotRegistered
	}
	return proto.CloneOf(c.topology.assignment(storeID)), nil
}

func SubmitCommand(request *cluster.SubmitTopologyChangeRequest) ([]byte, error) {
	if request == nil {
		return nil, ErrInvalid
	}
	return makeTopologyCommand(submitCommand, request)
}

func DecodeSubmit(raw []byte) (*cluster.SubmitTopologyChangeResponse, error) {
	return decodeTopologyOutcome(raw, new(cluster.SubmitTopologyChangeResponse))
}

func ReconcileCommand(request *cluster.ReconcileStoreRequest) ([]byte, error) {
	if request.GetCapabilities() == nil {
		return nil, ErrInvalid
	}
	return makeTopologyCommand(reconcileCommand, request)
}

func DecodeReconcile(raw []byte) (*cluster.ReconcileStoreResponse, error) {
	return decodeTopologyOutcome(raw, new(cluster.ReconcileStoreResponse))
}

func makeTopologyCommand(kind byte, request proto.Message) ([]byte, error) {
	if proto.Size(request) >= maxTopologyCommand {
		return nil, ErrInvalid
	}
	return proto.MarshalOptions{Deterministic: true}.MarshalAppend([]byte{kind}, request)
}

func topologyOutcome(response proto.Message, err error) ([]byte, error) {
	if err != nil {
		for code, known := range topologyErrors[1:] {
			if errors.Is(err, known) {
				return []byte{byte(code + 1)}, nil
			}
		}
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.MarshalAppend([]byte{0}, response)
}

func decodeTopologyOutcome[T proto.Message](raw []byte, result T) (T, error) {
	var zero T
	if len(raw) == 0 || int(raw[0]) >= len(topologyErrors) {
		return zero, errors.New("invalid catalog outcome")
	}
	if err := topologyErrors[raw[0]]; err != nil {
		return zero, err
	}
	if err := proto.Unmarshal(raw[1:], result); err != nil {
		return zero, fmt.Errorf("invalid catalog response: %w", err)
	}
	return result, nil
}
