package catalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

const (
	DefaultProtocolVersion uint32 = 1
	maxBuildVersionBytes          = 128
)

var (
	ErrProtocolUnsupported = errors.New("Store capabilities do not support the cluster protocol version")
	ErrProtocolDowngrade   = errors.New("cluster protocol version cannot be downgraded")
)

type protocolState struct {
	ActiveVersion uint32
	Capabilities  map[uint64]*cluster.StoreCapabilities
}

type protocolRecord struct {
	ActiveVersion uint32            `json:"active_version"`
	Capabilities  map[uint64][]byte `json:"capabilities,omitempty"`
}

func ValidCapabilities(cap *cluster.StoreCapabilities) bool {
	return cap != nil &&
		cap.MinProtocolVersion >= DefaultProtocolVersion &&
		cap.MinProtocolVersion <= cap.MaxProtocolVersion &&
		cap.MinStorageFormat >= 1 &&
		cap.MinStorageFormat <= cap.MaxStorageFormat &&
		len(cap.BuildVersion) <= maxBuildVersionBytes
}

func SupportsProtocol(cap *cluster.StoreCapabilities, version uint32) bool {
	return ValidCapabilities(cap) &&
		cap.MinProtocolVersion <= version &&
		version <= cap.MaxProtocolVersion
}

func (p *protocolState) clone() *protocolState {
	if p == nil {
		return &protocolState{
			ActiveVersion: DefaultProtocolVersion,
			Capabilities:  make(map[uint64]*cluster.StoreCapabilities),
		}
	}
	next := &protocolState{
		ActiveVersion: max(DefaultProtocolVersion, p.ActiveVersion),
		Capabilities:  make(map[uint64]*cluster.StoreCapabilities, len(p.Capabilities)),
	}
	for id, cap := range p.Capabilities {
		next.Capabilities[id] = proto.CloneOf(cap)
	}
	return next
}

func marshalProtocolState(p *protocolState) ([]byte, error) {
	rec := protocolRecord{
		ActiveVersion: max(DefaultProtocolVersion, p.ActiveVersion),
	}
	if len(p.Capabilities) > 0 {
		rec.Capabilities = make(map[uint64][]byte, len(p.Capabilities))
		for _, id := range slices.Sorted(maps.Keys(p.Capabilities)) {
			raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(p.Capabilities[id])
			if err != nil {
				return nil, err
			}
			rec.Capabilities[id] = raw
		}
	}
	return json.Marshal(rec)
}

func unmarshalProtocolState(data []byte) (*protocolState, error) {
	var rec protocolRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, err
	}
	if rec.ActiveVersion < DefaultProtocolVersion {
		return nil, ErrInvalid
	}
	p := &protocolState{
		ActiveVersion: rec.ActiveVersion,
		Capabilities:  make(map[uint64]*cluster.StoreCapabilities, len(rec.Capabilities)),
	}
	for id, raw := range rec.Capabilities {
		cap := new(cluster.StoreCapabilities)
		if err := proto.Unmarshal(raw, cap); err != nil {
			return nil, err
		}
		if !ValidCapabilities(cap) {
			return nil, ErrInvalid
		}
		p.Capabilities[id] = cap
	}
	return p, nil
}

func (t *topology) activeProtocolVersion() uint32 {
	if t == nil || t.protocol == nil || t.protocol.ActiveVersion < DefaultProtocolVersion {
		return DefaultProtocolVersion
	}
	return t.protocol.ActiveVersion
}

func (t *topology) storeCapabilities(storeID uint64) *cluster.StoreCapabilities {
	if t == nil || t.protocol == nil {
		return nil
	}
	return t.protocol.Capabilities[storeID]
}

func (t *topology) recordStoreCapabilities(storeID uint64, incoming *cluster.StoreCapabilities) error {
	active := t.activeProtocolVersion()
	if incoming != nil {
		if !ValidCapabilities(incoming) {
			return ErrInvalid
		}
		if !SupportsProtocol(incoming, active) {
			return ErrProtocolUnsupported
		}
		if proto.Equal(t.storeCapabilities(storeID), incoming) {
			return nil
		}
		next := t.protocol.clone()
		next.Capabilities[storeID] = proto.CloneOf(incoming)
		t.protocol = next
		return nil
	}
	if active > DefaultProtocolVersion && !SupportsProtocol(t.storeCapabilities(storeID), active) {
		return ErrProtocolUnsupported
	}
	return nil
}

func (t *topology) upgradeProtocol(req *cluster.UpgradeClusterProtocolRequest) (*cluster.UpgradeClusterProtocolResponse, error) {
	if req == nil || req.TargetProtocolVersion < DefaultProtocolVersion || len(req.ClusterIncarnation) == 0 {
		return nil, ErrInvalid
	}
	if !bytes.Equal(t.incarnation, req.ClusterIncarnation) {
		return nil, ErrIncarnation
	}
	current := t.activeProtocolVersion()
	if req.TargetProtocolVersion < current {
		return nil, ErrProtocolDowngrade
	}
	if len(t.stores) == 0 {
		return nil, ErrProtocolUnsupported
	}
	for id := range t.stores {
		if !SupportsProtocol(t.storeCapabilities(id), req.TargetProtocolVersion) {
			return nil, ErrProtocolUnsupported
		}
	}
	for _, route := range t.routes {
		for _, replica := range route.GetReplicas() {
			storeID := replica.GetStore().GetStoreId()
			if !SupportsProtocol(t.storeCapabilities(storeID), req.TargetProtocolVersion) {
				return nil, ErrProtocolUnsupported
			}
		}
	}
	if req.TargetProtocolVersion > current {
		next := t.protocol.clone()
		next.ActiveVersion = req.TargetProtocolVersion
		t.protocol = next
	}
	return &cluster.UpgradeClusterProtocolResponse{
		ClusterIncarnation:    bytes.Clone(t.incarnation),
		ActiveProtocolVersion: t.activeProtocolVersion(),
	}, nil
}

func (t *topology) validateProtocol() error {
	if t.protocol == nil {
		return nil
	}
	active := t.protocol.ActiveVersion
	if active < DefaultProtocolVersion {
		return ErrInvalid
	}
	for id, cap := range t.protocol.Capabilities {
		if t.stores[id] == nil || !SupportsProtocol(cap, active) {
			return ErrInvalid
		}
	}
	if active > DefaultProtocolVersion {
		for _, route := range t.routes {
			for _, replica := range route.GetReplicas() {
				if !SupportsProtocol(t.protocol.Capabilities[replica.GetStore().GetStoreId()], active) {
					return ErrInvalid
				}
			}
		}
	}
	return nil
}

func UpgradeProtocolCommand(request *cluster.UpgradeClusterProtocolRequest) ([]byte, error) {
	if request == nil {
		return nil, ErrInvalid
	}
	return makeTopologyCommand(protocolCommand, request)
}

func DecodeUpgradeProtocol(raw []byte) (*cluster.UpgradeClusterProtocolResponse, error) {
	return decodeTopologyOutcome(raw, new(cluster.UpgradeClusterProtocolResponse))
}

func (c *Machine) ActiveProtocolVersion() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.topology.activeProtocolVersion()
}

func (c *Machine) Incarnation() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return nil
	}
	return bytes.Clone(c.topology.incarnation)
}

func (c *Machine) StoreCapabilities(storeID uint64) *cluster.StoreCapabilities {
	c.mu.Lock()
	defer c.mu.Unlock()
	return proto.CloneOf(c.topology.storeCapabilities(storeID))
}

// ReconcileState checks store membership and returns its assigned step, whether
// incoming capabilities match persisted state, and the active protocol version.
func (c *Machine) ReconcileState(storeID uint64, incoming *cluster.StoreCapabilities) (step *cluster.TopologyStep, active uint32, needsPersist bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil || c.topology.stores[storeID] == nil {
		return nil, 0, false, ErrStoreNotRegistered
	}
	active = c.topology.activeProtocolVersion()
	if incoming != nil {
		if !ValidCapabilities(incoming) {
			return nil, 0, false, ErrInvalid
		}
		if !SupportsProtocol(incoming, active) {
			return nil, 0, false, ErrProtocolUnsupported
		}
		needsPersist = !proto.Equal(c.topology.storeCapabilities(storeID), incoming)
	} else if active > DefaultProtocolVersion && !SupportsProtocol(c.topology.storeCapabilities(storeID), active) {
		return nil, 0, false, ErrProtocolUnsupported
	}
	return proto.CloneOf(c.topology.assignment(storeID)), active, needsPersist, nil
}

func (c *Machine) ClusterProtocolStatus(incarnation []byte, contact func(uint64) (reachable bool, ageMs uint64)) (*cluster.GetClusterProtocolResponse, error) {
	c.mu.Lock()
	if c.topology == nil {
		c.mu.Unlock()
		return nil, ErrNotFound
	}
	if len(incarnation) > 0 && !bytes.Equal(c.topology.incarnation, incarnation) {
		c.mu.Unlock()
		return nil, ErrIncarnation
	}
	clusterInc := bytes.Clone(c.topology.incarnation)
	active := c.topology.activeProtocolVersion()
	ids := slices.Sorted(maps.Keys(c.topology.stores))
	statuses := make([]*cluster.StoreProtocolStatus, 0, len(ids))
	for _, id := range ids {
		statuses = append(statuses, &cluster.StoreProtocolStatus{
			Store:        proto.CloneOf(c.topology.stores[id]),
			Capabilities: proto.CloneOf(c.topology.storeCapabilities(id)),
		})
	}
	c.mu.Unlock()

	if contact != nil {
		for i, id := range ids {
			reachable, ageMs := contact(id)
			statuses[i].Reachable = reachable
			statuses[i].LastContactAgeMs = ageMs
		}
	}
	return &cluster.GetClusterProtocolResponse{
		ClusterIncarnation:    clusterInc,
		ActiveProtocolVersion: active,
		Stores:                statuses,
	}, nil
}
