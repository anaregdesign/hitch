package catalog

import (
	"encoding/json"
	"errors"
	"maps"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

type PhaseFloor struct {
	Through   uint64 `json:"through"`
	Certified uint64 `json:"certified"`
}

type phaseGeneration struct {
	Epoch      uint64
	Membership uint64
}

type phaseSeal struct {
	PhaseFloor
	Acks map[uint64]phaseGeneration `json:"acks,omitempty"`
}

type PhaseRequest struct {
	Store         uint64
	Target        *cluster.ShardTarget
	Through       uint64
	HasMaxThrough bool   `json:"has_max_through,omitempty"`
	MaxThrough    uint64 `json:"max_through,omitempty"`
}

func PhaseCommand(request PhaseRequest) ([]byte, error) {
	raw, err := json.Marshal(request)
	return append([]byte{phaseCommand}, raw...), err
}

func (c *Machine) TimestampHighWater() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.timestampHighWater
}

func (c *Machine) PhaseFloor() PhaseFloor {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil || c.topology.phase == nil {
		return PhaseFloor{}
	}
	return c.topology.phase.PhaseFloor
}

func DecodePhaseFloor(raw []byte) (PhaseFloor, error) {
	var floor PhaseFloor
	err := decodeControlOutcome(raw, &floor)
	return floor, err
}

func generation(target *cluster.ShardTarget) phaseGeneration {
	return phaseGeneration{target.GetRangeEpoch(), target.GetMembershipVersion()}
}

func (t *topology) advancePhase(request PhaseRequest, highWater uint64) (*topology, PhaseFloor, error) {
	if t.stores[request.Store] == nil {
		return t, PhaseFloor{}, ErrStoreNotRegistered
	}
	var old phaseSeal
	if t.phase != nil {
		old = *t.phase
	}
	if request.Target == nil {
		if request.Through != 0 {
			return t, PhaseFloor{}, ErrInvalid
		}
		cut := highWater
		if request.HasMaxThrough && request.MaxThrough < cut {
			cut = request.MaxThrough
		}
		if old.Certified != old.Through || cut <= old.Through {
			return t, old.PhaseFloor, nil
		}
		// Every timestamp already issued is <= cut, and every future
		// allocation is strictly above cut.
		next := *t
		next.phase = &phaseSeal{PhaseFloor: PhaseFloor{Through: cut, Certified: old.Certified}}
		return &next, next.phase.PhaseFloor, nil
	}
	route, err := t.checkedRoute(request.Target)
	if err != nil {
		return t, PhaseFloor{}, err
	}
	voter := replicaByStore(route, request.Store)
	if voter == nil || voter.Learner {
		return t, PhaseFloor{}, ErrUnauthorized
	}
	if request.Through == 0 || request.Through != old.Through {
		return t, PhaseFloor{}, ErrStale
	}
	if old.Certified == old.Through || old.Acks[request.Target.ShardId] == generation(request.Target) {
		return t, old.PhaseFloor, nil
	}
	seal := old
	seal.Acks = maps.Clone(old.Acks)
	if seal.Acks == nil {
		seal.Acks = make(map[uint64]phaseGeneration)
	}
	seal.Acks[request.Target.ShardId] = generation(request.Target)
	if len(seal.Acks) == len(t.routes) {
		all := true
		for id, route := range t.routes {
			if seal.Acks[id] != generation(route.Target) {
				all = false
				break
			}
		}
		if all {
			seal.Certified, seal.Acks = seal.Through, nil
		}
	}
	next := *t
	next.phase = &seal
	return &next, seal.PhaseFloor, nil
}

func (t *topology) validatePhase(highWater uint64) error {
	if t.phase == nil {
		return nil
	}
	p := t.phase
	if p.Through == 0 || p.Through > highWater || p.Certified > p.Through || (p.Certified == p.Through && len(p.Acks) != 0) {
		return errors.New("invalid durable Catalog transaction floor")
	}
	for id, ack := range p.Acks {
		route := t.routes[id]
		if route == nil || ack.Epoch == 0 || ack.Membership == 0 ||
			ack.Epoch > route.Target.RangeEpoch || ack.Membership > route.Target.MembershipVersion {
			return errors.New("invalid durable Catalog transaction floor acknowledgement")
		}
	}
	return nil
}
