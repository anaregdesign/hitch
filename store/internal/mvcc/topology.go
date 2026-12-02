package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

var seedKey = []byte{0, 6}

func (m *Machine) Route() *cluster.ShardRoute {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &cluster.ShardRoute{Target: proto.CloneOf(m.target), Range: proto.CloneOf(m.bounds)}
}

func (m *Machine) Target() *cluster.ShardTarget      { return m.Route().Target }
func (m *Machine) Bounds() *cluster.PhysicalKeyRange { return m.Route().Range }

func sameGroup(left, right *cluster.ShardTarget) bool {
	return left.GetShardId() == right.GetShardId() &&
		bytes.Equal(left.GetClusterIncarnation(), right.GetClusterIncarnation())
}

func validStep(id *cluster.TopologyStepId, target *cluster.ShardTarget) bool {
	return id.GetKind() > cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_UNSPECIFIED &&
		id.GetKind() <= cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REMOVE_VOTER &&
		len(id.GetChange().GetRequestId()) == 16 &&
		bytes.Equal(id.GetChange().GetClusterIncarnation(), target.GetClusterIncarnation())
}

func topologyKey(id *cluster.TopologyStepId) []byte {
	return append([]byte{0, 4, byte(id.Kind)}, id.Change.RequestId...)
}

func checkpointKey(child uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{0, 5}, child)
}

func (m *Machine) StepApplied(id *cluster.TopologyStepId) (bool, error) {
	index, err := m.StepIndex(id)
	return index != 0, err
}

// StepIndex returns the durable index at which topology effects were applied.
func (m *Machine) StepIndex(id *cluster.TopologyStepId) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !validStep(id, m.target) {
		return 0, ErrInvalid
	}
	if m.db == nil {
		return 0, tarp.ErrClosed
	}
	data, err := m.db.Get(topologyKey(id))
	if errors.Is(err, tarp.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(data) != sha256.Size+8 {
		return 0, errCorrupt
	}
	return binary.BigEndian.Uint64(data[sha256.Size:]), nil
}

func FenceSplitCommand(step *cluster.TopologyStep) ([]byte, error) {
	source, child := step.GetSource(), step.GetChild()
	if err := verifySplit(step.GetId(), source, child); err != nil {
		return nil, err
	}
	// Replicas and leader hints do not change which data belongs to either shard.
	work := &cluster.TopologyStep{
		Id: step.Id, Source: &cluster.ShardRoute{Target: source.Target, Range: source.Range},
		Assignment: &cluster.TopologyStep_Child{Child: &cluster.ShardRoute{Target: child.Target, Range: child.Range}},
	}
	return command(fenceSplit, nil, work)
}

func verifySplit(id *cluster.TopologyStepId, source, child *cluster.ShardRoute) error {
	parentTarget, childTarget := source.GetTarget(), child.GetTarget()
	parentRange, childRange := source.GetRange(), child.GetRange()
	parentStart := parentRange.GetStart()
	if parentStart == nil {
		parentStart = PhysicalPosition(1, nil)
	}
	if validateTarget(parentTarget) != nil || validateTarget(childTarget) != nil ||
		validateRange(parentRange) != nil || validateRange(childRange) != nil ||
		!validStep(id, parentTarget) || id.Kind != cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT ||
		parentTarget.ShardId == childTarget.ShardId || parentTarget.RangeEpoch == math.MaxUint64 ||
		childTarget.RangeEpoch != 1 || childTarget.MembershipVersion != 1 ||
		!bytes.Equal(parentTarget.ClusterIncarnation, childTarget.ClusterIncarnation) ||
		childRange.Start == nil || !Contains(parentRange, childRange.Start) ||
		bytes.Compare(childRange.Start, parentStart) <= 0 || !bytes.Equal(childRange.End, parentRange.End) {
		return ErrInvalid
	}
	return nil
}

// SplitSeed reproduces the same exact genesis image even after the parent has
// advanced. The fence made records in this range immutable on the parent.
func (m *Machine) SplitSeed(ctx context.Context, child *cluster.ShardRoute) ([]byte, error) {
	seed, err := m.captureSplitSeed(ctx, child)
	if err != nil {
		return nil, err
	}
	return seed.export(ctx)
}

type splitSeed struct {
	route    *cluster.ShardRoute
	state    []byte
	snapshot *tarp.Snapshot
}

func (m *Machine) captureSplitSeed(ctx context.Context, child *cluster.ShardRoute) (*splitSeed, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if validateTarget(child.GetTarget()) != nil || validateRange(child.GetRange()) != nil {
		return nil, ErrInvalid
	}
	record, err := m.db.GetContext(ctx, checkpointKey(child.GetTarget().GetShardId()))
	if errors.Is(err, tarp.ErrNotFound) {
		return nil, ErrStaleTarget // The local parent has not applied the fence.
	}
	if err != nil {
		return nil, err
	}
	if len(record) == 0 || record[0] != 1 {
		return nil, errCorrupt
	}
	config, tail, valid := readField(record[1:])
	state, rest, validState := readField(tail)
	frozen := new(cluster.ShardRoute)
	if !valid || !validState || len(rest) != 0 || proto.Unmarshal(config, frozen) != nil {
		return nil, errCorrupt
	}
	if !proto.Equal(frozen.Target, child.Target) || !proto.Equal(frozen.Range, child.Range) {
		return nil, ErrStaleTarget
	}
	snapshot, err := m.db.Snapshot()
	if err != nil {
		return nil, err
	}
	return &splitSeed{route: frozen, state: state, snapshot: snapshot}, nil
}

func (s *splitSeed) export(ctx context.Context) ([]byte, error) {
	defer s.snapshot.Close()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	targetBytes, err := deterministic.Marshal(s.route.Target)
	if err != nil {
		return nil, err
	}
	rangeBytes, err := deterministic.Marshal(s.route.Range)
	if err != nil {
		return nil, err
	}
	result := binary.BigEndian.AppendUint64([]byte(snapshotMagic), 0)
	result = appendField(appendField(result, targetKey), targetBytes)
	result = appendField(appendField(result, rangeKey), rangeBytes)
	result = appendField(appendField(result, stateKey), s.state)
	// Visit families in encoded-key order to preserve the split seed bytes.
	for _, family := range [...]byte{decidedFamily, indexFamily, intentFamily, primaryFamily, resolvedFamily, versionFamily, workFamily} {
		lower := splitSeedBound(family, family, s.route.Range.Start)
		upper := splitSeedBound(family, family+1, s.route.Range.End)
		for entry, err := range s.snapshot.ScanRange(ctx, lower, upper) {
			if err != nil {
				return nil, err
			}
			key, err := physicalRecordKey(entry.Key)
			if err != nil || !Contains(s.route.Range, key) {
				return nil, errCorrupt
			}
			result = appendField(appendField(result, entry.Key), entry.Value)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func splitSeedBound(family, unbounded byte, address []byte) []byte {
	if address == nil {
		return []byte{unbounded}
	}
	if family == indexFamily || family == intentFamily {
		return append([]byte{family}, address...)
	}
	// Omit the delimiter and timestamp so the bound precedes every version
	// of the address, including when the address is a bare Keyspace prefix.
	encoded := orderedKey(family, binary.BigEndian.Uint32(address), address[4:])
	return encoded[:len(encoded)-2]
}

func physicalRecordKey(record []byte) ([]byte, error) {
	if len(record) < 6 {
		return nil, errCorrupt
	}
	switch record[0] {
	case indexFamily, intentFamily:
		if ValidPhysicalPosition(record[1:]) {
			return record[1:], nil
		}
	case versionFamily, primaryFamily, decidedFamily, workFamily, resolvedFamily:
		if len(record) < 16 || record[len(record)-10] != 0 || record[len(record)-9] != 0 {
			break
		}
		address := bytes.Clone(record[1:5])
		encoded := record[5 : len(record)-10]
		for len(encoded) != 0 {
			current := encoded[0]
			encoded = encoded[1:]
			if current == 0 {
				if len(encoded) == 0 || encoded[0] != 0xff {
					return nil, errCorrupt
				}
				encoded = encoded[1:]
			}
			address = append(address, current)
		}
		if ValidPhysicalPosition(address) && len(address) > 4 {
			return address, nil
		}
	}
	return nil, errCorrupt
}

func SetTargetCommand(expected, target *cluster.ShardTarget, id *cluster.TopologyStepId) ([]byte, error) {
	if err := verifyTargetChange(id, expected, target); err != nil {
		return nil, err
	}
	encoded, err := deterministic.Marshal(expected)
	if err != nil {
		return nil, err
	}
	marker, err := deterministic.Marshal(id)
	if err != nil {
		return nil, err
	}
	return command(setTarget, appendField(appendField(nil, marker), encoded), target)
}

func verifyTargetChange(id *cluster.TopologyStepId, expected, target *cluster.ShardTarget) error {
	if !validStep(id, expected) || validateTarget(expected) != nil || validateTarget(target) != nil ||
		!sameGroup(expected, target) || expected.RangeEpoch != target.RangeEpoch ||
		target.MembershipVersion <= expected.MembershipVersion {
		return ErrInvalid
	}
	return nil
}

func (m *Machine) applyTopology(batch *tarp.WriteBatch, next *state, kind byte, raw []byte) (*cluster.ShardRoute, error) {
	var id *cluster.TopologyStepId
	var expected, change *cluster.ShardRoute
	var child *cluster.ShardRoute
	switch kind {
	case fenceSplit:
		step := new(cluster.TopologyStep)
		if err := unmarshalCommand(raw, step); err != nil {
			return nil, err
		}
		id, expected, child = step.GetId(), step.GetSource(), step.GetChild()
		if err := verifySplit(id, expected, child); err != nil {
			return nil, err
		}
		change = proto.CloneOf(expected)
		change.Target.RangeEpoch++
		change.Range.End = bytes.Clone(child.Range.Start)
	case setTarget:
		marker, tail, ok := readField(raw)
		previous, updated, nextOK := readField(tail)
		if !ok || !nextOK {
			return nil, errCorrupt
		}
		id = new(cluster.TopologyStepId)
		expected = &cluster.ShardRoute{Target: new(cluster.ShardTarget), Range: m.bounds}
		change = &cluster.ShardRoute{Target: new(cluster.ShardTarget), Range: m.bounds}
		if err := errors.Join(unmarshalCommand(marker, id), unmarshalCommand(previous, expected.Target),
			unmarshalCommand(updated, change.Target)); err != nil {
			return nil, err
		}
		if err := verifyTargetChange(id, expected.Target, change.Target); err != nil {
			return nil, err
		}
	}
	hash := sha256.Sum256(raw)
	markerKey := topologyKey(id)
	record, err := m.db.Get(markerKey)
	switch {
	case err == nil:
		if len(record) != sha256.Size+8 || !bytes.Equal(record[:sha256.Size], hash[:]) {
			return nil, ErrInvalid
		}
		return nil, nil
	case !errors.Is(err, tarp.ErrNotFound):
		return nil, err
	}
	if err := checkTarget(expected.Target, m.target); err != nil {
		return nil, err
	}
	if !proto.Equal(expected.Range, m.bounds) {
		return nil, ErrStaleTarget
	}
	if child != nil {
		if err := m.freezeUpper(batch, next, child); err != nil {
			return nil, err
		}
	}
	if err := putRoute(batch, change); err != nil {
		return nil, err
	}
	batch.Put(markerKey, binary.BigEndian.AppendUint64(hash[:], next.applied))
	return change, nil
}

func putRoute(batch *tarp.WriteBatch, route *cluster.ShardRoute) error {
	target, err := deterministic.Marshal(route.Target)
	if err != nil {
		return err
	}
	bounds, err := deterministic.Marshal(route.Range)
	if err != nil {
		return err
	}
	batch.Put(targetKey, target)
	batch.Put(rangeKey, bounds)
	return nil
}

func (m *Machine) freezeUpper(batch *tarp.WriteBatch, next *state, child *cluster.ShardRoute) error {
	ctx := context.Background()
	lower := append([]byte{intentFamily}, child.Range.Start...)
	upper := []byte{intentFamily + 1}
	if child.Range.End != nil {
		upper = append([]byte{intentFamily}, child.Range.End...)
	}
	var count uint64
	for _, err := range m.db.KeysRange(ctx, lower, upper) {
		if err != nil {
			return err
		}
		count++
	}
	if next.intents < count {
		return errCorrupt
	}
	seedState := *next
	seedState.applied, seedState.lastOutcome, seedState.intents = 0, nil, count
	next.intents -= count
	encoded, err := deterministic.Marshal(child)
	if err != nil {
		return err
	}
	record := appendField(appendField([]byte{1}, encoded), seedState.encode())
	batch.Put(checkpointKey(child.Target.ShardId), record)
	return nil
}
