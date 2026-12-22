package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

var seedKey = []byte{0, 6}

// Raw family order is also the CreateSorted order. Absorbing a former
// child must replace every family in its frozen parent image.
var splitSeedFamilies = [...]byte{
	topicEventFamily, outboxEventFamily, decidedFamily, groupFamily, producerFamily, indexFamily, intentFamily,
	topicFamily, outboxFamily, reservedFamily,
	primaryFamily, resolvedFamily, priorTopicFamily, priorOutboxFamily,
	versionFamily, workFamily,
}

const (
	MaxSplitSeedBytes = 2 << 30
	splitProofBytes   = 8 + 8 + 1
	stepMarkerBytes   = sha256.Size + 8
)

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
	if len(id.GetChange().GetRequestId()) != 16 ||
		!bytes.Equal(id.GetChange().GetClusterIncarnation(), target.GetClusterIncarnation()) {
		return false
	}
	switch id.GetKind() {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_BOOTSTRAP_CHILD,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_PROMOTE_LEARNER,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_TRANSFER_LEADERSHIP,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REMOVE_VOTER,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_RETIRE_MERGE_SOURCE:
		return true
	default:
		return false
	}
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
	index, rejection, err := decodeStepMarker(data)
	if rejection != 0 {
		return 0, nil
	}
	return index, err
}

func splitWork(step *cluster.TopologyStep) (*cluster.TopologyStep, error) {
	source, child := step.GetSource(), step.GetChild()
	if err := verifySplit(step.GetId(), source, child); err != nil {
		return nil, err
	}
	// Replicas and leader hints do not change which data belongs to either shard.
	return &cluster.TopologyStep{
		Id: step.Id, Source: &cluster.ShardRoute{Target: source.Target, Range: source.Range},
		Assignment: &cluster.TopologyStep_Child{Child: &cluster.ShardRoute{Target: child.Target, Range: child.Range}},
	}, nil
}

type SplitProof struct {
	Command   []byte
	SeedBytes uint64 // Zero for an oversized seed or when replaying a durable outcome.
}

// ProveSplit counts the exact encoded seed outside the apply lock. The
// applied index is a conservative replicated generation for all seed inputs.
func (m *Machine) ProveSplit(ctx context.Context, step *cluster.TopologyStep) (SplitProof, error) {
	return m.proveSplit(ctx, step, MaxSplitSeedBytes)
}

func splitProofCommand(step *cluster.TopologyStep) ([]byte, error) {
	work, err := splitWork(step)
	if err != nil {
		return nil, err
	}
	return command(provedFenceSplit, make([]byte, splitProofBytes), work)
}

// ExpireSplit is proposed in the same drained window as a fence. The
// canonical step hash is identical, so an earlier durable decision wins.
func (m *Machine) ExpireSplit(step *cluster.TopologyStep) ([]byte, error) {
	raw, err := splitProofCommand(step)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	binary.BigEndian.PutUint64(raw[2:], m.state.applied)
	raw[2+16] = 2
	return raw, nil
}

// SplitOutcome reads an exact prior decision without requiring a new write or
// rechecking capacity. In particular a fenced split must report its progress
// even if a voter no longer has room for a seed.
func (m *Machine) SplitOutcome(step *cluster.TopologyStep) (bool, error) {
	raw, err := splitProofCommand(step)
	if err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return false, tarp.ErrClosed
	}
	return m.stepDecision(topologyKey(step.Id), sha256.Sum256(raw[2+splitProofBytes:]))
}

func (m *Machine) proveSplit(ctx context.Context, step *cluster.TopologyStep, limit uint64) (SplitProof, error) {
	raw, err := splitProofCommand(step)
	if err != nil {
		return SplitProof{}, err
	}
	proof, body := raw[2:2+splitProofBytes], raw[2+splitProofBytes:]
	work := new(cluster.TopologyStep)
	if err := unmarshalCommand(body, work); err != nil {
		return SplitProof{}, err
	}
	seed, generation, err := m.pinSplitPlan(ctx, work, sha256.Sum256(body))
	if err != nil {
		return SplitProof{}, err
	}
	result := SplitProof{Command: raw}
	if seed == nil {
		return result, nil // The command returns the durable decision before comparing the proof.
	}
	sink := &seedSink{remaining: limit}
	intents, err := seed.encode(ctx, sink)
	if err != nil && !errors.Is(err, ErrSplitSeedTooLarge) {
		return SplitProof{}, err
	}
	binary.BigEndian.PutUint64(proof, generation)
	binary.BigEndian.PutUint64(proof[8:], intents)
	if errors.Is(err, ErrSplitSeedTooLarge) {
		proof[16] = 1
	} else {
		result.SeedBytes = uint64(limit - sink.remaining)
	}
	return result, nil
}

func (m *Machine) pinSplitPlan(ctx context.Context, work *cluster.TopologyStep, hash [sha256.Size]byte) (*splitSeed, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if m.db == nil {
		return nil, 0, tarp.ErrClosed
	}
	if found, err := m.stepDecision(topologyKey(work.Id), hash); found || err != nil {
		// Return the same command for both durable outcomes. No new scan is needed.
		if errors.Is(err, ErrSplitSeedTooLarge) || errors.Is(err, ErrSplitExpired) {
			err = nil
		}
		return nil, 0, err
	}
	if err := m.checkActiveTarget(work.Source.Target); err != nil {
		return nil, 0, err
	}
	if m.state.rangeGuard {
		return nil, 0, ErrPending
	}
	if !proto.Equal(work.Source.Range, m.bounds) {
		return nil, 0, ErrStaleTarget
	}
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return nil, 0, err
	}
	// The intent count occupies eight bytes regardless of its value. The
	// complete scan supplies that count for the admitted fence.
	seed := &splitSeed{route: work.GetChild(), state: splitState(m.state, 0), snapshot: snapshot}
	return seed, m.state.applied, nil
}

func verifySplit(id *cluster.TopologyStepId, source, child *cluster.ShardRoute) error {
	parentTarget, childTarget := source.GetTarget(), child.GetTarget()
	parentRange, childRange := source.GetRange(), child.GetRange()
	parentStart := parentRange.GetStart()
	if parentStart == nil {
		parentStart = MinPhysicalPosition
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

// WriteSplitSeed exports the deterministic child image without buffering it.
func (m *Machine) WriteSplitSeed(ctx context.Context, child *cluster.ShardRoute, w io.Writer) error {
	seed, err := m.captureSplitSeed(ctx, child)
	if err != nil {
		return err
	}
	_, err = seed.encode(ctx, &seedSink{dst: w, remaining: MaxSplitSeedBytes})
	return err
}

// HasSeedDigest reports whether m's active generation was initialized from the
// exact canonical split-seed SHA-256 digest.
func (m *Machine) HasSeedDigest(digest [sha256.Size]byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return false, tarp.ErrClosed
	}
	previous, err := m.db.Get(seedKey)
	if errors.Is(err, tarp.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return bytes.Equal(previous, digest[:]), nil
}

// SeedSplitChild initializes dst directly from a local Tarp range seek over
// m's fenced upper-half split image without staging an intermediate flat
// snapshot file or sending loopback RPC traffic.
func (m *Machine) SeedSplitChild(
	ctx context.Context,
	child *cluster.ShardRoute,
	dst *Machine,
	pace func(io.Writer) io.Writer,
) (digest [sha256.Size]byte, seedBytes uint64, err error) {
	if dst == nil {
		return digest, 0, ErrInvalid
	}
	seed, err := m.captureSplitSeed(ctx, child)
	if err != nil {
		return digest, 0, err
	}
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, seed.snapshot.Close())
		}
	}()

	dst.mu.Lock()
	if dst.db == nil {
		dst.mu.Unlock()
		return digest, 0, tarp.ErrClosed
	}
	existingSeed, getErr := dst.db.Get(seedKey)
	dst.mu.Unlock()
	if getErr != nil && !errors.Is(getErr, tarp.ErrNotFound) {
		return digest, 0, getErr
	}
	if getErr == nil {
		hasher := sha256.New()
		var out io.Writer = hasher
		if pace != nil {
			out = pace(hasher)
		}
		sink := &seedSink{dst: out, remaining: MaxSplitSeedBytes}
		closed = true
		if _, err := seed.encode(ctx, sink); err != nil {
			return digest, 0, err
		}
		digest = [sha256.Size]byte(hasher.Sum(nil))
		if !bytes.Equal(existingSeed, digest[:]) {
			return digest, 0, fmt.Errorf("%w: child was initialized from another split state", errCorrupt)
		}
		return digest, MaxSplitSeedBytes - sink.remaining, nil
	}

	staged := &PreparedRestore{machine: dst, route: proto.CloneOf(seed.route), index: 0}
	dst.mu.Lock()
	_, checkErr := staged.checkLocked()
	dst.mu.Unlock()
	if checkErr != nil {
		return digest, 0, checkErr
	}

	err = staged.stageSorted(ctx, storageOptions(), func(emit func(key, value []byte) error) (state, bool, error) {
		targetBytes, err := deterministic.Marshal(seed.route.Target)
		if err != nil {
			return state{}, false, err
		}
		rangeBytes, err := deterministic.Marshal(seed.route.Range)
		if err != nil {
			return state{}, false, err
		}
		hasher := sha256.New()
		var out io.Writer = hasher
		if pace != nil {
			out = pace(hasher)
		}
		sink := &seedSink{dst: out, remaining: MaxSplitSeedBytes}
		if _, err := sink.Write(binary.BigEndian.AppendUint64([]byte(snapshotMagic), 0)); err != nil {
			return state{}, false, err
		}
		emitRow := func(key, value []byte) error {
			if err := writeSnapshotRecord(sink, key, value); err != nil {
				return err
			}
			return emit(key, value)
		}
		for _, row := range [...][2][]byte{{targetKey, targetBytes}, {rangeKey, rangeBytes}, {stateKey, seed.state.encode()}} {
			if err := emitRow(row[0], row[1]); err != nil {
				return state{}, false, err
			}
		}
		if b, err := lookup(ctx, seed.snapshot, TopicRegistryKey); err != nil {
			return state{}, false, err
		} else if b != nil {
			if err := emitRow(TopicRegistryKey, b); err != nil {
				return state{}, false, err
			}
		}
		for _, family := range splitSeedFamilies {
			lower := splitSeedBound(family, family, seed.route.Range.Start)
			upper := splitSeedBound(family, family+1, seed.route.Range.End)
			for entry, err := range seed.snapshot.ScanRange(ctx, lower, upper) {
				if err != nil {
					return state{}, false, err
				}
				key, err := physicalRecordKey(entry.Key)
				if err != nil || !Contains(seed.route.Range, key) {
					return state{}, false, errCorrupt
				}
				if err := emitRow(entry.Key, entry.Value); err != nil {
					return state{}, false, err
				}
			}
		}
		if err := ctx.Err(); err != nil {
			return state{}, false, err
		}
		digest = [sha256.Size]byte(hasher.Sum(nil))
		seedBytes = MaxSplitSeedBytes - sink.remaining
		staged.digest = digest
		return seed.state, false, nil
	})
	if err != nil {
		return digest, 0, err
	}
	if err := errors.Join(staged.Publish(), staged.Close()); err != nil {
		return digest, 0, err
	}
	return digest, seedBytes, nil
}

type splitSeed struct {
	route    *cluster.ShardRoute
	state    state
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
	raw, rest, validState := readField(tail)
	frozen := new(cluster.ShardRoute)
	if !valid || !validState || len(rest) != 0 || proto.Unmarshal(config, frozen) != nil {
		return nil, errCorrupt
	}
	next, err := decodeState(raw)
	if err != nil {
		return nil, err
	}
	if next.applied != 0 {
		return nil, fmt.Errorf("%w: split seed state must start at index 0", errCorrupt)
	}
	if !proto.Equal(frozen.Target, child.Target) || !proto.Equal(frozen.Range, child.Range) {
		return nil, ErrStaleTarget
	}
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return nil, err
	}
	return &splitSeed{route: frozen, state: next, snapshot: snapshot}, nil
}

func (s *splitSeed) export(ctx context.Context) ([]byte, error) {
	var data bytes.Buffer
	if _, err := s.encode(ctx, &seedSink{dst: &data, remaining: MaxSplitSeedBytes}); err != nil {
		return nil, err
	}
	return data.Bytes(), nil
}

type seedSink struct {
	dst       io.Writer
	remaining uint64
}

func (s *seedSink) Write(raw []byte) (int, error) {
	if uint64(len(raw)) > s.remaining {
		return 0, ErrSplitSeedTooLarge
	}
	s.remaining -= uint64(len(raw))
	if s.dst == nil {
		return len(raw), nil
	}
	return s.dst.Write(raw)
}

func (s *splitSeed) encode(ctx context.Context, w io.Writer) (uint64, error) {
	defer s.snapshot.Close()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	targetBytes, err := deterministic.Marshal(s.route.Target)
	if err != nil {
		return 0, err
	}
	rangeBytes, err := deterministic.Marshal(s.route.Range)
	if err != nil {
		return 0, err
	}
	if _, err := w.Write(binary.BigEndian.AppendUint64([]byte(snapshotMagic), 0)); err != nil {
		return 0, err
	}
	for _, row := range [...][2][]byte{{targetKey, targetBytes}, {rangeKey, rangeBytes}, {stateKey, s.state.encode()}} {
		if err := writeSnapshotRecord(w, row[0], row[1]); err != nil {
			return 0, err
		}
	}
	var intents uint64
	if b, err := lookup(ctx, s.snapshot, TopicRegistryKey); err != nil {
		return 0, err
	} else if b != nil {
		if err := writeSnapshotRecord(w, TopicRegistryKey, b); err != nil {
			return 0, err
		}
	}
	// Visit families in encoded-key order to preserve the split seed bytes.
	for _, family := range splitSeedFamilies {
		lower := splitSeedBound(family, family, s.route.Range.Start)
		upper := splitSeedBound(family, family+1, s.route.Range.End)
		for entry, err := range s.snapshot.ScanRange(ctx, lower, upper) {
			if err != nil {
				return 0, err
			}
			key, err := physicalRecordKey(entry.Key)
			if err != nil || !Contains(s.route.Range, key) {
				return 0, errCorrupt
			}
			if err := writeSnapshotRecord(w, entry.Key, entry.Value); err != nil {
				return 0, err
			}
			if family == intentFamily {
				intents++
			}
		}
	}
	return intents, ctx.Err()
}

func splitSeedBound(family, unbounded byte, address []byte) []byte {
	if address == nil {
		return []byte{unbounded}
	}
	if family == indexFamily || family == intentFamily || family == topicFamily || family == outboxFamily || family == reservedFamily {
		return append([]byte{family}, address...)
	}
	// Omit the delimiter and timestamp so the bound precedes every version
	// of the address, including when the address is a bare Keyspace prefix.
	ks, key, _ := SplitPhysicalPosition(address)
	encoded := orderedKey(family, ks, key)
	return encoded[:len(encoded)-2]
}

func splitOrderedRecordKey(record []byte) ([]byte, []byte, error) {
	if len(record) < 6 {
		return nil, nil, errCorrupt
	}
	sep := bytes.IndexByte(record[1:], 0)
	if sep < MinKeyspaceBytes || sep > MaxKeyspaceBytes || !ValidKeyspaceBytes(record[1:1+sep]) {
		return nil, nil, errCorrupt
	}
	address := bytes.Clone(record[1 : 1+sep+1])
	encoded := record[1+sep+1:]
	for len(encoded) != 0 {
		current := encoded[0]
		encoded = encoded[1:]
		if current == 0 {
			if len(encoded) == 0 {
				return nil, nil, errCorrupt
			}
			switch encoded[0] {
			case 0:
				if ValidPhysicalPosition(address) && len(address) > sep+1 {
					return address, encoded[1:], nil
				}
				return nil, nil, errCorrupt
			case 0xff:
				encoded = encoded[1:]
			default:
				return nil, nil, errCorrupt
			}
		}
		address = append(address, current)
	}
	return nil, nil, errCorrupt
}

func physicalRecordKey(record []byte) ([]byte, error) {
	if len(record) < 4 {
		return nil, errCorrupt
	}
	switch record[0] {
	case indexFamily, intentFamily, topicFamily, outboxFamily, reservedFamily:
		if _, key, ok := SplitPhysicalPosition(record[1:]); ok && len(key) > 0 {
			return record[1:], nil
		}
	case topicEventFamily, producerFamily, versionFamily, decidedFamily, workFamily, resolvedFamily, priorTopicFamily, priorOutboxFamily:
		address, suffix, err := splitOrderedRecordKey(record)
		if err == nil && len(suffix) == 8 && (record[0] != producerFamily || binary.BigEndian.Uint64(suffix) != 0) {
			return address, nil
		}
	case groupFamily, outboxEventFamily:
		address, suffix, err := splitOrderedRecordKey(record)
		if err == nil && ((record[0] == groupFamily && len(suffix) == 12 && binary.BigEndian.Uint32(suffix) < maxGroups && binary.BigEndian.Uint64(suffix[4:]) != 0) ||
			(record[0] == outboxEventFamily && len(suffix) == 16 && binary.BigEndian.Uint64(suffix) != 0)) {
			return address, nil
		}
	case primaryFamily:
		address, suffix, err := splitOrderedRecordKey(record)
		if err == nil && (len(suffix) == 8 ||
			(len(suffix) == onePhasePrimarySuffixBytes && suffix[0] == onePhasePrimarySuffixTag)) {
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
	if !validStep(id, expected) ||
		id.GetKind() < cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER ||
		id.GetKind() > cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REMOVE_VOTER ||
		validateTarget(expected) != nil || validateTarget(target) != nil ||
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
	var generation, intents uint64
	var rejection byte
	switch kind {
	case provedFenceMerge, stageMergeChunk, commitMergeAbsorb:
		return m.applyMergeTopology(batch, next, kind, raw)
	case provedFenceSplit:
		if len(raw) < splitProofBytes || raw[16] > 2 {
			return nil, errCorrupt
		}
		generation, intents, rejection = binary.BigEndian.Uint64(raw), binary.BigEndian.Uint64(raw[8:]), raw[16]
		raw = raw[splitProofBytes:]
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
	default:
		return nil, errCorrupt
	}
	hash := sha256.Sum256(raw)
	markerKey := topologyKey(id)
	if found, err := m.stepDecision(markerKey, hash); found || err != nil {
		return nil, err
	}
	if err := m.checkActiveTarget(expected.Target); err != nil {
		return nil, err
	}
	if !proto.Equal(expected.Range, m.bounds) || (kind == provedFenceSplit && generation != m.state.applied) {
		return nil, ErrStaleTarget
	}
	marker := binary.BigEndian.AppendUint64(hash[:], next.applied)
	if rejection != 0 {
		batch.Put(markerKey, append(marker, rejection))
		return nil, durableFailure{splitRejection(rejection)}
	}
	if child != nil {
		if err := freezeUpper(batch, next, child, intents); err != nil {
			return nil, err
		}
	}
	if err := putRoute(batch, change); err != nil {
		return nil, err
	}
	batch.Put(markerKey, marker)
	return change, nil
}

func splitRejection(reason byte) error {
	switch reason {
	case 1:
		return ErrSplitSeedTooLarge
	case 2:
		return ErrSplitExpired
	case 3:
		return ErrMergeQuiesceExpired
	default:
		return nil
	}
}

func decodeStepMarker(record []byte) (index uint64, rejection byte, err error) {
	switch {
	case len(record) == stepMarkerBytes:
	case len(record) == stepMarkerBytes+1 && splitRejection(record[stepMarkerBytes]) != nil:
		rejection = record[stepMarkerBytes]
	default:
		return 0, 0, errCorrupt
	}
	return binary.BigEndian.Uint64(record[sha256.Size:stepMarkerBytes]), rejection, nil
}

func (m *Machine) stepDecision(key []byte, hash [sha256.Size]byte) (bool, error) {
	record, err := m.db.Get(key)
	if errors.Is(err, tarp.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, rejection, err := decodeStepMarker(record)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(record[:sha256.Size], hash[:]) {
		return false, ErrInvalid
	}
	return true, splitRejection(rejection)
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

func splitState(s state, intents uint64) state {
	s.applied, s.lastOutcome, s.intents = 0, nil, intents
	return s
}

func freezeUpper(batch *tarp.WriteBatch, next *state, child *cluster.ShardRoute, count uint64) error {
	if next.rangeGuard {
		return ErrPending
	}
	if next.intents < count {
		return errCorrupt
	}
	seedState := splitState(*next, count)
	next.intents -= count
	encoded, err := deterministic.Marshal(child)
	if err != nil {
		return err
	}
	record := appendField(appendField([]byte{1}, encoded), seedState.encode())
	batch.Put(checkpointKey(child.Target.ShardId), record)
	return nil
}
