package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash"
	"math"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

var (
	mergeSourceKey = []byte{0, 7}
	mergeStageKey  = []byte{0, 8}

	mergeExportFamilies = [...]byte{
		topicEventFamily, outboxEventFamily, decidedFamily, groupFamily, producerFamily,
		indexFamily,
		topicFamily, outboxFamily,
		primaryFamily,
		resolvedFamily, priorTopicFamily, priorOutboxFamily,
		versionFamily,
	}
)

const (
	mergeProofBytes     = 8 + 1
	maxMergeBatchBytes  = 2 << 20
	defaultMergeBatchSz = 1 << 20
)

type mergeSourceRecord struct {
	StepRaw []byte `json:"step"`
}

type mergeStageRecord struct {
	ChangeID   []byte `json:"change_id"`
	HeaderRaw  []byte `json:"header"`
	EntryCount uint64 `json:"entry_count"`
	LastKey    []byte `json:"last_key,omitempty"`
	HashState  []byte `json:"hash_state"`
}

func verifyMergeAssignment(
	id *cluster.TopologyStepId,
	expectedKind cluster.TopologyStepKind,
	source *cluster.ShardRoute,
	merge *cluster.MergeAssignment,
) error {
	left, right, merged := merge.GetLeftTarget(), merge.GetRightSource(), merge.GetMergedRoute()
	if !validStep(id, source.GetTarget()) || id.GetKind() != expectedKind ||
		validateTarget(source.GetTarget()) != nil || validateRange(source.GetRange()) != nil ||
		validateTarget(left.GetTarget()) != nil || validateRange(left.GetRange()) != nil ||
		validateTarget(right.GetTarget()) != nil || validateRange(right.GetRange()) != nil ||
		validateTarget(merged.GetTarget()) != nil || validateRange(merged.GetRange()) != nil {
		return ErrInvalid
	}
	if left.Target.ShardId == right.Target.ShardId ||
		!bytes.Equal(left.Target.ClusterIncarnation, right.Target.ClusterIncarnation) ||
		!bytes.Equal(left.Target.ClusterIncarnation, merged.Target.ClusterIncarnation) ||
		len(left.Range.End) == 0 || !bytes.Equal(left.Range.End, right.Range.Start) ||
		!bytes.Equal(merged.Range.Start, left.Range.Start) || !bytes.Equal(merged.Range.End, right.Range.End) {
		return ErrInvalid
	}
	expectedMergedEpoch := max(left.Target.RangeEpoch, right.Target.RangeEpoch)
	if expectedMergedEpoch == math.MaxUint64 ||
		merged.Target.ShardId != left.Target.ShardId ||
		merged.Target.RangeEpoch != expectedMergedEpoch+1 ||
		merged.Target.MembershipVersion != left.Target.MembershipVersion {
		return ErrInvalid
	}
	switch expectedKind {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE:
		if source.Target.RangeEpoch == math.MaxUint64 || !sameGroup(source.Target, right.Target) ||
			right.Target.RangeEpoch != source.Target.RangeEpoch+1 ||
			right.Target.MembershipVersion != source.Target.MembershipVersion ||
			!proto.Equal(source.Range, right.Range) {
			return ErrInvalid
		}
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE:
		if !proto.Equal(source.Target, left.Target) || !proto.Equal(source.Range, left.Range) {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}

// MergeOutcome reports whether a merge step (FENCE_MERGE_SOURCE or
// ABSORB_MERGE_SOURCE) already has a durable outcome.
func (m *Machine) MergeOutcome(step *cluster.TopologyStep) (bool, error) {
	if step == nil {
		return false, ErrInvalid
	}
	expectedKind := step.GetId().GetKind()
	if err := verifyMergeAssignment(step.GetId(), expectedKind, step.GetSource(), step.GetMerge()); err != nil {
		return false, err
	}
	raw, err := deterministic.Marshal(step)
	if err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return false, tarp.ErrClosed
	}
	if !sameGroup(step.Source.Target, m.target) {
		if !bytes.Equal(step.Source.Target.ClusterIncarnation, m.target.ClusterIncarnation) {
			return false, ErrIncarnation
		}
		return false, ErrStaleTarget
	}
	return m.stepDecision(topologyKey(step.Id), sha256.Sum256(raw))
}

func familyBounds(family byte, bounds *cluster.PhysicalKeyRange) ([]byte, []byte) {
	var start, end []byte
	if bounds != nil {
		start, end = bounds.Start, bounds.End
	}
	return splitSeedBound(family, family, start), splitSeedBound(family, family+1, end)
}

func (m *Machine) hasOpenIntentsOrWork(ctx context.Context, bounds *cluster.PhysicalKeyRange) (bool, error) {
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return false, err
	}
	defer snapshot.Close()
	for _, family := range [...]byte{intentFamily, workFamily} {
		lower, upper := familyBounds(family, bounds)
		for _, err := range snapshot.KeysRange(ctx, lower, upper) {
			if err != nil {
				return false, err
			}
			return true, nil
		}
	}
	return false, nil
}

// ProveMergeFence checks inside a paused proposal window that the right-hand
// merge source shard has zero open intents and zero pending recovery work,
// returning the deterministic provedFenceMerge command bound to m.state.applied.
func (m *Machine) ProveMergeFence(ctx context.Context, step *cluster.TopologyStep) ([]byte, error) {
	if err := verifyMergeAssignment(
		step.GetId(),
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE,
		step.GetSource(),
		step.GetMerge(),
	); err != nil {
		return nil, err
	}
	raw, err := command(provedFenceMerge, make([]byte, mergeProofBytes), step)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(raw[2+mergeProofBytes:])

	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if found, err := m.stepDecision(topologyKey(step.Id), hash); found || err != nil {
		if errors.Is(err, ErrMergeQuiesceExpired) {
			err = nil
		}
		return raw, err
	}
	if err := m.checkActiveTarget(step.Source.Target); err != nil {
		return nil, err
	}
	if !proto.Equal(step.Source.Range, m.bounds) {
		return nil, ErrStaleTarget
	}
	if m.state.intents != 0 {
		return nil, ErrMergeNotQuiesced
	}
	busy, err := m.hasOpenIntentsOrWork(ctx, m.bounds)
	if err != nil {
		return nil, err
	}
	if busy {
		return nil, ErrMergeNotQuiesced
	}
	binary.BigEndian.PutUint64(raw[2:], m.state.applied)
	raw[2+8] = 0
	return raw, nil
}

// ExpireMergeQuiesce durably aborts an unfenced merge source when its quiesce
// window expires before fencing. Once fenced, merge is irreversible.
func (m *Machine) ExpireMergeQuiesce(step *cluster.TopologyStep) ([]byte, error) {
	if err := verifyMergeAssignment(
		step.GetId(),
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE,
		step.GetSource(),
		step.GetMerge(),
	); err != nil {
		return nil, err
	}
	extra := make([]byte, mergeProofBytes)
	extra[8] = 3
	return command(provedFenceMerge, extra, step)
}

// ExportMergeSource streams the sealed MVCC versions, 1PC and 2PC terminal
// receipts, and watermarks of a fenced right-hand merge source shard.
func (m *Machine) ExportMergeSource(
	ctx context.Context,
	req *cluster.ExportMergeSourceRequest,
	emit func(*cluster.ExportMergeSourceResponse) error,
) error {
	if validateTarget(req.GetSourceTarget()) != nil || validateTarget(req.GetLeftTarget()) != nil {
		return ErrInvalid
	}
	maxBytes := int(req.GetMaxChunkBytes())
	if maxBytes <= 0 || maxBytes > maxMergeBatchBytes {
		maxBytes = defaultMergeBatchSz
	}

	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return tarp.ErrClosed
	}
	if err := checkTarget(req.SourceTarget, m.target); err != nil {
		m.mu.Unlock()
		return err
	}
	if !m.state.mergeFenced {
		m.mu.Unlock()
		return ErrStaleTarget
	}
	rawSource, err := m.db.Get(mergeSourceKey)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	var saved mergeSourceRecord
	savedStep := new(cluster.TopologyStep)
	if json.Unmarshal(rawSource, &saved) != nil || proto.Unmarshal(saved.StepRaw, savedStep) != nil {
		m.mu.Unlock()
		return errCorrupt
	}
	if !proto.Equal(savedStep.GetMerge().GetLeftTarget().GetTarget(), req.LeftTarget) {
		m.mu.Unlock()
		return ErrStaleTarget
	}
	applied := m.state
	route := &cluster.ShardRoute{Target: proto.CloneOf(m.target), Range: proto.CloneOf(m.bounds)}
	snapshot, err := m.persistedSnapshot()
	m.mu.Unlock()
	if err != nil {
		return err
	}
	defer snapshot.Close()

	for _, family := range [...]byte{intentFamily, workFamily} {
		lower, upper := familyBounds(family, route.Range)
		for _, err := range snapshot.KeysRange(ctx, lower, upper) {
			if err != nil {
				return err
			}
			return ErrMergeNotQuiesced
		}
	}

	header := &cluster.MergeSourceHeader{
		SourceRoute:    route,
		AppliedIndex:   applied.applied,
		PhaseFloor:     applied.phaseFloor,
		ReadFence:      applied.readFence,
		HighWaterTs:    applied.lastCommit,
		ReadFloor:      applied.readFloor,
		ReplayTime:     applied.replayTime,
		RetiredThrough: applied.retiredThrough,
	}
	sum := sha256.New()
	if err := digestMergeHeader(sum, header); err != nil {
		return err
	}
	if err := emit(&cluster.ExportMergeSourceResponse{
		Frame: &cluster.ExportMergeSourceResponse_Header{Header: header},
	}); err != nil {
		return err
	}

	var entries []*cluster.MergeSourceEntry
	var batchBytes int
	var count uint64
	flush := func() error {
		if len(entries) == 0 {
			return nil
		}
		err := emit(&cluster.ExportMergeSourceResponse{
			Frame: &cluster.ExportMergeSourceResponse_Batch{
				Batch: &cluster.MergeSourceBatch{Entries: entries},
			},
		})
		entries = nil
		batchBytes = 0
		return err
	}

	for _, family := range mergeExportFamilies {
		lower, upper := familyBounds(family, route.Range)
		for entry, err := range snapshot.ScanRange(ctx, lower, upper) {
			if err != nil {
				return err
			}
			address, err := physicalRecordKey(entry.Key)
			if err != nil || !Contains(route.Range, address) {
				return errCorrupt
			}
			item := &cluster.MergeSourceEntry{
				StorageKey: bytes.Clone(entry.Key),
				Value:      bytes.Clone(entry.Value),
			}
			digestMergeEntry(sum, item.StorageKey, item.Value)
			count++
			entryBytes := len(item.StorageKey) + len(item.Value) + 16
			if len(entries) > 0 && batchBytes+entryBytes > maxBytes {
				if err := flush(); err != nil {
					return err
				}
			}
			entries = append(entries, item)
			batchBytes += entryBytes
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return emit(&cluster.ExportMergeSourceResponse{
		Frame: &cluster.ExportMergeSourceResponse_Complete{
			Complete: &cluster.MergeSourceComplete{
				EntryCount:    count,
				PayloadSha256: sum.Sum(nil),
			},
		},
	})
}

func digestMergeHeader(h hash.Hash, header *cluster.MergeSourceHeader) error {
	rawRoute, err := deterministic.Marshal(header.GetSourceRoute())
	if err != nil {
		return err
	}
	digestField(h, rawRoute)
	var nums [56]byte
	binary.BigEndian.PutUint64(nums[0:8], header.GetAppliedIndex())
	binary.BigEndian.PutUint64(nums[8:16], header.GetPhaseFloor())
	binary.BigEndian.PutUint64(nums[16:24], header.GetReadFence())
	binary.BigEndian.PutUint64(nums[24:32], header.GetHighWaterTs())
	binary.BigEndian.PutUint64(nums[32:40], header.GetReadFloor())
	binary.BigEndian.PutUint64(nums[40:48], header.GetReplayTime())
	binary.BigEndian.PutUint64(nums[48:56], header.GetRetiredThrough())
	_, _ = h.Write(nums[:])
	return nil
}

func digestMergeEntry(h hash.Hash, key, value []byte) {
	digestField(h, key)
	digestField(h, value)
}

// StageMergeChunkCommand encodes one bounded batch of sealed right-hand merge
// records for ordered Raft staging on the left-hand target shard.
func StageMergeChunkCommand(
	step *cluster.TopologyStep,
	header *cluster.MergeSourceHeader,
	startEntry uint64,
	entries []*cluster.MergeSourceEntry,
) ([]byte, error) {
	if err := verifyMergeAssignment(
		step.GetId(),
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE,
		step.GetSource(),
		step.GetMerge(),
	); err != nil {
		return nil, err
	}
	if (startEntry == 0) != (header != nil) {
		return nil, ErrInvalid
	}
	stepRaw, err := deterministic.Marshal(step)
	if err != nil {
		return nil, err
	}
	var headerRaw []byte
	if header != nil {
		if !proto.Equal(header.GetSourceRoute().GetTarget(), step.GetMerge().GetRightSource().GetTarget()) ||
			!proto.Equal(header.GetSourceRoute().GetRange(), step.GetMerge().GetRightSource().GetRange()) {
			return nil, ErrInvalid
		}
		headerRaw, err = deterministic.Marshal(header)
		if err != nil {
			return nil, err
		}
	}
	extra := appendField(appendField(binary.BigEndian.AppendUint64(nil, startEntry), stepRaw), headerRaw)
	return command(stageMergeChunk, extra, &cluster.MergeSourceBatch{Entries: entries})
}

// CommitMergeAbsorbCommand finalizes staged merge absorption on the left-hand
// shard after verifying entry_count and payload_sha256, expanding its physical
// key range and advancing its epoch and watermarks monotonically.
func CommitMergeAbsorbCommand(step *cluster.TopologyStep, complete *cluster.MergeSourceComplete) ([]byte, error) {
	if err := verifyMergeAssignment(
		step.GetId(),
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE,
		step.GetSource(),
		step.GetMerge(),
	); err != nil {
		return nil, err
	}
	if complete == nil || len(complete.GetPayloadSha256()) != sha256.Size {
		return nil, ErrInvalid
	}
	completeRaw, err := deterministic.Marshal(complete)
	if err != nil {
		return nil, err
	}
	return command(commitMergeAbsorb, appendField(nil, completeRaw), step)
}

func (m *Machine) applyMergeTopology(batch *tarp.WriteBatch, next *state, kind byte, raw []byte) (*cluster.ShardRoute, error) {
	switch kind {
	case provedFenceMerge:
		return m.applyProvedFenceMerge(batch, next, raw)
	case stageMergeChunk:
		return nil, m.applyStageMergeChunk(batch, raw)
	case commitMergeAbsorb:
		return m.applyCommitMergeAbsorb(batch, next, raw)
	default:
		return nil, errCorrupt
	}
}

func (m *Machine) applyProvedFenceMerge(batch *tarp.WriteBatch, next *state, raw []byte) (*cluster.ShardRoute, error) {
	if len(raw) < mergeProofBytes || (raw[8] != 0 && raw[8] != 3) {
		return nil, errCorrupt
	}
	generation, rejection := binary.BigEndian.Uint64(raw[:8]), raw[8]
	stepBytes := raw[mergeProofBytes:]
	step := new(cluster.TopologyStep)
	if err := unmarshalCommand(stepBytes, step); err != nil {
		return nil, err
	}
	if err := verifyMergeAssignment(
		step.GetId(),
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE,
		step.GetSource(),
		step.GetMerge(),
	); err != nil {
		return nil, err
	}
	hash := sha256.Sum256(stepBytes)
	markerKey := topologyKey(step.Id)
	if found, err := m.stepDecision(markerKey, hash); found || err != nil {
		return nil, err
	}
	if err := m.checkActiveTarget(step.Source.Target); err != nil {
		return nil, err
	}
	if !proto.Equal(step.Source.Range, m.bounds) {
		return nil, ErrStaleTarget
	}
	marker := binary.BigEndian.AppendUint64(hash[:], next.applied)
	if rejection != 0 {
		batch.Put(markerKey, append(marker, rejection))
		return nil, durableFailure{splitRejection(rejection)}
	}
	if generation != m.state.applied {
		return nil, ErrStaleTarget
	}
	if m.state.intents != 0 {
		return nil, ErrMergeNotQuiesced
	}
	busy, err := m.hasOpenIntentsOrWork(context.Background(), m.bounds)
	if err != nil {
		return nil, err
	}
	if busy {
		return nil, ErrMergeNotQuiesced
	}

	fenced := proto.CloneOf(step.GetMerge().GetRightSource())
	sourcePayload, err := json.Marshal(mergeSourceRecord{StepRaw: bytes.Clone(stepBytes)})
	if err != nil {
		return nil, err
	}
	if err := putRoute(batch, fenced); err != nil {
		return nil, err
	}
	next.mergeFenced = true
	batch.Put(mergeSourceKey, sourcePayload)
	batch.Put(markerKey, marker)
	return fenced, nil
}

func validMergeFamily(family byte) bool {
	for _, allowed := range mergeExportFamilies {
		if family == allowed {
			return true
		}
	}
	return false
}

// The left parent can retain a frozen split seed even on the first
// absorb. Replace it completely, including rows that were retired, rolled
// back or pruned on the child. Keep each cleanup command bounded and
// invalidate any prior incomplete stage before reserving another page.
const mergeClearRows = 4096
const mergeClearBytes = 512 << 10

func (m *Machine) clearRightRange(batch *tarp.WriteBatch, bounds *cluster.PhysicalKeyRange) error {
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	var rows, keyBytes int
	// The current source cannot have open intents or recovery work,
	// but the frozen seed can contain both plus their reservations.
	for _, family := range splitSeedFamilies {
		lower, upper := familyBounds(family, bounds)
		for key, err := range snapshot.KeysRange(context.Background(), lower, upper) {
			if err != nil {
				return err
			}
			keyBytes += len(key) + 64
			if rows == mergeClearRows || keyBytes > mergeClearBytes {
				return durableFailure{ErrMergeClearing}
			}
			rows++
			batch.Delete(key)
		}
	}
	return nil
}

func (m *Machine) applyStageMergeChunk(batch *tarp.WriteBatch, raw []byte) error {
	if len(raw) < 8 {
		return errCorrupt
	}
	startEntry := binary.BigEndian.Uint64(raw[:8])
	stepRaw, tail, ok := readField(raw[8:])
	headerRaw, payload, nextOK := readField(tail)
	if !ok || !nextOK {
		return errCorrupt
	}
	step := new(cluster.TopologyStep)
	chunk := new(cluster.MergeSourceBatch)
	if err := errors.Join(unmarshalCommand(stepRaw, step), unmarshalCommand(payload, chunk)); err != nil {
		return err
	}
	if err := verifyMergeAssignment(
		step.GetId(),
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE,
		step.GetSource(),
		step.GetMerge(),
	); err != nil {
		return err
	}
	hash := sha256.Sum256(stepRaw)
	if found, err := m.stepDecision(topologyKey(step.Id), hash); found || err != nil {
		return err
	}
	if err := m.checkActiveTarget(step.Source.Target); err != nil {
		return err
	}
	if !proto.Equal(step.Source.Range, m.bounds) {
		return ErrStaleTarget
	}

	rightRange := step.GetMerge().GetRightSource().GetRange()
	var staged mergeStageRecord
	sum := sha256.New()
	if startEntry == 0 {
		if len(headerRaw) == 0 {
			return ErrInvalid
		}
		header := new(cluster.MergeSourceHeader)
		if err := unmarshalCommand(headerRaw, header); err != nil {
			return err
		}
		if !proto.Equal(header.GetSourceRoute().GetTarget(), step.GetMerge().GetRightSource().GetTarget()) ||
			!proto.Equal(header.GetSourceRoute().GetRange(), rightRange) {
			return ErrMergeMismatch
		}
		batch.Delete(mergeStageKey)
		batch.Delete(checkpointKey(step.GetMerge().GetRightSource().GetTarget().GetShardId()))
		if err := m.clearRightRange(batch, rightRange); err != nil {
			return err
		}
		if err := digestMergeHeader(sum, header); err != nil {
			return err
		}
		staged = mergeStageRecord{
			ChangeID:  bytes.Clone(step.Id.Change.RequestId),
			HeaderRaw: bytes.Clone(headerRaw),
		}
	} else {
		if len(headerRaw) != 0 {
			return ErrInvalid
		}
		existingRaw, err := m.db.Get(mergeStageKey)
		if errors.Is(err, tarp.ErrNotFound) {
			return ErrMergeMismatch
		}
		if err != nil {
			return err
		}
		if err := json.Unmarshal(existingRaw, &staged); err != nil {
			return errCorrupt
		}
		if !bytes.Equal(staged.ChangeID, step.Id.Change.RequestId) || staged.EntryCount != startEntry {
			return ErrMergeMismatch
		}
		if err := sum.(encoding.BinaryUnmarshaler).UnmarshalBinary(staged.HashState); err != nil {
			return errCorrupt
		}
	}

	lastKey := staged.LastKey
	for _, entry := range chunk.GetEntries() {
		if len(entry.StorageKey) == 0 || !validMergeFamily(entry.StorageKey[0]) {
			return ErrInvalid
		}
		if len(lastKey) != 0 && bytes.Compare(lastKey, entry.StorageKey) >= 0 {
			return ErrInvalid
		}
		address, err := physicalRecordKey(entry.StorageKey)
		if err != nil || !Contains(rightRange, address) {
			return ErrWrongShard
		}
		digestMergeEntry(sum, entry.StorageKey, entry.Value)
		batch.Put(entry.StorageKey, entry.Value)
		lastKey = entry.StorageKey
		staged.EntryCount++
	}
	hashState, err := sum.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return err
	}
	staged.LastKey = bytes.Clone(lastKey)
	staged.HashState = hashState
	encoded, err := json.Marshal(staged)
	if err != nil {
		return err
	}
	batch.Put(mergeStageKey, encoded)
	return nil
}

func (m *Machine) applyCommitMergeAbsorb(batch *tarp.WriteBatch, next *state, raw []byte) (*cluster.ShardRoute, error) {
	completeRaw, stepRaw, ok := readField(raw)
	if !ok {
		return nil, errCorrupt
	}
	complete := new(cluster.MergeSourceComplete)
	step := new(cluster.TopologyStep)
	if err := errors.Join(unmarshalCommand(completeRaw, complete), unmarshalCommand(stepRaw, step)); err != nil {
		return nil, err
	}
	if err := verifyMergeAssignment(
		step.GetId(),
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE,
		step.GetSource(),
		step.GetMerge(),
	); err != nil {
		return nil, err
	}
	if len(complete.GetPayloadSha256()) != sha256.Size {
		return nil, ErrInvalid
	}
	hash := sha256.Sum256(stepRaw)
	markerKey := topologyKey(step.Id)
	if found, err := m.stepDecision(markerKey, hash); found || err != nil {
		return nil, err
	}
	if err := m.checkActiveTarget(step.Source.Target); err != nil {
		return nil, err
	}
	if !proto.Equal(step.Source.Range, m.bounds) {
		return nil, ErrStaleTarget
	}

	stagedRaw, err := m.db.Get(mergeStageKey)
	if errors.Is(err, tarp.ErrNotFound) {
		return nil, ErrMergeMismatch
	}
	if err != nil {
		return nil, err
	}
	var staged mergeStageRecord
	if err := json.Unmarshal(stagedRaw, &staged); err != nil {
		return nil, errCorrupt
	}
	header := new(cluster.MergeSourceHeader)
	if err := proto.Unmarshal(staged.HeaderRaw, header); err != nil {
		return nil, errCorrupt
	}
	sum := sha256.New()
	if err := sum.(encoding.BinaryUnmarshaler).UnmarshalBinary(staged.HashState); err != nil {
		return nil, errCorrupt
	}
	if !bytes.Equal(staged.ChangeID, step.Id.Change.RequestId) ||
		staged.EntryCount != complete.GetEntryCount() ||
		!bytes.Equal(sum.Sum(nil), complete.GetPayloadSha256()) {
		return nil, ErrMergeMismatch
	}

	merged := proto.CloneOf(step.GetMerge().GetMergedRoute())
	next.phaseFloor = max(next.phaseFloor, header.GetPhaseFloor())
	if header.GetRetiredThrough() > header.GetPhaseFloor() {
		return nil, errCorrupt
	}
	next.retiredThrough = max(next.retiredThrough, header.GetRetiredThrough())
	next.replayTime = max(next.replayTime, header.GetReplayTime())
	next.readFence = max(next.readFence, header.GetReadFence())
	next.lastCommit = max(next.lastCommit, header.GetHighWaterTs())
	next.readFloor = max(next.readFloor, header.GetReadFloor())
	next.readFence = max(next.readFence, next.readFloor)

	if err := putRoute(batch, merged); err != nil {
		return nil, err
	}
	batch.Delete(mergeStageKey)
	batch.Put(markerKey, binary.BigEndian.AppendUint64(hash[:], next.applied))
	return merged, nil
}
