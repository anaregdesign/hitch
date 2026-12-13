package catalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

const (
	MaxAutomaticInputs = 16
	maxAutomaticPolicy = 48 << 10
	maxMoveReservation = 128 << 10
)

var (
	ErrAutomaticDisabled = errors.New("automatic topology admission is disabled")
	ErrAutomaticBudget   = errors.New("automatic topology admission budget exhausted")
	ErrAutomaticCooldown = errors.New("automatic split target is in cooldown or has an oversized seed rejection")
)

type AutomaticLimits struct {
	Operations     int    `json:"max_retained_operations"`
	OperationBytes uint64 `json:"max_operation_bytes"`
	Shards         int    `json:"max_shards"`
	Active         int    `json:"max_active"`
	PerStore       int    `json:"max_active_per_store"`
	CooldownSecs   int64  `json:"cooldown_seconds"`
	FenceSecs      int64  `json:"pre_fence_timeout_seconds"`
}

func (l AutomaticLimits) valid() bool {
	return min(l.Operations, l.Shards, l.Active, l.PerStore) > 0 &&
		l.OperationBytes > 0 && l.OperationBytes < MaxSnapshotBytes &&
		l.CooldownSecs > 0 && l.CooldownSecs <= math.MaxInt32 &&
		l.FenceSecs > 0 && l.FenceSecs <= math.MaxInt32
}

// The Store owns the workload model and its wire format. Catalog serializes
// the bounded measurements with policy changes, not with timestamp allocation.
type AutomaticEvidence struct {
	Target *cluster.ShardTarget `json:"target"`
	Body   json.RawMessage      `json:"evidence"`
}

type AutomaticPolicy struct {
	Revision     uint64              `json:"revision"`
	Enabled      bool                `json:"enabled"`
	Limits       AutomaticLimits     `json:"limits"`
	Model        json.RawMessage     `json:"policy"`
	Evidence     []AutomaticEvidence `json:"evidence"`
	Destinations []uint64            `json:"destination_stores,omitempty"`
}

func (p *AutomaticPolicy) Measurement(target *cluster.ShardTarget) json.RawMessage {
	for _, entry := range p.Evidence {
		if proto.Equal(entry.Target, target) {
			return entry.Body
		}
	}
	return nil
}

func (p *AutomaticPolicy) valid(incarnation []byte) bool {
	raw, err := json.Marshal(p)
	if err != nil || len(raw) > maxAutomaticPolicy || p.Revision == 0 || !p.Limits.valid() ||
		len(p.Model) == 0 || !json.Valid(p.Model) ||
		len(p.Evidence) > MaxAutomaticInputs || len(p.Destinations) > MaxAutomaticInputs {
		return false
	}
	seen := make(map[uint64]bool)
	for _, e := range p.Evidence {
		id := e.Target.GetShardId()
		if id <= 1 || seen[id] || e.Target.GetRangeEpoch() == 0 || e.Target.GetMembershipVersion() == 0 ||
			!bytes.Equal(e.Target.GetClusterIncarnation(), incarnation) || !json.Valid(e.Body) {
			return false
		}
		seen[id] = true
	}
	clear(seen)
	for _, id := range p.Destinations {
		if id == 0 || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

type automaticSplit struct {
	Revision     uint64              `json:"admitted_revision"`
	FenceUntil   int64               `json:"fence_until"`
	CooldownSecs int64               `json:"cooldown_seconds"`
	CoolUntil    int64               `json:"cool_until,omitempty"`
	Move         *AutomaticPlacement `json:"placement,omitempty"`
	Note         PlacementNote       `json:"placement_note,omitempty"`
}

type AutomaticPlacement struct {
	ID          [16]byte `json:"id"`
	SourceStore uint64   `json:"source_store"`
	Destination uint64   `json:"destination_store"`
}

type PlacementNote string

const (
	PlacementPending    PlacementNote = ""
	PlacementDisabled   PlacementNote = "disabled"
	PlacementBusy       PlacementNote = "topology_busy"
	PlacementUnhealthy  PlacementNote = "health_or_maintenance"
	PlacementCapacity   PlacementNote = "capacity"
	PlacementBudget     PlacementNote = "budget"
	PlacementNoBenefit  PlacementNote = "no_current_benefit"
	PlacementSuperseded PlacementNote = "superseded"
)

func (p PlacementNote) valid() bool {
	switch p {
	case PlacementPending, PlacementDisabled, PlacementBusy, PlacementUnhealthy,
		PlacementCapacity, PlacementBudget, PlacementNoBenefit, PlacementSuperseded:
		return true
	default:
		return false
	}
}

type AutomaticAction uint8

const (
	ConfigureAutomatic AutomaticAction = iota + 1
	AdmitAutomaticSplit
	AdmitAutomaticMove
	NoteAutomaticPlacement
	SettleAutomaticSplit
	AdmitAutomaticMerge
)

type AutomaticCommandInput struct {
	Action      AutomaticAction
	Now         int64 // Unix seconds sampled by the Catalog leader, not by followers at apply.
	Revision    uint64
	Policy      *AutomaticPolicy // nil on ConfigureAutomatic is an emergency stop.
	ID          [16]byte
	Target      *cluster.ShardTarget
	RightTarget *cluster.ShardTarget
	Boundary    []byte
	FromStore   uint64
	ToStore     uint64
	Note        PlacementNote
}

type AutomaticStatus struct {
	Decision       *cluster.TopologyChange `json:"decision"`
	Source         *cluster.ShardTarget    `json:"source_target"`
	Child          *cluster.ShardTarget    `json:"child_target"`
	Merged         *cluster.ShardTarget    `json:"merged_target,omitempty"`
	Progress       string                  `json:"progress,omitempty"`
	FenceUntil     int64                   `json:"pre_fence_deadline_unix"`
	CoolUntil      int64                   `json:"cooldown_until_unix,omitempty"`
	Placement      *AutomaticPlacement     `json:"placement,omitempty"`
	PlacementState string                  `json:"placement_state"`
	PlacementNote  PlacementNote           `json:"placement_note,omitempty"`
	MoveDecision   *cluster.TopologyChange `json:"move_decision,omitempty"`
	MoveStep       string                  `json:"move_step,omitempty"`
}

type AutomaticCommandResult struct {
	Revision uint64           `json:"revision,omitempty"`
	Status   *AutomaticStatus `json:"status,omitempty"`
}

func AutomaticCommand(input AutomaticCommandInput) ([]byte, error) {
	raw, err := json.Marshal(input)
	if len(raw) >= maxTopologyCommand {
		return nil, ErrInvalid
	}
	return append([]byte{automaticCommand}, raw...), err
}

func DecodeAutomatic(raw []byte) (AutomaticCommandResult, error) {
	var result AutomaticCommandResult
	err := decodeControlOutcome(raw, &result)
	return result, err
}

// Only the Catalog controller derives these IDs. Until an admission commits
// there is no topology effect; afterwards the exact request and step IDs
// live together in the Catalog's Tarp journal.
func AutomaticSplitID(target *cluster.ShardTarget, revision uint64) [16]byte {
	raw := append([]byte("hitch automatic split v1\x00"), target.GetClusterIncarnation()...)
	for _, n := range []uint64{target.GetShardId(), target.GetRangeEpoch(), target.GetMembershipVersion(), revision} {
		raw = binary.BigEndian.AppendUint64(raw, n)
	}
	digest := sha256.Sum256(raw)
	return [16]byte(digest[:16])
}

func AutomaticMergeID(left, right *cluster.ShardTarget, revision uint64) [16]byte {
	raw := append([]byte("hitch automatic merge v1\x00"), left.GetClusterIncarnation()...)
	for _, n := range []uint64{
		left.GetShardId(), left.GetRangeEpoch(), left.GetMembershipVersion(),
		right.GetShardId(), right.GetRangeEpoch(), right.GetMembershipVersion(),
		revision,
	} {
		raw = binary.BigEndian.AppendUint64(raw, n)
	}
	digest := sha256.Sum256(raw)
	return [16]byte(digest[:16])
}

func automaticMoveID(split [16]byte) [16]byte {
	digest := sha256.Sum256(append([]byte("hitch automatic split placement v1\x00"), split[:]...))
	return [16]byte(digest[:16])
}

func (t *topology) autoChangeID(id [16]byte) *cluster.TopologyChangeId {
	return &cluster.TopologyChangeId{ClusterIncarnation: t.incarnation, RequestId: id[:]}
}

func automaticDecision(op *operation) *cluster.TopologyChange {
	result := proto.CloneOf(op.status)
	if result.State != failed {
		result.Detail = ""
	}
	return result
}

func (t *topology) automaticStatus(op *operation) AutomaticStatus {
	a := op.automatic
	status := AutomaticStatus{
		Decision: automaticDecision(op), FenceUntil: a.FenceUntil, CoolUntil: a.CoolUntil,
		PlacementState: "not_planned",
	}
	if merge := op.intent.GetMergeShard(); merge != nil {
		status.Source = proto.CloneOf(merge.GetRightTarget())
		status.Child = proto.CloneOf(merge.GetLeftTarget())
		status.Merged = proto.CloneOf(op.step.GetMerge().GetMergedRoute().GetTarget())
	} else {
		status.Source = proto.CloneOf(op.intent.GetSplitShard().GetTarget())
		status.Child = proto.CloneOf(op.step.GetChild().GetTarget())
	}
	if op.status.State != failed {
		status.Progress = op.status.Detail
	}
	if a.Move == nil {
		return status
	}
	move := *a.Move
	status.Placement = &move
	switch {
	case op.status.State == failed:
		status.PlacementState = "split_rejected"
	case op.status.State != succeeded || op.outstanding():
		status.PlacementState = "waiting_for_bootstrap"
	case t.operations[move.ID] != nil && t.operations[move.ID].moveOf != nil:
		relocation := t.operations[move.ID]
		status.MoveDecision = automaticDecision(relocation)
		status.PlacementState = "moving"
		status.MoveStep = relocation.step.Id.Kind.String()
		if status.MoveDecision.State == succeeded {
			status.PlacementState = "moved"
			status.MoveStep = ""
		}
	case a.Note == PlacementSuperseded:
		status.PlacementState = "skipped"
		status.PlacementNote = a.Note
	default:
		status.PlacementState = "pending"
		status.PlacementNote = a.Note
	}
	return status
}

type AutomaticWork struct {
	ID        [16]byte
	Settle    bool
	Placement *AutomaticPlacement
	Parent    *cluster.ShardRoute
	Child     *cluster.ShardRoute
	Note      PlacementNote
}

func (c *Machine) AutomaticPolicy() *AutomaticPolicy {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil || c.topology.automatic == nil {
		return nil
	}
	policy := *c.topology.automatic
	policy.Model = bytes.Clone(policy.Model)
	policy.Destinations = slices.Clone(policy.Destinations)
	policy.Evidence = slices.Clone(policy.Evidence)
	for i := range policy.Evidence {
		policy.Evidence[i].Target = proto.CloneOf(policy.Evidence[i].Target)
		policy.Evidence[i].Body = bytes.Clone(policy.Evidence[i].Body)
	}
	return &policy
}

func (c *Machine) AutomaticStatus(id *cluster.TopologyChangeId) (AutomaticStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	op, err := c.operation(id)
	if err != nil {
		return AutomaticStatus{}, err
	}
	if op.automatic == nil {
		return AutomaticStatus{}, ErrNotFound
	}
	return c.topology.automaticStatus(op), nil
}

// AutomaticStatuses exposes bounded pages in ID order, not an unbounded
// dump of retained results (or of their physical boundaries).
func (c *Machine) AutomaticStatuses(after [16]byte, limit int) []AutomaticStatus {
	if limit <= 0 {
		return nil
	}
	c.mu.Lock()
	t := c.topology
	c.mu.Unlock()
	if t == nil || t.automatic == nil {
		return nil
	}
	var ids [][16]byte
	for id, op := range t.operations {
		if op.automatic != nil && bytes.Compare(id[:], after[:]) > 0 {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
	results := make([]AutomaticStatus, 0, min(len(ids), limit))
	for _, id := range ids[:min(len(ids), limit)] {
		results = append(results, t.automaticStatus(t.operations[id]))
	}
	return results
}

func (c *Machine) AutomaticWork() []AutomaticWork {
	c.mu.Lock()
	t := c.topology // The applied maps are immutable.
	c.mu.Unlock()
	var work []AutomaticWork
	if t == nil || t.automatic == nil {
		return work
	}
	for id, op := range t.operations {
		a := op.automatic
		if a == nil || op.status.State == inProgress ||
			(op.status.State == succeeded && (op.outstanding() || op.retireOutstanding())) {
			continue
		}
		entry := AutomaticWork{ID: id, Settle: a.CoolUntil == 0, Note: a.Note}
		if op.status.State == succeeded && a.Move != nil && a.Note != PlacementSuperseded &&
			t.operations[a.Move.ID] == nil {
			move := *a.Move
			entry.Placement = &move
			entry.Parent = publishedParent(op.step)
			entry.Child = proto.CloneOf(op.step.GetChild())
		}
		if entry.Settle || entry.Placement != nil {
			work = append(work, entry)
		}
	}
	slices.SortFunc(work, func(a, b AutomaticWork) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	return work
}

type AutomaticFence struct {
	Automatic  bool                `json:"automatic"`
	Policy     json.RawMessage     `json:"policy,omitempty"`
	Evidence   json.RawMessage     `json:"evidence,omitempty"`
	Revision   uint64              `json:"revision,omitempty"`
	FenceUntil int64               `json:"pre_fence_deadline_unix,omitempty"`
	Route      *cluster.ShardRoute `json:"route,omitempty"`
}

// Read after a Catalog quorum barrier; never authorize a different fence
// merely because it names the same shard or is submitted by a Store.
func (c *Machine) AutomaticFence(store uint64, id *cluster.TopologyStepId, target *cluster.ShardTarget) (AutomaticFence, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	op, err := c.operation(id.GetChange())
	if err != nil {
		return AutomaticFence{}, err
	}
	if op.status.State != inProgress || !proto.Equal(op.step.GetId(), id) ||
		(id.GetKind() != fenceParent && id.GetKind() != fenceMergeSource) ||
		!proto.Equal(op.step.GetSource().GetTarget(), target) {
		return AutomaticFence{}, ErrStale
	}
	if !op.mayReport(store) {
		return AutomaticFence{}, ErrUnauthorized
	}
	if op.automatic == nil {
		return AutomaticFence{}, nil
	}
	t := c.topology
	route, err := t.checkedRoute(target)
	if err != nil {
		return AutomaticFence{}, err
	}
	if t.conflictingTopology(route, nil, op) {
		return AutomaticFence{}, ErrBusy
	}
	p := t.automatic
	return AutomaticFence{
		Automatic: true, Policy: bytes.Clone(p.Model), Evidence: bytes.Clone(p.Measurement(target)),
		Revision: p.Revision, FenceUntil: op.automatic.FenceUntil, Route: proto.CloneOf(route),
	}, nil
}

func (c *Machine) CheckAutomaticSplitPrecheck(target *cluster.ShardTarget, revision uint64, now int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return ErrAutomaticDisabled
	}
	return c.topology.precheckAutomaticSplit(target, revision, now)
}

func (c *Machine) CheckAutomaticMergePrecheck(left, right *cluster.ShardTarget, revision uint64, now int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return ErrAutomaticDisabled
	}
	return c.topology.precheckAutomaticMerge(left, right, revision, now)
}

func (op *operation) affectsShard(shardID uint64) bool {
	if merge := op.step.GetMerge(); merge != nil {
		return shardID == merge.GetLeftTarget().GetTarget().GetShardId() ||
			shardID == merge.GetRightSource().GetTarget().GetShardId()
	}
	return shardID == op.step.GetSource().GetTarget().GetShardId() ||
		shardID == op.step.GetChild().GetTarget().GetShardId()
}

func (op *operation) affectedRange() *cluster.PhysicalKeyRange {
	if merge := op.step.GetMerge(); merge != nil {
		return merge.GetMergedRoute().GetRange()
	}
	return op.step.GetSource().GetRange()
}

func keyspaceBounds(r *cluster.PhysicalKeyRange) (minKS []byte, hasMin bool, maxKS []byte, maxInclusive bool, hasMax bool) {
	if r == nil {
		return nil, false, nil, false, false
	}
	if start := r.GetStart(); len(start) > 0 {
		if idx := bytes.IndexByte(start, 0); idx > 0 {
			minKS, hasMin = start[:idx], true
		}
	}
	if end := r.GetEnd(); len(end) > 0 {
		if idx := bytes.IndexByte(end, 0); idx > 0 {
			maxKS, hasMax = end[:idx], true
			maxInclusive = idx < len(end)-1
		}
	}
	return minKS, hasMin, maxKS, maxInclusive, hasMax
}

func rangesShareKeyspace(a, b *cluster.PhysicalKeyRange) bool {
	if a == nil || b == nil {
		return false
	}
	aMin, aHasMin, aMax, aInc, aHasMax := keyspaceBounds(a)
	bMin, bHasMin, bMax, bInc, bHasMax := keyspaceBounds(b)
	if aHasMax && bHasMin {
		cmp := bytes.Compare(aMax, bMin)
		if cmp < 0 || (cmp == 0 && !aInc) {
			return false
		}
	}
	if bHasMax && aHasMin {
		cmp := bytes.Compare(bMax, aMin)
		if cmp < 0 || (cmp == 0 && !bInc) {
			return false
		}
	}
	return true
}

func (op *operation) inCooldownFor(route *cluster.ShardRoute, now int64) bool {
	if op.automatic == nil || (op.automatic.CoolUntil != 0 && now >= op.automatic.CoolUntil) {
		return false
	}
	return op.affectsShard(route.GetTarget().GetShardId()) ||
		rangesShareKeyspace(op.affectedRange(), route.GetRange())
}

func (t *topology) precheckAutomaticSplit(target *cluster.ShardTarget, revision uint64, now int64) error {
	p, err := t.checkAutomaticPolicy(revision)
	if err != nil {
		return err
	}
	route, err := t.checkedRoute(target)
	if err != nil {
		return err
	}
	if p.Measurement(target) == nil {
		return ErrStale
	}
	if t.conflictingTopology(route, nil, nil) {
		return ErrBusy
	}
	var reservedShards int
	for _, op := range t.operations {
		if op.intent.GetSplitShard() != nil && op.status.State == inProgress {
			reservedShards++
		}
		if op.status.State == failed && op.status.Detail == splitSeedFailure &&
			proto.Equal(op.intent.GetSplitShard().GetTarget(), target) {
			return ErrAutomaticCooldown
		}
		if op.inCooldownFor(route, now) {
			return ErrAutomaticCooldown
		}
	}
	if len(t.routes)+reservedShards >= p.Limits.Shards {
		return ErrAutomaticBudget
	}
	if err := t.checkActiveBudget(route, nil); err != nil {
		return err
	}
	return t.checkAutomaticHeadroom(1, 0)
}

func (t *topology) precheckAutomaticMerge(left, right *cluster.ShardTarget, revision uint64, now int64) error {
	p, err := t.checkAutomaticPolicy(revision)
	if err != nil {
		return err
	}
	leftRoute, err := t.checkedRoute(left)
	if err != nil {
		return err
	}
	rightRoute, err := t.checkedRoute(right)
	if err != nil {
		return err
	}
	if len(p.Evidence) > 0 && (p.Measurement(left) == nil || p.Measurement(right) == nil) {
		return ErrStale
	}
	if leftRoute.Target.ShardId == rightRoute.Target.ShardId ||
		len(leftRoute.Range.End) == 0 || !bytes.Equal(leftRoute.Range.End, rightRoute.Range.Start) ||
		!sameVoterStores(leftRoute, rightRoute) {
		return ErrInvalid
	}
	if hasLearner(leftRoute) || hasLearner(rightRoute) || t.conflictingTopology(leftRoute, nil, nil) {
		return ErrBusy
	}
	for _, op := range t.operations {
		if op.inCooldownFor(leftRoute, now) || op.inCooldownFor(rightRoute, now) {
			return ErrAutomaticCooldown
		}
	}
	if err := t.checkActiveBudget(leftRoute, nil); err != nil {
		return err
	}
	return t.checkAutomaticHeadroom(1, 0)
}

func (c *Machine) CanPlanAutomaticPlacement(target *cluster.ShardTarget, from, to uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return false
	}
	route, err := c.topology.checkedRoute(target)
	return err == nil && c.topology.usefulPlacement(route, from, to) &&
		!c.topology.hasPendingAutomaticDestination(to) &&
		!c.topology.conflictingTopology(nil, []uint64{to}, nil) &&
		c.topology.checkAutomaticHeadroom(2, maxMoveReservation) == nil
}

// AutomaticVoterCounts reads current placement and pending move reservations
// from one immutable Catalog revision. Promotion must not fall between reads.
func (c *Machine) AutomaticVoterCounts() (current, projected map[uint64]int) {
	c.mu.Lock()
	t := c.topology
	c.mu.Unlock()
	if t == nil {
		return nil, nil
	}
	current = make(map[uint64]int)
	for _, route := range t.routes {
		for _, replica := range route.Replicas {
			if !replica.Learner {
				current[replica.Store.StoreId]++
			}
		}
	}
	projected = maps.Clone(current)
	for _, op := range t.operations {
		if op.automatic == nil || op.automatic.Move == nil || op.status.State == failed ||
			op.automatic.Note == PlacementSuperseded {
			continue
		}
		plan := op.automatic.Move
		move := t.operations[plan.ID]
		if move != nil && move.status.State != inProgress {
			continue
		}
		projected[plan.SourceStore]--
		// After promotion the incoming voter is already counted in the
		// published route. Only removal is still pending.
		if move == nil || move.step.GetReplacement().GetIncoming().GetLearner() {
			projected[plan.Destination]++
		}
	}
	return current, projected
}

// AutomaticMoveReducesPeak is a proposal-time check after child publication.
// At a gap of one, relocating a voter only swaps the two counts.
func (c *Machine) AutomaticMoveReducesPeak(from, to uint64) bool {
	c.mu.Lock()
	t := c.topology
	c.mu.Unlock()
	return t != nil && t.voterCount(to)+1 < t.voterCount(from)
}

func (t *topology) applyAutomatic(input AutomaticCommandInput) (*topology, AutomaticCommandResult, error) {
	if input.Now <= 0 || input.Now > math.MaxInt64-math.MaxInt32 {
		return t, AutomaticCommandResult{}, ErrInvalid
	}
	if input.Action == ConfigureAutomatic {
		return t.configureAutomatic(input)
	}
	next := t.edit()
	var err error
	switch input.Action {
	case AdmitAutomaticSplit:
		err = next.admitAutomaticSplit(input)
	case AdmitAutomaticMerge:
		err = next.admitAutomaticMerge(input)
	case AdmitAutomaticMove:
		err = next.admitAutomaticMove(input)
	case NoteAutomaticPlacement, SettleAutomaticSplit:
		err = next.updateAutomaticSplit(input)
	default:
		err = ErrInvalid
	}
	if err != nil {
		return t, AutomaticCommandResult{}, err
	}
	status := next.automaticStatus(next.operations[input.ID])
	return next, AutomaticCommandResult{Status: &status}, nil
}

func (t *topology) configureAutomatic(input AutomaticCommandInput) (*topology, AutomaticCommandResult, error) {
	var revision uint64
	if t.automatic != nil {
		revision = t.automatic.Revision
	}
	if input.Revision != revision || revision == math.MaxUint64 {
		return t, AutomaticCommandResult{}, ErrStale
	}
	var policy AutomaticPolicy
	if input.Policy == nil {
		if t.automatic == nil {
			return t, AutomaticCommandResult{}, nil
		}
		policy = *t.automatic
		policy.Enabled = false
	} else {
		policy = *input.Policy
	}
	policy.Revision = revision + 1
	if !policy.valid(t.incarnation) {
		return t, AutomaticCommandResult{}, ErrInvalid
	}
	for _, id := range policy.Destinations {
		if t.stores[id] == nil {
			return t, AutomaticCommandResult{}, ErrStoreNotRegistered
		}
	}
	next := *t
	next.automatic = &policy
	if input.Policy != nil {
		if err := next.checkAutomaticBytes(false); err != nil {
			return t, AutomaticCommandResult{}, err
		}
	}
	return &next, AutomaticCommandResult{Revision: policy.Revision}, nil
}

func (t *topology) admitAutomaticSplit(input AutomaticCommandInput) error {
	if input.Target == nil || input.ID != AutomaticSplitID(input.Target, input.Revision) ||
		(input.FromStore == 0) != (input.ToStore == 0) {
		return ErrInvalid
	}
	request := &cluster.SubmitTopologyChangeRequest{Id: t.autoChangeID(input.ID),
		Change: &cluster.SubmitTopologyChangeRequest_SplitShard{SplitShard: &cluster.SplitShard{
			Target: input.Target, PhysicalSplitKey: input.Boundary,
		}},
	}
	if previous := t.operations[input.ID]; previous != nil {
		if previous.automatic == nil || !proto.Equal(previous.intent, request) {
			return ErrAlreadyExists
		}
		move := previous.automatic.Move
		if (move == nil && input.ToStore != 0) || (move != nil &&
			(move.Destination != input.ToStore || move.SourceStore != input.FromStore)) {
			return ErrAlreadyExists
		}
		return nil
	}
	p, err := t.checkAutomaticPolicy(input.Revision)
	if err != nil {
		return err
	}
	route, err := t.checkedRoute(input.Target)
	if err != nil {
		return err
	}
	if p.Measurement(input.Target) == nil {
		return ErrStale
	}
	if t.conflictingTopology(route, nil, nil) {
		return ErrBusy
	}
	var reservedShards int
	for _, op := range t.operations {
		if op.intent.GetSplitShard() != nil && op.status.State == inProgress {
			reservedShards++
		}
		if op.status.State == failed && op.status.Detail == splitSeedFailure &&
			proto.Equal(op.intent.GetSplitShard().GetTarget(), input.Target) {
			return ErrAutomaticCooldown
		}
		if op.inCooldownFor(route, input.Now) {
			return ErrAutomaticCooldown
		}
	}
	if len(t.routes)+reservedShards >= p.Limits.Shards {
		return ErrAutomaticBudget
	}
	a := &automaticSplit{
		Revision: p.Revision, FenceUntil: input.Now + p.Limits.FenceSecs, CooldownSecs: p.Limits.CooldownSecs,
	}
	if input.ToStore != 0 {
		moveID := automaticMoveID(input.ID)
		if _, exists := t.operations[moveID]; exists || !slices.Contains(p.Destinations, input.ToStore) ||
			!t.usefulPlacement(route, input.FromStore, input.ToStore) ||
			t.hasPendingAutomaticDestination(input.ToStore) ||
			t.conflictingTopology(nil, []uint64{input.ToStore}, nil) {
			return ErrStale
		}
		a.Move = &AutomaticPlacement{ID: moveID, SourceStore: input.FromStore, Destination: input.ToStore}
	}
	if err := t.checkActiveBudget(route, nil); err != nil {
		return err
	}
	if _, err := t.submit(request); err != nil {
		return err
	}
	t.operations[input.ID].automatic = a
	return t.checkAutomaticBytes(true)
}

func (t *topology) admitAutomaticMerge(input AutomaticCommandInput) error {
	if input.Target == nil || input.RightTarget == nil ||
		input.ID != AutomaticMergeID(input.Target, input.RightTarget, input.Revision) ||
		input.FromStore != 0 || input.ToStore != 0 || len(input.Boundary) != 0 {
		return ErrInvalid
	}
	request := &cluster.SubmitTopologyChangeRequest{
		Id: t.autoChangeID(input.ID),
		Change: &cluster.SubmitTopologyChangeRequest_MergeShard{MergeShard: &cluster.MergeShard{
			LeftTarget:  input.Target,
			RightTarget: input.RightTarget,
		}},
	}
	if previous := t.operations[input.ID]; previous != nil {
		if previous.automatic == nil || !proto.Equal(previous.intent, request) {
			return ErrAlreadyExists
		}
		return nil
	}
	p, err := t.checkAutomaticPolicy(input.Revision)
	if err != nil {
		return err
	}
	leftRoute, err := t.checkedRoute(input.Target)
	if err != nil {
		return err
	}
	rightRoute, err := t.checkedRoute(input.RightTarget)
	if err != nil {
		return err
	}
	if len(p.Evidence) > 0 && (p.Measurement(input.Target) == nil || p.Measurement(input.RightTarget) == nil) {
		return ErrStale
	}
	if t.conflictingTopology(leftRoute, nil, nil) {
		return ErrBusy
	}
	for _, op := range t.operations {
		if op.inCooldownFor(leftRoute, input.Now) || op.inCooldownFor(rightRoute, input.Now) {
			return ErrAutomaticCooldown
		}
	}
	if err := t.checkActiveBudget(leftRoute, nil); err != nil {
		return err
	}
	if _, err := t.submit(request); err != nil {
		return err
	}
	t.operations[input.ID].automatic = &automaticSplit{
		Revision:     p.Revision,
		FenceUntil:   input.Now + p.Limits.FenceSecs,
		CooldownSecs: p.Limits.CooldownSecs,
	}
	return t.checkAutomaticBytes(true)
}

func (t *topology) checkAutomaticPolicy(revision uint64) (*AutomaticPolicy, error) {
	p := t.automatic
	if p == nil || !p.Enabled {
		return nil, ErrAutomaticDisabled
	}
	if p.Revision != revision {
		return nil, ErrStale
	}
	return p, nil
}

func publishedParent(step *cluster.TopologyStep) *cluster.ShardRoute {
	parent := proto.CloneOf(step.Source)
	parent.Target.RangeEpoch++
	parent.Range.End = bytes.Clone(step.GetChild().GetRange().GetStart())
	return parent
}

func (t *topology) admitAutomaticMove(input AutomaticCommandInput) error {
	op := t.operations[input.ID]
	if op == nil || op.automatic == nil || op.automatic.Move == nil {
		return ErrNotFound
	}
	a := op.automatic
	if existing := t.operations[a.Move.ID]; existing != nil {
		if existing.moveOf == nil || *existing.moveOf != input.ID {
			return ErrAlreadyExists
		}
		return nil
	}
	if op.status.State != succeeded || op.outstanding() || a.Note == PlacementSuperseded {
		return ErrBusy
	}
	p, err := t.checkAutomaticPolicy(input.Revision)
	if err != nil {
		return err
	}
	child, parent := op.step.GetChild(), publishedParent(op.step)
	if !proto.Equal(t.routes[child.Target.ShardId], child) || !proto.Equal(t.routes[parent.Target.ShardId], parent) {
		return ErrStale
	}
	if !slices.Contains(p.Destinations, a.Move.Destination) ||
		!t.usefulPlacement(child, a.Move.SourceStore, a.Move.Destination) {
		return ErrStale
	}
	if t.conflictingTopology(child, []uint64{a.Move.Destination}, nil) {
		return ErrBusy
	}
	if err := t.checkActiveBudget(child, []uint64{a.Move.Destination}); err != nil {
		return err
	}
	outgoing := replicaByStore(child, a.Move.SourceStore)
	request := &cluster.SubmitTopologyChangeRequest{Id: t.autoChangeID(a.Move.ID),
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target: child.Target, SourceReplicaId: outgoing.ReplicaId, DestinationStoreId: a.Move.Destination,
		}},
	}
	if _, err := t.submitTopology(request, &input.ID); err != nil {
		return err
	}
	return t.checkAutomaticBytes(true)
}

func (t *topology) updateAutomaticSplit(input AutomaticCommandInput) error {
	op := t.operations[input.ID]
	if op == nil || op.automatic == nil {
		return ErrNotFound
	}
	if op.status.State == inProgress || (op.status.State == succeeded && (op.outstanding() || op.retireOutstanding())) {
		return ErrBusy
	}
	a := *op.automatic
	switch input.Action {
	case SettleAutomaticSplit:
		if a.CoolUntil == 0 {
			a.CoolUntil = input.Now + a.CooldownSecs
		}
	case NoteAutomaticPlacement:
		if op.status.State != succeeded || a.Move == nil || !input.Note.valid() {
			return ErrInvalid
		}
		if t.automatic.Revision != input.Revision {
			return ErrStale
		}
		if input.Note == PlacementSuperseded {
			parent, child := publishedParent(op.step), op.step.GetChild()
			if proto.Equal(t.routes[parent.Target.ShardId], parent) && proto.Equal(t.routes[child.Target.ShardId], child) {
				return ErrStale
			}
		}
		if a.Note != PlacementSuperseded && t.operations[a.Move.ID] == nil {
			a.Note = input.Note
		}
	}
	next := *op
	next.automatic = &a
	t.operations[input.ID] = &next
	return nil
}

func (t *topology) usefulPlacement(route *cluster.ShardRoute, from, to uint64) bool {
	source := replicaByStore(route, from)
	if source == nil || source.Learner || t.stores[to] == nil || replicaByStore(route, to) != nil {
		return false
	}
	return t.voterCount(to) < t.voterCount(from)
}

func (t *topology) hasPendingAutomaticDestination(store uint64) bool {
	for _, op := range t.operations {
		if op.automatic == nil || op.automatic.Move == nil || op.status.State == failed ||
			op.automatic.Note == PlacementSuperseded {
			continue
		}
		if t.operations[op.automatic.Move.ID] == nil && op.automatic.Move.Destination == store {
			return true
		}
	}
	return false
}

func (t *topology) voterCount(store uint64) int {
	count := 0
	for _, route := range t.routes {
		if replica := replicaByStore(route, store); replica != nil && !replica.Learner {
			count++
		}
	}
	return count
}

func (op *operation) topologyActive() bool {
	return op.step != nil &&
		(op.status.State == inProgress || (op.status.State == succeeded && (op.outstanding() || op.retireOutstanding())))
}

func topologyStores(route *cluster.ShardRoute, extras []uint64) []uint64 {
	ids := slices.Clone(extras)
	for _, replica := range route.GetReplicas() {
		ids = append(ids, replica.GetStore().GetStoreId())
	}
	return ids
}

func (op *operation) topologyStores() []uint64 {
	var extras []uint64
	if incoming := op.step.GetReplacement().GetIncoming().GetStore(); incoming != nil {
		extras = append(extras, incoming.StoreId)
	}
	return topologyStores(op.step.GetSource(), extras)
}

func (t *topology) conflictingTopology(route *cluster.ShardRoute, extras []uint64, except *operation) bool {
	ids := topologyStores(route, extras)
	for _, op := range t.operations {
		if op == except || !op.topologyActive() {
			continue
		}
		stores := op.topologyStores()
		for _, id := range ids {
			if slices.Contains(stores, id) {
				return true
			}
		}
	}
	return false
}

func (t *topology) automaticStoreBusy(route *cluster.ShardRoute, extras []uint64, replacingStore uint64) bool {
	if t.automatic == nil {
		return false
	}
	ids := topologyStores(route, extras)
	for _, op := range t.operations {
		if (op.automatic == nil && op.moveOf == nil) || !op.topologyActive() {
			continue
		}
		// An operator can still replace the exact missed child voter.
		// Automation requires a fully bootstrapped, unchanged split instead.
		if replacingStore != 0 && op.status.State == succeeded && op.outstanding() &&
			op.step.GetChild().Target.ShardId == route.Target.ShardId && op.awaiting(replacingStore) {
			continue
		}
		stores := op.topologyStores()
		for _, id := range ids {
			if slices.Contains(stores, id) {
				return true
			}
		}
	}
	return false
}

func (t *topology) checkActiveBudget(route *cluster.ShardRoute, extras []uint64) error {
	active, hosts := 0, make(map[uint64]int)
	for _, op := range t.operations {
		if !op.topologyActive() {
			continue
		}
		active++
		for _, id := range op.topologyStores() {
			hosts[id]++
		}
	}
	limit := t.automatic.Limits
	if active >= limit.Active {
		return ErrAutomaticBudget
	}
	for _, id := range topologyStores(route, extras) {
		if hosts[id] >= limit.PerStore {
			return ErrAutomaticBudget
		}
	}
	return nil
}

func (t *topology) checkAutomaticBytes(applyLimits bool) error {
	return t.checkAutomaticBytesDelta(applyLimits, 0, 0)
}

func (t *topology) checkAutomaticHeadroom(extraOps int, extraOpBytes uint64) error {
	return t.checkAutomaticBytesDelta(true, extraOps, extraOpBytes)
}

func (t *topology) checkAutomaticBytesDelta(applyLimits bool, extraOps int, extraOpBytes uint64) error {
	// Reserve Raft response space, phase-floor receipts, and growth from
	// already admitted splits and membership transitions.
	total := uint64(2*maxTopologyCommand + 96*len(t.routes))
	rows, err := topologyLayoutRows(t, nil)
	if err != nil {
		return err
	}
	for _, row := range rows {
		total += uint64(8 + len(row.key) + len(row.value))
	}
	operationBytes := extraOpBytes
	count := len(t.operations) + extraOps
	for _, op := range t.operations {
		size, err := automaticRowBytes(op)
		if err != nil {
			return err
		}
		operationBytes += size
		if op.automatic != nil && op.automatic.Move != nil && op.status.State != failed &&
			op.automatic.Note != PlacementSuperseded && t.operations[op.automatic.Move.ID] == nil {
			count++
			operationBytes += maxMoveReservation
			total += maxTopologyCommand
		}
		if op.topologyActive() {
			if child := op.step.GetChild(); op.status.State == inProgress && child != nil {
				total += uint64(128 + proto.Size(child) + proto.Size(publishedParent(op.step)))
			} else if merge := op.step.GetMerge(); op.status.State == inProgress && merge != nil {
				total += uint64(128 + proto.Size(merge.GetMergedRoute()))
			} else if incoming := op.step.GetReplacement().GetIncoming(); incoming != nil {
				total += uint64(32 + proto.Size(incoming))
			}
		}
	}
	if total+operationBytes > MaxSnapshotBytes || (applyLimits &&
		(count > t.automatic.Limits.Operations || operationBytes > t.automatic.Limits.OperationBytes)) {
		return ErrAutomaticBudget
	}
	return nil
}

func automaticRowBytes(op *operation) (uint64, error) {
	charged := *op
	raw, err := marshalOperation(op)
	if err != nil {
		return 0, err
	}
	if charged.automatic != nil {
		a := *charged.automatic
		a.CoolUntil, a.Note = math.MaxInt64, PlacementUnhealthy
		charged.automatic = &a
	}
	if child := op.step.GetChild(); child != nil {
		charged.status = proto.CloneOf(op.status)
		charged.status.Detail = automaticDetailReserve
		charged.step = proto.CloneOf(op.step)
		charged.step.Id.Kind = bootstrapChild
		charged.completed = topologyStores(child, nil)
	} else if merge := op.step.GetMerge(); merge != nil {
		charged.status = proto.CloneOf(op.status)
		charged.status.Detail = automaticDetailReserve
		charged.step = proto.CloneOf(op.step)
		charged.step.Id.Kind = retireMergeSource
		charged.step.Source = proto.CloneOf(merge.GetRightSource())
		charged.completed = topologyStores(merge.GetRightSource(), nil)
	} else if move := op.step.GetReplacement(); move != nil && op.topologyActive() {
		charged.step = proto.CloneOf(op.step)
		charged.step.Source.Target.MembershipVersion = math.MaxUint64
		if replicaByStore(op.step.Source, move.Incoming.Store.StoreId) == nil {
			charged.step.Source.Replicas = append(charged.step.Source.Replicas, move.Incoming)
		}
	}
	reserved, err := marshalOperation(&charged)
	return uint64(26 + max(len(raw), len(reserved))), err
}

var automaticDetailReserve = string(bytes.Repeat([]byte{'x'}, 256))

func (t *topology) validateAutomatic() error {
	if t.automatic != nil && !t.automatic.valid(t.incarnation) {
		return errors.New("invalid durable automatic split policy")
	}
	for key, op := range t.operations {
		if a := op.automatic; a != nil {
			split := op.intent.GetSplitShard()
			merge := op.intent.GetMergeShard()
			validIdentity := (split != nil && key == AutomaticSplitID(split.GetTarget(), a.Revision)) ||
				(merge != nil && a.Move == nil && key == AutomaticMergeID(merge.GetLeftTarget(), merge.GetRightTarget(), a.Revision))
			if t.automatic == nil || !validIdentity || a.FenceUntil <= 0 || a.Revision == 0 ||
				a.Revision > t.automatic.Revision ||
				a.CooldownSecs <= 0 || a.CooldownSecs > math.MaxInt32 || a.CoolUntil < 0 ||
				!a.Note.valid() || len(op.status.Detail) > len(automaticDetailReserve) || op.moveOf != nil {
				return errors.New("invalid durable automatic split record")
			}
			if a.Move != nil && (a.Move.ID != automaticMoveID(key) || t.stores[a.Move.Destination] == nil ||
				replicaByStore(op.step.GetChild(), a.Move.SourceStore) == nil ||
				replicaByStore(op.step.GetChild(), a.Move.Destination) != nil) {
				return errors.New("invalid durable automatic placement plan")
			}
		}
		if op.moveOf != nil {
			split := t.operations[*op.moveOf]
			move := op.intent.GetMoveReplica()
			if split == nil || split.automatic == nil || split.automatic.Move == nil || move == nil ||
				split.automatic.Move.ID != key || split.automatic.Move.Destination != move.DestinationStoreId ||
				!proto.Equal(split.step.GetChild().GetTarget(), move.Target) ||
				replicaByStore(split.step.GetChild(), split.automatic.Move.SourceStore).GetReplicaId() != move.SourceReplicaId {
				return errors.New("invalid durable automatic move binding")
			}
		}
	}
	return nil
}
