package catalog

import (
	"bytes"
	"errors"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"maps"
	"math"
	"net/url"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	maxPhysicalKey     = 64 + 1 + 16*1024
	fenceParent        = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT
	bootstrapChild     = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_BOOTSTRAP_CHILD
	addLearner         = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ADD_LEARNER
	promoteLearner     = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_PROMOTE_LEARNER
	transferLeader     = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_TRANSFER_LEADERSHIP
	removeVoter        = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REMOVE_VOTER
	fenceMergeSource   = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE
	absorbMergeSource  = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE
	retireMergeSource  = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_RETIRE_MERGE_SOURCE
	deferMergeQuiesce  = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_MERGE_QUIESCE
	expireMergeQuiesce = cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_EXPIRE_MERGE_QUIESCE
	inProgress         = cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS
	succeeded          = cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_SUCCEEDED
	failed             = cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED

	splitSeedFailure       = "encoded child seed exceeds the supported size; choose a boundary that transfers a smaller upper range"
	splitExpired           = "automatic pre-fence window expired without a durable fence"
	splitFenced            = "parent fenced; waiting for a serving child quorum"
	splitOutstanding       = "ranges published; a voter has not finished child bootstrap"
	mergeQuiesceDeferred   = "merge source quiesce deferred; waiting for open 2PC intents and pending work to drain"
	mergeQuiesceExpired    = "merge quiesce window expired with active intents or pending work; left and right shards remain active"
	mergeSourceFenced      = "merge source fenced; waiting for left target to absorb source state"
	mergeRetireOutstanding = "merged range published; a voter has not retired the fenced merge source"
)

var (
	ErrInvalid            = errors.New("invalid topology request")
	ErrIncarnation        = errors.New("topology request belongs to another cluster incarnation")
	ErrAlreadyExists      = errors.New("topology change ID or Store identity is already assigned")
	ErrNotFound           = errors.New("topology change was not found")
	ErrStoreNotRegistered = errors.New("Store is not registered in the catalog")
	ErrBusy               = errors.New("topology change conflicts with unfinished work")
	ErrStale              = errors.New("topology target is stale")
	ErrUnauthorized       = errors.New("Store is not assigned to report the topology step")
)

type topology struct {
	topics      *messaging.Registry
	incarnation []byte
	shardIDs    uint64
	replicaIDs  uint64
	routes      map[uint64]*cluster.ShardRoute
	stores      map[uint64]*cluster.StoreEndpoint
	operations  map[[16]byte]*operation
	ordered     []*cluster.ShardRoute
	phase       *phaseSeal
	automatic   *AutomaticPolicy
	protocol    *protocolState
	backup      *backupState
}

type operation struct {
	intent    *cluster.SubmitTopologyChangeRequest
	status    *cluster.TopologyChange
	step      *cluster.TopologyStep
	completed []uint64
	automatic *automaticSplit
	moveOf    *[16]byte
}

func newTopology(incarnation []byte) *topology {
	return &topology{
		incarnation: bytes.Clone(incarnation), shardIDs: 1,
		routes: make(map[uint64]*cluster.ShardRoute), stores: make(map[uint64]*cluster.StoreEndpoint),
		operations: make(map[[16]byte]*operation),
	}
}

// All messages in the previous topology remain immutable while a command
// derives the next state. Only touched objects are cloned.
func (t *topology) edit() *topology {
	copy := *t
	copy.routes = maps.Clone(t.routes)
	copy.stores = maps.Clone(t.stores)
	copy.operations = maps.Clone(t.operations)
	return &copy
}

func (t *topology) orderRoutes() {
	t.ordered = slices.Collect(maps.Values(t.routes))
	slices.SortFunc(t.ordered, func(a, b *cluster.ShardRoute) int { return bytes.Compare(a.Range.Start, b.Range.Start) })
}

func (t *topology) lookup(physical []byte) *cluster.ShardRoute {
	index, found := slices.BinarySearchFunc(t.ordered, physical, func(route *cluster.ShardRoute, key []byte) int {
		switch {
		case len(route.Range.End) > 0 && bytes.Compare(key, route.Range.End) >= 0:
			return -1
		case len(route.Range.Start) > 0 && bytes.Compare(key, route.Range.Start) < 0:
			return 1
		default:
			return 0
		}
	})
	if !found {
		return nil
	}
	return t.ordered[index]
}

func validEndpoint(endpoint *cluster.StoreEndpoint) bool {
	if endpoint == nil || endpoint.StoreId == 0 || len(endpoint.Origin) > 1024 {
		return false
	}
	u, err := url.Parse(endpoint.Origin)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil &&
		u.Path == "" && u.RawQuery == "" && !u.ForceQuery && u.Fragment == ""
}

func validPhysicalKey(key []byte) bool {
	return len(key) <= maxPhysicalKey && mvcc.ValidPhysicalPosition(key)
}

func (t *topology) changeKey(id *cluster.TopologyChangeId) ([16]byte, error) {
	var key [16]byte
	if id == nil || len(id.RequestId) != len(key) {
		return key, ErrInvalid
	}
	if !bytes.Equal(t.incarnation, id.ClusterIncarnation) {
		return key, ErrIncarnation
	}
	copy(key[:], id.RequestId)
	return key, nil
}

func (t *topology) submit(request *cluster.SubmitTopologyChangeRequest) (*cluster.SubmitTopologyChangeResponse, error) {
	return t.submitTopology(request, nil)
}

func (t *topology) submitTopology(request *cluster.SubmitTopologyChangeRequest, moveOf *[16]byte) (*cluster.SubmitTopologyChangeResponse, error) {
	key, err := t.changeKey(request.Id)
	if err != nil {
		return nil, err
	}
	if previous := t.operations[key]; previous != nil {
		if !proto.Equal(previous.intent, request) {
			return nil, ErrAlreadyExists
		}
		return &cluster.SubmitTopologyChangeResponse{Operation: previous.status}, nil
	}
	if t.registry().Pending != nil {
		return nil, ErrBusy
	}
	if moveOf == nil && t.automatic != nil {
		for _, other := range t.operations {
			if other.automatic != nil && other.automatic.Move != nil && other.automatic.Move.ID == key {
				return nil, ErrAlreadyExists
			}
		}
	}
	op := &operation{
		intent: request,
		status: &cluster.TopologyChange{Id: request.Id, State: inProgress},
		moveOf: moveOf,
	}
	switch kind := request.Change.(type) {
	case *cluster.SubmitTopologyChangeRequest_RegisterStore:
		if err := t.register(kind.RegisterStore); err != nil {
			return nil, err
		}
		op.status.State = succeeded
	case *cluster.SubmitTopologyChangeRequest_SplitShard:
		op.step, err = t.splitStep(request.Id, kind.SplitShard)
	case *cluster.SubmitTopologyChangeRequest_MoveReplica:
		op.step, err = t.moveStep(request.Id, kind.MoveReplica)
	case *cluster.SubmitTopologyChangeRequest_MergeShard:
		op.step, err = t.mergeStep(request.Id, kind.MergeShard)
	default:
		return nil, ErrInvalid
	}
	if err != nil {
		return nil, err
	}
	t.operations[key] = op
	return &cluster.SubmitTopologyChangeResponse{Operation: op.status}, nil
}

func (t *topology) register(store *cluster.StoreEndpoint) error {
	if !validEndpoint(store) {
		return ErrInvalid
	}
	if old := t.stores[store.StoreId]; old != nil {
		if proto.Equal(old, store) {
			return nil
		}
		return ErrAlreadyExists
	}
	for _, existing := range t.stores {
		if existing.Origin == store.Origin {
			return ErrAlreadyExists
		}
	}
	t.stores[store.StoreId] = store
	return nil
}

func (t *topology) checkedRoute(target *cluster.ShardTarget) (*cluster.ShardRoute, error) {
	if target == nil || target.ShardId <= 1 || target.RangeEpoch == 0 || target.MembershipVersion == 0 {
		return nil, ErrInvalid
	}
	if !bytes.Equal(t.incarnation, target.ClusterIncarnation) {
		return nil, ErrIncarnation
	}
	route := t.routes[target.ShardId]
	if !proto.Equal(route.GetTarget(), target) {
		return nil, ErrStale
	}
	return route, nil
}

func (t *topology) splitStep(id *cluster.TopologyChangeId, request *cluster.SplitShard) (*cluster.TopologyStep, error) {
	route, err := t.checkedRoute(request.GetTarget())
	if err != nil {
		return nil, err
	}
	key := request.PhysicalSplitKey
	if !validPhysicalKey(key) || bytes.Equal(key, mvcc.MinPhysicalPosition) ||
		bytes.Compare(key, route.Range.Start) <= 0 ||
		(len(route.Range.End) != 0 && bytes.Compare(key, route.Range.End) >= 0) {
		return nil, ErrInvalid
	}
	if t.busy(route.Target.ShardId, 0) || t.splitStoresBusy(route) || t.automaticStoreBusy(route, nil, 0) {
		return nil, ErrBusy
	}
	if t.shardIDs == math.MaxUint64 || uint64(len(route.Replicas)) > math.MaxUint64-t.replicaIDs ||
		route.Target.RangeEpoch == math.MaxUint64 {
		return nil, ErrExhausted
	}
	t.shardIDs++
	child := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{
			ShardId: t.shardIDs, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: t.incarnation,
		},
		Range: &cluster.PhysicalKeyRange{Start: key, End: route.Range.End},
	}
	for _, replica := range route.Replicas {
		if replica.Learner {
			return nil, ErrBusy
		}
		t.replicaIDs++
		child.Replicas = append(child.Replicas, &cluster.ShardReplica{ReplicaId: t.replicaIDs, Store: replica.Store})
	}
	return &cluster.TopologyStep{
		Id: &cluster.TopologyStepId{Change: id, Kind: fenceParent}, Source: route,
		Assignment: &cluster.TopologyStep_Child{Child: child},
	}, nil
}

func (t *topology) moveStep(id *cluster.TopologyChangeId, request *cluster.MoveReplica) (*cluster.TopologyStep, error) {
	route, err := t.checkedRoute(request.GetTarget())
	if err != nil {
		return nil, err
	}
	outgoing := replicaByID(route, request.SourceReplicaId)
	if outgoing == nil || outgoing.Learner || request.DestinationStoreId == 0 ||
		replicaByStore(route, request.DestinationStoreId) != nil {
		return nil, ErrInvalid
	}
	destination := t.stores[request.DestinationStoreId]
	if destination == nil {
		return nil, ErrStoreNotRegistered
	}
	if active := t.activeProtocolVersion(); active > DefaultProtocolVersion &&
		!SupportsProtocol(t.storeCapabilities(destination.StoreId), active) {
		return nil, ErrProtocolUnsupported
	}
	if t.busy(route.Target.ShardId, outgoing.Store.StoreId) ||
		t.automaticStoreBusy(route, []uint64{destination.StoreId}, outgoing.Store.StoreId) {
		return nil, ErrBusy
	}
	if t.replicaIDs == math.MaxUint64 || route.Target.MembershipVersion > math.MaxUint64-3 {
		return nil, ErrExhausted
	}
	t.replicaIDs++
	return &cluster.TopologyStep{
		Id: &cluster.TopologyStepId{Change: id, Kind: addLearner}, Source: route,
		Assignment: &cluster.TopologyStep_Replacement{Replacement: &cluster.ReplicaReplacement{
			Incoming:          &cluster.ShardReplica{ReplicaId: t.replicaIDs, Store: destination, Learner: true},
			OutgoingReplicaId: outgoing.ReplicaId,
		}},
	}, nil
}

func (t *topology) mergeStep(id *cluster.TopologyChangeId, request *cluster.MergeShard) (*cluster.TopologyStep, error) {
	left, err := t.checkedRoute(request.GetLeftTarget())
	if err != nil {
		return nil, err
	}
	right, err := t.checkedRoute(request.GetRightTarget())
	if err != nil {
		return nil, err
	}
	if left.Target.ShardId == right.Target.ShardId ||
		len(left.Range.End) == 0 || !bytes.Equal(left.Range.End, right.Range.Start) {
		return nil, ErrInvalid
	}
	if hasLearner(left) || hasLearner(right) {
		return nil, ErrBusy
	}
	if !sameVoterStores(left, right) {
		return nil, ErrInvalid
	}
	if t.busy(left.Target.ShardId, 0) || t.busy(right.Target.ShardId, 0) ||
		t.splitStoresBusy(left) || t.automaticStoreBusy(left, nil, 0) {
		return nil, ErrBusy
	}
	if right.Target.RangeEpoch == math.MaxUint64 {
		return nil, ErrExhausted
	}
	fencedRightEpoch := right.Target.RangeEpoch + 1
	maxEpoch := max(left.Target.RangeEpoch, fencedRightEpoch)
	if maxEpoch == math.MaxUint64 {
		return nil, ErrExhausted
	}
	leftTarget := proto.CloneOf(left)
	rightSource := proto.CloneOf(right)
	rightSource.Target.RangeEpoch = fencedRightEpoch
	mergedRoute := proto.CloneOf(left)
	mergedRoute.Target.RangeEpoch = maxEpoch + 1
	mergedRoute.Range.End = bytes.Clone(right.Range.End)
	return &cluster.TopologyStep{
		Id:     &cluster.TopologyStepId{Change: id, Kind: fenceMergeSource},
		Source: proto.CloneOf(right),
		Assignment: &cluster.TopologyStep_Merge{Merge: &cluster.MergeAssignment{
			LeftTarget:  leftTarget,
			RightSource: rightSource,
			MergedRoute: mergedRoute,
		}},
	}, nil
}

func hasLearner(route *cluster.ShardRoute) bool {
	for _, replica := range route.GetReplicas() {
		if replica.Learner {
			return true
		}
	}
	return false
}

func sameVoterStores(a, b *cluster.ShardRoute) bool {
	if len(a.GetReplicas()) == 0 || len(a.Replicas) != len(b.GetReplicas()) {
		return false
	}
	for _, replica := range a.Replicas {
		if replica.Learner {
			return false
		}
		other := replicaByStore(b, replica.GetStore().GetStoreId())
		if other == nil || other.Learner {
			return false
		}
	}
	return true
}

func (t *topology) busy(shardID, replacingStore uint64) bool {
	for _, op := range t.operations {
		step := op.step
		if step == nil {
			continue
		}
		if merge := step.GetMerge(); merge != nil {
			if op.status.State == inProgress &&
				(merge.GetLeftTarget().GetTarget().GetShardId() == shardID ||
					merge.GetRightSource().GetTarget().GetShardId() == shardID) {
				return true
			}
			if op.retireOutstanding() && merge.GetRightSource().GetTarget().GetShardId() == shardID {
				return true
			}
			continue
		}
		parent := step.Source.Target.ShardId
		if op.status.State == inProgress && parent == shardID {
			return true
		}
		child := step.GetChild()
		if child == nil || !op.outstanding() {
			continue
		}
		if parent == shardID || (child.Target.ShardId == shardID && !op.awaiting(replacingStore)) {
			return true
		}
	}
	return false
}

func (op *operation) outstanding() bool {
	return op.step.Id.Kind == bootstrapChild && len(op.completed) < len(op.step.GetChild().Replicas)
}

func (op *operation) awaiting(storeID uint64) bool {
	return replicaByStore(op.step.GetChild(), storeID) != nil && !slices.Contains(op.completed, storeID)
}

func (op *operation) retireOutstanding() bool {
	return op.step.Id.Kind == retireMergeSource &&
		len(op.completed) < len(op.step.GetMerge().GetRightSource().GetReplicas())
}

func (op *operation) awaitingRetire(storeID uint64) bool {
	return replicaByStore(op.step.GetMerge().GetRightSource(), storeID) != nil &&
		!slices.Contains(op.completed, storeID)
}

// Do not budget the same free space for multiple child installations on a
// Store. A missed voter still needs that space after quorum publication.
func (t *topology) splitStoresBusy(route *cluster.ShardRoute) bool {
	for _, op := range t.operations {
		child := op.step.GetChild()
		if child == nil || (op.status.State != inProgress && !op.outstanding()) {
			continue
		}
		for _, voter := range route.Replicas {
			storeID := voter.GetStore().GetStoreId()
			if replicaByStore(child, storeID) != nil &&
				(op.step.Id.Kind == fenceParent || op.awaiting(storeID)) {
				return true
			}
		}
	}
	return false
}

func replicaByID(route *cluster.ShardRoute, id uint64) *cluster.ShardReplica {
	for _, replica := range route.GetReplicas() {
		if replica.ReplicaId == id {
			return replica
		}
	}
	return nil
}

func replicaByStore(route *cluster.ShardRoute, id uint64) *cluster.ShardReplica {
	for _, replica := range route.GetReplicas() {
		if replica.Store.GetStoreId() == id {
			return replica
		}
	}
	return nil
}

func (t *topology) reconcile(request *cluster.ReconcileStoreRequest) (*cluster.ReconcileStoreResponse, error) {
	if !bytes.Equal(t.incarnation, request.ClusterIncarnation) {
		return nil, ErrIncarnation
	}
	if t.stores[request.StoreId] == nil {
		return nil, ErrStoreNotRegistered
	}
	if err := t.recordStoreCapabilities(request.StoreId, request.Capabilities); err != nil {
		return nil, err
	}
	t.recordAppliedBackupHold(request.StoreId, request.AppliedBackupHoldTs)
	if report := request.Completed; report != nil {
		if err := t.report(request.StoreId, report); err != nil {
			return nil, err
		}
	}
	return &cluster.ReconcileStoreResponse{
		Step:                  t.assignment(request.StoreId),
		ActiveProtocolVersion: t.activeProtocolVersion(),
		MinActiveBackupTs:     t.minActiveBackupTs(0),
	}, nil
}

func (t *topology) report(storeID uint64, report *cluster.TopologyStepId) error {
	key, err := t.changeKey(report.Change)
	if err != nil {
		return err
	}
	op := t.operations[key]
	if op == nil || op.step == nil {
		return ErrNotFound
	}
	if IsSplitDeferral(report.Kind) {
		return t.reportSplitDeferral(key, op, storeID, report.Kind)
	}
	if IsMergeDeferral(report.Kind) {
		return t.reportMergeDeferral(key, op, storeID)
	}
	switch report.Kind {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_REJECT_SPLIT_SEED,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_EXPIRE_AUTOMATIC_SPLIT:
		expired := report.Kind == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_EXPIRE_AUTOMATIC_SPLIT
		if op.intent.GetSplitShard() == nil || !op.mayReport(storeID) || (expired && op.automatic == nil) {
			return ErrUnauthorized
		}
		if op.status.State == failed {
			return nil
		}
		if op.status.State != inProgress || op.step.Id.Kind != fenceParent {
			return ErrStale
		}
		next := *op
		next.status = proto.CloneOf(op.status)
		next.status.State, next.status.Detail = failed, splitSeedFailure
		if expired {
			next.status.Detail = splitExpired
		}
		t.operations[key] = &next
		return nil
	case expireMergeQuiesce:
		if op.intent.GetMergeShard() == nil || !op.mayReport(storeID) {
			return ErrUnauthorized
		}
		if op.status.State == failed {
			return nil
		}
		if op.status.State != inProgress || op.step.Id.Kind != fenceMergeSource {
			return ErrStale
		}
		next := *op
		next.status = proto.CloneOf(op.status)
		next.status.State, next.status.Detail = failed, mergeQuiesceExpired
		t.operations[key] = &next
		return nil
	}
	if report.Kind == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_UNSPECIFIED || report.Kind > op.step.Id.Kind {
		return ErrInvalid
	}
	if report.Kind < op.step.Id.Kind {
		return nil // Already completed by an earlier durable report.
	}
	if op.status.State != inProgress && report.Kind != bootstrapChild && report.Kind != retireMergeSource {
		return nil
	}
	if !op.mayReport(storeID) {
		return ErrUnauthorized
	}
	next := *op
	next.step = proto.CloneOf(op.step)
	next.status = proto.CloneOf(op.status)
	next.completed = slices.Clone(op.completed)
	switch report.Kind {
	case fenceParent:
		next.step.Id.Kind = bootstrapChild
		next.status.Detail = splitFenced
	case bootstrapChild:
		if err := t.reportBootstrap(&next, storeID); err != nil {
			return err
		}
	case fenceMergeSource:
		next.step.Id.Kind = absorbMergeSource
		next.step.Source = proto.CloneOf(next.step.GetMerge().GetLeftTarget())
		next.status.Detail = mergeSourceFenced
	case absorbMergeSource:
		t.reportMergeAbsorb(&next)
	case retireMergeSource:
		t.reportMergeRetire(&next, storeID)
	case addLearner, promoteLearner, transferLeader, removeVoter:
		t.reportMove(&next)
	default:
		return ErrInvalid
	}
	t.operations[key] = &next
	return nil
}

func IsMergeDeferral(kind cluster.TopologyStepKind) bool {
	return kind == deferMergeQuiesce
}

func (t *topology) reportMergeDeferral(key [16]byte, op *operation, storeID uint64) error {
	if op.intent.GetMergeShard() == nil {
		return ErrInvalid
	}
	if op.status.State != inProgress || op.step.Id.Kind != fenceMergeSource {
		return nil
	}
	if !op.mayReport(storeID) {
		return ErrUnauthorized
	}
	if op.status.Detail != mergeQuiesceDeferred {
		next := *op
		next.status = proto.CloneOf(op.status)
		next.status.Detail = mergeQuiesceDeferred
		t.operations[key] = &next
	}
	return nil
}

func (t *topology) reportMergeAbsorb(op *operation) {
	merge := op.step.GetMerge()
	merged := proto.CloneOf(merge.GetMergedRoute())
	rightShardID := merge.GetRightSource().GetTarget().GetShardId()
	t.routes[merged.Target.ShardId] = merged
	delete(t.routes, rightShardID)
	if t.phase != nil {
		if _, ok := t.phase.Acks[rightShardID]; ok {
			seal := *t.phase
			seal.Acks = maps.Clone(t.phase.Acks)
			delete(seal.Acks, rightShardID)
			t.phase = &seal
		}
	}
	t.orderRoutes()
	op.step.Id.Kind = retireMergeSource
	op.step.Source = proto.CloneOf(merge.GetRightSource())
	op.completed = nil
	op.status.State = succeeded
	op.status.Detail = mergeRetireOutstanding
}

func (t *topology) reportMergeRetire(op *operation, storeID uint64) {
	if slices.Contains(op.completed, storeID) {
		return
	}
	op.completed = append(op.completed, storeID)
	slices.Sort(op.completed)
	if !op.retireOutstanding() {
		op.status.Detail = ""
	}
}

func IsSplitDeferral(kind cluster.TopologyStepKind) bool {
	switch kind {
	case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_AWAIT_SPLIT_FENCE,
		cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_BOOTSTRAP:
		return true
	default:
		return false
	}
}

func (t *topology) reportSplitDeferral(key [16]byte, op *operation, storeID uint64, kind cluster.TopologyStepKind) error {
	if op.intent.GetSplitShard() == nil {
		return ErrInvalid
	}
	var detail string
	if kind == cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_BOOTSTRAP {
		if op.step.Id.Kind != bootstrapChild || !op.outstanding() || !op.awaiting(storeID) {
			return nil // No longer waiting on this voter.
		}
		detail = "parent fenced; child bootstrap stalled on a voter; check its disk space and Store logs"
		if op.status.State == succeeded {
			detail = splitOutstanding + "; check disk space and Store logs"
		}
	} else {
		if op.status.State != inProgress || op.step.Id.Kind != fenceParent {
			return nil // A delayed diagnostic cannot undo durable progress.
		}
		if !op.mayReport(storeID) {
			return ErrUnauthorized
		}
		switch kind {
		case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_WINDOW:
			detail = "pre-fence admission deferred; check parent leadership, apply lag and checkpoint pressure or choose a smaller seed"
		case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_DEFER_SPLIT_CAPACITY:
			detail = "pre-fence capacity deferred; check free space, connectivity and apply lag on every assigned voter"
		case cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_AWAIT_SPLIT_FENCE:
			detail = "fence outcome pending; reconciling parent Raft under the original operation ID"
		}
	}
	if op.status.Detail != detail {
		next := *op
		next.status = proto.CloneOf(op.status)
		next.status.Detail = detail
		t.operations[key] = &next
	}
	return nil
}

func (op *operation) mayReport(storeID uint64) bool {
	switch op.step.Id.Kind {
	case bootstrapChild:
		return replicaByStore(op.step.GetChild(), storeID) != nil
	case retireMergeSource:
		return replicaByStore(op.step.GetMerge().GetRightSource(), storeID) != nil
	case transferLeader:
		return op.step.GetReplacement().Incoming.Store.StoreId == storeID
	case promoteLearner:
		if op.step.GetReplacement().Incoming.Store.StoreId == storeID {
			// An applied promotion can elect the incoming replica before
			// the previous leader gets a chance to report it.
			return true
		}
	case removeVoter:
		if replicaByID(op.step.Source, op.step.GetReplacement().OutgoingReplicaId).GetStore().GetStoreId() == storeID {
			return false
		}
	default:
	}
	replica := replicaByStore(op.step.Source, storeID)
	return replica != nil && !replica.Learner
}

func (t *topology) reportBootstrap(op *operation, storeID uint64) error {
	if slices.Contains(op.completed, storeID) {
		return nil
	}
	op.completed = append(op.completed, storeID)
	slices.Sort(op.completed)
	child := op.step.GetChild()
	if len(op.completed) == len(child.Replicas) {
		op.status.Detail = ""
	}
	if op.status.State == succeeded || len(op.completed) <= len(child.Replicas)/2 {
		return nil
	}
	parent := publishedParent(op.step)
	t.routes[parent.Target.ShardId] = parent
	t.routes[child.Target.ShardId] = child
	t.orderRoutes()
	op.status.State = succeeded
	if op.outstanding() {
		op.status.Detail = splitOutstanding
	}
	return nil
}

func (t *topology) reportMove(op *operation) {
	step := op.step
	replacement := step.GetReplacement()
	route := proto.CloneOf(step.Source)
	switch step.Id.Kind {
	case addLearner:
		route.Replicas = append(route.Replicas, proto.CloneOf(replacement.Incoming))
		step.Id.Kind = promoteLearner
	case promoteLearner:
		replicaByID(route, replacement.Incoming.ReplicaId).Learner = false
		replacement.Incoming.Learner = false
		step.Id.Kind = transferLeader
	case transferLeader:
		step.Id.Kind = removeVoter
		return
	case removeVoter:
		outgoing := replicaByID(route, replacement.OutgoingReplicaId)
		route.Replicas = slices.DeleteFunc(route.Replicas, func(replica *cluster.ShardReplica) bool {
			return replica.ReplicaId == outgoing.ReplicaId
		})
		t.retireBootstrap(route.Target.ShardId, outgoing.Store.StoreId)
		op.status.State = succeeded
	}
	route.Target.MembershipVersion++
	t.routes[route.Target.ShardId] = route
	t.orderRoutes()
	step.Source = route
}

func (t *topology) retireBootstrap(shard, storeID uint64) {
	for key, other := range t.operations {
		child := other.step.GetChild()
		if child.GetTarget().GetShardId() != shard || !other.awaiting(storeID) {
			continue
		}
		next := *other
		next.completed = append(slices.Clone(other.completed), storeID)
		slices.Sort(next.completed)
		if !next.outstanding() {
			next.status = proto.CloneOf(other.status)
			next.status.Detail = ""
		}
		t.operations[key] = &next
	}
}

func (t *topology) assignment(storeID uint64) *cluster.TopologyStep {
	var first [16]byte
	var assigned *cluster.TopologyStep
	for id, op := range t.operations {
		step := op.step
		if step == nil || !op.assigned(storeID) {
			continue
		}
		if assigned == nil || bytes.Compare(id[:], first[:]) < 0 {
			assigned = step
			first = id
		}
	}
	return assigned
}

func (op *operation) assigned(storeID uint64) bool {
	if op.step.Id.Kind == bootstrapChild {
		return op.awaiting(storeID)
	}
	if op.step.Id.Kind == retireMergeSource {
		return op.awaitingRetire(storeID)
	}
	if op.status.State != inProgress {
		return false
	}
	replacement := op.step.GetReplacement()
	return replicaByStore(op.step.Source, storeID) != nil ||
		replacement.GetIncoming().GetStore().GetStoreId() == storeID
}
