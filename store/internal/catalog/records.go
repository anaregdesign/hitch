package catalog

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"maps"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

var topologyPrefix = []byte{1}

const (
	metaFamily byte = iota
	routeFamily
	storeFamily
	operationFamily
	phaseFamily
	automaticFamily
	protocolFamily
	backupFamily
	topicsFamily
)

type catalogRow struct {
	key     []byte
	value   []byte
	deleted bool
}

type operationRecord struct {
	Intent    []byte
	Status    []byte
	Step      []byte
	Completed []uint64
	Automatic *automaticSplit `json:",omitempty"`
	MoveOf    *[16]byte       `json:",omitempty"`
}

func marshalOperation(op *operation) ([]byte, error) {
	intent, err := proto.MarshalOptions{Deterministic: true}.Marshal(op.intent)
	if err != nil {
		return nil, err
	}
	status, err := proto.MarshalOptions{Deterministic: true}.Marshal(op.status)
	if err != nil {
		return nil, err
	}
	step, err := proto.MarshalOptions{Deterministic: true}.Marshal(op.step)
	if err != nil {
		return nil, err
	}
	return json.Marshal(operationRecord{
		Intent: intent, Status: status, Step: step, Completed: op.completed,
		Automatic: op.automatic, MoveOf: op.moveOf,
	})
}

func unmarshalOperation(data []byte) (*operation, error) {
	var record operationRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	op := &operation{
		intent: new(cluster.SubmitTopologyChangeRequest), status: new(cluster.TopologyChange),
		completed: record.Completed, automatic: record.Automatic, moveOf: record.MoveOf,
	}
	if err := proto.Unmarshal(record.Intent, op.intent); err != nil {
		return nil, err
	}
	if err := proto.Unmarshal(record.Status, op.status); err != nil {
		return nil, err
	}
	if len(record.Step) != 0 {
		op.step = new(cluster.TopologyStep)
		if err := proto.Unmarshal(record.Step, op.step); err != nil {
			return nil, err
		}
	}
	return op, nil
}

func topologyRows(t, previous *topology) ([]catalogRow, error) {
	if t == nil {
		return nil, nil
	}
	rows, err := topologyLayoutRows(t, previous)
	if err != nil {
		return nil, err
	}
	requestIDs := slices.SortedFunc(maps.Keys(t.operations), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
	for _, id := range requestIDs {
		op := t.operations[id]
		if previous != nil && previous.operations[id] == op {
			continue
		}
		value, err := marshalOperation(op)
		if err != nil {
			return nil, err
		}
		rows = append(rows, catalogRow{key: append([]byte{topologyPrefix[0], operationFamily}, id[:]...), value: value})
	}
	return rows, nil
}

func topologyLayoutRows(t, previous *topology) ([]catalogRow, error) {
	var rows []catalogRow
	if previous == nil || previous.shardIDs != t.shardIDs || previous.replicaIDs != t.replicaIDs {
		raw := binary.BigEndian.AppendUint64(nil, t.shardIDs)
		raw = binary.BigEndian.AppendUint64(raw, t.replicaIDs)
		rows = append(rows, catalogRow{key: []byte{topologyPrefix[0], metaFamily}, value: append(raw, t.incarnation...)})
	}
	if t.phase != nil && (previous == nil || t.phase != previous.phase) {
		raw, err := json.Marshal(t.phase)
		if err != nil {
			return nil, err
		}
		rows = append(rows, catalogRow{key: []byte{topologyPrefix[0], phaseFamily}, value: raw})
	}
	if t.automatic != nil && (previous == nil || t.automatic != previous.automatic) {
		raw, err := json.Marshal(t.automatic)
		if err != nil {
			return nil, err
		}
		rows = append(rows, catalogRow{key: []byte{topologyPrefix[0], automaticFamily}, value: raw})
	}
	if t.protocol != nil && (previous == nil || t.protocol != previous.protocol) {
		raw, err := marshalProtocolState(t.protocol)
		if err != nil {
			return nil, err
		}
		rows = append(rows, catalogRow{key: []byte{topologyPrefix[0], protocolFamily}, value: raw})
	}
	if t.topics != nil && (previous == nil || previous.topics != t.topics) {
		raw, err := json.Marshal(t.topics)
		if err != nil {
			return nil, err
		}
		rows = append(rows, catalogRow{key: []byte{topologyPrefix[0], topicsFamily}, value: raw})
	}
	if t.backup != nil && (previous == nil || t.backup != previous.backup) {
		raw, err := marshalBackupState(t.backup)
		if err != nil {
			return nil, err
		}
		rows = append(rows, catalogRow{key: []byte{topologyPrefix[0], backupFamily}, value: raw})
	}
	for _, id := range slices.Sorted(maps.Keys(t.routes)) {
		route := t.routes[id]
		if previous != nil && previous.routes[id] == route {
			continue
		}
		value, err := proto.MarshalOptions{Deterministic: true}.Marshal(route)
		if err != nil {
			return nil, err
		}
		rows = append(rows, catalogRow{key: topologyIDKey(routeFamily, id), value: value})
	}
	if previous != nil {
		for _, id := range slices.Sorted(maps.Keys(previous.routes)) {
			if t.routes[id] == nil {
				rows = append(rows, catalogRow{key: topologyIDKey(routeFamily, id), deleted: true})
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(t.stores)) {
		store := t.stores[id]
		if previous != nil && previous.stores[id] == store {
			continue
		}
		value, err := proto.MarshalOptions{Deterministic: true}.Marshal(store)
		if err != nil {
			return nil, err
		}
		rows = append(rows, catalogRow{key: topologyIDKey(storeFamily, id), value: value})
	}
	return rows, nil
}

func topologyIDKey(family byte, id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{topologyPrefix[0], family}, id)
}

func readTopology(rows []catalogRow) (*topology, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	t := newTopology(nil)
	for _, row := range rows {
		if err := t.loadRow(row); err != nil {
			return nil, err
		}
	}
	if err := t.validate(); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *topology) loadRow(row catalogRow) error {
	switch {
	case len(row.key) < 2 || row.key[0] != topologyPrefix[0]:
	case row.key[1] == metaFamily && len(row.key) == 2 && len(row.value) > 16:
		if t.incarnation == nil {
			t.shardIDs = binary.BigEndian.Uint64(row.value)
			t.replicaIDs = binary.BigEndian.Uint64(row.value[8:])
			t.incarnation = bytes.Clone(row.value[16:])
			return nil
		}
	case row.key[1] == routeFamily && len(row.key) == 10:
		id := binary.BigEndian.Uint64(row.key[2:])
		route := new(cluster.ShardRoute)
		if err := proto.Unmarshal(row.value, route); err != nil {
			return err
		}
		if route.GetTarget().GetShardId() == id && id > 1 && t.routes[id] == nil {
			t.routes[id] = route
			return nil
		}
	case row.key[1] == storeFamily && len(row.key) == 10:
		id := binary.BigEndian.Uint64(row.key[2:])
		store := new(cluster.StoreEndpoint)
		if err := proto.Unmarshal(row.value, store); err != nil {
			return err
		}
		if store.StoreId == id && validEndpoint(store) && t.stores[id] == nil {
			t.stores[id] = store
			return nil
		}
	case row.key[1] == operationFamily && len(row.key) == 18:
		id := [16]byte(row.key[2:])
		op, err := unmarshalOperation(row.value)
		if err != nil {
			return err
		}
		if bytes.Equal(op.intent.GetId().GetRequestId(), id[:]) && proto.Equal(op.intent.GetId(), op.status.Id) &&
			t.operations[id] == nil {
			t.operations[id] = op
			return nil
		}
	case row.key[1] == phaseFamily && len(row.key) == 2 && t.phase == nil:
		t.phase = new(phaseSeal)
		return json.Unmarshal(row.value, t.phase)
	case row.key[1] == automaticFamily && len(row.key) == 2 && t.automatic == nil:
		t.automatic = new(AutomaticPolicy)
		return json.Unmarshal(row.value, t.automatic)
	case row.key[1] == protocolFamily && len(row.key) == 2 && t.protocol == nil:
		var err error
		t.protocol, err = unmarshalProtocolState(row.value)
		return err
	case row.key[1] == topicsFamily && len(row.key) == 2 && t.topics == nil:
		t.topics = new(messaging.Registry)
		return json.Unmarshal(row.value, t.topics)
	case row.key[1] == backupFamily && len(row.key) == 2 && t.backup == nil:
		var err error
		t.backup, err = unmarshalBackupState(row.value)
		return err
	}
	return fmt.Errorf("invalid or duplicate catalog topology key %x", row.key)
}

func (t *topology) validate() error {
	if len(t.incarnation) == 0 || len(t.routes) == 0 {
		return ErrInvalid
	}
	for _, route := range t.routes {
		if err := t.validateRoute(route); err != nil {
			return err
		}
	}
	t.orderRoutes()
	for i, route := range t.ordered {
		start, end := route.Range.Start, route.Range.End
		if (i == 0 && len(start) != 0) || (i > 0 && (!validPhysicalKey(start) || !bytes.Equal(start, t.ordered[i-1].Range.End))) ||
			(i == len(t.ordered)-1 && len(end) != 0) || (i < len(t.ordered)-1 && (!validPhysicalKey(end) || bytes.Compare(start, end) >= 0)) {
			return fmt.Errorf("catalog routes do not form a contiguous partition")
		}
	}
	for _, op := range t.operations {
		if !bytes.Equal(t.incarnation, op.status.Id.ClusterIncarnation) ||
			(op.status.State != inProgress && op.status.State != succeeded && op.status.State != failed) {
			return fmt.Errorf("invalid persisted topology operation")
		}
		if op.status.State == failed &&
			((op.step.GetId().GetKind() != fenceParent && op.step.GetId().GetKind() != fenceMergeSource) ||
				op.status.Detail == "" || len(op.completed) != 0) {
			return fmt.Errorf("invalid persisted topology rejection")
		}
		if op.step != nil {
			if err := t.validateStep(op); err != nil {
				return err
			}
		} else if op.status.State != succeeded || op.intent.GetRegisterStore() == nil {
			return fmt.Errorf("invalid persisted register operation")
		}
	}
	if err := t.validateProtocol(); err != nil {
		return err
	}
	return t.validateAutomatic()
}

func (t *topology) validateRoute(route *cluster.ShardRoute) error {
	target := route.GetTarget()
	if target.GetShardId() <= 1 || target.ShardId > t.shardIDs || route.Range == nil ||
		target.RangeEpoch == 0 || target.MembershipVersion == 0 || !bytes.Equal(target.ClusterIncarnation, t.incarnation) {
		return fmt.Errorf("invalid catalog shard target")
	}
	peers := make(map[uint64]bool, len(route.Replicas))
	hosts := make(map[uint64]bool, len(route.Replicas))
	for _, replica := range route.Replicas {
		storeID := replica.GetStore().GetStoreId()
		replicaID := replica.GetReplicaId()
		if replicaID == 0 || replicaID > t.replicaIDs || peers[replicaID] || hosts[storeID] ||
			t.stores[storeID] == nil || !proto.Equal(replica.Store, t.stores[storeID]) {
			return fmt.Errorf("invalid catalog replica assignment")
		}
		peers[replicaID], hosts[storeID] = true, true
	}
	if len(peers) == 0 {
		return fmt.Errorf("catalog shard has no replica")
	}
	return nil
}

func (t *topology) validateStep(op *operation) error {
	step := op.step
	if !proto.Equal(step.GetId().GetChange(), op.status.Id) {
		return fmt.Errorf("catalog operation and step IDs differ")
	}
	if err := t.validateRoute(step.Source); err != nil {
		return err
	}
	switch step.Id.Kind {
	case fenceParent, bootstrapChild:
		if op.intent.GetSplitShard() == nil || step.GetChild() == nil {
			return fmt.Errorf("catalog split has no child assignment")
		}
		if err := t.validateRoute(step.GetChild()); err != nil {
			return err
		}
	case fenceMergeSource, absorbMergeSource, retireMergeSource:
		merge := step.GetMerge()
		if op.intent.GetMergeShard() == nil || merge == nil {
			return fmt.Errorf("catalog merge has no merge assignment")
		}
		if err := t.validateRoute(merge.GetLeftTarget()); err != nil {
			return err
		}
		if err := t.validateRoute(merge.GetRightSource()); err != nil {
			return err
		}
		if err := t.validateRoute(merge.GetMergedRoute()); err != nil {
			return err
		}
	case addLearner, promoteLearner, transferLeader, removeVoter:
		replacement := step.GetReplacement()
		if op.intent.GetMoveReplica() == nil || replacement.GetIncoming().GetReplicaId() == 0 ||
			replacement.GetIncoming().GetReplicaId() > t.replicaIDs || replacement.GetOutgoingReplicaId() == 0 ||
			t.stores[replacement.GetIncoming().GetStore().GetStoreId()] == nil {
			return fmt.Errorf("catalog move has no replacement assignment")
		}
	default:
		return fmt.Errorf("unknown catalog topology phase")
	}
	return nil
}

func applyRows(metrics telemetry.TarpDatabase, db *tarp.DB, rows []catalogRow, batch *tarp.WriteBatch) error {
	for _, row := range rows {
		if row.deleted {
			batch.Delete(row.key)
		} else {
			batch.Put(row.key, row.value)
		}
	}
	return metrics.Apply(db, batch)
}
