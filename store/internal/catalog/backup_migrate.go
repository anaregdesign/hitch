package catalog

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

// Format1SnapshotState describes the verified topology metadata extracted from
// a Format-1 (v0.4.0) catalog.bin backup artifact.
type Format1SnapshotState struct {
	Index       uint64
	Timestamp   uint64
	Command     byte
	Outcome     []byte
	Incarnation []byte
	Routes      []*cluster.ShardRoute
	Stores      []*cluster.StoreEndpoint
	VoterStores []*cluster.StoreEndpoint
	phase       *phaseSeal
	automatic   *AutomaticPolicy
}

// InspectFormat1Snapshot validates a Format-1 catalog.bin snapshot against the
// cut's index, timestamp, and incarnation and ensures no topology operation was
// active at the cut before any output is emitted.
func InspectFormat1Snapshot(index, timestamp uint64, incarnation, data []byte) (Format1SnapshotState, error) {
	var legacy Format1SnapshotState
	if !bytes.HasPrefix(data, format) {
		return legacy, errors.New("unsupported Format-1 catalog snapshot format")
	}
	raw := data[len(format):]
	if len(raw) < 17 {
		return legacy, errors.New("incomplete Format-1 catalog snapshot")
	}
	applied, value, command, err := decodeState(raw[:17])
	if err != nil || applied != index || value != timestamp {
		return legacy, errors.New("Format-1 catalog snapshot does not match manifest index or timestamp")
	}
	outcome, raw, err := readField(raw[17:])
	if err != nil {
		return legacy, err
	}

	var metaIncarnation []byte
	routesByID := make(map[uint64]*cluster.ShardRoute)
	storesByID := make(map[uint64]*cluster.StoreEndpoint)
	seenOps := make(map[[16]byte]bool)
	var phase *phaseSeal
	var automatic *AutomaticPolicy

	for len(raw) > 0 {
		key, tail, err := readField(raw)
		if err != nil {
			return legacy, err
		}
		rowVal, tail, err := readField(tail)
		if err != nil {
			return legacy, err
		}
		raw = tail

		switch {
		case len(key) < 2 || key[0] != topologyPrefix[0]:
			return legacy, errors.New("unexpected row prefix in Format-1 catalog snapshot")
		case key[1] == metaFamily && len(key) == 2 && len(rowVal) > 16 && metaIncarnation == nil:
			metaIncarnation = bytes.Clone(rowVal[16:])
		case key[1] == routeFamily && len(key) == 10:
			id := binary.BigEndian.Uint64(key[2:])
			route := new(cluster.ShardRoute)
			if err := proto.Unmarshal(rowVal, route); err != nil {
				return legacy, err
			}
			if route.GetTarget().GetShardId() != id || id <= 1 || routesByID[id] != nil {
				return legacy, errors.New("invalid shard route in Format-1 catalog snapshot")
			}
			routesByID[id] = route
		case key[1] == storeFamily && len(key) == 10:
			id := binary.BigEndian.Uint64(key[2:])
			store := new(cluster.StoreEndpoint)
			if err := proto.Unmarshal(rowVal, store); err != nil {
				return legacy, err
			}
			if store.StoreId != id || !validEndpoint(store) || storesByID[id] != nil {
				return legacy, errors.New("invalid Store endpoint in Format-1 catalog snapshot")
			}
			storesByID[id] = store
		case key[1] == operationFamily && len(key) == 18:
			id := [16]byte(key[2:])
			if seenOps[id] {
				return legacy, errors.New("duplicate topology operation in Format-1 catalog snapshot")
			}
			seenOps[id] = true
			op, err := unmarshalOperation(rowVal)
			if err != nil {
				return legacy, err
			}
			if !bytes.Equal(op.intent.GetId().GetRequestId(), id[:]) || !proto.Equal(op.intent.GetId(), op.status.Id) {
				return legacy, errors.New("corrupt topology operation in Format-1 catalog snapshot")
			}
			if op.topologyActive() {
				return legacy, errors.New("Format-1 catalog still has unfinished topology work")
			}
		case key[1] == phaseFamily && len(key) == 2 && phase == nil:
			phase = new(phaseSeal)
			if err := json.Unmarshal(rowVal, phase); err != nil {
				return legacy, err
			}
		case key[1] == automaticFamily && len(key) == 2 && automatic == nil:
			automatic = new(AutomaticPolicy)
			if err := json.Unmarshal(rowVal, automatic); err != nil {
				return legacy, err
			}
		default:
			return legacy, errors.New("invalid or duplicate metadata row in Format-1 catalog snapshot")
		}
	}

	if len(metaIncarnation) == 0 || !bytes.Equal(metaIncarnation, incarnation) {
		return legacy, errors.New("Format-1 catalog snapshot incarnation disagrees with manifest")
	}
	if len(routesByID) == 0 || len(storesByID) < 3 {
		return legacy, errors.New("Format-1 catalog snapshot is missing shard routes or Stores")
	}

	for _, id := range slices.Sorted(maps.Keys(storesByID)) {
		legacy.Stores = append(legacy.Stores, proto.CloneOf(storesByID[id]))
	}
	legacyRoutes := make([]*cluster.ShardRoute, 0, len(routesByID))
	for _, id := range slices.Sorted(maps.Keys(routesByID)) {
		legacyRoutes = append(legacyRoutes, proto.CloneOf(routesByID[id]))
	}
	slices.SortFunc(legacyRoutes, func(a, b *cluster.ShardRoute) int {
		return bytes.Compare(a.GetRange().GetStart(), b.GetRange().GetStart())
	})

	var voterStores []*cluster.StoreEndpoint
	for _, rep := range legacyRoutes[0].GetReplicas() {
		if rep.GetLearner() {
			return legacy, errors.New("Format-1 catalog route contains a pending learner")
		}
		ep := storesByID[rep.GetStore().GetStoreId()]
		if ep == nil {
			return legacy, errors.New("Format-1 catalog route references an unknown Store")
		}
		voterStores = append(voterStores, proto.CloneOf(ep))
	}
	slices.SortFunc(voterStores, func(a, b *cluster.StoreEndpoint) int {
		if a.StoreId < b.StoreId {
			return -1
		}
		if a.StoreId > b.StoreId {
			return 1
		}
		return 0
	})
	if len(voterStores) != 3 {
		return legacy, errors.New("Format-1 catalog route must have three voter replicas")
	}

	legacy.Index = index
	legacy.Timestamp = timestamp
	legacy.Command = command
	legacy.Outcome = bytes.Clone(outcome)
	legacy.Incarnation = bytes.Clone(incarnation)
	legacy.Routes = legacyRoutes
	legacy.VoterStores = voterStores
	legacy.phase = phase
	legacy.automatic = automatic
	return legacy, nil
}

// BuildFormat2Snapshot constructs a canonical Format-2 catalog.bin snapshot and
// contiguous ShardRoute partition over splits from a verified Format-1 state.
func BuildFormat2Snapshot(legacy Format1SnapshotState, splits [][]byte) ([]byte, []*cluster.ShardRoute, error) {
	if len(splits) > 32 {
		return nil, nil, errors.New("Format-2 catalog migration supports at most 32 split boundaries")
	}
	var prevSplit []byte
	for _, split := range splits {
		if !mvcc.ValidPhysicalPosition(split) || bytes.Compare(split, mvcc.MinPhysicalPosition) <= 0 ||
			(prevSplit != nil && bytes.Compare(prevSplit, split) >= 0) {
			return nil, nil, errors.New("translated Format-2 split boundaries must be strictly ascending above MinPhysicalPosition")
		}
		prevSplit = split
	}

	next := newTopology(bytes.Clone(legacy.Incarnation))
	for _, ep := range legacy.Stores {
		next.stores[ep.StoreId] = proto.CloneOf(ep)
	}
	nextReplicaID := uint64(0)
	routes := make([]*cluster.ShardRoute, 0, len(splits)+1)
	for i := 0; i <= len(splits); i++ {
		shardID := uint64(i + 2)
		bounds := &cluster.PhysicalKeyRange{}
		if i > 0 {
			bounds.Start = bytes.Clone(splits[i-1])
		}
		if i < len(splits) {
			bounds.End = bytes.Clone(splits[i])
		}
		replicas := make([]*cluster.ShardReplica, 0, 3)
		for _, store := range legacy.VoterStores {
			nextReplicaID++
			replicas = append(replicas, &cluster.ShardReplica{
				ReplicaId: nextReplicaID,
				Store:     proto.CloneOf(store),
			})
		}
		route := &cluster.ShardRoute{
			Target: &cluster.ShardTarget{
				ClusterIncarnation: bytes.Clone(legacy.Incarnation),
				ShardId:            shardID,
				RangeEpoch:         1,
				MembershipVersion:  1,
			},
			Range:    bounds,
			Replicas: replicas,
		}
		next.routes[shardID] = route
		next.shardIDs = shardID
		routes = append(routes, proto.CloneOf(route))
	}
	next.replicaIDs = nextReplicaID
	next.phase = legacy.phase
	if legacy.automatic != nil {
		cleaned := *legacy.automatic
		cleaned.Evidence = nil
		next.automatic = &cleaned
	}
	if err := next.validate(); err != nil {
		return nil, nil, err
	}
	if err := next.validatePhase(legacy.Timestamp); err != nil {
		return nil, nil, err
	}

	rows, err := topologyRows(next, nil)
	if err != nil {
		return nil, nil, err
	}
	slices.SortFunc(rows, func(a, b catalogRow) int {
		return bytes.Compare(a.key, b.key)
	})

	encoded := append(bytes.Clone(format), encodeState(legacy.Index, legacy.Timestamp, legacy.Command)...)
	if len(encoded)+4+len(legacy.Outcome) > MaxSnapshotBytes {
		return nil, nil, checkpoint.ErrSize
	}
	encoded = appendField(encoded, legacy.Outcome)
	for _, row := range rows {
		if len(encoded)+8+len(row.key)+len(row.value) > MaxSnapshotBytes {
			return nil, nil, checkpoint.ErrSize
		}
		encoded = appendField(appendField(encoded, row.key), row.value)
	}
	return encoded, routes, nil
}
