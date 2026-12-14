package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const (
	unpreparedMode = 0
	onePhaseMode   = 1
	twoPhaseMode   = 2

	onePhasePrimarySuffixTag   byte = 1
	onePhasePrimarySuffixBytes      = 1 + sha256.Size
	maxPrimaryKeyBytes              = 1 + MaxKeyspaceBytes + 1 + 2*MaxKeyBytes + 2 + onePhasePrimarySuffixBytes
)

var deterministic = proto.MarshalOptions{Deterministic: true}

type primaryRecord struct {
	observedAt  uint64
	mode        byte
	txn         *cluster.TxnRef
	requestHash [32]byte
	minimum     uint64
	manifest    *cluster.PrimaryPrewrite
	status      *cluster.PrimaryStatus
}

type intentRecord struct {
	txn      *cluster.TxnRef
	hash     [32]byte
	minimum  uint64
	mutation *kv.Mutation
}

func primaryKey(txn *cluster.TxnRef) []byte {
	if txn.GetStartTs() != 0 {
		return keyedTimestamp(primaryFamily, txn.Keyspace, txn.PrimaryKey, txn.StartTs)
	}
	sum := sha256.Sum256(appendField(appendField(nil, []byte(txn.GetCoordinatorId())), txn.GetAttemptId()))
	prefix := orderedKey(primaryFamily, txn.Keyspace, txn.PrimaryKey)
	out := make([]byte, 0, len(prefix)+onePhasePrimarySuffixBytes)
	out = append(out, prefix...)
	out = append(out, onePhasePrimarySuffixTag)
	return append(out, sum[:]...)
}

func decidedKey(txn *cluster.TxnRef, key []byte) []byte {
	return keyedTimestamp(decidedFamily, txn.Keyspace, key, txn.StartTs)
}

func lookup(ctx context.Context, snapshot keyGetter, key []byte) ([]byte, error) {
	raw, err := snapshot.GetContext(ctx, key)
	if errors.Is(err, tarp.ErrNotFound) {
		return nil, nil
	}
	return raw, err
}

func storePrimary(batch txnWrites, record primaryRecord) error {
	raw := binary.BigEndian.AppendUint64([]byte{1, record.mode}, record.minimum)
	raw = append(raw, record.requestHash[:]...)
	for _, field := range []proto.Message{record.txn, record.manifest, record.status} {
		encoded, err := deterministic.Marshal(field)
		if err != nil {
			return err
		}
		raw = appendField(raw, encoded)
	}
	batch.Put(primaryKey(record.txn), raw)
	if record.mode == twoPhaseMode {
		if record.status.GetPending() != nil || len(record.manifest.GetParticipantKeys()) > 1 {
			batch.Put(workKey(record.txn), []byte{1})
		} else {
			batch.Delete(workKey(record.txn))
		}
	}
	return nil
}

func loadPrimary(ctx context.Context, snapshot keyGetter, txn *cluster.TxnRef) (*primaryRecord, error) {
	raw, err := lookup(ctx, snapshot, primaryKey(txn))
	if err != nil || raw == nil {
		return nil, err
	}
	record, err := decodePrimary(raw)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(record.txn, txn) {
		return nil, ErrTxnConflict
	}
	return record, nil
}

func decodePrimary(raw []byte) (*primaryRecord, error) {
	if len(raw) != 0 && raw[0] == compactPrimaryVersion {
		return decodeCompactPrimary(raw)
	}
	if len(raw) < 42 || raw[0] != 1 || raw[1] > twoPhaseMode {
		return nil, errCorrupt
	}
	record := &primaryRecord{
		mode: raw[1], minimum: binary.BigEndian.Uint64(raw[2:]),
		txn: new(cluster.TxnRef), manifest: new(cluster.PrimaryPrewrite), status: new(cluster.PrimaryStatus),
	}
	copy(record.requestHash[:], raw[10:42])
	remainder := raw[42:]
	for _, field := range []proto.Message{record.txn, record.manifest, record.status} {
		encoded, tail, ok := readField(remainder)
		if !ok || proto.Unmarshal(encoded, field) != nil {
			return nil, errCorrupt
		}
		remainder = tail
	}
	if len(remainder) != 0 || record.status.State == nil {
		return nil, errCorrupt
	}
	return record, nil
}

func storeIntent(batch txnWrites, key []byte, intent intentRecord) error {
	encoded, err := deterministic.Marshal(intent.txn)
	if err != nil {
		return err
	}
	mutation, err := deterministic.Marshal(intent.mutation)
	if err != nil {
		return err
	}
	raw := binary.BigEndian.AppendUint64([]byte{1}, intent.minimum)
	raw = append(raw, intent.hash[:]...)
	raw = appendField(appendField(raw, encoded), mutation)
	address := addressKey(indexFamily, intent.txn.Keyspace, key)
	batch.Put(address, []byte{1})
	batch.Put(addressKey(intentFamily, intent.txn.Keyspace, key), raw)
	return nil
}

func loadIntent(ctx context.Context, snapshot keyGetter, keyspace string, key []byte) (*intentRecord, error) {
	raw, err := lookup(ctx, snapshot, addressKey(intentFamily, keyspace, key))
	if err != nil || raw == nil {
		return nil, err
	}
	return decodeIntent(raw, keyspace, key)
}

func decodeIntent(raw []byte, keyspace string, key []byte) (*intentRecord, error) {
	if len(raw) < 41 || raw[0] != 1 {
		return nil, errCorrupt
	}
	encoded, tail, ok := readField(raw[41:])
	if !ok {
		return nil, errCorrupt
	}
	mutation, remaining, ok := readField(tail)
	if !ok || len(remaining) != 0 {
		return nil, errCorrupt
	}
	result := &intentRecord{txn: new(cluster.TxnRef), minimum: binary.BigEndian.Uint64(raw[1:])}
	copy(result.hash[:], raw[9:41])
	if err := proto.Unmarshal(encoded, result.txn); err != nil {
		return nil, errCorrupt
	}
	if len(mutation) != 0 {
		result.mutation = new(kv.Mutation)
		if err := proto.Unmarshal(mutation, result.mutation); err != nil || !validMutation(result.mutation) ||
			!bytes.Equal(result.mutation.Key, key) {
			return nil, errCorrupt
		}
	}
	if result.txn.Keyspace != keyspace || result.minimum <= result.txn.StartTs {
		return nil, errCorrupt
	}
	return result, nil
}

func decidedIntent(snapshot keyGetter, txn *cluster.TxnRef, key []byte, hash [32]byte) (uint64, error) {
	raw, err := lookup(context.Background(), snapshot, decidedKey(txn, key))
	if err != nil || raw == nil {
		return 0, err
	}
	d, err := decodeKeyDecision(raw)
	if err != nil {
		return 0, err
	}
	if d.commit == 0 || hash != d.hash {
		return 0, ErrTxnConflict
	}
	return d.minimum, nil
}

func committedStatus(timestamp uint64) *cluster.PrimaryStatus {
	return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Committed{Committed: &cluster.Committed{CommitTs: timestamp}}}
}

func abortedStatus() *cluster.PrimaryStatus {
	return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_RolledBack{RolledBack: &cluster.RolledBack{}}}
}

func unknownStatus() *cluster.PrimaryStatus {
	return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Unknown{Unknown: &cluster.Unknown{}}}
}

func pendingStatus() *cluster.PrimaryStatus {
	return &cluster.PrimaryStatus{State: &cluster.PrimaryStatus_Pending{Pending: &cluster.Pending{}}}
}

func matchesCheck(check *kv.Check, current version, incarnation []byte) bool {
	exists := current.timestamp != 0 && !current.deleted
	switch condition := check.Condition.(type) {
	case *kv.Check_Existence:
		return exists == (condition.Existence == kv.Existence_EXISTENCE_PRESENT)
	case *kv.Check_Revision:
		return exists && bytes.Equal(condition.Revision, Revision(incarnation, current.timestamp))
	default:
		return false
	}
}

func applyVersion(batch txnWrites, next *state, keyspace string, mutation *kv.Mutation, current version, ts uint64) {
	var value []byte
	switch operation := mutation.Operation.(type) {
	case *kv.Mutation_PutValue:
		value = append([]byte{0}, operation.PutValue...)
	case *kv.Mutation_Delete:
		if current.timestamp == 0 || current.deleted {
			return
		}
		value = []byte{1}
	}
	index := []byte{1}
	if len(value) == 1 && value[0] == 1 {
		// The latest delete stamp lets GC identify dead scan candidates
		// without loading every full user value.
		index = binary.BigEndian.AppendUint64([]byte{0}, ts)
	}
	batch.Put(addressKey(indexFamily, keyspace, mutation.Key), index)
	batch.Put(keyedTimestamp(versionFamily, keyspace, mutation.Key, ts), value)
	next.mutations++
	next.lastCommit = max(ts, next.lastCommit)
}

func hashFields(fields ...proto.Message) ([32]byte, error) {
	var raw []byte
	for _, field := range fields {
		payload, err := deterministic.Marshal(field)
		if err != nil {
			return [32]byte{}, err
		}
		raw = appendField(raw, payload)
	}
	return sha256.Sum256(raw), nil
}

// The read view covers the entire observed Keyspace on this shard. Include
// the anchor in the ordinary transaction manifest even for an empty range.
func guardMatches(check *kv.Check, current version, prior state, target *cluster.ShardTarget, space string) bool {
	if len(check.ReadView) != 0 {
		if _, err := stateViewToken(prior, target, space, ^uint64(0), check.ReadView); err != nil {
			return false
		}
		if check.Condition == nil {
			return true
		}
	}
	return matchesCheck(check, current, target.ClusterIncarnation)
}
