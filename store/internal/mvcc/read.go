package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"sync"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const maxReadPins = 1024

type PendingIntentError struct {
	Transaction *cluster.TxnRef
	Key         []byte
	Cause       error
}

func (e *PendingIntentError) Error() string { return ErrPending.Error() }
func (e *PendingIntentError) Unwrap() error { return ErrPending }

type primaryResolverKey struct{}

type primaryResolver struct {
	get func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error)
	mu  sync.Mutex
	// Only immutable terminal decisions are cached within a request.
	states map[[32]byte]*cluster.PrimaryStatus
}

// WithPrimaryResolver lets a pinned read interpret a secondary using an
// authoritative primary decision while retaining the original read timestamp.
func WithPrimaryResolver(ctx context.Context, resolve func(context.Context, *cluster.TxnRef) (*cluster.PrimaryStatus, error)) context.Context {
	if resolve == nil {
		return ctx
	}
	return context.WithValue(ctx, primaryResolverKey{}, &primaryResolver{
		get: resolve, states: make(map[[32]byte]*cluster.PrimaryStatus),
	})
}

func readPrimary(ctx context.Context, txn *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
	resolver, _ := ctx.Value(primaryResolverKey{}).(*primaryResolver)
	if resolver == nil {
		return nil, nil
	}
	hash, err := hashFields(txn)
	if err != nil {
		return nil, err
	}
	resolver.mu.Lock()
	saved := resolver.states[hash]
	resolver.mu.Unlock()
	if saved != nil {
		return saved, nil
	}
	result, err := resolver.get(ctx, txn)
	if err == nil && (result.GetCommitted() != nil || result.GetRolledBack() != nil) {
		resolver.mu.Lock()
		resolver.states[hash] = proto.CloneOf(result)
		resolver.mu.Unlock()
	}
	return result, err
}

// ReadPin owns an immutable local snapshot captured after a quorum barrier or
// when the corresponding read fence applies. Close releases the pin.
type ReadPin struct {
	m         *Machine
	timestamp uint64
	hash      [32]byte
	snapshot  *tarp.Snapshot
	err       error
}

func (m *Machine) PinRead(timestamp uint64) (*ReadPin, error) {
	if timestamp == 0 {
		return nil, ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if len(m.readPins)+len(m.currentPins) >= maxReadPins {
		return nil, ErrTooLarge
	}
	if m.readPins[timestamp] != nil {
		return nil, ErrInvalid
	}
	pin := &ReadPin{m: m, timestamp: timestamp}
	m.readPins[timestamp] = pin
	return pin, nil
}

// PinCurrentRead is called after the routed Raft group's read barrier.
// Ownership, intent eligibility, and snapshot capture share the apply lock.
// A nil pin with no error requests the timestamped path for primary resolution.
func (m *Machine) PinCurrentRead(request proto.Message) (*ReadPin, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	var err error
	switch request := request.(type) {
	case *cluster.GetRequest:
		err = m.checkGet(request)
	case *cluster.BatchGetRequest:
		err = m.checkBatchGet(request)
	case *cluster.ScanRequest:
		err = m.checkScan(request)
	default:
		return nil, ErrInvalid
	}
	if err != nil {
		return nil, err
	}
	if m.state.intents != 0 {
		return nil, nil
	}
	if len(m.readPins)+len(m.currentPins) >= maxReadPins {
		return nil, ErrTooLarge
	}
	// MaxUint64 selects all materialized versions in this snapshot. It is
	// never allocated, proposed as a fence, or published as a revision.
	command, err := FenceCommand(math.MaxUint64, request)
	if err != nil {
		return nil, err
	}
	snapshot, err := m.db.Snapshot()
	if err != nil {
		return nil, err
	}
	pin := &ReadPin{m: m, timestamp: math.MaxUint64, hash: sha256.Sum256(command), snapshot: snapshot}
	if m.currentPins == nil {
		m.currentPins = make(map[*ReadPin]struct{})
	}
	m.currentPins[pin] = struct{}{}
	return pin, nil
}

func (m *Machine) captureRead(timestamp uint64, raw []byte) {
	pin := m.readPins[timestamp]
	if pin == nil || pin.snapshot != nil || pin.err != nil {
		return
	}
	pin.hash = sha256.Sum256(raw)
	pin.snapshot, pin.err = m.db.Snapshot()
}

func (pin *ReadPin) Close() error {
	pin.m.mu.Lock()
	if pin.m.readPins[pin.timestamp] == pin {
		delete(pin.m.readPins, pin.timestamp)
	}
	delete(pin.m.currentPins, pin)
	snapshot := pin.detachSnapshot()
	pin.m.mu.Unlock()
	if snapshot != nil {
		return snapshot.Close()
	}
	return nil
}

func (pin *ReadPin) detachSnapshot() *tarp.Snapshot {
	snapshot := pin.snapshot
	pin.snapshot = nil
	return snapshot
}

func (pin *ReadPin) readSnapshot(request proto.Message) (*tarp.Snapshot, error) {
	command, err := FenceCommand(pin.timestamp, request)
	if err != nil {
		return nil, err
	}
	pin.m.mu.Lock()
	defer pin.m.mu.Unlock()
	if pin.err != nil {
		return nil, pin.err
	}
	if pin.snapshot == nil || pin.hash != sha256.Sum256(command) {
		return nil, errors.New("no snapshot is pinned for the request")
	}
	return pin.snapshot, nil
}

func (m *Machine) applyFence(next *state, kind byte, payload []byte) (uint64, error) {
	if len(payload) < 8 {
		return 0, errCorrupt
	}
	timestamp := binary.BigEndian.Uint64(payload)
	if timestamp == 0 {
		return 0, ErrInvalid
	}
	if err := m.checkRead(kind, payload[8:]); err != nil {
		return 0, err
	}
	next.fence = max(next.fence, timestamp)
	return timestamp, nil
}

func (m *Machine) checkRead(kind byte, payload []byte) error {
	switch kind {
	case fenceGet:
		request := new(cluster.GetRequest)
		if err := unmarshalCommand(payload, request); err != nil {
			return err
		}
		return m.checkGet(request)
	case fenceBatch:
		request := new(cluster.BatchGetRequest)
		if err := unmarshalCommand(payload, request); err != nil {
			return err
		}
		return m.checkBatchGet(request)
	case fenceScan:
		request := new(cluster.ScanRequest)
		if err := unmarshalCommand(payload, request); err != nil {
			return err
		}
		return m.checkScan(request)
	case fencePrimary:
		request := new(cluster.GetPrimaryStatusRequest)
		if err := unmarshalCommand(payload, request); err != nil {
			return err
		}
		if err := checkTarget(request.Target, m.target); err != nil {
			return err
		}
		txn := request.GetTransaction()
		if err := validateTxn(request.Target, txn); err != nil {
			return err
		}
		return m.owns(txn.KeyspaceId, txn.PrimaryKey)
	}
	return nil
}

func (m *Machine) checkGet(request *cluster.GetRequest) error {
	if err := checkTarget(request.GetTarget(), m.target); err != nil {
		return err
	}
	input := request.GetRequest()
	if len(input.GetReadView()) > MaxReadViewBytes {
		return ErrReadView
	}
	return m.owns(input.GetKeyspaceId(), input.GetKey())
}

func (m *Machine) checkBatchGet(request *cluster.BatchGetRequest) error {
	if err := checkTarget(request.GetTarget(), m.target); err != nil {
		return err
	}
	input := request.GetRequest()
	if len(input.GetReadView()) > MaxReadViewBytes {
		return ErrReadView
	}
	if len(input.GetKeys()) == 0 {
		return ErrInvalid
	}
	if len(input.GetKeys()) > MaxOperations || proto.Size(input) > MaxPublicBytes {
		return ErrTooLarge
	}
	for _, key := range input.Keys {
		if err := m.owns(input.KeyspaceId, key); err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) checkScan(request *cluster.ScanRequest) error {
	if err := checkTarget(request.GetTarget(), m.target); err != nil {
		return err
	}
	return m.scanRange(request)
}

func (pin *ReadPin) Get(ctx context.Context, request *cluster.GetRequest) (*cluster.GetResponse, error) {
	snapshot, err := pin.readSnapshot(request)
	if err != nil {
		return nil, err
	}
	input := request.Request
	view, err := readView(snapshot, request.Target, input.KeyspaceId, pin.timestamp, input.ReadView)
	if err != nil {
		return nil, err
	}
	record, err := pin.readRecord(ctx, snapshot, request.Target, input.KeyspaceId, input.Key)
	if err != nil {
		return nil, err
	}
	return &cluster.GetResponse{Response: &kv.GetResponse{Record: record, ReadView: view}}, nil
}

func (pin *ReadPin) BatchGet(ctx context.Context, request *cluster.BatchGetRequest) (*cluster.BatchGetResponse, error) {
	snapshot, err := pin.readSnapshot(request)
	if err != nil {
		return nil, err
	}
	input := request.Request
	view, err := readView(snapshot, request.Target, input.KeyspaceId, pin.timestamp, input.ReadView)
	if err != nil {
		return nil, err
	}
	response := &kv.BatchGetResponse{
		Results: make([]*kv.BatchGetResult, 0, len(input.Keys)), ReadView: view,
	}
	used := proto.Size(response)
	for _, key := range input.Keys {
		record, err := pin.readRecord(ctx, snapshot, request.Target, input.KeyspaceId, key)
		if err != nil {
			return nil, err
		}
		result := &kv.BatchGetResult{Record: record}
		used += protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(result))
		if used > MaxPublicBytes {
			return nil, ErrTooLarge
		}
		response.Results = append(response.Results, result)
	}
	return &cluster.BatchGetResponse{Response: response}, nil
}

func (pin *ReadPin) Scan(ctx context.Context, request *cluster.ScanRequest) (*cluster.ScanResponse, error) {
	snapshot, err := pin.readSnapshot(request)
	if err != nil {
		return nil, err
	}
	view, err := readView(snapshot, request.Target, request.KeyspaceId, pin.timestamp, request.ReadView)
	if err != nil {
		return nil, err
	}
	bounds := request.GetPhysicalRange()
	lower := append([]byte{indexFamily}, bounds.Start...)
	var upper []byte
	if bounds.End == nil {
		upper = prefixEnd(append([]byte{indexFamily}, Address(request.KeyspaceId, nil)...))
	} else {
		upper = append([]byte{indexFamily}, bounds.End...)
	}
	if request.PhysicalAfterKey != nil {
		lower = append(append([]byte{indexFamily}, request.PhysicalAfterKey...), 0)
	}
	limit := request.GetLimit()
	if limit == 0 {
		limit = 64
	}
	response := &cluster.ScanResponse{ReadView: view}
	used := proto.Size(response) + 2 // has_more field
	for key, err := range snapshot.KeysRange(ctx, lower, upper) {
		if err != nil {
			return nil, err
		}
		if len(key) < 6 {
			return nil, errCorrupt
		}
		record, err := pin.readRecord(ctx, snapshot, request.Target, request.KeyspaceId, key[5:])
		if err != nil {
			return nil, err
		}
		if record == nil {
			continue
		}
		used += protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(record))
		if len(response.Records) >= int(limit) || used > MaxPublicBytes {
			response.HasMore = true
			break
		}
		response.Records = append(response.Records, record)
	}
	return response, nil
}

func (pin *ReadPin) PrimaryStatus(ctx context.Context, request *cluster.GetPrimaryStatusRequest) (*cluster.GetPrimaryStatusResponse, error) {
	snapshot, err := pin.readSnapshot(request)
	if err != nil {
		return nil, err
	}
	record, err := loadPrimary(ctx, snapshot, request.Transaction)
	if err != nil {
		return nil, err
	}
	if record == nil {
		return &cluster.GetPrimaryStatusResponse{Status: unknownStatus()}, nil
	}
	return &cluster.GetPrimaryStatusResponse{Status: record.status}, nil
}

func readView(snapshot *tarp.Snapshot, target *cluster.ShardTarget, keyspace uint32, timestamp uint64, requested []byte) ([]byte, error) {
	raw, err := snapshot.Get(stateKey)
	if err != nil {
		return nil, err
	}
	state, err := decodeState(raw)
	if err != nil {
		return nil, err
	}
	if state.intents != 0 || state.lastCommit > timestamp {
		if len(requested) != 0 {
			return nil, ErrReadView
		}
		return nil, nil
	}
	body := append([]byte{1}, target.ClusterIncarnation...)
	body = binary.BigEndian.AppendUint64(body, target.ShardId)
	body = binary.BigEndian.AppendUint64(body, target.RangeEpoch)
	body = binary.BigEndian.AppendUint32(body, keyspace)
	body = binary.BigEndian.AppendUint64(body, state.mutations)
	digest := sha256.Sum256(body)
	if len(requested) != 0 && !bytes.Equal(requested, digest[:]) {
		return nil, ErrReadView
	}
	return digest[:], nil
}

type version struct {
	timestamp uint64
	value     []byte
	deleted   bool
}

func visibleVersion(ctx context.Context, snapshot *tarp.Snapshot, keyspace uint32, key []byte, timestamp uint64) (version, error) {
	prefix := orderedKey(versionFamily, keyspace, key)
	inclusive := binary.BigEndian.AppendUint64(bytes.Clone(prefix), timestamp)
	for entry, err := range snapshot.ScanRange(ctx, prefix, prefixEnd(inclusive), tarp.WithReverse()) {
		if err != nil {
			return version{}, err
		}
		if len(entry.Key) != len(prefix)+8 || len(entry.Value) == 0 || entry.Value[0] > 1 {
			return version{}, errCorrupt
		}
		return version{
			timestamp: binary.BigEndian.Uint64(entry.Key[len(prefix):]),
			value:     entry.Value[1:], deleted: entry.Value[0] == 1,
		}, nil
	}
	return version{}, nil
}

func (pin *ReadPin) readRecord(ctx context.Context, snapshot *tarp.Snapshot, target *cluster.ShardTarget, keyspace uint32, key []byte) (*kv.Record, error) {
	intent, err := loadIntent(ctx, snapshot, keyspace, key)
	if err != nil {
		return nil, err
	}
	record, err := visibleVersion(ctx, snapshot, keyspace, key, pin.timestamp)
	if err != nil {
		return nil, err
	}
	if intent != nil && intent.mutation != nil && intent.txn.StartTs < pin.timestamp {
		record, err = pin.readIntent(ctx, intent, key, record)
	}
	if err != nil || record.timestamp == 0 || record.deleted {
		return nil, err
	}
	return &kv.Record{Key: key, Value: record.value, Revision: Revision(target.ClusterIncarnation, record.timestamp)}, nil
}

func (pin *ReadPin) readIntent(ctx context.Context, intent *intentRecord, key []byte, current version) (version, error) {
	primary, err := readPrimary(ctx, intent.txn)
	if err != nil || (primary.GetCommitted() == nil && primary.GetRolledBack() == nil) {
		return version{}, &PendingIntentError{Transaction: intent.txn, Key: bytes.Clone(key), Cause: err}
	}
	if primary.GetRolledBack() != nil {
		return current, nil
	}
	commit := primary.GetCommitted().GetCommitTs()
	if commit < intent.minimum {
		return version{}, errCorrupt
	}
	if commit > pin.timestamp || commit <= current.timestamp {
		return current, nil
	}
	switch mutation := intent.mutation.Operation.(type) {
	case *kv.Mutation_PutValue:
		return version{timestamp: commit, value: mutation.PutValue}, nil
	case *kv.Mutation_Delete:
		return version{timestamp: commit, deleted: true}, nil
	default:
		return version{}, errCorrupt
	}
}

func checkCurrent(ctx context.Context, snapshot *tarp.Snapshot, txn *cluster.TxnRef, key []byte) (version, error) {
	latest, err := visibleVersion(ctx, snapshot, txn.KeyspaceId, key, math.MaxUint64)
	if err != nil {
		return version{}, err
	}
	if latest.timestamp > txn.StartTs {
		return version{}, ErrTxnConflict
	}
	return latest, nil
}
