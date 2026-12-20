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

// ErrReadIntentOverlap selects the read-fence path when a current read's
// pinned snapshot contains an intent on a requested key or within its range.
var ErrReadIntentOverlap = errors.New("an intent overlaps the current read")

type ReadIntent struct {
	Transaction *cluster.TxnRef
	Keys        [][]byte
}

// ReadIntentOverlap contains a bounded set of exclusively secondary intents.
type ReadIntentOverlap struct{ Intents []ReadIntent }

func (*ReadIntentOverlap) Error() string { return ErrReadIntentOverlap.Error() }
func (*ReadIntentOverlap) Unwrap() error { return ErrReadIntentOverlap }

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

// ReadPin owns an immutable local snapshot captured after a quorum read barrier or
// when the corresponding read fence applies. Close releases the pin.
type ReadPin struct {
	m            *Machine
	timestamp    uint64
	hash         [32]byte
	snapshot     *tarp.Snapshot
	err          error
	current      bool
	shardIntents bool
	// Immutable pending versions and intents for the requested point keys only.
	pending  frameIndex
	observed *state
}

// PinFencedRead reserves a pin that is filled when the read fence applies.
func (m *Machine) PinFencedRead(timestamp uint64) (*ReadPin, error) {
	if timestamp == 0 {
		return nil, ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if err := m.persist.status(); err != nil {
		return nil, err
	}
	if m.state.mergeFenced {
		return nil, ErrStaleTarget
	}
	if timestamp < m.state.readFloor {
		return nil, ErrReadTooOld
	}
	m.readMu.Lock()
	defer m.readMu.Unlock()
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

// HasReadViewToken reports if a routed public read carries a read-view token.
func HasReadViewToken(request proto.Message) bool {
	switch request := request.(type) {
	case *cluster.GetRequest:
		return len(request.GetRequest().GetReadView()) != 0
	case *cluster.BatchGetRequest:
		return len(request.GetRequest().GetReadView()) != 0
	case *cluster.ScanRequest:
		return len(request.GetReadView()) != 0
	default:
		return false
	}
}

// PinCurrentRead is called after the target shard Raft group's quorum read barrier. It
// captures target and ownership under the apply lock. If the captured shard
// has intents, the exact unguarded read scope is checked on the immutable
// snapshot after releasing the lock. A guarded read with shard-wide intents
// returns a nil pin for the timestamped path.
func (m *Machine) PinCurrentRead(ctx context.Context, request proto.Message) (*ReadPin, error) {
	return m.pinCurrentRead(ctx, request, false)
}

// PinCurrentReadWithIntents additionally collects eligible secondary intents
// from the same snapshot as the scope check. An overlap never leaves a pin open.
func (m *Machine) PinCurrentReadWithIntents(ctx context.Context, request proto.Message) (*ReadPin, error) {
	return m.pinCurrentRead(ctx, request, true)
}

func (m *Machine) pinCurrentRead(ctx context.Context, request proto.Message, collect bool) (*ReadPin, error) {
	pin, err := m.captureCurrentRead(ctx, request)
	if pin == nil || err != nil || !pin.shardIntents {
		return pin, err
	}
	snapshot, err := pin.readSnapshot(request)
	if err != nil {
		pin.Close()
		return nil, err
	}
	var reader keyGetter = snapshot
	if len(pin.pending.records) > 0 {
		reader = &batchOverlayView{base: snapshot, frameIndex: pin.pending}
	}
	if collect {
		err = collectReadIntents(ctx, reader, request)
	} else {
		var overlaps bool
		overlaps, err = readIntentOverlap(ctx, reader, request)
		if overlaps {
			err = ErrReadIntentOverlap
		}
	}
	if err != nil {
		pin.Close()
		return nil, err
	}
	return pin, nil
}

// HasUnrelatedIntents reports whether a certified current read was scoped
// against an intent-bearing shard snapshot.
func (pin *ReadPin) HasUnrelatedIntents() bool { return pin.shardIntents }

func (m *Machine) captureCurrentRead(ctx context.Context, request proto.Message) (*ReadPin, error) {
	m.readMu.Lock()
	defer m.readMu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	var err error
	through := m.state.applied
	switch request := request.(type) {
	case *cluster.GetRequest:
		err = m.checkGet(request)
	case *cluster.BatchGetRequest:
		err = m.checkBatchGet(request)
	case *cluster.ScanRequest:
		err = m.checkScan(request)
		if err == nil && m.persist != nil {
			// Preserve immediate fallback and overload rejection. A wait
			// reserves no pin, so both checks also apply at capture.
			if m.readIntents && HasReadViewToken(request) {
				return nil, nil
			}
			if len(m.readPins)+len(m.currentPins) >= maxReadPins {
				return nil, ErrTooLarge
			}
			// A Scan needs the entire applied prefix covered by its quorum
			// barrier. Do not block point reads, new frames or admission
			// while the worker persists that prefix.
			db, p := m.db, m.persist
			m.readMu.Unlock()
			err = p.waitThrough(ctx, through)
			m.readMu.Lock()
			if err != nil {
				return nil, err
			}
			if m.db == nil {
				return nil, tarp.ErrClosed
			}
			if m.db != db {
				return nil, ErrStaleTarget
			}
			err = m.checkScan(request)
		}
	default:
		return nil, ErrInvalid
	}
	if err != nil {
		return nil, err
	}
	advanced := through != m.state.applied
	shardIntents := m.readIntents
	if !advanced && shardIntents && HasReadViewToken(request) {
		return nil, nil
	}
	if len(m.readPins)+len(m.currentPins) >= maxReadPins {
		return nil, ErrTooLarge
	}
	// MaxUint64 selects all materialized versions in this snapshot. It is
	// never allocated, proposed as a read fence, or published as a revision.
	// The encoded command binds the local snapshot to this exact request.
	command, err := ReadFenceCommand(math.MaxUint64, request)
	if err != nil {
		return nil, err
	}
	var snapshot *tarp.Snapshot
	var pending frameIndex
	var observed *state
	_, scan := request.(*cluster.ScanRequest)
	if !scan && m.persist != nil {
		view, err := m.appliedView()
		if err != nil {
			return nil, err
		}
		snapshot = view.base
		if len(view.pending) > 0 {
			switch r := request.(type) {
			case *cluster.GetRequest:
				view.projectPoint(r.Request.Keyspace, r.Request.Key, shardIntents)
			case *cluster.BatchGetRequest:
				for _, key := range r.Request.Keys {
					view.projectPoint(r.Request.Keyspace, key, shardIntents)
				}
			}
			pending = view.frameIndex
			captured := m.state
			captured.lastOutcome = nil
			observed = &captured
		}
	} else {
		// The initial Scan prefix is durable. Do not drain newer frames.
		if err := m.persist.status(); err != nil {
			return nil, err
		}
		snapshot, err = m.db.Snapshot()
	}
	if err != nil {
		return nil, err
	}
	pin := &ReadPin{
		pending: pending, observed: observed,
		m: m, timestamp: math.MaxUint64, hash: sha256.Sum256(command), snapshot: snapshot,
		current: true, shardIntents: shardIntents,
	}
	if m.currentPins == nil {
		m.currentPins = make(map[*ReadPin]struct{})
	}
	m.currentPins[pin] = struct{}{}
	if advanced {
		// A newer frame could be queued, writing, or retired. Scope
		// intents and the read view to the pinned range index itself.
		ceiling := m.state.applied
		m.readMu.Unlock()
		err := pin.observeScanPrefix(ctx, snapshot, through, ceiling)
		m.readMu.Lock()
		if err == nil {
			if pin.snapshot == nil {
				err = ErrStaleTarget
			} else {
				err = m.persist.status()
			}
		}
		if err != nil || (pin.shardIntents && HasReadViewToken(request)) {
			m.readMu.Unlock()
			err = errors.Join(err, pin.Close())
			m.readMu.Lock()
			return nil, err
		}
	}
	return pin, nil
}

func (pin *ReadPin) observeScanPrefix(ctx context.Context, snapshot *tarp.Snapshot, through, ceiling uint64) error {
	raw, err := snapshot.GetContext(ctx, stateKey)
	if err != nil {
		return err
	}
	observed, err := decodeState(raw)
	if err != nil {
		return err
	}
	if observed.applied < through || observed.applied > ceiling {
		return errCorrupt
	}
	observed.lastOutcome = nil
	pin.observed = &observed
	pin.shardIntents = observed.intents != 0
	return nil
}

func readIntentOverlap(ctx context.Context, snapshot keyGetter, request proto.Message) (bool, error) {
	point := func(keyspace string, key []byte) (bool, error) {
		_, err := snapshot.GetContext(ctx, addressKey(intentFamily, keyspace, key))
		if errors.Is(err, tarp.ErrNotFound) {
			return false, nil
		}
		return err == nil, err
	}
	switch request := request.(type) {
	case *cluster.GetRequest:
		input := request.GetRequest()
		return point(input.GetKeyspace(), input.GetKey())
	case *cluster.BatchGetRequest:
		input := request.GetRequest()
		for _, key := range input.GetKeys() {
			present, err := point(input.GetKeyspace(), key)
			if present || err != nil {
				return present, err
			}
		}
	case *cluster.ScanRequest:
		// Range reads require a fenced base.
		base, ok := snapshot.(*tarp.Snapshot)
		if !ok {
			return false, ErrInvalid
		}
		lower, upper := scanKeyRange(intentFamily, request)
		for _, err := range base.KeysRange(ctx, lower, upper) {
			return err == nil, err
		}
	default:
		return false, ErrInvalid
	}
	return false, nil
}

func (m *Machine) captureRead(timestamp uint64, raw []byte) {
	pin := m.readPins[timestamp]
	if pin == nil || pin.snapshot != nil || pin.err != nil {
		return
	}
	pin.hash = sha256.Sum256(raw)
	pin.snapshot, pin.err = m.persistedSnapshot()
}

func (pin *ReadPin) Close() error {
	pin.m.readMu.Lock()
	if pin.m.readPins[pin.timestamp] == pin {
		delete(pin.m.readPins, pin.timestamp)
	}
	delete(pin.m.currentPins, pin)
	snapshot := pin.detachSnapshot()
	pin.m.readMu.Unlock()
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
	command, err := ReadFenceCommand(pin.timestamp, request)
	if err != nil {
		return nil, err
	}
	pin.m.readMu.Lock()
	defer pin.m.readMu.Unlock()
	if err := pin.m.persist.status(); err != nil {
		return nil, err
	}
	if pin.err != nil {
		return nil, pin.err
	}
	if pin.snapshot == nil || pin.hash != sha256.Sum256(command) {
		return nil, errors.New("no snapshot is pinned for the request")
	}
	return pin.snapshot, nil
}

func (m *Machine) applyReadFence(next *state, kind byte, payload []byte) (uint64, error) {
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
	if timestamp < next.readFloor {
		return 0, ErrReadTooOld
	}
	next.readFence = max(next.readFence, timestamp)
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
		if err := m.checkActiveTarget(request.Target); err != nil {
			return err
		}
		txn := request.GetTransaction()
		if err := validateAnyTxn(request.Target, txn); err != nil {
			return err
		}
		return m.owns(txn.Keyspace, txn.PrimaryKey)
	case fenceBackup:
		request := new(cluster.ExportBackupRangeRequest)
		if err := unmarshalCommand(payload, request); err != nil {
			return err
		}
		return m.checkBackupExport(request)
	}
	return nil
}

func (m *Machine) checkGet(request *cluster.GetRequest) error {
	if err := m.checkActiveTarget(request.GetTarget()); err != nil {
		return err
	}
	input := request.GetRequest()
	if len(input.GetReadView()) > MaxReadViewBytes {
		return ErrReadView
	}
	return m.owns(input.GetKeyspace(), input.GetKey())
}

func (m *Machine) checkBatchGet(request *cluster.BatchGetRequest) error {
	if err := m.checkActiveTarget(request.GetTarget()); err != nil {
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
		if err := m.owns(input.Keyspace, key); err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) checkScan(request *cluster.ScanRequest) error {
	if err := m.checkActiveTarget(request.GetTarget()); err != nil {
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
	view, err := pin.viewToken(snapshot, request.Target, input.Keyspace, input.ReadView)
	if err != nil {
		return nil, err
	}
	record, err := pin.readRecord(ctx, snapshot, request.Target, input.Keyspace, input.Key)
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
	view, err := pin.viewToken(snapshot, request.Target, input.Keyspace, input.ReadView)
	if err != nil {
		return nil, err
	}
	response := &kv.BatchGetResponse{
		Results: make([]*kv.BatchGetResult, 0, len(input.Keys)), ReadView: view,
	}
	used := proto.Size(response)
	for _, key := range input.Keys {
		record, err := pin.readRecord(ctx, snapshot, request.Target, input.Keyspace, key)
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
	return pin.ScanWithWork(ctx, request, nil)
}

// MaxWorkPositionBytes bounds retained observations, not the supported key size.
const MaxWorkPositionBytes = 512

// ScanWork accounts for visited index entries, including invisible records and
// the lookahead that does not fit the page. It does not measure storage I/O.
type ScanWork struct {
	First, Last     []byte
	Examined, Bytes uint64
	Unbounded       bool
}

func (work *ScanWork) visit(physical []byte) {
	work.Examined++
	work.Bytes += uint64(len(physical))
	if work.Unbounded || len(physical) > MaxWorkPositionBytes {
		work.Unbounded = true
		return
	}
	if work.First == nil {
		work.First = bytes.Clone(physical)
	}
	work.Last = append(work.Last[:0], physical...)
}

func (pin *ReadPin) ScanWithWork(ctx context.Context, request *cluster.ScanRequest, work *ScanWork) (*cluster.ScanResponse, error) {
	snapshot, err := pin.readSnapshot(request)
	if err != nil {
		return nil, err
	}
	view, err := pin.viewToken(snapshot, request.Target, request.Keyspace, request.ReadView)
	if err != nil {
		return nil, err
	}
	lower, upper := scanKeyRange(indexFamily, request)
	limit := request.GetLimit()
	if limit == 0 {
		limit = 64
	}
	response := &cluster.ScanResponse{ReadView: view}
	used := proto.Size(response) + 2 // has_more field
	var consumed []byte
	candidates, candidateBytes := 0, 0
	for key, err := range snapshot.KeysRange(ctx, lower, upper) {
		if err != nil {
			return nil, err
		}
		if len(key) < 4 {
			return nil, errCorrupt
		}
		ks, logicalKey, ok := SplitPhysicalPosition(key[1:])
		if !ok || len(logicalKey) == 0 || ks != request.Keyspace {
			return nil, errCorrupt
		}
		if work != nil {
			work.visit(key[1:])
		}
		if candidates == maxHistoryPageRows {
			response.HasMore = true
			break
		}
		record, err := pin.readRecord(ctx, snapshot, request.Target, request.Keyspace, logicalKey)
		if err != nil {
			return nil, err
		}
		cost := len(key) + len(record.GetValue())
		if candidateBytes+cost > MaxPublicBytes {
			response.HasMore = true
			break
		}
		if record != nil {
			size := proto.Size(record)
			if work != nil {
				work.Bytes += uint64(size)
			}
			used += protowire.SizeTag(1) + protowire.SizeBytes(size)
			if len(response.Records) >= int(limit) || used > MaxPublicBytes {
				response.HasMore = true
				break
			}
			response.Records = append(response.Records, record)
		}
		candidates++
		candidateBytes += cost
		consumed = append(consumed[:0], key[1:]...)
	}
	if response.HasMore {
		if len(consumed) == 0 {
			return nil, ErrTooLarge
		}
		response.PhysicalAfterKey = consumed
	}
	return response, nil
}

func scanKeyRange(family byte, request *cluster.ScanRequest) (lower, upper []byte) {
	bounds := request.GetPhysicalRange()
	lower = append([]byte{family}, bounds.Start...)
	if request.PhysicalAfterKey != nil {
		lower = append(append([]byte{family}, request.PhysicalAfterKey...), 0)
	}
	if bounds.End == nil {
		upper = append([]byte{family}, KeyspaceEnd(request.Keyspace)...)
	} else {
		upper = append([]byte{family}, bounds.End...)
	}
	return lower, upper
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
		answer := unknownStatus()
		if txn := request.Transaction; len(txn.OperationId) != 0 {
			raw, e := snapshot.Get(stateKey)
			if e != nil {
				return nil, e
			}
			observed, e := decodeState(raw)
			if e != nil {
				return nil, e
			}
			answer.GetUnknown().Expired = txn.StartTs != 0 && txn.StartTs <= observed.retiredThrough ||
				errors.Is(checkAdmission(observed.replayTime, txn), ErrOperationExpired)
		}
		return &cluster.GetPrimaryStatusResponse{Status: answer}, nil
	}
	return &cluster.GetPrimaryStatusResponse{Status: record.status}, nil
}

func (pin *ReadPin) viewToken(snapshot *tarp.Snapshot, target *cluster.ShardTarget, keyspace string, requested []byte) ([]byte, error) {
	if pin.observed != nil {
		return stateViewToken(*pin.observed, target, keyspace, pin.timestamp, requested)
	}
	return readViewToken(snapshot, target, keyspace, pin.timestamp, requested)
}

func readViewToken(snapshot *tarp.Snapshot, target *cluster.ShardTarget, keyspace string, timestamp uint64, requested []byte) ([]byte, error) {
	raw, err := snapshot.Get(stateKey)
	if err != nil {
		return nil, err
	}
	state, err := decodeState(raw)
	if err != nil {
		return nil, err
	}
	return stateViewToken(state, target, keyspace, timestamp, requested)
}

func stateViewToken(state state, target *cluster.ShardTarget, keyspace string, timestamp uint64, requested []byte) ([]byte, error) {
	if state.intents != 0 || state.lastCommit > timestamp {
		if len(requested) != 0 {
			return nil, ErrReadView
		}
		return nil, nil
	}
	body := append([]byte{2}, target.ClusterIncarnation...)
	body = binary.BigEndian.AppendUint64(body, target.ShardId)
	body = binary.BigEndian.AppendUint64(body, target.RangeEpoch)
	body = binary.BigEndian.AppendUint32(body, uint32(len(keyspace)))
	body = append(body, keyspace...)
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

func visibleVersion(ctx context.Context, snapshot *tarp.Snapshot, keyspace string, key []byte, timestamp uint64) (version, error) {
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

func (pin *ReadPin) readRecord(ctx context.Context, snapshot *tarp.Snapshot, target *cluster.ShardTarget, keyspace string, key []byte) (*kv.Record, error) {
	var intent *intentRecord
	if !pin.current {
		var err error
		intent, err = loadIntent(ctx, snapshot, keyspace, key)
		if err != nil {
			return nil, err
		}
	}
	record, err := visibleVersion(ctx, snapshot, keyspace, key, pin.timestamp)
	if len(pin.pending.versions) > 0 {
		prefix := string(orderedKey(versionFamily, keyspace, key))
		if candidate := pin.pending.latest(prefix, pin.timestamp); candidate.timestamp != 0 && candidate.timestamp >= record.timestamp {
			record = candidate
			record.value = bytes.Clone(record.value)
		}
	}
	if err != nil {
		return nil, err
	}
	if intent != nil && intent.mutation != nil && intent.txn.StartTs < pin.timestamp {
		record, err = pin.readIntent(ctx, intent, key, record)
	}
	if err != nil || record.timestamp == 0 || record.deleted {
		return nil, err
	}
	return &kv.Record{Key: bytes.Clone(key), Value: record.value, Revision: Revision(target.ClusterIncarnation, record.timestamp)}, nil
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

func checkCurrent(ctx context.Context, snapshot mvccReader, txn *cluster.TxnRef, key []byte) (version, error) {
	latest, err := snapshot.latestVersion(ctx, txn.Keyspace, key, math.MaxUint64)
	if err != nil {
		return version{}, err
	}
	if latest.timestamp > txn.StartTs {
		return version{}, ErrTxnConflict
	}
	return latest, nil
}
