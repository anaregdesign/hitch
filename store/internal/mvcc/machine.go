package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

var (
	targetKey = []byte{0, 1}
	rangeKey  = []byte{0, 2}
	stateKey  = []byte{0, 3}
)

const (
	stateFormat   = 6
	maxRecordSize = 8 << 20
)

type state struct {
	outbox         outboxUsage   // Recomputed after reopen and ownership changes.
	messages       messageNotice // Local wakeup hints, never persisted.
	applied        uint64
	readFence      uint64
	mutations      uint64
	lastCommit     uint64
	intents        uint64
	readFloor      uint64
	phaseFloor     uint64
	replayTime     uint64
	retiredThrough uint64
	mergeFenced    bool
	rangeGuard     bool
	lastOutcome    []byte
}

func (s state) encode() []byte {
	result := binary.BigEndian.AppendUint64([]byte{stateFormat}, s.applied)
	result = binary.BigEndian.AppendUint64(result, s.readFence)
	result = binary.BigEndian.AppendUint64(result, s.mutations)
	result = binary.BigEndian.AppendUint64(result, s.lastCommit)
	result = binary.BigEndian.AppendUint64(result, s.intents)
	result = binary.BigEndian.AppendUint64(result, s.readFloor)
	result = binary.BigEndian.AppendUint64(result, s.phaseFloor)
	result = binary.BigEndian.AppendUint64(result, s.replayTime)
	result = binary.BigEndian.AppendUint64(result, s.retiredThrough)
	var flags byte
	if s.mergeFenced {
		flags = 1
	}
	if s.rangeGuard {
		flags |= 2
	}
	return append(append(result, flags), s.lastOutcome...)
}

func decodeState(raw []byte) (state, error) {
	if len(raw) < 74 || raw[0] != stateFormat || raw[73] > 2 || (raw[73] == 2 && binary.BigEndian.Uint64(raw[33:]) == 0) {
		return state{}, fmt.Errorf("%w: unsupported state encoding", errCorrupt)
	}
	readFence, floor := binary.BigEndian.Uint64(raw[9:]), binary.BigEndian.Uint64(raw[41:])
	if floor > readFence || binary.BigEndian.Uint64(raw[65:]) > binary.BigEndian.Uint64(raw[49:]) {
		return state{}, errCorrupt
	}
	return state{
		applied:        binary.BigEndian.Uint64(raw[1:]),
		readFence:      readFence,
		mutations:      binary.BigEndian.Uint64(raw[17:]),
		lastCommit:     binary.BigEndian.Uint64(raw[25:]),
		intents:        binary.BigEndian.Uint64(raw[33:]),
		readFloor:      floor,
		phaseFloor:     binary.BigEndian.Uint64(raw[49:]),
		replayTime:     binary.BigEndian.Uint64(raw[57:]),
		retiredThrough: binary.BigEndian.Uint64(raw[65:]),
		mergeFenced:    raw[73] == 1,
		rangeGuard:     raw[73] == 2,
		lastOutcome:    bytes.Clone(raw[74:]),
	}, nil
}

type Machine struct {
	policy         *messaging.Policy
	registry       *messaging.Registry
	topicApplied   func(*cluster.ChangeTopicRequest)
	messageApplied func(*cluster.TopicPartitionState)
	persist        *persistence
	mu             sync.Mutex
	readMu         sync.Mutex
	dir            string
	generation     string
	db             *tarp.DB
	dbMetrics      telemetry.TarpDatabase
	target         *cluster.ShardTarget
	bounds         *cluster.PhysicalKeyRange
	state          state
	readIntents    bool
	familySample   FamilySample
	readPins       map[uint64]*ReadPin
	currentPins    map[*ReadPin]struct{}
	appliedIntents atomic.Uint64
	stateWaitMu    sync.Mutex
	stateWaitCh    chan struct{}
	hasStateWaiter atomic.Bool
}

func Open(dir string, target *cluster.ShardTarget, bounds *cluster.PhysicalKeyRange, dbMetrics telemetry.TarpDatabase) (*Machine, error) {
	return openMachine(dir, target, bounds, dbMetrics, false)
}

// OpenExisting opens an initialized replica without recreating a missing
// generation. In particular, a split seed can contain data at applied index 0.
func OpenExisting(dir string, target *cluster.ShardTarget, bounds *cluster.PhysicalKeyRange, dbMetrics telemetry.TarpDatabase) (*Machine, error) {
	return openMachine(dir, target, bounds, dbMetrics, true)
}

func openMachine(dir string, target *cluster.ShardTarget, bounds *cluster.PhysicalKeyRange, dbMetrics telemetry.TarpDatabase, requireExisting bool) (*Machine, error) {
	if err := validateTarget(target); err != nil {
		return nil, err
	}
	if err := validateRange(bounds); err != nil {
		return nil, err
	}
	if !requireExisting {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	if info, err := os.Lstat(dir); err != nil {
		return nil, err
	} else if !info.IsDir() {
		return nil, fmt.Errorf("%w: replica state path is not a directory", errCorrupt)
	}
	current := filepath.Join(dir, "CURRENT")
	info, err := os.Lstat(current)
	fresh := errors.Is(err, os.ErrNotExist)
	name := []byte("state-initial")
	switch {
	case fresh && !requireExisting:
		// An interrupted first initialization can leave state-initial.
		// Any restore stage implies an earlier, published initialization.
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "state-restore-") {
				return nil, fmt.Errorf("%w: missing CURRENT for restored replica", errCorrupt)
			}
		}
	case err != nil:
		return nil, fmt.Errorf("read replica CURRENT: %w", err)
	case !info.Mode().IsRegular() || info.Size() > 255:
		return nil, fmt.Errorf("%w: invalid CURRENT file", errCorrupt)
	default:
		name, err = os.ReadFile(current)
		if err != nil {
			return nil, err
		}
		if !validGeneration(string(name)) {
			return nil, fmt.Errorf("%w: invalid CURRENT generation", errCorrupt)
		}
	}
	path := filepath.Join(dir, string(name))
	if info, err := os.Lstat(path); err != nil {
		if !fresh || !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: CURRENT generation is unavailable: %w", errCorrupt, err)
		}
	} else if !info.IsDir() {
		return nil, fmt.Errorf("%w: CURRENT generation is not a directory", errCorrupt)
	}
	var db *tarp.DB
	options := dbMetrics.Options(storageOptions())
	if fresh {
		db, err = tarp.Open(path, options)
	} else {
		db, err = tarp.OpenExisting(context.Background(), path, options)
	}
	if err != nil {
		return nil, err
	}
	dbMetrics.Track(db)
	m := &Machine{
		dir: dir, generation: string(name), db: db, target: proto.CloneOf(target),
		bounds: proto.CloneOf(bounds), readPins: make(map[uint64]*ReadPin), dbMetrics: dbMetrics,
	}
	if err := m.openState(fresh); err != nil {
		return nil, errors.Join(err, dbMetrics.Close(db))
	}
	if fresh {
		if err := publishGeneration(dir, string(name), syncGenerationDir); err != nil {
			return nil, errors.Join(err, dbMetrics.Close(db))
		}
	} else {
		// A process may have stopped between renaming CURRENT and syncing
		// the directory. Make the observed selection durable before pruning.
		if err := syncGenerationDir(dir); err != nil {
			return nil, errors.Join(err, dbMetrics.Close(db))
		}
	}
	if err := pruneRestoreStages(dir, string(name)); err != nil {
		return nil, errors.Join(err, dbMetrics.Close(db))
	}
	return m, nil
}

func storageOptions() tarp.Options { return tarp.Options{MaxRecordBytes: maxRecordSize} }

func (m *Machine) openState(fresh bool) error {
	raw, err := m.db.Get(stateKey)
	if errors.Is(err, tarp.ErrNotFound) && fresh {
		var batch tarp.WriteBatch
		target, err := proto.Marshal(m.target)
		if err != nil {
			return err
		}
		bounds, err := proto.Marshal(m.bounds)
		if err != nil {
			return err
		}
		batch.Put(targetKey, target)
		batch.Put(rangeKey, bounds)
		batch.Put(stateKey, m.state.encode())
		return m.db.Apply(&batch)
	}
	if err != nil {
		return err
	}
	route, err := loadDatabaseRoute(m.db)
	if err != nil {
		return err
	}
	if !sameGroup(route.Target, m.target) {
		return fmt.Errorf("%w: durable shard identity does not match", errCorrupt)
	}
	next, err := decodeState(raw)
	if err != nil {
		return err
	}
	m.target, m.bounds = route.Target, route.Range
	if m.registry, err = readRegistry(m.db); err != nil {
		return err
	}
	m.publishState(next)
	return nil
}

// publishState mirrors the intent count of the newly visible prefix.
// Callers either own both mu and readMu or are opening the machine.
func (m *Machine) publishState(next state) {
	changed := m.state.intents != next.intents
	notice := next.messages
	notify := notice.index > m.state.applied
	// The decoded partition belongs to this transition. Do not pin history
	// in the machine or carry the notification into a later frame.
	next.messages = messageNotice{}
	m.state = next
	m.readIntents = next.intents != 0
	if changed {
		m.appliedIntents.Store(next.intents)
	}
	m.notifyStateWaiters()
	if notify && m.messageApplied != nil {
		// An ACK with a projection may change both the cursor and a CDC
		// queue. Wake both readers only after their shared cut is visible.
		if notice.outbox {
			m.messageApplied(nil)
		}
		if notice.partition != nil {
			m.messageApplied(notice.partition)
		}
	}
}

// SubscribeStateChange returns a channel closed the next time applied MVCC
// state is published or the machine closes. Callers should subscribe before
// inspecting a snapshot to avoid missing concurrent updates.
func (m *Machine) SubscribeStateChange() <-chan struct{} {
	m.stateWaitMu.Lock()
	if m.stateWaitCh == nil {
		m.stateWaitCh = make(chan struct{})
	}
	ch := m.stateWaitCh
	m.hasStateWaiter.Store(true)
	m.stateWaitMu.Unlock()
	return ch
}

func (m *Machine) notifyStateWaiters() {
	if !m.hasStateWaiter.Load() {
		return
	}
	m.stateWaitMu.Lock()
	if m.stateWaitCh != nil {
		close(m.stateWaitCh)
		m.stateWaitCh = nil
	}
	m.hasStateWaiter.Store(false)
	m.stateWaitMu.Unlock()
}

// AppliedIntents is the last published local count. Read admission must
// validate eligibility against the state pinned to the actual snapshot.
func (m *Machine) AppliedIntents() uint64 { return m.appliedIntents.Load() }

func loadDatabaseRoute(db *tarp.DB) (*cluster.ShardRoute, error) {
	route := &cluster.ShardRoute{Target: new(cluster.ShardTarget), Range: new(cluster.PhysicalKeyRange)}
	for _, item := range []struct {
		key []byte
		dst proto.Message
	}{
		{targetKey, route.Target},
		{rangeKey, route.Range},
	} {
		raw, err := db.Get(item.key)
		if err != nil {
			return nil, err
		}
		if err := proto.Unmarshal(raw, item.dst); err != nil {
			return nil, err
		}
	}
	if validateTarget(route.Target) != nil || validateRange(route.Range) != nil {
		return nil, fmt.Errorf("%w: invalid durable shard route", errCorrupt)
	}
	return route, nil
}

func (m *Machine) Applied() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state.applied
}

func (m *Machine) MergeFenced() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state.mergeFenced
}

func (m *Machine) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil
	}
	persistErr := m.persist.wait()
	m.readMu.Lock()
	var detached []*tarp.Snapshot
	for _, pin := range m.readPins {
		if snapshot := pin.detachSnapshot(); snapshot != nil {
			detached = append(detached, snapshot)
		}
	}
	for pin := range m.currentPins {
		if snapshot := pin.detachSnapshot(); snapshot != nil {
			detached = append(detached, snapshot)
		}
	}
	clear(m.readPins)
	clear(m.currentPins)
	db := m.db
	m.db = nil
	m.readIntents = false
	m.readMu.Unlock()

	var err error
	for _, snapshot := range detached {
		err = errors.Join(err, snapshot.Close())
	}
	err = errors.Join(err, persistErr, m.dbMetrics.Close(db))
	m.appliedIntents.Store(0)
	m.notifyStateWaiters()
	return err
}

// Apply is called in Raft order. Each command's logical effects, outcome, and
// applied index publish in one Tarp batch. Invalid client inputs become a
// replicated no-effect outcome. A failure to publish is fatal to this replica.
func (m *Machine) Apply(index uint64, raw []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applyLocked(index, raw)
}

func (m *Machine) applyLocked(index uint64, raw []byte) ([]byte, error) {
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if err := m.persist.wait(); err != nil {
		return nil, err
	}
	if index <= m.state.applied {
		if index == m.state.applied {
			return bytes.Clone(m.state.lastOutcome), nil
		}
		return nil, nil
	}
	if len(raw) != 0 && (len(raw) < 2 || len(raw) > MaxCommandBytes || raw[0] != commandVersion) {
		return nil, fmt.Errorf("unsupported state machine command")
	}
	next := m.state
	next.applied = index
	var batch tarp.WriteBatch
	var message proto.Message
	var timestamp uint64
	var failure error
	var topology *cluster.ShardRoute
	var installed *messaging.Registry
	// Consensus entries with no user command still advance the applied index.
	if len(raw) != 0 {
		switch raw[1] {
		case topicUpdate:
			installed, failure = m.applyTopic(&batch, raw[2:])
		case setTarget, provedFenceSplit, provedFenceMerge, stageMergeChunk, commitMergeAbsorb:
			topology, failure = m.applyTopology(&batch, &next, raw[1], raw[2:])
		default:
			message, timestamp, failure = m.evaluate(&batch, &next, raw[1], raw[2:])
		}
	}
	outcome, err := marshalOutcome(message, failure)
	if err != nil {
		return nil, err
	}
	var durable durableFailure
	if failure != nil && !errors.As(failure, &durable) {
		batch.Reset()
		next = m.state.rejected(next, failure)
	}
	next.lastOutcome = outcome
	batch.Put(stateKey, next.encode())
	m.readMu.Lock()
	if err := m.writeBarrier(&batch, index); err != nil {
		m.readMu.Unlock()
		return nil, err
	}
	if installed != nil && failure == nil {
		prior := m.registry
		m.registry = installed
		if err := m.policy.Install(installed); err != nil {
			m.readMu.Unlock()
			return nil, err
		}
		if prior != nil && prior.Pending != nil && installed.Pending == nil && m.topicApplied != nil {
			m.topicApplied(prior.Pending)
		}
	}
	if topology != nil {
		next.outbox = outboxUsage{}
	}
	m.publishState(next)
	if topology != nil {
		m.target, m.bounds = topology.Target, topology.Range
	}
	if timestamp != 0 && failure == nil {
		m.captureRead(timestamp, raw)
	}
	m.readMu.Unlock()
	return bytes.Clone(outcome), nil
}

// Reject all staged effects. An Expired verdict is itself a durable promise
// that no later leader can re-open this admission window with an older clock.
func (prior state) rejected(attempt state, failure error) state {
	prior.applied = attempt.applied
	if errors.Is(failure, ErrOperationExpired) {
		prior.replayTime = max(prior.replayTime, attempt.replayTime)
	}
	return prior
}

func (m *Machine) evaluate(batch *tarp.WriteBatch, next *state, kind byte, payload []byte) (proto.Message, uint64, error) {
	payload, admissionErr := admissionTime(next, kind, payload)
	if admissionErr != nil {
		return nil, 0, admissionErr
	}
	switch kind {
	case messageUpdate:
		return nil, 0, m.applyMessage(batch, next, payload)
	case fenceGet, fenceBatch, fenceScan, fencePrimary, fenceBackup:
		timestamp, err := m.applyReadFence(next, kind, payload)
		return nil, timestamp, err
	case onePhase:
		if len(payload) < 8 {
			return nil, 0, errCorrupt
		}
		commitTs := binary.BigEndian.Uint64(payload[:8])
		request := new(cluster.ApplyRequest)
		if err := unmarshalCommand(payload[8:], request); err != nil {
			return nil, 0, err
		}
		result, err := m.applyOnePhase(batch, next, request, commitTs)
		return result, 0, err
	case prewrite:
		request := new(cluster.PrewriteRequest)
		if err := unmarshalCommand(payload, request); err != nil {
			return nil, 0, err
		}
		result, err := m.applyPrewrite(batch, next, request)
		return result, 0, err
	case finish:
		if len(payload) < 1 || payload[0] > 1 {
			return nil, 0, errCorrupt
		}
		request := new(cluster.FinishPrimaryRequest)
		if err := unmarshalCommand(payload[1:], request); err != nil {
			return nil, 0, err
		}
		result, err := m.applyFinish(batch, next, request, payload[0] == 1)
		return result, 0, err
	case resolve:
		err := m.applyResolve(batch, next, payload)
		return &cluster.ResolveLocksResponse{}, 0, err
	case recoveryComplete:
		err := m.completeRecovery(batch, next, payload)
		return nil, 0, err
	case batchResolve, batchRecoveryComplete:
		return nil, 0, m.applyTerminalBatch(batch, next, kind, payload)
	case advanceReadFloor:
		return nil, 0, m.applyReadFloor(next, payload)
	case pruneHistory:
		result, err := m.applyHistoryPrune(batch, next, payload)
		return result, 0, err
	case sealPhases:
		return nil, 0, m.applyPhaseSeal(next, payload)
	case pruneTerminal:
		result, err := m.applyTerminalPrune(batch, next, payload)
		return result, 0, err
	default:
		return nil, 0, errCorrupt
	}
}
