// Package consensus drives one Raft replica with a sequential Raft journal.
package consensus

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

const (
	// MaxCommandBytes leaves room for framing in the 8 MiB peer RPC.
	MaxCommandBytes                = 7 << 20
	proposalVersion                = 1
	maxLogBytes                    = 64 << 20
	maxReadBarriers                = 1024
	maxPeerStepsPerTurn            = 64
	peerQueueCap                   = 256
	requestQueueCap                = 512
	maxRequestsPerTurn             = 64
	appendQueueCap                 = 256
	applyQueueCap                  = 256
	maxPendingProposals            = 256
	maxPendingProposalBytes        = 16 << 20
	proposalAdmissionWait          = 250 * time.Millisecond
	maxCoalesceEntries             = 48
	maxFollowerCoalesceEntries     = 256
	maxCoalescePayload             = 32 << 20
	maxFollowerTrickleApplyEntries = 6
	followerCommitCoalesceWindow   = 75 * time.Millisecond
	followerApplyCoalesceWindow    = 140 * time.Millisecond
	followerTrickleApplyWindow     = 35 * time.Millisecond
	followerTrickleHorizon         = 50 * time.Millisecond
	followerStreamHorizon          = 400 * time.Millisecond
)

var (
	ErrClosed             = errors.New("Raft replica is closed")
	ErrNotLeader          = errors.New("local Raft replica is not the leader")
	ErrBusy               = errors.New("Raft replica proposal queue is full")
	ErrOutcomeUnknown     = errors.New("Raft proposal outcome is unknown")
	ErrSnapshotStale      = errors.New("Raft snapshot was superseded or rejected")
	ErrCommandSize        = errors.New("Raft command exceeds the maximum size")
	ErrPeerNotMember      = errors.New("Raft peer is outside the applied membership")
	ErrReadBusy           = errors.New("too many pending Raft read barriers")
	ErrCheckpointBusy     = errors.New("Raft checkpoint is not durable yet")
	ErrCheckpointPressure = errors.New("Raft log retention budget reached; a new transferable checkpoint is required")
	ErrProposalWindow     = errors.New("Raft proposals temporarily deferred for split admission")
)

type CheckpointPhase uint8

const (
	CheckpointCapture CheckpointPhase = iota
	CheckpointPersist
	CheckpointSend
	CheckpointInstall
	CheckpointSeed
)

type ReadyPersistKind uint8

const (
	ReadyPersistHardState ReadyPersistKind = iota
	ReadyPersistEntries
	ReadyPersistSnapshot
)

// CommittedEntry is one normal committed Raft entry passed to ApplyBatch.
type CommittedEntry struct {
	Index   uint64
	Command []byte
}

// Config binds a Raft replica to its durable application state. Apply receives
// every committed entry index, including nil commands for no-ops and membership
// changes. Commands are immutable. Apply and ApplyBatch publish effects and
// their index in order. ApplyBatch returns one outcome per committed entry.
// Without FlushApplied the published state must already be durable. With it,
// normal entries may run ahead of persistence, subject to ordered replay.
// Restore must atomically publish state and its included index. Without
// RecoverApplied, callbacks must accept replay at the same index.
type Config struct {
	ID              uint64
	InitialVoters   []uint64 // Initial voters. Omit for a fresh joining replica.
	Dir             string
	RequireExisting bool // Reject an initialized replica that lost its journal.
	Tick            time.Duration
	ElectionTicks   int
	HeartbeatTicks  int
	SnapshotEvery   uint64
	Send            func([]*raftpb.Message) // Enqueue without blocking.
	Apply           func(index uint64, command []byte) ([]byte, error)
	ApplyBatch      func(entries []CommittedEntry) ([][]byte, error)
	Snapshot        func(index uint64) ([]byte, error)
	Restore         func(index uint64, data []byte) error
	PinCheckpoint   func(index uint64) (CheckpointPin, error)
	PrepareRestore  func(context.Context, uint64, io.Reader, [32]byte) (PreparedRestore, error)
	CaptureSlots    chan struct{}
	CheckpointSize  func(uint64)
	SnapshotLimit   uint64
	RecoverApplied  func() (uint64, error) // P, loaded from the verified application image.
	// FlushApplied waits for P to cover index. A failure stops the replica.
	// Restore must always be durable, even with an asynchronous worker.
	FlushApplied   func(index uint64) error
	JournalMetrics telemetry.TarpDatabase
	StoreJournal   *StoreJournal
	// ProposalTiming receives decomposed phase durations for a successfully
	// applied command submitted by this replica.
	ProposalTiming func(ProposalTimings)
	// ReadyPersistTiming observes actual journal work, not read-only or
	// message-only Ready batches.
	ReadyPersistTiming func(kind ReadyPersistKind, elapsed time.Duration, ok bool)
	// JournalWriteTiming counts synced vs deferred journal metadata/entry writes.
	JournalWriteTiming func(kind JournalWriteKind, synced bool)
	// CheckpointTiming observes each attempted phase of a local checkpoint.
	CheckpointTiming func(phase CheckpointPhase, elapsed time.Duration, ok bool)
	// LeadershipChanged wakes local waiters when this replica gains or
	// loses leadership. It cannot authorize work and must not block.
	LeadershipChanged func()
}

// Replica runs one member of a Raft group. Exactly one goroutine owns its
// RawNode while a dedicated apply worker executes normal state-machine batches.
type Replica struct {
	cfg             Config
	journal         *journal
	storage         *logStorage
	raw             *raft.RawNode
	peerSteps       chan func()
	requests        chan func()
	notify          chan struct{}
	localStepNotify chan struct{}
	appendWake      chan struct{}
	applyWake       chan struct{}
	appendCh        chan appendTask
	appendDone      chan struct{}
	applyCh         chan applyItem
	applyHalted     chan struct{}
	applyDone       chan struct{}
	pinned          chan checkpointPinReply
	stop            chan struct{}
	done            chan struct{}
	closeOnce       sync.Once
	haltOnce        sync.Once

	localStepsMu sync.Mutex
	localSteps   []*raftpb.Message

	reportMu sync.Mutex
	reports  map[uint64]transportReport

	leader               atomic.Uint64
	term                 atomic.Uint64
	raftState            atomic.Uint32
	stateLeader          atomic.Bool
	durableTerm          atomic.Uint64
	durableVote          atomic.Uint64
	durableLastIndex     atomic.Uint64
	pendingAppendApplies atomic.Int64
	committed            atomic.Uint64
	applied              atomic.Uint64
	elections            atomic.Uint64
	leaderLosses         atomic.Uint64
	replicaLag           atomic.Uint64
	snapshotting         atomic.Bool
	logBytes             atomic.Int64
	appliedLogBytes      atomic.Int64
	failure              atomic.Pointer[groupFailure]

	pendingMu    sync.Mutex
	pending      map[proposalID]pendingProposal
	pendingCount atomic.Int64
	pendingBytes atomic.Int64

	readsMu           sync.Mutex
	reads             map[proposalID]pendingRead
	readBatches       map[proposalID][]proposalID
	waitingReads      atomic.Int64
	waitingFirstReads atomic.Int64
	readsNeedApply    atomic.Int64

	// Accessed only by the RawNode loop after Open (recovered is read-only after Open).
	recovered           uint64
	scheduledApplied    uint64
	snapshotAt          uint64
	hasPendingConf      bool
	pendingConfMaxIndex uint64
	pinning             bool
	capture             <-chan checkpointResult
	cancelCapture       context.CancelFunc
	retryCaptureAt      time.Time
	proposalWindow      *ProposalWindow
	turnReads           []proposalID
}

type groupFailure struct{ err error }
type proposalID [16]byte

type appendTask struct {
	msg     *raftpb.Message
	apply   *applyItem
	barrier chan error
}

type applyItem struct {
	entries    []CommittedEntry
	ids        []proposalID
	resps      []*raftpb.Message
	committed  time.Time
	committeds []time.Time
	durable    time.Time
	durables   []time.Time
	rawBytes   int64
	barrier    chan error
	pinReq     *checkpointPinRequest
}

type pendingProposal struct {
	context  context.Context
	reply    chan<- proposalResult
	queued   time.Time
	accepted time.Time
	rawBytes int64
}

type proposalResult struct {
	value []byte
	index uint64
	err   error
}

type pendingRead struct {
	context    context.Context
	reply      chan<- readResult
	batch      proposalID
	index      uint64
	leaderTerm uint64
	waitFirst  bool
	needsApply bool
}

type readResult struct {
	term uint64
	err  error
}

type transportReport struct {
	unreachable bool
	snapshot    *bool
}

// Open recovers a replica or initializes its explicitly supplied membership.
func Open(cfg Config) (_ *Replica, err error) {
	if cfg.ID == 0 || cfg.Dir == "" || (cfg.Apply == nil && cfg.ApplyBatch == nil) {
		return nil, errors.New("Raft replica ID, directory, and apply callback are required")
	}
	if cfg.Apply == nil {
		applyBatch := cfg.ApplyBatch
		cfg.Apply = func(index uint64, command []byte) ([]byte, error) {
			outcomes, err := applyBatch([]CommittedEntry{{Index: index, Command: command}})
			if err != nil {
				return nil, err
			}
			return outcomes[0], nil
		}
	}
	if cfg.ApplyBatch == nil {
		applyOne := cfg.Apply
		cfg.ApplyBatch = func(entries []CommittedEntry) ([][]byte, error) {
			outcomes := make([][]byte, len(entries))
			for i, entry := range entries {
				out, err := applyOne(entry.Index, entry.Command)
				if err != nil {
					return nil, err
				}
				outcomes[i] = out
			}
			return outcomes, nil
		}
	}
	if (cfg.Snapshot == nil) != (cfg.Restore == nil) {
		return nil, errors.New("Raft snapshot and restore callbacks must be supplied together")
	}
	if cfg.FlushApplied != nil && cfg.RecoverApplied == nil {
		return nil, errors.New("asynchronous apply requires a recoverable application position")
	}
	if (cfg.PinCheckpoint == nil) != (cfg.PrepareRestore == nil) || cfg.PinCheckpoint != nil && cfg.Snapshot != nil {
		return nil, errors.New("streamed Raft checkpoints require pin and restore callbacks without byte callbacks")
	}
	if (cfg.PinCheckpoint != nil || cfg.Snapshot != nil) && cfg.CaptureSlots == nil {
		cfg.CaptureSlots = make(chan struct{}, 1)
	}
	cfg.InitialVoters = slices.Clone(cfg.InitialVoters)
	slices.Sort(cfg.InitialVoters)
	if len(cfg.InitialVoters) != 0 && (cfg.InitialVoters[0] == 0 || !slices.Contains(cfg.InitialVoters, cfg.ID)) {
		return nil, errors.New("initial Raft membership must contain the local nonzero replica ID")
	}
	for i := 1; i < len(cfg.InitialVoters); i++ {
		if cfg.InitialVoters[i] == cfg.InitialVoters[i-1] {
			return nil, errors.New("initial Raft membership has duplicated replica IDs")
		}
	}
	if cfg.Tick == 0 {
		cfg.Tick = 50 * time.Millisecond
	}
	if cfg.HeartbeatTicks == 0 {
		cfg.HeartbeatTicks = 2
	}
	if cfg.ElectionTicks == 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 4096 + (cfg.ID%4)*512
	}
	if cfg.Tick < 0 || cfg.HeartbeatTicks < 1 || cfg.ElectionTicks <= cfg.HeartbeatTicks {
		return nil, errors.New("invalid Raft heartbeat or election interval")
	}

	j, storage, snapshot, err := openJournal(cfg)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, j.close())
		}
	}()
	g := &Replica{
		cfg: cfg, journal: j, storage: storage,
		peerSteps:       make(chan func(), peerQueueCap),
		requests:        make(chan func(), requestQueueCap),
		notify:          make(chan struct{}, 1),
		localStepNotify: make(chan struct{}, 1),
		appendWake:      make(chan struct{}, 1),
		applyWake:       make(chan struct{}, 1),
		appendCh:        make(chan appendTask, appendQueueCap),
		appendDone:      make(chan struct{}),
		applyCh:         make(chan applyItem, applyQueueCap),
		applyHalted:     make(chan struct{}),
		applyDone:       make(chan struct{}),
		pinned:          make(chan checkpointPinReply, 1),
		stop:            make(chan struct{}), done: make(chan struct{}),
		reports:     make(map[uint64]transportReport),
		pending:     make(map[proposalID]pendingProposal),
		reads:       make(map[proposalID]pendingRead),
		readBatches: make(map[proposalID][]proposalID),
		snapshotAt:  snapshot.GetMetadata().GetIndex(),
	}
	hard, _, err := storage.InitialState()
	if err != nil {
		return nil, err
	}
	pendingSnapshot := g.snapshotAt > j.state.Applied
	if cfg.RecoverApplied != nil {
		g.recovered, err = cfg.RecoverApplied()
		if err != nil {
			return nil, fmt.Errorf("recover application applied index: %w", err)
		}
		if g.recovered > j.state.Last || (!j.deferCommitOnly && g.recovered > hard.GetCommit()) {
			return nil, errors.New("application applied index disagrees with durable Raft state")
		}
		// Snapshot publication can precede saveApplied, but the suffix cannot
		// run until saveApplied has persisted the snapshot's membership.
		if pendingSnapshot && g.recovered > g.snapshotAt {
			return nil, errors.New("application applied index exceeds the pending Raft snapshot")
		}
		if !pendingSnapshot && g.recovered < j.state.Applied {
			return nil, errors.New("application applied index is behind the durable Raft applied index")
		}
		if g.recovered > hard.GetCommit() {
			reconciled := proto.CloneOf(hard)
			reconciled.Commit = proto.Uint64(g.recovered)
			if err := storage.SetHardState(reconciled); err != nil {
				return nil, err
			}
			hard = reconciled
			j.stagePendingCommit(g.recovered)
		}
	}
	if pendingSnapshot {
		if err := g.restore(snapshot, nil); err != nil {
			return nil, err
		}
	}
	// Keep the replay cursor separate from the on-disk Applied index so a
	// clean shutdown can flush recovered progress even without another append.
	replayApplied := j.state.Applied
	if g.recovered > replayApplied {
		recoveredEntries, err := storage.Entries(replayApplied+1, g.recovered+1, math.MaxUint64)
		if err != nil {
			return nil, err
		}
		// The application can persist an index before the journal records the
		// corresponding membership. Replay from the first such configuration
		// change. Already durable application mutations still get skipped.
		for _, entry := range recoveredEntries {
			if entry.GetType() != raftpb.EntryNormal {
				break
			}
			replayApplied = entry.GetIndex()
		}
	}
	j.noteApplied(replayApplied)
	if g.snapshotAt < replayApplied {
		entries, err := storage.Entries(g.snapshotAt+1, replayApplied+1, math.MaxUint64)
		if err != nil {
			return nil, err
		}
		var initialBytes int64
		for _, entry := range entries {
			initialBytes += int64(len(entry.GetData()))
		}
		g.logBytes.Store(initialBytes)
		g.appliedLogBytes.Store(initialBytes)
	}
	if replayApplied < j.state.Last {
		unapplied, err := storage.Entries(replayApplied+1, j.state.Last+1, math.MaxUint64)
		if err != nil {
			return nil, err
		}
		for _, entry := range unapplied {
			if entry.GetType() != raftpb.EntryNormal {
				g.pendingConfMaxIndex = max(g.pendingConfMaxIndex, entry.GetIndex())
			}
		}
	}
	g.scheduledApplied = replayApplied
	g.applied.Store(replayApplied)
	g.committed.Store(hard.GetCommit())
	g.durableLastIndex.Store(j.state.Last)
	g.term.Store(hard.GetTerm())
	g.durableTerm.Store(hard.GetTerm())
	g.durableVote.Store(hard.GetVote())
	g.raw, err = raft.NewRawNode(&raft.Config{
		ID: cfg.ID, Storage: storage, Applied: replayApplied,
		ElectionTick: cfg.ElectionTicks, HeartbeatTick: cfg.HeartbeatTicks,
		MaxSizePerMsg: MaxCommandBytes + 4096, MaxCommittedSizePerReady: 32 << 20,
		MaxUncommittedEntriesSize: 32 << 20, MaxInflightMsgs: 64, MaxInflightBytes: 32 << 20,
		CheckQuorum: true, PreVote: true, DisableProposalForwarding: true, ReadOnlyOption: raft.ReadOnlySafe,
		AsyncStorageWrites: true,
		Logger:             &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	})
	if err != nil {
		return nil, err
	}
	g.raftState.Store(uint32(g.raw.BasicStatus().RaftState))
	go g.appendLoop()
	go g.applyLoop()
	go g.run()
	return g, nil
}

func (g *Replica) Leader() uint64 { return g.leader.Load() }

func (g *Replica) Applied() uint64 { return g.applied.Load() }

func (g *Replica) IsLeader() bool { return g.Leader() == g.cfg.ID }

// StillLeader rejects a locally observed loss of previously confirmed
// authority. It cannot establish authority without QuorumLeaderTerm.
func (g *Replica) StillLeader(term uint64) bool {
	return term != 0 && g.IsLeader() && g.stateLeader.Load() && g.term.Load() == term && g.Err() == nil
}

func (g *Replica) Err() error {
	if failure := g.failure.Load(); failure != nil {
		return failure.err
	}
	return nil
}

func (g *Replica) Close() error {
	g.closeOnce.Do(func() { close(g.stop) })
	<-g.done
	return g.Err()
}

func (g *Replica) Propose(ctx context.Context, value []byte) ([]byte, error) {
	return g.proposeCommand(ctx, 0, nil, value)
}

// ProposeIfTerm submits a command only under the leadership term that
// authorized it. The term is checked on the RawNode thread.
func (g *Replica) ProposeIfTerm(ctx context.Context, term uint64, value []byte) ([]byte, error) {
	if term == 0 {
		return nil, ErrNotLeader
	}
	return g.proposeCommand(ctx, term, nil, value)
}

func (g *Replica) proposeCommand(ctx context.Context, term uint64, window *ProposalWindow, value []byte) ([]byte, error) {
	result := g.proposeCommandAt(ctx, term, window, value)
	return result.value, result.err
}

// ProposeAt returns the exact durable index of the applied command.
func (g *Replica) ProposeAt(ctx context.Context, value []byte) ([]byte, uint64, error) {
	result := g.proposeCommandAt(ctx, 0, nil, value)
	return result.value, result.index, result.err
}

// OrderedCommand carries one encoded state-machine command in an ordered batch.
type OrderedCommand struct {
	Context context.Context
	Value   []byte
}

// OrderedFuture delivers the outcome of one command submitted via EnqueueOrderedProposals.
type OrderedFuture struct {
	g     *Replica
	ctx   context.Context
	reply chan proposalResult
}

// Wait awaits the applied command outcome or context cancellation.
func (f *OrderedFuture) Wait() ([]byte, error) {
	select {
	case result := <-f.reply:
		return result.value, result.err
	case <-f.ctx.Done():
		return nil, f.ctx.Err()
	case <-f.g.done:
		return nil, errors.Join(ErrOutcomeUnknown, f.g.Err())
	}
}

// EnqueueOrderedProposals submits commands in exact slice order within a single
// RawNode turn and returns futures without waiting for replication.
func (g *Replica) EnqueueOrderedProposals(ctx context.Context, commands []OrderedCommand) ([]*OrderedFuture, error) {
	if len(commands) == 0 {
		return nil, nil
	}
	type preparedItem struct {
		ctx      context.Context
		id       proposalID
		data     []byte
		rawBytes int64
		reply    chan proposalResult
	}
	items := make([]preparedItem, len(commands))
	futures := make([]*OrderedFuture, len(commands))
	var totalBytes int64
	for i, cmd := range commands {
		if len(cmd.Value) > MaxCommandBytes {
			return nil, ErrCommandSize
		}
		id, data := encodeProposal(cmd.Value)
		rawBytes := int64(len(data))
		totalBytes += rawBytes
		reply := make(chan proposalResult, 1)
		itemCtx := cmd.Context
		if itemCtx == nil {
			itemCtx = ctx
		}
		items[i] = preparedItem{ctx: itemCtx, id: id, data: data, rawBytes: rawBytes, reply: reply}
		futures[i] = &OrderedFuture{g: g, ctx: itemCtx, reply: reply}
	}
	if g.pendingCount.Load()+int64(len(items)) > maxPendingProposals || g.pendingBytes.Load()+totalBytes > maxPendingProposalBytes {
		return nil, ErrBusy
	}
	measure := g.cfg.ProposalTiming != nil
	var queued time.Time
	if measure {
		queued = time.Now()
	}
	work := func() {
		failAll := func(start int, err error) {
			for i := start; i < len(items); i++ {
				items[i].reply <- proposalResult{err: err}
			}
		}
		status := g.raw.BasicStatus()
		if status.RaftState != raft.StateLeader {
			failAll(0, ErrNotLeader)
			return
		}
		if g.activeProposalWindow(status.GetTerm()) != nil {
			failAll(0, ErrProposalWindow)
			return
		}
		if g.retentionPressure() {
			failAll(0, ErrCheckpointPressure)
			return
		}
		if g.pendingCount.Load()+int64(len(items)) > maxPendingProposals || g.pendingBytes.Load()+totalBytes > maxPendingProposalBytes {
			failAll(0, ErrBusy)
			return
		}
		var accepted time.Time
		if measure {
			accepted = time.Now()
		}
		for i := range items {
			if err := items[i].ctx.Err(); err != nil {
				items[i].reply <- proposalResult{err: err}
				continue
			}
			if err := g.raw.Propose(items[i].data); err != nil {
				failAll(i, fmt.Errorf("%w: %v", ErrOutcomeUnknown, err))
				return
			}
			g.addPending(items[i].id, pendingProposal{
				context: items[i].ctx, reply: items[i].reply,
				queued: queued, accepted: accepted, rawBytes: items[i].rawBytes,
			})
		}
	}
	if err := g.enqueueProposal(ctx, work); err != nil {
		return nil, err
	}
	return futures, nil
}

func (g *Replica) proposeCommandAt(ctx context.Context, term uint64, window *ProposalWindow, value []byte) proposalResult {
	if len(value) > MaxCommandBytes {
		return proposalResult{err: ErrCommandSize}
	}
	id, data := encodeProposal(value)
	return g.propose(ctx, id, term, window, int64(len(data)), window == nil, g.cfg.ProposalTiming != nil, func() error { return g.raw.Propose(data) })
}

// QuorumReadBarrier waits for Raft's quorum-confirmed read index to be applied
// durably on this replica. A follower forwards the request to its known leader.
func (g *Replica) QuorumReadBarrier(ctx context.Context) error {
	_, err := g.quorumRead(ctx, false)
	return err
}

// QuorumLeaderTerm verifies leadership and an applied ReadIndex in the same
// term. Authority is never inferred from the cached leader ID alone.
func (g *Replica) QuorumLeaderTerm(ctx context.Context) (uint64, error) {
	return g.quorumRead(ctx, true)
}

func (g *Replica) quorumRead(ctx context.Context, leaderOnly bool) (uint64, error) {
	var id proposalID
	rand.Read(id[:])
	reply := make(chan readResult, 1)
	if err := g.enqueue(ctx, func() {
		if err := ctx.Err(); err != nil {
			reply <- readResult{err: err}
			return
		}
		if g.Leader() == 0 {
			reply <- readResult{err: ErrNotLeader}
			return
		}
		waiter := pendingRead{context: ctx, reply: reply}
		if leaderOnly {
			status := g.raw.BasicStatus()
			if status.RaftState != raft.StateLeader || status.GetTerm() == 0 {
				reply <- readResult{err: ErrNotLeader}
				return
			}
			waiter.leaderTerm = status.GetTerm()
			waiter.waitFirst = g.Applied() == 0
		}
		g.readsMu.Lock()
		if len(g.reads) >= maxReadBarriers {
			g.readsMu.Unlock()
			reply <- readResult{err: ErrReadBusy}
			return
		}
		if waiter.waitFirst && g.Applied() != 0 {
			waiter.waitFirst = false
		}
		if waiter.waitFirst {
			waiter.needsApply = true
		}
		g.reads[id] = waiter
		g.waitingReads.Add(1)
		if waiter.waitFirst {
			g.waitingFirstReads.Add(1)
			g.readsNeedApply.Add(1)
		}
		g.readsMu.Unlock()
		if waiter.waitFirst {
			g.wakeUrgentFlush()
		} else {
			g.turnReads = append(g.turnReads, id)
		}
	}); err != nil {
		return 0, err
	}
	select {
	case result := <-reply:
		return result.term, result.err
	case <-ctx.Done():
		g.cancelRead(id)
		return 0, ctx.Err()
	case <-g.done:
		return 0, errors.Join(ErrClosed, g.Err())
	}
}

// ForceSnapshot checkpoints the current durable apply point and its Raft
// membership. Retrying at the same index keeps the existing snapshot.
func (g *Replica) ForceSnapshot(ctx context.Context) error {
	if g.cfg.PinCheckpoint != nil {
		if err := g.call(ctx, g.flushPipeline); err != nil {
			return err
		}
		return g.EnsureCheckpoint(ctx, g.Applied())
	}
	return g.call(ctx, func() error {
		if err := g.flushPipeline(); err != nil {
			g.fail(err)
			return err
		}
		g.stopCheckpoint()
		if g.cfg.Snapshot == nil || g.Applied() == 0 {
			return errors.New("Raft replica has no checkpointable application state")
		}
		if err := g.checkpoint(true); err != nil {
			g.fail(err)
			return err
		}
		return nil
	})
}

// Change proposes a learner, promotion or removal through Raft's configuration
// protocol. The caller serializes topology operations for this group.
func (g *Replica) Change(ctx context.Context, change *raftpb.ConfChangeV2) error {
	if change == nil {
		return errors.New("Raft configuration change is required")
	}
	if proto.Size(change) > MaxCommandBytes {
		return ErrCommandSize
	}
	owned := proto.CloneOf(change)
	id, data := encodeProposal(owned.GetContext())
	owned.Context = data
	return g.propose(ctx, id, 0, nil, int64(proto.Size(owned)), false, false, func() error {
		g.hasPendingConf = true
		return g.raw.ProposeConfChange(owned)
	}).err
}

func (g *Replica) propose(ctx context.Context, id proposalID, term uint64, window *ProposalWindow, rawBytes int64, enforceBusy, measure bool, submit func() error) proposalResult {
	if enforceBusy && (g.pendingCount.Load() >= maxPendingProposals || g.pendingBytes.Load()+rawBytes > maxPendingProposalBytes) {
		return proposalResult{err: ErrBusy}
	}
	reply := make(chan proposalResult, 1)
	var queued time.Time
	if measure {
		queued = time.Now()
	}
	work := func() {
		if err := ctx.Err(); err != nil {
			reply <- proposalResult{err: err}
			return
		}
		status := g.raw.BasicStatus()
		if status.RaftState != raft.StateLeader || (term != 0 && status.GetTerm() != term) {
			reply <- proposalResult{err: ErrNotLeader}
			return
		}
		if g.activeProposalWindow(status.GetTerm()) != window {
			reply <- proposalResult{err: ErrProposalWindow}
			return
		}
		if g.retentionPressure() {
			reply <- proposalResult{err: ErrCheckpointPressure}
			return
		}
		if enforceBusy && (g.pendingCount.Load() >= maxPendingProposals || g.pendingBytes.Load()+rawBytes > maxPendingProposalBytes) {
			reply <- proposalResult{err: ErrBusy}
			return
		}
		if err := submit(); err != nil {
			reply <- proposalResult{err: fmt.Errorf("%w: %v", ErrOutcomeUnknown, err)}
			return
		}
		pending := pendingProposal{context: ctx, reply: reply, queued: queued, rawBytes: rawBytes}
		if measure {
			pending.accepted = time.Now()
		}
		g.addPending(id, pending)
	}
	var err error
	if enforceBusy {
		err = g.enqueueProposal(ctx, work)
	} else {
		err = g.enqueue(ctx, work)
	}
	if err != nil {
		return proposalResult{err: err}
	}
	select {
	case result := <-reply:
		return result
	case <-ctx.Done():
		return proposalResult{err: ctx.Err()}
	case <-g.done:
		return proposalResult{err: errors.Join(ErrOutcomeUnknown, g.Err())}
	}
}

func encodeProposal(value []byte) (proposalID, []byte) {
	var id proposalID
	rand.Read(id[:])
	data := make([]byte, 1+len(id)+len(value))
	data[0] = proposalVersion
	copy(data[1:], id[:])
	copy(data[1+len(id):], value)
	return id, data
}

func decodeProposal(data []byte) (proposalID, []byte, error) {
	var id proposalID
	if len(data) == 0 {
		return id, nil, nil
	}
	if len(data) < 1+len(id) || data[0] != proposalVersion {
		return id, nil, errors.New("unsupported Raft command framing")
	}
	copy(id[:], data[1:])
	return id, data[1+len(id):], nil
}

func (g *Replica) Step(ctx context.Context, message *raftpb.Message) error {
	return g.step(ctx, message, nil)
}

// StepVerified admits authenticated peer traffic only under the membership
// checked on the RawNode thread. Bootstrap permits an assigned inbound learner
// to consume its first catch-up traffic before it appears in the config.
func (g *Replica) StepVerified(ctx context.Context, message *raftpb.Message, bootstrap bool) error {
	return g.step(ctx, message, g.peerCheck(bootstrap))
}

// StepVerifiedBatch admits a group's peer messages in order using bounded
// turns on the RawNode goroutine. Durability and membership application still
// occur between steps. Incoming protocol batches remain larger than one turn.
func (g *Replica) StepVerifiedBatch(ctx context.Context, messages []*raftpb.Message, bootstrap bool) error {
	if len(messages) == 1 {
		return g.StepVerified(ctx, messages[0], bootstrap)
	}
	admit := g.peerCheck(bootstrap)
	for turn := range slices.Chunk(messages, maxPeerStepsPerTurn) {
		owned := make([]*raftpb.Message, 0, len(turn))
		for _, message := range turn {
			copy, err := g.copyStep(message)
			if err != nil {
				return err
			}
			owned = append(owned, copy)
		}
		if err := g.callPeer(ctx, func() error {
			for i, message := range owned {
				if i != 0 && (g.hasPendingConf || g.pendingConfMaxIndex > g.Applied()) {
					if err := g.flushPipeline(); err != nil {
						g.fail(err)
						return err
					}
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := g.applyStep(message, admit); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func (g *Replica) step(ctx context.Context, message *raftpb.Message, admit func(*raftpb.Message) error) error {
	owned, err := g.copyStep(message)
	if err != nil {
		return err
	}
	return g.callPeer(ctx, func() error { return g.applyStep(owned, admit) })
}

func (g *Replica) copyStep(message *raftpb.Message) (*raftpb.Message, error) {
	if message == nil || message.GetTo() != g.cfg.ID || message.GetFrom() == 0 {
		return nil, errors.New("invalid Raft peer message identity")
	}
	if message.GetType() == raftpb.MsgSnap {
		return nil, errors.New("Raft snapshots require Install")
	}
	return proto.CloneOf(message), nil
}

func (g *Replica) applyStep(message *raftpb.Message, admit func(*raftpb.Message) error) error {
	if admit != nil {
		if err := admit(message); err != nil {
			return err
		}
		if entries := message.GetEntries(); message.GetType() == raftpb.MsgApp && len(entries) != 0 &&
			entries[len(entries)-1].GetIndex() > g.journal.lastIndex() && g.retentionPressure() {
			return ErrCheckpointPressure
		}
	}
	if !g.journal.everMember() && g.probeBeforeSnapshot(message) {
		return nil
	}
	if message.GetType() == raftpb.MsgApp {
		for _, entry := range message.GetEntries() {
			if entry.GetType() != raftpb.EntryNormal && entry.GetIndex() > g.pendingConfMaxIndex {
				g.pendingConfMaxIndex = entry.GetIndex()
			}
		}
	}
	return g.raw.Step(message)
}

func (g *Replica) probeBeforeSnapshot(message *raftpb.Message) bool {
	var response raftpb.Message
	switch message.GetType() {
	case raftpb.MsgApp:
		// An empty log cannot replay an old membership change without the
		// original voters. A negative response backs the leader up to its
		// compacted snapshot. At index zero, wait for the next heartbeat.
		if message.GetIndex() == 0 {
			return true
		}
		response.Type = raftpb.MsgAppResp.Enum()
		response.Index = proto.Uint64(message.GetIndex())
		response.Reject = proto.Bool(true)
	case raftpb.MsgHeartbeat:
		// Allow another replication probe without acknowledging log progress
		// or participating in an outstanding ReadIndex quorum.
		response.Type = raftpb.MsgHeartbeatResp.Enum()
	default:
		return false
	}
	if g.cfg.Send != nil && message.GetTerm() != 0 {
		response.To = proto.Uint64(message.GetFrom())
		response.From = proto.Uint64(g.cfg.ID)
		response.Term = proto.Uint64(message.GetTerm())
		g.cfg.Send([]*raftpb.Message{&response})
	}
	return true
}

func (g *Replica) Install(ctx context.Context, message *raftpb.Message) error {
	return g.install(ctx, message, nil)
}

// InstallVerified checks current membership again before accepting a staged
// snapshot, including when the sender's retry would otherwise be idempotent.
func (g *Replica) InstallVerified(ctx context.Context, message *raftpb.Message, bootstrap bool) error {
	return g.install(ctx, message, g.peerCheck(bootstrap))
}

func (g *Replica) install(ctx context.Context, message *raftpb.Message, admit func(*raftpb.Message) error) error {
	if g.cfg.PrepareRestore != nil {
		return errors.New("this Raft replica requires a staged snapshot artifact")
	}
	if message == nil || message.GetType() != raftpb.MsgSnap || message.GetTo() != g.cfg.ID ||
		message.GetFrom() == 0 || raft.IsEmptySnap(message.GetSnapshot()) {
		return errors.New("invalid Raft snapshot message")
	}
	owned := proto.CloneOf(message)
	return g.callPeer(ctx, func() error {
		if admit != nil {
			if err := admit(owned); err != nil {
				return err
			}
		}
		snapshot := owned.GetSnapshot()
		if !g.journal.everMember() && !containsPeer(snapshot.GetMetadata().GetConfState(), g.cfg.ID) {
			return ErrSnapshotStale
		}
		index := snapshot.GetMetadata().GetIndex()
		if err := g.flushPipeline(); err != nil {
			g.fail(err)
			return err
		}
		if index <= g.Applied() {
			sum := sha256.Sum256(snapshot.GetData())
			if match, err := g.checkpointMatches(snapshot.GetMetadata(), sum[:]); match || err != nil {
				return err
			}
			return ErrSnapshotStale
		}
		if err := g.raw.Step(owned); err != nil {
			return err
		}
		if err := g.flushPipeline(); err != nil {
			g.fail(err)
			return err
		}
		if g.snapshotAt != index || g.Applied() < index {
			return ErrSnapshotStale
		}
		return nil
	})
}

func (g *Replica) CheckPeer(ctx context.Context, source uint64, kind raftpb.MessageType, bootstrap bool) error {
	return g.call(ctx, func() error { return g.verifyPeer(source, kind, bootstrap) })
}

func (g *Replica) peerCheck(bootstrap bool) func(*raftpb.Message) error {
	return func(message *raftpb.Message) error {
		return g.verifyPeer(message.GetFrom(), message.GetType(), bootstrap)
	}
}

func (g *Replica) verifyPeer(source uint64, kind raftpb.MessageType, bootstrap bool) error {
	membership := g.raw.Status().Config
	assigned := func(replica uint64) bool {
		_, voter := membership.Voters[0][replica]
		_, outgoing := membership.Voters[1][replica]
		_, learner := membership.Learners[replica]
		_, nextLearner := membership.LearnersNext[replica]
		return voter || outgoing || learner || nextLearner
	}
	if assigned(source) && assigned(g.cfg.ID) {
		return nil
	}
	// An assigned learner responds to probes until it installs its first
	// snapshot. A former member never becomes a pristine learner again.
	if bootstrap && !g.journal.everMember() &&
		(kind == raftpb.MsgApp || kind == raftpb.MsgHeartbeat || kind == raftpb.MsgSnap) {
		return nil
	}
	return ErrPeerNotMember
}

func (g *Replica) Campaign(ctx context.Context) error {
	return g.call(ctx, g.raw.Campaign)
}

func (g *Replica) TransferLeader(ctx context.Context, replica uint64) error {
	return g.call(ctx, func() error {
		status := g.raw.BasicStatus()
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}
		if g.activeProposalWindow(status.GetTerm()) != nil {
			return ErrProposalWindow
		}
		if replica == 0 || replica == g.cfg.ID {
			return errors.New("invalid Raft leadership transferee")
		}
		g.raw.TransferLeader(replica)
		return nil
	})
}

func (g *Replica) Status(ctx context.Context) (raft.Status, error) {
	var status raft.Status
	reply := make(chan raft.Status, 1)
	err := g.enqueue(ctx, func() { reply <- g.raw.Status() })
	if err != nil {
		return status, err
	}
	select {
	case status = <-reply:
		return status, nil
	case <-ctx.Done():
		return status, ctx.Err()
	case <-g.done:
		return status, errors.Join(ErrClosed, g.Err())
	}
}

func (g *Replica) ReportUnreachable(replica uint64) {
	g.report(replica, func(r *transportReport) { r.unreachable = true })
}

func (g *Replica) ReportSnapshot(replica uint64, success bool) {
	g.report(replica, func(r *transportReport) { r.snapshot = &success })
}

func (g *Replica) report(replica uint64, update func(*transportReport)) {
	g.reportMu.Lock()
	report := g.reports[replica]
	update(&report)
	g.reports[replica] = report
	g.reportMu.Unlock()
	select {
	case g.notify <- struct{}{}:
	default:
	}
}

func (g *Replica) processReports() {
	g.reportMu.Lock()
	reports := g.reports
	g.reports = make(map[uint64]transportReport)
	g.reportMu.Unlock()
	for id, report := range reports {
		if report.unreachable {
			g.raw.ReportUnreachable(id)
		}
		if report.snapshot != nil {
			status := raft.SnapshotFailure
			if *report.snapshot {
				status = raft.SnapshotFinish
			}
			g.raw.ReportSnapshot(id, status)
		}
	}
}

func (g *Replica) enqueue(ctx context.Context, work func()) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return errors.Join(ErrClosed, g.Err())
	case g.requests <- work:
		return nil
	}
}

func (g *Replica) enqueueProposal(ctx context.Context, work func()) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return errors.Join(ErrClosed, g.Err())
	case g.requests <- work:
		return nil
	default:
	}
	timer := time.NewTimer(proposalAdmissionWait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return errors.Join(ErrClosed, g.Err())
	case g.requests <- work:
		return nil
	case <-timer.C:
		return ErrBusy
	}
}

func (g *Replica) call(ctx context.Context, work func() error) error {
	reply := make(chan error, 1)
	if err := g.enqueue(ctx, func() {
		if err := ctx.Err(); err != nil {
			reply <- err
			return
		}
		reply <- work()
	}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return errors.Join(ErrClosed, g.Err())
	case err := <-reply:
		return err
	}
}

func (g *Replica) enqueuePeer(ctx context.Context, work func()) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return errors.Join(ErrClosed, g.Err())
	case g.peerSteps <- work:
		return nil
	}
}

func (g *Replica) callPeer(ctx context.Context, work func() error) error {
	reply := make(chan error, 1)
	if err := g.enqueuePeer(ctx, func() {
		if err := ctx.Err(); err != nil {
			reply <- err
			return
		}
		reply <- work()
	}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return errors.Join(ErrClosed, g.Err())
	case err := <-reply:
		return err
	}
}

func (g *Replica) drainPeerSteps(first func()) {
	executed := 0
	if first != nil {
		first()
		executed = 1
	}
	for executed < maxRequestsPerTurn && g.Err() == nil {
		select {
		case <-g.stop:
			return
		case next := <-g.peerSteps:
			next()
			executed++
		default:
			return
		}
	}
}

func (g *Replica) drainQueuedRequests(first func()) {
	executed := 0
	if first != nil {
		first()
		executed = 1
	}
	for executed < maxRequestsPerTurn && g.Err() == nil {
		select {
		case <-g.stop:
			return
		case next := <-g.requests:
			next()
			executed++
		default:
			return
		}
	}
}

func (g *Replica) handleTick() {
	select {
	case <-g.stop:
		return
	default:
	}
	if g.Err() != nil {
		return
	}
	g.raw.Tick()
	g.syncLeaderTerm()
	g.clearPending()
	g.wakeReads(g.Applied())
	g.activateLeaderReads()
	g.startCheckpoint(false)
}

func (g *Replica) pollTick(tickC <-chan time.Time) {
	if g.Err() != nil {
		return
	}
	select {
	case <-g.stop:
		return
	case <-tickC:
		g.handleTick()
	default:
	}
}

func (g *Replica) wakeAppend() {
	select {
	case g.appendWake <- struct{}{}:
	default:
	}
}

func (g *Replica) wakeApply() {
	select {
	case g.applyWake <- struct{}{}:
	default:
	}
}

func (g *Replica) readsNeedAppend() bool {
	return g.waitingFirstReads.Load() > 0 || (g.readsNeedApply.Load() > 0 && g.pendingAppendApplies.Load() > 0)
}

func (g *Replica) wakeUrgentFlush() {
	g.wakeApply()
	if g.readsNeedAppend() {
		g.wakeAppend()
		g.journal.wakeUrgent()
	}
}

func (g *Replica) enqueueLocalSteps(msgs []*raftpb.Message) {
	if len(msgs) == 0 {
		return
	}
	g.localStepsMu.Lock()
	g.localSteps = append(g.localSteps, msgs...)
	g.localStepsMu.Unlock()
	select {
	case g.localStepNotify <- struct{}{}:
	default:
	}
}

func (g *Replica) hasLocalSteps() bool {
	g.localStepsMu.Lock()
	n := len(g.localSteps)
	g.localStepsMu.Unlock()
	return n > 0
}

func (g *Replica) drainLocalSteps() {
	for g.Err() == nil {
		g.localStepsMu.Lock()
		if len(g.localSteps) == 0 {
			g.localStepsMu.Unlock()
			return
		}
		steps := g.localSteps
		g.localSteps = nil
		g.localStepsMu.Unlock()
		for _, msg := range steps {
			if err := g.raw.Step(msg); err != nil {
				g.fail(err)
				return
			}
		}
	}
}

// Only durable application progress may enter a journal metadata fold.
// Flush at barriers instead of treating an in-memory callback as a disk cut.
func (g *Replica) flushState(index uint64) error {
	if g.cfg.FlushApplied != nil && index > 0 {
		if err := g.cfg.FlushApplied(index); err != nil {
			return fmt.Errorf("flush application through Raft index %d: %w", index, err)
		}
		g.journal.noteApplied(index)
	}
	return nil
}

func (g *Replica) run() {
	ticker := time.NewTicker(g.cfg.Tick)
	defer ticker.Stop()
	defer close(g.done)
	defer func() {
		g.shutdownAppend()
		g.shutdownApply()
		g.stopCheckpoint()
		if g.Err() == nil {
			if err := g.flushState(g.Applied()); err != nil {
				g.fail(err)
			} else if err := g.journal.flushApplied(); err != nil {
				g.fail(err)
			}
		}
		g.failAllPending(ErrOutcomeUnknown)
		g.failAllReads(errors.Join(ErrClosed, g.Err()))
		if g.proposalWindow != nil {
			g.proposalWindow.cancel()
		}
		g.stateLeader.Store(false)
		if g.leader.Swap(0) == g.cfg.ID && g.cfg.LeadershipChanged != nil {
			g.cfg.LeadershipChanged()
		}
		if err := g.journal.close(); err != nil {
			g.fail(err)
		}
	}()
	for {
		select {
		case <-g.stop:
			return
		case <-g.applyHalted:
			return
		default:
		}
		if g.Err() != nil {
			return
		}
		g.drainLocalSteps()
		if err := g.processReady(); err != nil {
			g.fail(err)
			return
		}
		select {
		case <-g.stop:
			return
		case <-g.applyHalted:
			return
		case <-g.localStepNotify:
			g.drainLocalSteps()
			g.drainPeerSteps(nil)
			g.drainQueuedRequests(nil)
			g.pollTick(ticker.C)
		case p := <-g.peerSteps:
			g.drainLocalSteps()
			g.drainPeerSteps(p)
			g.drainQueuedRequests(nil)
			g.pollTick(ticker.C)
		case <-ticker.C:
			g.drainLocalSteps()
			g.drainPeerSteps(nil)
			g.drainQueuedRequests(nil)
			g.handleTick()
		case pinned := <-g.pinned:
			g.drainLocalSteps()
			g.drainPeerSteps(nil)
			g.handlePinnedCheckpoint(pinned)
			g.drainQueuedRequests(nil)
			g.pollTick(ticker.C)
		case result := <-g.capture:
			g.drainLocalSteps()
			g.drainPeerSteps(nil)
			if err := g.finishCheckpoint(result); err != nil {
				g.fail(err)
				return
			}
			g.drainQueuedRequests(nil)
			g.pollTick(ticker.C)
		case <-g.notify:
			g.drainLocalSteps()
			g.drainPeerSteps(nil)
			g.processReports()
			g.activateLeaderReads()
			g.drainQueuedRequests(nil)
			g.pollTick(ticker.C)
		case f := <-g.requests:
			g.drainLocalSteps()
			g.drainPeerSteps(nil)
			g.drainQueuedRequests(f)
			g.pollTick(ticker.C)
		}
	}
}

func (g *Replica) fail(err error) {
	if err == nil {
		return
	}
	g.failure.CompareAndSwap(nil, &groupFailure{err: err})
}

func (g *Replica) haltApply(err error) {
	g.fail(err)
	g.haltOnce.Do(func() { close(g.applyHalted) })
	g.failAllPending(ErrOutcomeUnknown)
	g.failAllReads(errors.Join(ErrClosed, g.Err()))
	select {
	case g.notify <- struct{}{}:
	default:
	}
}

func (g *Replica) sendAppend(task appendTask) error {
	if task.apply != nil {
		g.pendingAppendApplies.Add(1)
	}
	select {
	case <-g.applyHalted:
		if task.apply != nil {
			g.pendingAppendApplies.Add(-1)
		}
		return g.Err()
	case g.appendCh <- task:
		return nil
	}
}

func (g *Replica) drainAppend() error {
	barrier := make(chan error, 1)
	if err := g.sendAppend(appendTask{barrier: barrier}); err != nil {
		return err
	}
	select {
	case err := <-barrier:
		return err
	case <-g.applyHalted:
		return g.Err()
	}
}

func (g *Replica) shutdownAppend() {
	close(g.appendCh)
	<-g.appendDone
}

func (g *Replica) sendApply(item applyItem) error {
	select {
	case <-g.applyHalted:
		return g.Err()
	case g.applyCh <- item:
		return nil
	}
}

func (g *Replica) drainApply() error {
	barrier := make(chan error, 1)
	if err := g.sendApply(applyItem{barrier: barrier}); err != nil {
		return err
	}
	select {
	case err := <-barrier:
		return err
	case <-g.applyHalted:
		return g.Err()
	}
}

func (g *Replica) flushPipeline() error {
	return g.flushPipelineWithRestore(nil)
}

func (g *Replica) flushPipelineWithRestore(prepared PreparedRestore) error {
	for {
		if err := g.processReadyWithRestore(prepared); err != nil {
			return err
		}
		prepared = nil
		if err := g.drainAppend(); err != nil {
			return err
		}
		g.drainLocalSteps()
		if err := g.drainApply(); err != nil {
			return err
		}
		g.drainLocalSteps()
		if !g.raw.HasReady() && !g.hasLocalSteps() {
			return nil
		}
	}
}

func (g *Replica) shutdownApply() {
	close(g.applyCh)
	<-g.applyDone
}

func (g *Replica) rejectAppendTask(task appendTask) {
	err := g.Err()
	if err == nil {
		err = ErrClosed
	}
	if task.barrier != nil {
		task.barrier <- err
	}
	if task.apply != nil {
		g.pendingAppendApplies.Add(-1)
		g.rejectApplyItem(*task.apply)
	}
}

func (g *Replica) deliverResponses(resps []*raftpb.Message) {
	if len(resps) == 0 {
		return
	}
	var (
		peerMsgs   []*raftpb.Message
		localFirst []*raftpb.Message
		localAfter []*raftpb.Message
	)
	for _, r := range resps {
		switch {
		case r.GetTo() == g.cfg.ID:
			if r.GetType() == raftpb.MsgStorageAppendResp {
				localAfter = append(localAfter, r)
			} else {
				localFirst = append(localFirst, r)
			}
		case !raft.IsLocalMsgTarget(r.GetTo()):
			peerMsgs = append(peerMsgs, proto.CloneOf(r))
		}
	}
	if len(peerMsgs) > 0 && g.cfg.Send != nil {
		g.cfg.Send(peerMsgs)
	}
	if len(localFirst) > 0 || len(localAfter) > 0 {
		combined := make([]*raftpb.Message, 0, len(localFirst)+len(localAfter))
		combined = append(combined, localFirst...)
		combined = append(combined, localAfter...)
		g.enqueueLocalSteps(combined)
	}
}

func isUrgentAppendMsg(msg *raftpb.Message, durableTerm, durableVote uint64) bool {
	if msg == nil {
		return false
	}
	if hs := extractAppendHardState(msg); hs != nil {
		if durableTerm == 0 || hs.GetTerm() != durableTerm || hs.GetVote() != durableVote {
			return true
		}
	}
	for _, r := range msg.GetResponses() {
		switch r.GetType() {
		case raftpb.MsgVoteResp, raftpb.MsgPreVoteResp:
			return true
		case raftpb.MsgAppResp:
			if r.GetReject() {
				return true
			}
		}
	}
	return false
}

func (g *Replica) appendLoop() {
	defer close(g.appendDone)
	var peeked *appendTask
	var lastFollowerEntryAppend time.Time
	for {
		var first appendTask
		if peeked != nil {
			first = *peeked
			peeked = nil
		} else {
			var ok bool
			first, ok = <-g.appendCh
			if !ok {
				return
			}
		}
		if g.Err() != nil {
			g.rejectAppendTask(first)
			continue
		}
		if first.barrier != nil {
			first.barrier <- g.Err()
			continue
		}
		var (
			msgs               []*raftpb.Message
			applies            []*applyItem
			appendEntriesCount int
			appendPayloadBytes int
			applyEntriesCount  int
			urgent             bool
		)
		curTerm := g.durableTerm.Load()
		curVote := g.durableVote.Load()
		accept := func(t appendTask) {
			if t.msg != nil {
				msgs = append(msgs, t.msg)
				appendEntriesCount += len(t.msg.GetEntries())
				for _, entry := range t.msg.GetEntries() {
					appendPayloadBytes += len(entry.GetData())
				}
				if isUrgentAppendMsg(t.msg, curTerm, curVote) {
					urgent = true
				}
			}
			if t.apply != nil {
				applies = append(applies, t.apply)
				applyEntriesCount += len(t.apply.entries)
			}
		}
		requiresSeparateBatch := func(t appendTask) bool {
			// A run of large messages can exhaust a frame well before
			// the entry-count bound. Never split one Ready's hard state
			// or responses from its own entries.
			if appendPayloadBytes > 0 {
				size := appendPayloadBytes
				for _, entry := range t.msg.GetEntries() {
					size += len(entry.GetData())
					if size > maxCoalescePayload {
						return true
					}
				}
			}
			return t.barrier != nil || !raft.IsEmptySnap(t.msg.GetSnapshot()) ||
				isUrgentAppendMsg(t.msg, curTerm, curVote)
		}
		accept(first)
	drainImmediate:
		for !urgent && max(appendEntriesCount, applyEntriesCount) < maxFollowerCoalesceEntries {
			select {
			case next, ok := <-g.appendCh:
				if !ok {
					break drainImmediate
				}
				if requiresSeparateBatch(next) {
					peeked = &next
					break drainImmediate
				}
				accept(next)
			default:
				break drainImmediate
			}
		}
		// Flush queued entries immediately. A leader's outstanding proposals
		// may already be appended, and a follower's next append may depend
		// on this ACK. Only dedicated follower commit updates can wait.
		if peeked == nil && g.Err() == nil && !urgent && !g.readsNeedAppend() &&
			raft.StateType(g.raftState.Load()) == raft.StateFollower && !g.journal.deferCommitOnly &&
			appendEntriesCount == 0 && len(msgs) > 0 && time.Since(lastFollowerEntryAppend) < followerStreamHorizon {
			wait := min(followerCommitCoalesceWindow, g.cfg.Tick*3/2)
			timer := time.NewTimer(wait)
		coalesceFollower:
			for appendEntriesCount == 0 && applyEntriesCount < maxFollowerCoalesceEntries && !urgent && raft.StateType(g.raftState.Load()) == raft.StateFollower && !g.readsNeedAppend() {
				select {
				case next, ok := <-g.appendCh:
					if !ok {
						break coalesceFollower
					}
					if requiresSeparateBatch(next) {
						peeked = &next
						break coalesceFollower
					}
					accept(next)
				case <-g.appendWake:
					if raft.StateType(g.raftState.Load()) != raft.StateFollower || g.readsNeedAppend() {
						break coalesceFollower
					}
				case <-g.stop:
					break coalesceFollower
				case <-g.applyHalted:
					break coalesceFollower
				case <-timer.C:
					break coalesceFollower
				}
			}
			timer.Stop()
		}
		rejectApplies := func() {
			for _, a := range applies {
				g.pendingAppendApplies.Add(-1)
				g.rejectApplyItem(*a)
			}
		}
		if len(msgs) > 0 {
			role := raft.StateType(g.raftState.Load())
			followerBurst := appendEntriesCount > 1 || time.Since(lastFollowerEntryAppend) < followerStreamHorizon
			batchable := !urgent && !g.readsNeedAppend() && appendEntriesCount > 0 &&
				(role == raft.StateLeader || (role == raft.StateFollower && followerBurst))
			merged, hard, err := g.journal.saveAppendBatch(msgs, batchable)
			if err != nil {
				g.haltApply(err)
				rejectApplies()
				continue
			}
			if role == raft.StateFollower && appendEntriesCount > 0 {
				lastFollowerEntryAppend = time.Now()
			}
			if hard != nil {
				if err := g.storage.SetHardState(hard); err != nil {
					g.haltApply(err)
					rejectApplies()
					continue
				}
				g.durableVote.Store(hard.GetVote())
				// Publish the term last for tryPipelineAppend's term fence.
				g.durableTerm.Store(hard.GetTerm())
				g.committed.Store(hard.GetCommit())
			}
			if len(merged) > 0 {
				if err := g.storage.Append(merged); err != nil {
					g.haltApply(err)
					rejectApplies()
					continue
				}
				g.durableLastIndex.Store(merged[len(merged)-1].GetIndex())
			}
			var allResps []*raftpb.Message
			for _, m := range msgs {
				allResps = append(allResps, m.GetResponses()...)
			}
			g.deliverResponses(allResps)
		}
		if len(applies) > 0 {
			var durable time.Time
			if g.hasPending() && g.cfg.ProposalTiming != nil {
				durable = time.Now()
			}
			for _, a := range applies {
				a.durable = durable
				err := g.sendApply(*a)
				g.pendingAppendApplies.Add(-1)
				if err != nil {
					g.rejectApplyItem(*a)
				}
			}
		}
	}
}

func (g *Replica) applyLoop() {
	defer close(g.applyDone)
	var peeked *applyItem
	var lastFollowerApply time.Time
	trackTiming := g.cfg.ProposalTiming != nil
	for {
		var item applyItem
		if peeked != nil {
			item = *peeked
			peeked = nil
		} else {
			var ok bool
			item, ok = <-g.applyCh
			if !ok {
				return
			}
		}
		if g.Err() != nil {
			g.rejectApplyItem(item)
			continue
		}
		if item.barrier != nil {
			item.barrier <- g.Err()
			continue
		}
		if item.pinReq != nil {
			g.executePinCheckpoint(item.pinReq)
			continue
		}
		if trackTiming && len(item.entries) > 0 && len(item.durables) == 0 {
			item.durables = make([]time.Time, len(item.entries))
			item.committeds = make([]time.Time, len(item.entries))
			for i := range item.durables {
				item.durables[i] = item.durable
				item.committeds[i] = item.committed
			}
		}
		maxBatchSeen := len(item.entries)
		mergeApply := func(next applyItem) {
			if trackTiming && len(next.entries) > 0 {
				if len(item.durables) == 0 && len(item.entries) > 0 {
					item.durables = make([]time.Time, len(item.entries))
					item.committeds = make([]time.Time, len(item.entries))
					for i := range item.durables {
						item.durables[i] = item.durable
						item.committeds[i] = item.committed
					}
				}
				for range next.entries {
					item.durables = append(item.durables, next.durable)
					item.committeds = append(item.committeds, next.committed)
				}
			}
			maxBatchSeen = max(maxBatchSeen, len(next.entries))
			item.entries = append(item.entries, next.entries...)
			item.ids = append(item.ids, next.ids...)
			item.resps = append(item.resps, next.resps...)
			item.rawBytes += next.rawBytes
		}
		requiresSeparateBatch := func(next applyItem) bool {
			return next.barrier != nil || next.pinReq != nil || item.rawBytes+next.rawBytes > maxCoalescePayload
		}
	drainImmediate:
		for len(item.entries) < maxFollowerCoalesceEntries {
			select {
			case next, ok := <-g.applyCh:
				if !ok {
					break drainImmediate
				}
				if requiresSeparateBatch(next) {
					peeked = &next
					break drainImmediate
				}
				mergeApply(next)
			default:
				break drainImmediate
			}
		}
		// An asynchronous application already batches disk writes. Waiting
		// for more commands here would delay the visible follower prefix.
		if g.cfg.FlushApplied == nil && peeked == nil && g.Err() == nil && g.readsNeedApply.Load() == 0 &&
			raft.StateType(g.raftState.Load()) == raft.StateFollower && len(item.entries) > 0 {
			sinceLast := time.Since(lastFollowerApply)
			followerCap := func() int {
				if maxBatchSeen >= 4 {
					return maxFollowerCoalesceEntries
				}
				if maxBatchSeen >= 2 {
					return maxCoalesceEntries
				}
				return maxFollowerTrickleApplyEntries
			}
			var wait time.Duration
			switch {
			case maxBatchSeen >= 4 && sinceLast < followerStreamHorizon:
				wait = min(followerApplyCoalesceWindow, g.cfg.Tick*3)
			case maxBatchSeen >= 2 && sinceLast < followerTrickleHorizon:
				wait = min(followerCommitCoalesceWindow, g.cfg.Tick*3/2)
			case sinceLast < followerTrickleHorizon:
				wait = min(followerTrickleApplyWindow, g.cfg.Tick/2)
			}
			if wait > 0 && len(item.entries) < followerCap() {
				timer := time.NewTimer(wait)
			coalesceFollower:
				for len(item.entries) < followerCap() && raft.StateType(g.raftState.Load()) == raft.StateFollower && g.readsNeedApply.Load() == 0 {
					select {
					case next, ok := <-g.applyCh:
						if !ok {
							break coalesceFollower
						}
						if requiresSeparateBatch(next) {
							peeked = &next
							break coalesceFollower
						}
						mergeApply(next)
					case <-g.applyWake:
						if raft.StateType(g.raftState.Load()) != raft.StateFollower || g.readsNeedApply.Load() > 0 {
							break coalesceFollower
						}
					case <-g.stop:
						break coalesceFollower
					case <-g.applyHalted:
						break coalesceFollower
					case <-timer.C:
						break coalesceFollower
					}
				}
				timer.Stop()
			}
		}
		if len(item.entries) == 0 {
			g.enqueueLocalSteps(item.resps)
			continue
		}
		firstUnapplied := len(item.entries)
		for i, entry := range item.entries {
			if entry.Index > g.recovered {
				firstUnapplied = i
				break
			}
		}
		var outcomes [][]byte
		var applySyncElapsed time.Duration
		if firstUnapplied < len(item.entries) {
			toApply := item.entries[firstUnapplied:]
			var applyStart time.Time
			if trackTiming {
				applyStart = time.Now()
			}
			var err error
			outcomes, err = g.cfg.ApplyBatch(toApply)
			if trackTiming {
				applySyncElapsed = time.Since(applyStart)
			}
			if err != nil {
				g.haltApply(fmt.Errorf("apply Raft index %d: %w", toApply[0].Index, err))
				continue
			}
		}
		if !g.stateLeader.Load() {
			lastFollowerApply = time.Now()
		}
		lastIndex := item.entries[len(item.entries)-1].Index
		if g.cfg.FlushApplied == nil {
			g.journal.noteApplied(lastIndex)
		}
		g.appliedLogBytes.Add(item.rawBytes)
		g.applied.Store(lastIndex)
		for i, entry := range item.entries {
			var out []byte
			var entryApplySync time.Duration
			if i >= firstUnapplied {
				entryApplySync = applySyncElapsed
				if i-firstUnapplied < len(outcomes) {
					out = outcomes[i-firstUnapplied]
				}
			}
			durable := item.durable
			if i < len(item.durables) {
				durable = item.durables[i]
			}
			committed := item.committed
			if i < len(item.committeds) {
				committed = item.committeds[i]
			}
			g.completePending(item.ids[i], entry.Index, out, committed, durable, entryApplySync)
		}
		g.wakeReads(lastIndex)
		if g.waitingFirstReads.Load() > 0 {
			select {
			case g.notify <- struct{}{}:
			default:
			}
		}
		g.enqueueLocalSteps(item.resps)
	}
}

func (g *Replica) rejectApplyItem(item applyItem) {
	err := g.Err()
	if err == nil {
		err = ErrClosed
	}
	if item.barrier != nil {
		item.barrier <- err
	}
	if item.pinReq != nil {
		item.pinReq.reply <- checkpointPinReply{err: err}
	}
}

func (g *Replica) addPending(id proposalID, p pendingProposal) {
	g.pendingMu.Lock()
	if old, exists := g.pending[id]; exists {
		g.pendingBytes.Add(-old.rawBytes)
	} else {
		g.pendingCount.Add(1)
	}
	g.pending[id] = p
	g.pendingBytes.Add(p.rawBytes)
	g.pendingMu.Unlock()
}

func (g *Replica) hasPending() bool {
	return g.pendingCount.Load() > 0
}

func (g *Replica) completePending(id proposalID, index uint64, value []byte, committed, durable time.Time, applySync time.Duration) {
	if g.pendingCount.Load() == 0 {
		return
	}
	g.pendingMu.Lock()
	p, ok := g.pending[id]
	if ok {
		delete(g.pending, id)
		g.pendingCount.Add(-1)
		g.pendingBytes.Add(-p.rawBytes)
	}
	g.pendingMu.Unlock()
	if !ok {
		return
	}
	if !p.accepted.IsZero() && g.cfg.ProposalTiming != nil {
		applied := time.Now()
		if committed.IsZero() || committed.After(durable) {
			committed = durable
		}
		g.cfg.ProposalTiming(ProposalTimings{
			Queue:             max(time.Duration(0), p.accepted.Sub(p.queued)),
			Quorum:            max(time.Duration(0), committed.Sub(p.accepted)),
			PostQuorumPersist: max(time.Duration(0), durable.Sub(committed)),
			Commit:            max(time.Duration(0), durable.Sub(p.accepted)),
			Apply:             max(time.Duration(0), applied.Sub(durable)),
			ApplySync:         max(time.Duration(0), applySync),
		})
	}
	p.reply <- proposalResult{value: bytes.Clone(value), index: index}
}

func (g *Replica) clearPending() {
	if g.pendingCount.Load() == 0 {
		return
	}
	isLeader := g.IsLeader()
	g.pendingMu.Lock()
	var lost []pendingProposal
	for id, proposal := range g.pending {
		if !isLeader {
			lost = append(lost, proposal)
			delete(g.pending, id)
			g.pendingCount.Add(-1)
			g.pendingBytes.Add(-proposal.rawBytes)
		} else if proposal.context.Err() != nil {
			delete(g.pending, id)
			g.pendingCount.Add(-1)
			g.pendingBytes.Add(-proposal.rawBytes)
		}
	}
	g.pendingMu.Unlock()
	for _, proposal := range lost {
		proposal.reply <- proposalResult{err: ErrOutcomeUnknown}
	}
}

func (g *Replica) failAllPending(err error) {
	g.pendingMu.Lock()
	if len(g.pending) == 0 {
		g.pendingMu.Unlock()
		return
	}
	items := make([]pendingProposal, 0, len(g.pending))
	for id, proposal := range g.pending {
		items = append(items, proposal)
		delete(g.pending, id)
	}
	g.pendingCount.Store(0)
	g.pendingBytes.Store(0)
	g.pendingMu.Unlock()
	for _, proposal := range items {
		proposal.reply <- proposalResult{err: err}
	}
}

func (g *Replica) syncLeaderTerm() {
	status := g.raw.BasicStatus()
	g.term.Store(status.GetTerm())
	prevState := raft.StateType(g.raftState.Swap(uint32(status.RaftState)))
	isLeader := status.RaftState == raft.StateLeader
	wasLeader := g.stateLeader.Swap(isLeader)
	if (isLeader && !wasLeader) || (prevState == raft.StateFollower && status.RaftState != raft.StateFollower) {
		g.wakeAppend()
		g.wakeApply()
	}
	if g.waitingReads.Load() > 0 && !isLeader {
		g.wakeReads(g.Applied())
	}
}

func (g *Replica) removeReadLocked(id proposalID, waiter pendingRead) {
	delete(g.reads, id)
	g.waitingReads.Add(-1)
	if waiter.waitFirst {
		g.waitingFirstReads.Add(-1)
	}
	if waiter.needsApply {
		g.readsNeedApply.Add(-1)
	}
	if waiter.batch != (proposalID{}) {
		ids := g.readBatches[waiter.batch]
		for i, member := range ids {
			if member == id {
				ids[i] = ids[len(ids)-1]
				ids = ids[:len(ids)-1]
				break
			}
		}
		if len(ids) == 0 {
			delete(g.readBatches, waiter.batch)
		} else {
			g.readBatches[waiter.batch] = ids
		}
	}
}

func (g *Replica) submitReadBatch(ids []proposalID) {
	if len(ids) == 0 {
		return
	}
	var batchID proposalID
	rand.Read(batchID[:])
	if batchID == (proposalID{}) {
		batchID[0] = 1
	}
	live := make([]proposalID, 0, len(ids))
	g.readsMu.Lock()
	for _, id := range ids {
		waiter, ok := g.reads[id]
		if !ok {
			continue
		}
		if waiter.context.Err() != nil {
			g.removeReadLocked(id, waiter)
			continue
		}
		waiter.batch = batchID
		g.reads[id] = waiter
		live = append(live, id)
	}
	if len(live) != 0 {
		g.readBatches[batchID] = live
	}
	g.readsMu.Unlock()
	if len(live) != 0 {
		g.raw.ReadIndex(batchID[:])
	}
}

func (g *Replica) flushTurnReads() {
	if len(g.turnReads) == 0 {
		return
	}
	ids := g.turnReads
	g.turnReads = nil
	g.submitReadBatch(ids)
}

func (g *Replica) cancelRead(id proposalID) {
	g.readsMu.Lock()
	if waiter, ok := g.reads[id]; ok {
		g.removeReadLocked(id, waiter)
	}
	g.readsMu.Unlock()
}

func (g *Replica) acceptReadStates(states []raft.ReadState) {
	if len(states) == 0 {
		return
	}
	g.readsMu.Lock()
	for _, state := range states {
		if len(state.RequestCtx) != len(proposalID{}) || state.Index == 0 {
			continue
		}
		batchID := proposalID(state.RequestCtx)
		ids, ok := g.readBatches[batchID]
		if !ok {
			continue
		}
		delete(g.readBatches, batchID)
		for _, id := range ids {
			if waiter, exists := g.reads[id]; exists && waiter.index == 0 {
				waiter.index = state.Index
				waiter.batch = proposalID{}
				if !waiter.needsApply {
					waiter.needsApply = true
					g.readsNeedApply.Add(1)
				}
				g.reads[id] = waiter
			}
		}
	}
	g.readsMu.Unlock()
	g.wakeReads(g.Applied())
	if g.readsNeedApply.Load() > 0 {
		g.wakeUrgentFlush()
	}
}

func (g *Replica) wakeReads(applied uint64) {
	if g.waitingReads.Load() == 0 {
		return
	}
	isLeader := g.stateLeader.Load()
	curTerm := g.term.Load()
	type wakeItem struct {
		reply  chan<- readResult
		result readResult
	}
	var ready []wakeItem
	g.readsMu.Lock()
	for id, waiter := range g.reads {
		if waiter.context.Err() != nil {
			g.removeReadLocked(id, waiter)
			continue
		}
		if waiter.leaderTerm != 0 && (!isLeader || curTerm != waiter.leaderTerm) {
			ready = append(ready, wakeItem{reply: waiter.reply, result: readResult{err: ErrNotLeader}})
			g.removeReadLocked(id, waiter)
			continue
		}
		if waiter.index != 0 && waiter.index <= applied {
			ready = append(ready, wakeItem{reply: waiter.reply, result: readResult{term: waiter.leaderTerm}})
			g.removeReadLocked(id, waiter)
		}
	}
	g.readsMu.Unlock()
	for _, item := range ready {
		item.reply <- item.result
	}
}

func (g *Replica) failAllReads(err error) {
	g.readsMu.Lock()
	if len(g.reads) == 0 {
		clear(g.readBatches)
		g.readsMu.Unlock()
		return
	}
	replies := make([]chan<- readResult, 0, len(g.reads))
	for id, waiter := range g.reads {
		replies = append(replies, waiter.reply)
		delete(g.reads, id)
	}
	clear(g.readBatches)
	g.waitingReads.Store(0)
	g.waitingFirstReads.Store(0)
	g.readsNeedApply.Store(0)
	g.readsMu.Unlock()
	for _, reply := range replies {
		reply <- readResult{err: err}
	}
}

func (g *Replica) activateLeaderReads() {
	if g.waitingFirstReads.Load() == 0 || g.Applied() == 0 {
		return
	}
	var activated []proposalID
	g.readsMu.Lock()
	if g.Applied() != 0 {
		for id, waiter := range g.reads {
			if waiter.waitFirst {
				waiter.waitFirst = false
				if waiter.index == 0 && waiter.needsApply {
					waiter.needsApply = false
					g.readsNeedApply.Add(-1)
				}
				g.reads[id] = waiter
				g.waitingFirstReads.Add(-1)
				activated = append(activated, id)
			}
		}
	}
	g.readsMu.Unlock()
	g.submitReadBatch(activated)
}

func (g *Replica) hasReadAheadOfApply() bool {
	g.readsMu.Lock()
	defer g.readsMu.Unlock()
	applied := g.Applied()
	for _, read := range g.reads {
		if read.index > applied {
			return true
		}
	}
	return false
}

func hasConfChangeEntries(entries []*raftpb.Entry) bool {
	for _, entry := range entries {
		if entry.GetType() != raftpb.EntryNormal {
			return true
		}
	}
	return false
}

func (g *Replica) buildNormalApplyItem(applyMsg *raftpb.Message) (*applyItem, error) {
	committed := applyMsg.GetEntries()
	entries := make([]CommittedEntry, 0, len(committed))
	ids := make([]proposalID, 0, len(committed))
	var rawBytes int64
	for _, entry := range committed {
		index := entry.GetIndex()
		if index != g.scheduledApplied+1 {
			return nil, fmt.Errorf("noncontiguous Raft applied index %d after %d", index, g.scheduledApplied)
		}
		id, command, err := decodeProposal(entry.GetData())
		if err != nil {
			return nil, err
		}
		entries = append(entries, CommittedEntry{Index: index, Command: command})
		ids = append(ids, id)
		rawLen := int64(len(entry.GetData()))
		rawBytes += rawLen
		g.logBytes.Add(rawLen)
		g.scheduledApplied = index
	}
	return &applyItem{
		entries:  entries,
		ids:      ids,
		resps:    applyMsg.GetResponses(),
		rawBytes: rawBytes,
	}, nil
}

func (g *Replica) handleSnapshotAppend(appendMsg *raftpb.Message, prepared PreparedRestore) error {
	if err := g.drainAppend(); err != nil {
		return err
	}
	if err := g.drainApply(); err != nil {
		return err
	}
	hard, err := g.journal.saveAppendSnapshot(appendMsg)
	if err != nil {
		return err
	}
	snapshot := appendMsg.GetSnapshot()
	if err := g.storage.ApplySnapshot(snapshot); err != nil {
		return err
	}
	g.stopCheckpoint()
	if err := g.restore(snapshot, prepared); err != nil {
		return err
	}
	g.snapshotAt = snapshot.GetMetadata().GetIndex()
	g.storage.transfer.Store(nil)
	g.storage.request.Store(false)
	g.logBytes.Store(0)
	g.appliedLogBytes.Store(0)
	g.journal.pruneSnapshots(false)
	if hard != nil {
		if err := g.storage.SetHardState(hard); err != nil {
			return err
		}
		g.durableTerm.Store(hard.GetTerm())
		g.durableVote.Store(hard.GetVote())
		g.committed.Store(hard.GetCommit())
	}
	if err := g.storage.Append(appendMsg.GetEntries()); err != nil {
		return err
	}
	g.durableLastIndex.Store(g.journal.lastIndex())
	g.deliverResponses(appendMsg.GetResponses())
	g.drainLocalSteps()
	return nil
}

func (g *Replica) processReady() error {
	return g.processReadyWithRestore(nil)
}

// tryPipelineAppend gives the ordered Journal worker a head start while the
// RawNode owner copies and submits peer messages. Responses, including the
// leader's own vote for replication, stay attached to the storage request.
func (g *Replica) tryPipelineAppend(msg *raftpb.Message, peers []*raftpb.Message) bool {
	if len(msg.GetEntries()) == 0 || msg.GetType() != raftpb.MsgStorageAppend ||
		!raft.IsEmptySnap(msg.GetSnapshot()) || !g.stateLeader.Load() ||
		g.hasPendingConf || g.pendingConfMaxIndex > g.Applied() || g.Err() != nil {
		return false
	}
	term := g.term.Load()
	if term == 0 || g.durableTerm.Load() != term || g.durableVote.Load() != g.cfg.ID {
		return false
	}
	if h := extractAppendHardState(msg); h != nil && (h.GetTerm() != term || h.GetVote() != g.cfg.ID) {
		return false
	}
	for _, entry := range msg.GetEntries() {
		if entry.GetType() != raftpb.EntryNormal || entry.GetTerm() != term {
			return false
		}
	}
	for _, response := range msg.GetResponses() {
		if response.GetTo() != g.cfg.ID || response.GetReject() ||
			(response.GetType() != raftpb.MsgAppResp && response.GetType() != raftpb.MsgStorageAppendResp) {
			return false
		}
	}
	replicating := false
	for _, peer := range peers {
		if peer.GetType() != raftpb.MsgApp || peer.GetFrom() != g.cfg.ID || peer.GetTerm() != term {
			return false
		}
		replicating = replicating || len(peer.GetEntries()) > 0
	}
	if !replicating {
		return false
	}
	select {
	case g.appendCh <- appendTask{msg: msg}:
		return true
	default:
		// A full Journal queue must never stall immediately sendable traffic.
		return false
	}
}

func (g *Replica) processReadyWithRestore(prepared PreparedRestore) error {
	g.flushTurnReads()
	for g.raw.HasReady() {
		if g.Err() != nil {
			return g.Err()
		}
		ready := g.raw.Ready()
		if ready.SoftState != nil {
			old := g.leader.Swap(ready.Lead)
			if ready.Lead != g.cfg.ID && g.proposalWindow != nil {
				g.proposalWindow.cancel()
				g.proposalWindow = nil
			}
			if ready.Lead != old {
				if g.cfg.LeadershipChanged != nil && (old == g.cfg.ID || ready.Lead == g.cfg.ID) {
					g.cfg.LeadershipChanged()
				}
				if ready.Lead != 0 {
					g.elections.Add(1)
				} else {
					g.leaderLosses.Add(1)
				}
			}
		}
		g.syncLeaderTerm()

		var (
			peerMsgs  []*raftpb.Message
			appendMsg *raftpb.Message
			applyMsg  *raftpb.Message
		)
		for _, message := range ready.Messages {
			switch message.GetTo() {
			case raft.LocalAppendThread:
				appendMsg = message
			case raft.LocalApplyThread:
				applyMsg = message
			default:
				if peerMsgs == nil {
					peerMsgs = make([]*raftpb.Message, 0, len(ready.Messages))
				}
				peerMsgs = append(peerMsgs, message)
			}
		}
		if len(peerMsgs) > 0 && g.cfg.Send != nil {
			if applyMsg == nil && g.tryPipelineAppend(appendMsg, peerMsgs) {
				appendMsg = nil
			}
			for i, message := range peerMsgs {
				peerMsgs[i] = proto.CloneOf(message)
			}
			g.cfg.Send(peerMsgs)
		}
		g.acceptReadStates(ready.ReadStates)

		if appendMsg != nil && !raft.IsEmptySnap(appendMsg.GetSnapshot()) {
			if err := g.handleSnapshotAppend(appendMsg, prepared); err != nil {
				return err
			}
			prepared = nil
			appendMsg = nil
		}
		if applyMsg != nil && hasConfChangeEntries(applyMsg.GetEntries()) {
			var committedAt time.Time
			if g.hasPending() && g.cfg.ProposalTiming != nil {
				committedAt = time.Now()
			}
			if appendMsg != nil {
				if err := g.sendAppend(appendTask{msg: appendMsg}); err != nil {
					return err
				}
				appendMsg = nil
			}
			if err := g.drainAppend(); err != nil {
				return err
			}
			if err := g.drainApply(); err != nil {
				return err
			}
			var durable time.Time
			if g.hasPending() && g.cfg.ProposalTiming != nil {
				durable = time.Now()
			}
			if err := g.dispatchCommitted(applyMsg.GetEntries(), committedAt, durable); err != nil {
				return err
			}
			if err := g.drainApply(); err != nil {
				return err
			}
			g.deliverResponses(applyMsg.GetResponses())
			g.drainLocalSteps()
			applyMsg = nil
		} else if applyMsg != nil {
			item, err := g.buildNormalApplyItem(applyMsg)
			if err != nil {
				if appendMsg != nil {
					_ = g.sendAppend(appendTask{msg: appendMsg})
				}
				_ = g.drainAppend()
				_ = g.drainApply()
				return err
			}
			lastApplyIndex := g.scheduledApplied
			if g.hasPending() && g.cfg.ProposalTiming != nil {
				now := time.Now()
				item.committed = now
				item.durable = now
			}
			// AsyncStorageWrites exposes only committed entries from Raft's stable
			// prefix. Publish after older append-routed apply work reaches applyCh.
			if g.journal.deferCommitOnly && lastApplyIndex <= g.durableLastIndex.Load() && g.pendingAppendApplies.Load() == 0 {
				if appendMsg != nil {
					if err := g.sendAppend(appendTask{msg: appendMsg}); err != nil {
						g.rejectApplyItem(*item)
						return err
					}
					appendMsg = nil
				}
				if err := g.sendApply(*item); err != nil {
					g.rejectApplyItem(*item)
					return err
				}
				applyMsg = nil
			} else {
				item.durable = time.Time{}
				if err := g.sendAppend(appendTask{msg: appendMsg, apply: item}); err != nil {
					g.rejectApplyItem(*item)
					return err
				}
				appendMsg = nil
				applyMsg = nil
			}
		} else if appendMsg != nil {
			if err := g.sendAppend(appendTask{msg: appendMsg}); err != nil {
				return err
			}
			appendMsg = nil
		}

		g.syncLeaderTerm()
		g.activateLeaderReads()
		g.observeReplication()
		g.clearPending()
		g.startCheckpoint(false)
		if g.hasLocalSteps() {
			g.drainLocalSteps()
		}
	}
	return nil
}

func (g *Replica) dispatchCommitted(committed []*raftpb.Entry, committedAt, durable time.Time) error {
	if len(committed) == 0 {
		return nil
	}
	var (
		normalEntries []CommittedEntry
		normalIDs     []proposalID
		normalBytes   int64
	)
	flushNormals := func() error {
		if len(normalEntries) == 0 {
			return nil
		}
		err := g.sendApply(applyItem{
			entries:   normalEntries,
			ids:       normalIDs,
			committed: committedAt,
			durable:   durable,
			rawBytes:  normalBytes,
		})
		normalEntries = nil
		normalIDs = nil
		normalBytes = 0
		return err
	}
	for _, entry := range committed {
		index := entry.GetIndex()
		if index != g.scheduledApplied+1 {
			return fmt.Errorf("noncontiguous Raft applied index %d after %d", index, g.scheduledApplied)
		}
		if entry.GetType() == raftpb.EntryNormal {
			id, command, err := decodeProposal(entry.GetData())
			if err != nil {
				_ = flushNormals()
				_ = g.drainApply()
				return err
			}
			if normalEntries == nil {
				normalEntries = make([]CommittedEntry, 0, len(committed))
				normalIDs = make([]proposalID, 0, len(committed))
			}
			normalEntries = append(normalEntries, CommittedEntry{Index: index, Command: command})
			normalIDs = append(normalIDs, id)
			rawLen := int64(len(entry.GetData()))
			normalBytes += rawLen
			g.logBytes.Add(rawLen)
			g.scheduledApplied = index
			continue
		}
		if err := flushNormals(); err != nil {
			return err
		}
		if err := g.drainApply(); err != nil {
			return err
		}
		if err := g.applyConfEntry(entry, committedAt, durable); err != nil {
			return err
		}
	}
	return flushNormals()
}

func (g *Replica) observeReplication() {
	var lag uint64
	var snapshotting bool
	if g.IsLeader() {
		committed := g.committed.Load()
		g.raw.WithProgress(func(id uint64, _ raft.ProgressType, progress tracker.Progress) {
			if id == g.cfg.ID {
				return
			}
			if progress.Match < committed {
				lag = max(lag, committed-progress.Match)
			}
			snapshotting = snapshotting || progress.State == tracker.StateSnapshot
		})
	}
	g.replicaLag.Store(lag)
	g.snapshotting.Store(snapshotting)
}

func (g *Replica) restore(snapshot *raftpb.Snapshot, prepared PreparedRestore) error {
	metadata := snapshot.GetMetadata()
	index := metadata.GetIndex()
	if g.cfg.Restore == nil && g.cfg.PrepareRestore == nil {
		return errors.New("Raft snapshot restore callback is unavailable")
	}
	if index > g.recovered {
		var err error
		switch {
		case prepared != nil:
			err = prepared.Publish()
		case g.cfg.PrepareRestore != nil:
			err = g.restoreArtifact(snapshot)
		default:
			err = g.cfg.Restore(index, snapshot.GetData())
		}
		if err != nil {
			return fmt.Errorf("restore application at Raft index %d: %w", index, err)
		}
	}
	if err := g.journal.saveApplied(index, metadata.GetConfState()); err != nil {
		return err
	}
	g.storage.conf = metadata.GetConfState()
	g.scheduledApplied = index
	g.applied.Store(index)
	if index >= g.pendingConfMaxIndex {
		g.hasPendingConf = false
		g.pendingConfMaxIndex = 0
	}
	g.wakeReads(index)
	return nil
}

func (g *Replica) applyConfEntry(entry *raftpb.Entry, committedAt, durable time.Time) error {
	index := entry.GetIndex()
	if index != g.Applied()+1 {
		return fmt.Errorf("noncontiguous Raft applied index %d after %d", index, g.Applied())
	}
	var (
		conf *raftpb.ConfState
		id   proposalID
		err  error
	)
	switch entry.GetType() {
	case raftpb.EntryConfChange:
		var change raftpb.ConfChange
		if err = proto.Unmarshal(entry.GetData(), &change); err == nil {
			conf = g.raw.ApplyConfChange(&change)
		}
	case raftpb.EntryConfChangeV2:
		var change raftpb.ConfChangeV2
		if err = proto.Unmarshal(entry.GetData(), &change); err == nil {
			id, _, err = decodeProposal(change.GetContext())
			if err == nil {
				conf = g.raw.ApplyConfChange(&change)
			}
		}
	default:
		err = fmt.Errorf("unknown Raft entry type %s", entry.GetType())
	}
	if err != nil {
		return err
	}
	var value []byte
	var applySyncElapsed time.Duration
	if index > g.recovered {
		var applyStart time.Time
		if g.cfg.ProposalTiming != nil {
			applyStart = time.Now()
		}
		value, err = g.cfg.Apply(index, nil)
		if g.cfg.ProposalTiming != nil {
			applySyncElapsed = time.Since(applyStart)
		}
		if err != nil {
			return fmt.Errorf("apply Raft index %d: %w", index, err)
		}
	}
	if err := g.flushState(index); err != nil {
		return err
	}
	if err := g.journal.saveApplied(index, conf); err != nil {
		return err
	}
	if conf != nil {
		g.storage.conf = conf
	}
	g.scheduledApplied = index
	g.applied.Store(index)
	if index >= g.pendingConfMaxIndex {
		g.hasPendingConf = false
		g.pendingConfMaxIndex = 0
	}
	rawLen := int64(len(entry.GetData()))
	g.logBytes.Add(rawLen)
	g.appliedLogBytes.Add(rawLen)
	g.completePending(id, index, value, committedAt, durable, applySyncElapsed)
	g.wakeReads(index)
	return nil
}

func (g *Replica) checkpoint(force bool) (err error) {
	index := g.Applied()
	logBytes := uint64(max(0, g.logBytes.Load()))
	if g.cfg.Snapshot == nil || index <= g.snapshotAt || (!force && time.Now().Before(g.retryCaptureAt)) ||
		(!force && index-g.snapshotAt < g.cfg.SnapshotEvery && logBytes < maxLogBytes) {
		return nil
	}
	if err := g.drainAppend(); err != nil {
		return err
	}
	observe := g.cfg.CheckpointTiming
	var started time.Time
	if observe != nil {
		started = time.Now()
	}
	if err := g.flushState(index); err != nil {
		return err
	}
	data, err := g.cfg.Snapshot(index)
	if errors.Is(err, checkpoint.ErrSize) || err == nil && g.cfg.SnapshotLimit != 0 && uint64(len(data)) > g.cfg.SnapshotLimit {
		if force {
			return ErrCheckpointPressure
		}
		g.checkpointFailed(started, ErrCheckpointPressure)
		return nil
	}
	if observe != nil {
		observe(CheckpointCapture, time.Since(started), err == nil)
	}
	if err != nil {
		return fmt.Errorf("create application checkpoint at Raft index %d: %w", index, err)
	}
	if observe != nil {
		started = time.Now()
		defer func() { observe(CheckpointPersist, time.Since(started), err == nil) }()
	}
	snapshot, err := g.storage.CreateSnapshot(index, g.storage.conf, data)
	if err != nil {
		return err
	}
	if err := g.journal.compact(snapshot); err != nil {
		return err
	}
	if err := g.storage.Compact(index); err != nil {
		return err
	}
	g.snapshotAt = index
	g.logBytes.Store(0)
	g.appliedLogBytes.Store(0)
	return nil
}
