// Package consensus drives one Raft replica with a Tarp-backed journal.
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
	MaxCommandBytes     = 7 << 20
	proposalVersion     = 1
	maxLogBytes         = 64 << 20
	maxReadBarriers     = 1024
	maxPeerStepsPerTurn = 8
)

var (
	ErrClosed             = errors.New("Raft replica is closed")
	ErrNotLeader          = errors.New("local Raft replica is not the leader")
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

// Config binds a Raft replica to its durable application state. Apply receives
// every committed entry index, including nil commands for no-ops and membership
// changes. Commands are immutable. Apply must durably commit effects and their
// index together.
// Restore must atomically publish state and its included index. Without
// RecoverApplied, both callbacks must accept replay at the same index.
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
	Snapshot        func(index uint64) ([]byte, error)
	Restore         func(index uint64, data []byte) error
	PinCheckpoint   func(index uint64) (CheckpointPin, error)
	PrepareRestore  func(context.Context, uint64, io.Reader, [32]byte) (PreparedRestore, error)
	CaptureSlots    chan struct{}
	CheckpointSize  func(uint64)
	SnapshotLimit   uint64
	RecoverApplied  func() (uint64, error)
	JournalMetrics  telemetry.TarpDatabase
	StoreJournal    *StoreJournal
	// ProposalTiming receives queue, durable commit, and application durations
	// for a successfully applied command submitted by this replica.
	ProposalTiming func(queue, commit, apply time.Duration)
	// ReadyPersistTiming observes actual journal work, not read-only or
	// message-only Ready batches.
	ReadyPersistTiming func(kind ReadyPersistKind, elapsed time.Duration, ok bool)
	// CheckpointTiming observes each attempted phase of a local checkpoint.
	CheckpointTiming func(phase CheckpointPhase, elapsed time.Duration, ok bool)
}

// Replica runs one member of a Raft group. Exactly one goroutine owns its RawNode.
type Replica struct {
	cfg       Config
	journal   *journal
	storage   *logStorage
	raw       *raft.RawNode
	requests  chan func()
	notify    chan struct{}
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once

	reportMu sync.Mutex
	reports  map[uint64]transportReport

	leader       atomic.Uint64
	committed    atomic.Uint64
	applied      atomic.Uint64
	elections    atomic.Uint64
	leaderLosses atomic.Uint64
	replicaLag   atomic.Uint64
	snapshotting atomic.Bool
	failure      atomic.Pointer[groupFailure]

	// Accessed only by the group loop after Open.
	pending        map[proposalID]pendingProposal
	reads          map[proposalID]pendingRead
	recovered      uint64
	snapshotAt     uint64
	logBytes       uint64
	capture        <-chan checkpointResult
	cancelCapture  context.CancelFunc
	retryCaptureAt time.Time
	proposalWindow *ProposalWindow
}

type groupFailure struct{ err error }
type proposalID [16]byte

type pendingProposal struct {
	context  context.Context
	reply    chan<- proposalResult
	queued   time.Time
	accepted time.Time
}

type proposalResult struct {
	value []byte
	index uint64
	err   error
}

type pendingRead struct {
	context    context.Context
	reply      chan<- readResult
	index      uint64
	leaderTerm uint64
	waitFirst  bool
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
	if cfg.ID == 0 || cfg.Dir == "" || cfg.Apply == nil {
		return nil, errors.New("Raft replica ID, directory, and apply callback are required")
	}
	if (cfg.Snapshot == nil) != (cfg.Restore == nil) {
		return nil, errors.New("Raft snapshot and restore callbacks must be supplied together")
	}
	if (cfg.PinCheckpoint == nil) != (cfg.PrepareRestore == nil) || cfg.PinCheckpoint != nil && cfg.Snapshot != nil {
		return nil, errors.New("streamed Raft checkpoints require pin and restore callbacks without byte callbacks")
	}
	if cfg.PinCheckpoint != nil && cfg.CaptureSlots == nil {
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
		cfg.SnapshotEvery = 256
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
		requests: make(chan func(), 128),
		notify:   make(chan struct{}, 1),
		stop:     make(chan struct{}), done: make(chan struct{}),
		reports:    make(map[uint64]transportReport),
		pending:    make(map[proposalID]pendingProposal),
		reads:      make(map[proposalID]pendingRead),
		snapshotAt: snapshot.GetMetadata().GetIndex(),
	}
	if cfg.RecoverApplied != nil {
		g.recovered, err = cfg.RecoverApplied()
		if err != nil {
			return nil, fmt.Errorf("recover application applied index: %w", err)
		}
		hard, _, err := storage.InitialState()
		if err != nil {
			return nil, err
		}
		if g.recovered < j.state.Applied || g.recovered > hard.GetCommit() {
			return nil, errors.New("application applied index disagrees with durable Raft state")
		}
	}
	if g.snapshotAt > j.state.Applied {
		if err := g.restore(snapshot, nil); err != nil {
			return nil, err
		}
	}
	if g.snapshotAt < j.state.Applied {
		entries, err := storage.Entries(g.snapshotAt+1, j.state.Applied+1, math.MaxUint64)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			g.logBytes += uint64(len(entry.GetData()))
		}
	}
	g.applied.Store(j.state.Applied)
	hard, _, err := storage.InitialState()
	if err != nil {
		return nil, err
	}
	g.committed.Store(hard.GetCommit())
	g.raw, err = raft.NewRawNode(&raft.Config{
		ID: cfg.ID, Storage: storage, Applied: j.state.Applied,
		ElectionTick: cfg.ElectionTicks, HeartbeatTick: cfg.HeartbeatTicks,
		MaxSizePerMsg: MaxCommandBytes + 4096, MaxCommittedSizePerReady: 32 << 20,
		MaxUncommittedEntriesSize: 32 << 20, MaxInflightMsgs: 16, MaxInflightBytes: 32 << 20,
		CheckQuorum: true, PreVote: true, DisableProposalForwarding: true, ReadOnlyOption: raft.ReadOnlySafe,
		Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	})
	if err != nil {
		return nil, err
	}
	go g.run()
	return g, nil
}

func (g *Replica) Leader() uint64 { return g.leader.Load() }

func (g *Replica) Applied() uint64 { return g.applied.Load() }

func (g *Replica) IsLeader() bool { return g.Leader() == g.cfg.ID }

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

func (g *Replica) proposeCommandAt(ctx context.Context, term uint64, window *ProposalWindow, value []byte) proposalResult {
	if len(value) > MaxCommandBytes {
		return proposalResult{err: ErrCommandSize}
	}
	id, data := encodeProposal(value)
	return g.propose(ctx, id, term, window, g.cfg.ProposalTiming != nil, func() error { return g.raw.Propose(data) })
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
		if len(g.reads) >= maxReadBarriers {
			reply <- readResult{err: ErrReadBusy}
			return
		}
		g.reads[id] = waiter
		if !waiter.waitFirst {
			g.raw.ReadIndex(id[:])
		}
	}); err != nil {
		return 0, err
	}
	select {
	case result := <-reply:
		return result.term, result.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-g.done:
		return 0, errors.Join(ErrClosed, g.Err())
	}
}

// ForceSnapshot checkpoints the current durable apply point and its Raft
// membership. Retrying at the same index keeps the existing snapshot.
func (g *Replica) ForceSnapshot(ctx context.Context) error {
	if g.cfg.PinCheckpoint != nil {
		return g.EnsureCheckpoint(ctx, g.Applied())
	}
	return g.call(ctx, func() error {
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
	return g.propose(ctx, id, 0, nil, false, func() error { return g.raw.ProposeConfChange(owned) }).err
}

func (g *Replica) propose(ctx context.Context, id proposalID, term uint64, window *ProposalWindow, measure bool, submit func() error) proposalResult {
	reply := make(chan proposalResult, 1)
	var queued time.Time
	if measure {
		queued = time.Now()
	}
	err := g.enqueue(ctx, func() {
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
		if err := submit(); err != nil {
			reply <- proposalResult{err: fmt.Errorf("%w: %v", ErrOutcomeUnknown, err)}
			return
		}
		pending := pendingProposal{context: ctx, reply: reply, queued: queued}
		if measure {
			pending.accepted = time.Now()
		}
		g.pending[id] = pending
	})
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
		if err := g.call(ctx, func() error {
			for i, message := range owned {
				if i != 0 {
					if err := g.processReady(); err != nil {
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
	return g.call(ctx, func() error { return g.applyStep(owned, admit) })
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
			entries[len(entries)-1].GetIndex() > g.journal.state.Last && g.retentionPressure() {
			return ErrCheckpointPressure
		}
	}
	if !g.journal.state.EverMember && g.probeBeforeSnapshot(message) {
		return nil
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
	return g.call(ctx, func() error {
		if admit != nil {
			if err := admit(owned); err != nil {
				return err
			}
		}
		snapshot := owned.GetSnapshot()
		if !g.journal.state.EverMember && !containsPeer(snapshot.GetMetadata().GetConfState(), g.cfg.ID) {
			return ErrSnapshotStale
		}
		index := snapshot.GetMetadata().GetIndex()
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
		if err := g.processReady(); err != nil {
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
	if bootstrap && !g.journal.state.EverMember &&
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
		if !g.IsLeader() {
			return ErrNotLeader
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

func (g *Replica) run() {
	ticker := time.NewTicker(g.cfg.Tick)
	defer ticker.Stop()
	defer close(g.done)
	defer func() {
		if g.proposalWindow != nil {
			g.proposalWindow.cancel()
		}
		g.leader.Store(0)
		if err := g.journal.close(); err != nil {
			g.fail(err)
		}
	}()
	defer g.stopCheckpoint()
	for {
		if g.Err() != nil {
			return
		}
		if err := g.processReady(); err != nil {
			g.fail(err)
			return
		}
		select {
		case <-g.stop:
			return
		case <-ticker.C:
			g.raw.Tick()
			g.clearPending()
			g.finishReads()
			if g.cfg.PinCheckpoint != nil {
				g.startCheckpoint(false)
			}
		case result := <-g.capture:
			if err := g.finishCheckpoint(result); err != nil {
				g.fail(err)
				return
			}
		case <-g.notify:
			g.processReports()
		case f := <-g.requests:
			f()
		}
	}
}

func (g *Replica) fail(err error) {
	g.failure.CompareAndSwap(nil, &groupFailure{err: err})
}

func (g *Replica) clearPending() {
	for id, proposal := range g.pending {
		if !g.IsLeader() {
			proposal.reply <- proposalResult{err: ErrOutcomeUnknown}
			delete(g.pending, id)
		} else if proposal.context.Err() != nil {
			delete(g.pending, id)
		}
	}
}

func (g *Replica) acceptReadStates(states []raft.ReadState) {
	for _, state := range states {
		if len(state.RequestCtx) != len(proposalID{}) || state.Index == 0 {
			continue
		}
		id := proposalID(state.RequestCtx)
		if waiter, ok := g.reads[id]; ok && waiter.index == 0 {
			waiter.index = state.Index
			g.reads[id] = waiter
		}
	}
}

func (g *Replica) finishReads() {
	for id, waiter := range g.reads {
		if waiter.context.Err() != nil {
			delete(g.reads, id)
			continue
		}
		if waiter.leaderTerm != 0 {
			status := g.raw.BasicStatus()
			if status.RaftState != raft.StateLeader || status.GetTerm() != waiter.leaderTerm {
				waiter.reply <- readResult{err: ErrNotLeader}
				delete(g.reads, id)
				continue
			}
		}
		if waiter.index != 0 && waiter.index <= g.Applied() {
			waiter.reply <- readResult{term: waiter.leaderTerm}
			delete(g.reads, id)
		}
	}
}

func (g *Replica) activateLeaderReads() {
	for id, waiter := range g.reads {
		if waiter.waitFirst && g.Applied() != 0 {
			waiter.waitFirst = false
			g.reads[id] = waiter
			g.raw.ReadIndex(id[:])
		}
	}
}

func (g *Replica) processReady() error {
	return g.processReadyWithRestore(nil)
}

func (g *Replica) processReadyWithRestore(prepared PreparedRestore) error {
	for g.raw.HasReady() {
		ready := g.raw.Ready()
		var snapshot *raftpb.Snapshot
		if err := g.journal.saveReady(ready); err != nil {
			return err
		}
		var durable time.Time
		if len(ready.CommittedEntries) != 0 && len(g.pending) != 0 && g.cfg.ProposalTiming != nil {
			durable = time.Now()
		}
		if !raft.IsEmptySnap(ready.Snapshot) {
			snapshot = ready.Snapshot
			if err := g.storage.ApplySnapshot(snapshot); err != nil {
				return err
			}
			g.stopCheckpoint()
			if err := g.restore(snapshot, prepared); err != nil {
				return err
			}
			prepared = nil
			g.snapshotAt = snapshot.GetMetadata().GetIndex()
			g.logBytes = 0
			g.journal.pruneSnapshots(false)
		}
		if !raft.IsEmptyHardState(ready.HardState) {
			if err := g.storage.SetHardState(ready.HardState); err != nil {
				return err
			}
			g.committed.Store(ready.HardState.GetCommit())
		}
		if err := g.storage.Append(ready.Entries); err != nil {
			return err
		}
		if ready.SoftState != nil {
			old := g.leader.Swap(ready.Lead)
			if ready.Lead != g.cfg.ID && g.proposalWindow != nil {
				g.proposalWindow.cancel()
				g.proposalWindow = nil
			}
			if ready.Lead != old {
				if ready.Lead != 0 {
					g.elections.Add(1)
				} else {
					g.leaderLosses.Add(1)
				}
			}
		}
		if len(ready.Messages) > 0 && g.cfg.Send != nil {
			messages := make([]*raftpb.Message, len(ready.Messages))
			for i, message := range ready.Messages {
				messages[i] = proto.CloneOf(message)
			}
			g.cfg.Send(messages)
		}
		for _, entry := range ready.CommittedEntries {
			if err := g.apply(entry, durable); err != nil {
				return err
			}
		}
		g.acceptReadStates(ready.ReadStates)
		g.finishReads()
		g.raw.Advance(ready)
		g.activateLeaderReads()
		g.observeReplication()
		g.clearPending()
		if g.cfg.PinCheckpoint != nil {
			g.startCheckpoint(false)
		} else if err := g.checkpoint(false); err != nil {
			return err
		}
	}
	return nil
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
	g.applied.Store(index)
	return nil
}

func (g *Replica) apply(entry *raftpb.Entry, durable time.Time) error {
	index := entry.GetIndex()
	if index != g.Applied()+1 {
		return fmt.Errorf("noncontiguous Raft applied index %d after %d", index, g.Applied())
	}
	var (
		conf    *raftpb.ConfState
		id      proposalID
		command []byte
		err     error
	)
	switch entry.GetType() {
	case raftpb.EntryNormal:
		id, command, err = decodeProposal(entry.GetData())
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
	if index > g.recovered {
		value, err = g.cfg.Apply(index, command)
		if err != nil {
			return fmt.Errorf("apply Raft index %d: %w", index, err)
		}
	}
	if err := g.journal.saveApplied(index, conf); err != nil {
		return err
	}
	if conf != nil {
		g.storage.conf = conf
	}
	g.applied.Store(index)
	g.logBytes += uint64(len(entry.GetData()))
	if p, ok := g.pending[id]; ok {
		delete(g.pending, id)
		if !p.accepted.IsZero() {
			applied := time.Now()
			g.cfg.ProposalTiming(p.accepted.Sub(p.queued), durable.Sub(p.accepted), applied.Sub(durable))
		}
		p.reply <- proposalResult{value: bytes.Clone(value), index: index}
	}
	return nil
}

func (g *Replica) checkpoint(force bool) (err error) {
	index := g.Applied()
	if g.cfg.Snapshot == nil || index <= g.snapshotAt || (!force && time.Now().Before(g.retryCaptureAt)) ||
		(!force && index-g.snapshotAt < g.cfg.SnapshotEvery && g.logBytes < maxLogBytes) {
		return nil
	}
	observe := g.cfg.CheckpointTiming
	var started time.Time
	if observe != nil {
		started = time.Now()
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
	g.logBytes = 0
	return nil
}
