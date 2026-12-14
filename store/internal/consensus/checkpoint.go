package consensus

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	maxRetainedLogBytes   = 512 << 20
	maxRetainedLogEntries = 16_384
)

type CheckpointPin interface {
	Write(context.Context, io.Writer) error
	Close() error
}

type PreparedRestore interface {
	Check() error
	Publish() error
	Close() error
}

type checkpointResult struct {
	local                 bool
	index, term, logBytes uint64
	conf                  *raftpb.ConfState
	artifact              *checkpoint.Artifact
	descriptor            checkpoint.Descriptor
	byteData              []byte
	hasBytes              bool
	stagedPath            string
	stagedSum             [sha256.Size]byte
	publicationAttempted  bool
	err                   error
}

type checkpointPinRequest struct {
	conf     *raftpb.ConfState
	local    bool
	minAfter uint64
	started  time.Time
	reply    chan<- checkpointPinReply
}

type checkpointPinReply struct {
	conf     *raftpb.ConfState
	local    bool
	index    uint64
	logBytes uint64
	pin      CheckpointPin
	byteData []byte
	hasBytes bool
	fatal    bool
	started  time.Time
	skipped  bool
	err      error
}

func (g *Replica) retentionPressure() bool {
	return (g.cfg.PinCheckpoint != nil || g.cfg.SnapshotLimit != 0) &&
		(uint64(max(0, g.logBytes.Load())) >= maxRetainedLogBytes || g.scheduledApplied-g.snapshotAt >= maxRetainedLogEntries)
}

// EnsureCheckpoint starts a capture if needed. The caller can proceed as soon
// as a transferable checkpoint covers its required application index.
func (g *Replica) EnsureCheckpoint(ctx context.Context, index uint64) error {
	return g.call(ctx, func() error {
		if index > g.Applied() {
			if err := g.flushPipeline(); err != nil {
				g.fail(err)
				return err
			}
		}
		if index == 0 || index > g.Applied() || g.cfg.PinCheckpoint == nil {
			return errors.New("invalid required Raft checkpoint index")
		}
		if g.snapshotAt >= index && !g.journal.localCut() {
			return nil
		}
		g.startCheckpoint(true)
		return ErrCheckpointBusy
	})
}

func (j *journal) localCut() bool {
	j.stateMu.RLock()
	defer j.stateMu.RUnlock()
	return j.state.LocalCut
}

func (g *Replica) startCheckpoint(force bool) {
	if g.cfg.PinCheckpoint == nil && g.cfg.Snapshot == nil {
		return
	}
	if g.pinning || g.capture != nil || (!force && time.Now().Before(g.retryCaptureAt)) {
		return
	}
	// A scheduled application may still be waiting in the append queue.
	// A pin placed directly on applyCh must not leapfrog that work.
	target := g.Applied()
	logBytes := uint64(max(0, g.appliedLogBytes.Load()))
	transfer := force || g.storage.request.Load()
	if target < g.snapshotAt || target == g.snapshotAt && (!transfer || !g.journal.localCut()) ||
		(!transfer && target-g.snapshotAt < g.cfg.SnapshotEvery && logBytes < maxLogBytes) {
		return
	}
	select {
	case g.cfg.CaptureSlots <- struct{}{}:
	default:
		return
	}
	req := &checkpointPinRequest{
		minAfter: g.snapshotAt,
		local:    !transfer && g.cfg.FlushApplied != nil && g.cfg.PinCheckpoint != nil,
		conf:     proto.CloneOf(g.storage.conf),
		started:  time.Now(),
		reply:    g.pinned,
	}
	// A current local cut can be materialized at the very same index.
	if transfer && g.snapshotAt != 0 && g.journal.localCut() {
		req.minAfter--
	}
	if err := g.sendApply(applyItem{pinReq: req}); err != nil {
		<-g.cfg.CaptureSlots
		return
	}
	g.pinning = true
}

func (g *Replica) executePinCheckpoint(req *checkpointPinRequest) {
	index := g.Applied()
	if index <= req.minAfter {
		req.reply <- checkpointPinReply{skipped: true, started: req.started}
		return
	}
	logBytes := uint64(max(0, g.appliedLogBytes.Load()))
	if err := g.flushState(index); err != nil {
		g.haltApply(err)
		req.reply <- checkpointPinReply{fatal: true, err: err, started: req.started}
		return
	}
	if req.local {
		req.reply <- checkpointPinReply{local: true, index: index, conf: req.conf, logBytes: logBytes, started: req.started}
		return
	}
	if g.cfg.PinCheckpoint != nil {
		pin, err := g.cfg.PinCheckpoint(index)
		req.reply <- checkpointPinReply{
			index:    index,
			conf:     req.conf,
			logBytes: logBytes,
			pin:      pin,
			started:  req.started,
			err:      err,
		}
		return
	}
	data, err := g.cfg.Snapshot(index)
	if errors.Is(err, checkpoint.ErrSize) || (err == nil && g.cfg.SnapshotLimit != 0 && uint64(len(data)) > g.cfg.SnapshotLimit) {
		req.reply <- checkpointPinReply{
			index:   index,
			started: req.started,
			err:     ErrCheckpointPressure,
		}
		return
	}
	if err != nil {
		req.reply <- checkpointPinReply{
			index:   index,
			started: req.started,
			fatal:   true,
			err:     fmt.Errorf("create application checkpoint at Raft index %d: %w", index, err),
		}
		return
	}
	req.reply <- checkpointPinReply{
		index:    index,
		conf:     req.conf,
		logBytes: logBytes,
		byteData: data,
		hasBytes: true,
		started:  req.started,
	}
}

func (g *Replica) handlePinnedCheckpoint(pinned checkpointPinReply) {
	g.pinning = false
	if pinned.skipped {
		<-g.cfg.CaptureSlots
		return
	}
	if pinned.fatal {
		<-g.cfg.CaptureSlots
		if !pinned.started.IsZero() && g.cfg.CheckpointTiming != nil {
			g.cfg.CheckpointTiming(CheckpointCapture, time.Since(pinned.started), false)
		}
		g.fail(pinned.err)
		return
	}
	if pinned.err != nil {
		<-g.cfg.CaptureSlots
		g.checkpointFailed(pinned.started, pinned.err)
		return
	}
	if pinned.index < g.snapshotAt || pinned.index == g.snapshotAt && !g.journal.localCut() {
		if pinned.pin != nil {
			_ = pinned.pin.Close()
		}
		<-g.cfg.CaptureSlots
		return
	}
	term, err := g.storage.Term(pinned.index)
	if err != nil {
		if pinned.pin != nil {
			_ = pinned.pin.Close()
		}
		<-g.cfg.CaptureSlots
		g.checkpointFailed(pinned.started, err)
		return
	}
	started := pinned.started
	job := checkpointResult{
		index:    pinned.index,
		term:     term,
		conf:     pinned.conf,
		logBytes: pinned.logBytes,
	}
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan checkpointResult, 1)
	g.capture, g.cancelCapture = out, cancel
	if pinned.local {
		job.local = true
		if g.cfg.CheckpointTiming != nil {
			g.cfg.CheckpointTiming(CheckpointCapture, time.Since(started), true)
		}
		out <- job
		return
	}
	if pinned.hasBytes {
		data := pinned.byteData
		sum := sha256.Sum256(data)
		stagedPath := g.journal.snapshotPath(sum[:])
		alreadyActive := g.journal.snapshotSumEquals(sum[:])
		go func() {
			if err := ctx.Err(); err != nil {
				job.err = err
			} else {
				needStage := true
				if alreadyActive {
					if info, statErr := os.Stat(stagedPath); statErr == nil && info.Mode().IsRegular() && info.Size() == int64(len(data)) {
						needStage = false
					}
				}
				if needStage {
					job.err = g.journal.stageSnapshot(stagedPath, data)
				}
				if job.err == nil {
					job.stagedPath = stagedPath
					job.stagedSum = sum
					job.byteData = data
					job.hasBytes = true
				}
			}
			if g.cfg.CheckpointTiming != nil {
				g.cfg.CheckpointTiming(CheckpointCapture, time.Since(started), job.err == nil)
			}
			out <- job
		}()
		return
	}
	pin := pinned.pin
	go func() {
		job.artifact, job.err = checkpoint.Stage(ctx, g.journal.snapshotDir, checkpoint.MaxBytes, func(w io.Writer) error {
			return pin.Write(ctx, w)
		})
		job.err = errors.Join(job.err, pin.Close())
		if job.err == nil {
			if err := ctx.Err(); err != nil {
				job.err = err
			} else {
				stagedPath := g.journal.snapshotPath(job.artifact.Sum[:])
				if err := job.artifact.Commit(stagedPath); err != nil {
					job.err = err
				} else {
					job.stagedPath = stagedPath
					job.stagedSum = job.artifact.Sum
					job.descriptor = job.artifact.Descriptor
					job.artifact = nil
				}
			}
		}
		if g.cfg.CheckpointTiming != nil {
			g.cfg.CheckpointTiming(CheckpointCapture, time.Since(started), job.err == nil)
		}
		out <- job
	}()
}

func (g *Replica) checkpointFailed(started time.Time, err error) {
	g.retryCaptureAt = time.Now().Add(time.Second)
	if !started.IsZero() && g.cfg.CheckpointTiming != nil {
		g.cfg.CheckpointTiming(CheckpointCapture, time.Since(started), false)
	}
	log.Printf("Raft replica %d checkpoint: %v", g.cfg.ID, err)
}

func (g *Replica) releaseCheckpoint(result checkpointResult) {
	g.cancelCapture()
	g.capture, g.cancelCapture = nil, nil
	if result.artifact != nil {
		if err := result.artifact.Close(); err != nil {
			log.Printf("Raft replica %d checkpoint cleanup: %v", g.cfg.ID, err)
		}
	}
	if g.Err() == nil && !result.publicationAttempted && result.stagedPath != "" && !g.journal.snapshotSumEquals(result.stagedSum[:]) {
		if err := os.Remove(result.stagedPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("Raft replica %d checkpoint cleanup: %v", g.cfg.ID, err)
		}
	}
	<-g.cfg.CaptureSlots
}

func (g *Replica) stopCheckpoint() {
	if g.pinning {
		pinned := <-g.pinned
		g.pinning = false
		if pinned.pin != nil {
			_ = pinned.pin.Close()
		}
		<-g.cfg.CaptureSlots
	}
	if g.capture != nil {
		g.cancelCapture()
		g.releaseCheckpoint(<-g.capture)
	}
}

func (g *Replica) finishCheckpoint(result checkpointResult) (err error) {
	defer func() { g.releaseCheckpoint(result) }()
	if result.err != nil {
		g.checkpointFailed(time.Time{}, result.err)
		return nil
	}
	if result.index < g.snapshotAt || result.index == g.snapshotAt && !g.journal.localCut() {
		return nil
	}
	if err := g.drainAppend(); err != nil {
		return err
	}
	term, err := g.storage.Term(result.index)
	if err != nil {
		return err
	}
	if term != result.term {
		return fmt.Errorf("pinned Raft checkpoint term changed at index %d", result.index)
	}
	started := time.Now()
	persisted := false
	if g.cfg.CheckpointTiming != nil {
		defer func() { g.cfg.CheckpointTiming(CheckpointPersist, time.Since(started), persisted) }()
	}
	var snapData []byte
	if result.hasBytes {
		snapData = result.byteData
	} else if !result.local {
		snapData = result.descriptor.Encode()
	}
	same := result.index == g.snapshotAt
	var snapshot *raftpb.Snapshot
	if same {
		// MemoryStorage cannot CreateSnapshot twice at one index. Retain
		// its exact Raft metadata and supply the newly staged payload.
		snapshot, err = g.storage.MemoryStorage.Snapshot()
		if err != nil {
			return err
		}
		snapshot.Data = snapData
	} else {
		snapshot, err = g.storage.CreateSnapshot(result.index, result.conf, snapData)
		if err != nil {
			return err
		}
	}
	// A failed sync may already have selected this checkpoint. Only a
	// successful recovery can decide whether its file is an orphan.
	result.publicationAttempted = true
	if err := g.journal.compactWithStage(snapshot, true); err != nil {
		return err
	}
	if same {
		g.storage.transfer.Store(snapshot)
	} else {
		g.storage.transfer.Store(nil)
		if err := g.storage.Compact(result.index); err != nil {
			return err
		}
	}
	if !result.local {
		g.storage.request.Store(false)
	}
	g.snapshotAt = result.index
	g.logBytes.Add(-int64(result.logBytes))
	g.appliedLogBytes.Add(-int64(result.logBytes))
	persisted = true
	if !result.local && !result.hasBytes && g.cfg.CheckpointSize != nil {
		g.cfg.CheckpointSize(result.descriptor.Size)
	}
	return nil
}

// SelectedCheckpoint identifies the immutable shard image available for
// reuse. A local cut or Catalog payload is never a transfer base. Opening
// this descriptor can still fail if a newer checkpoint retires the file.
func (g *Replica) SelectedCheckpoint() (checkpoint.Descriptor, bool) {
	if g.cfg.PinCheckpoint == nil {
		return checkpoint.Descriptor{}, false
	}
	_, sum, size := g.journal.snapshotInfo()
	if len(sum) != sha256.Size || size == 0 || size > checkpoint.MaxBytes {
		return checkpoint.Descriptor{}, false
	}
	return checkpoint.Descriptor{Size: size, Sum: [sha256.Size]byte(sum)}, true
}

func (g *Replica) OpenCheckpoint(data []byte) (*os.File, checkpoint.Descriptor, error) {
	d, err := checkpoint.Decode(data)
	if err != nil {
		return nil, d, err
	}
	file, err := g.journal.openArtifact(d)
	return file, d, err
}

func (g *Replica) restoreArtifact(snapshot *raftpb.Snapshot) error {
	file, d, err := g.OpenCheckpoint(snapshot.GetData())
	if err != nil {
		return err
	}
	staged, err := g.cfg.PrepareRestore(context.Background(), snapshot.GetMetadata().GetIndex(), file, d.Sum)
	if err = errors.Join(err, file.Close()); err != nil {
		if staged != nil {
			err = errors.Join(err, staged.Close())
		}
		return err
	}
	return errors.Join(staged.Publish(), staged.Close())
}

func (g *Replica) checkpointMatches(metadata *raftpb.SnapshotMetadata, sum []byte) (bool, error) {
	rawMeta, currentSum, _ := g.journal.snapshotInfo()
	if metadata.GetIndex() != g.snapshotAt || !bytes.Equal(sum, currentSum) {
		return false, nil
	}
	persisted := new(raftpb.SnapshotMetadata)
	if err := proto.Unmarshal(rawMeta, persisted); err != nil {
		return false, fmt.Errorf("decode durable Raft checkpoint metadata: %w", err)
	}
	// Raft may sort member IDs and turn an absent auto-leave flag into false.
	return persisted.GetIndex() == metadata.GetIndex() && persisted.GetTerm() == metadata.GetTerm() &&
		persisted.GetConfState().Equivalent(metadata.GetConfState()) == nil, nil
}

// InstallCheckpoint prepares the application generation before submitting the
// snapshot to Raft. Revalidate admission on the loop after staging; stale
// transfers never select a new generation or change the journal pointer.
func (g *Replica) InstallCheckpoint(ctx context.Context, message *raftpb.Message, artifact *checkpoint.Artifact, bootstrap bool, assigned func() bool) (err error) {
	if g.cfg.PrepareRestore == nil || message == nil || message.GetType() != raftpb.MsgSnap ||
		message.GetTo() != g.cfg.ID || message.GetFrom() == 0 || raft.IsEmptySnap(message.GetSnapshot()) ||
		len(message.GetSnapshot().GetData()) != 0 {
		return errors.New("invalid staged Raft snapshot message")
	}
	owned := proto.CloneOf(message)
	snapshot := owned.GetSnapshot()
	metadata := snapshot.GetMetadata()
	index := metadata.GetIndex()
	descriptor := artifact.Descriptor
	admit := func() (bool, error) {
		if !assigned() {
			return false, ErrPeerNotMember
		}
		if err := g.verifyPeer(owned.GetFrom(), raftpb.MsgSnap, bootstrap); err != nil {
			return false, err
		}
		if err := g.flushPipeline(); err != nil {
			g.fail(err)
			return false, err
		}
		if index <= g.Applied() {
			match, err := g.checkpointMatches(metadata, descriptor.Sum[:])
			_, _, snapLen := g.journal.snapshotInfo()
			if err != nil || match && descriptor.Size == snapLen {
				return match, err
			}
			return false, ErrSnapshotStale
		}
		if owned.GetTerm() < g.raw.BasicStatus().GetTerm() || !containsPeer(metadata.GetConfState(), g.cfg.ID) {
			return false, ErrSnapshotStale
		}
		return false, nil
	}
	duplicate := errors.New("snapshot already installed")
	err = g.callPeer(ctx, func() error {
		already, err := admit()
		if already {
			return duplicate
		}
		return err
	})
	if err == duplicate {
		return nil
	}
	if err != nil {
		return err
	}
	file, err := artifact.Open()
	if err != nil {
		return err
	}
	staged, prepErr := g.cfg.PrepareRestore(ctx, index, file, descriptor.Sum)
	if staged != nil {
		defer func() { err = errors.Join(err, staged.Close()) }()
	}
	if err := errors.Join(prepErr, file.Close()); err != nil {
		return err
	}
	install := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if already, err := admit(); already || err != nil {
			return err
		}
		if err := staged.Check(); err != nil {
			return err
		}
		if err := artifact.Commit(g.journal.snapshotPath(descriptor.Sum[:])); err != nil {
			return err
		}
		snapshot.Data = descriptor.Encode()
		if err := g.raw.Step(owned); err != nil {
			return err
		}
		if err := g.flushPipelineWithRestore(staged); err != nil {
			g.fail(err)
			return err
		}
		if g.snapshotAt != index || g.Applied() < index {
			g.journal.pruneSnapshots(false)
			return ErrSnapshotStale
		}
		return nil
	}
	// Once enqueued, keep the staged files until the loop releases them even
	// if the RPC is canceled or the success response cannot be delivered.
	reply := make(chan error, 1)
	if err := g.enqueuePeer(ctx, func() { reply <- install() }); err != nil {
		return err
	}
	select {
	case err := <-reply:
		return err
	case <-g.done:
		return errors.Join(ErrClosed, g.Err())
	}
}
