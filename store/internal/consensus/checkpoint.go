package consensus

import (
	"bytes"
	"context"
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
	index, term, logBytes uint64
	conf                  *raftpb.ConfState
	artifact              *checkpoint.Artifact
	err                   error
}

func (g *Replica) retentionPressure() bool {
	return (g.cfg.PinCheckpoint != nil || g.cfg.SnapshotLimit != 0) &&
		(g.logBytes >= maxRetainedLogBytes || g.Applied()-g.snapshotAt >= maxRetainedLogEntries)
}

// EnsureCheckpoint starts a capture if needed. The caller can proceed as soon
// as a transferable checkpoint covers its required application index.
func (g *Replica) EnsureCheckpoint(ctx context.Context, index uint64) error {
	return g.call(ctx, func() error {
		if index == 0 || index > g.Applied() || g.cfg.PinCheckpoint == nil {
			return errors.New("invalid required Raft checkpoint index")
		}
		if g.snapshotAt >= index {
			return nil
		}
		g.startCheckpoint(true)
		return ErrCheckpointBusy
	})
}

func (g *Replica) startCheckpoint(force bool) {
	index := g.Applied()
	if index <= g.snapshotAt || g.capture != nil || time.Now().Before(g.retryCaptureAt) ||
		(!force && index-g.snapshotAt < g.cfg.SnapshotEvery && g.logBytes < maxLogBytes) {
		return
	}
	select {
	case g.cfg.CaptureSlots <- struct{}{}:
	default:
		return
	}
	started := time.Now()
	term, err := g.storage.Term(index)
	var pin CheckpointPin
	if err == nil {
		pin, err = g.cfg.PinCheckpoint(index)
	}
	if err != nil {
		<-g.cfg.CaptureSlots
		g.checkpointFailed(started, err)
		return
	}
	job := checkpointResult{index: index, term: term, conf: proto.CloneOf(g.storage.conf), logBytes: g.logBytes}
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan checkpointResult, 1)
	g.capture, g.cancelCapture = out, cancel
	go func() {
		job.artifact, job.err = checkpoint.Stage(ctx, g.journal.snapshotDir, checkpoint.MaxBytes, func(w io.Writer) error {
			return pin.Write(ctx, w)
		})
		job.err = errors.Join(job.err, pin.Close())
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
	<-g.cfg.CaptureSlots
}

func (g *Replica) stopCheckpoint() {
	if g.capture != nil {
		g.cancelCapture()
		g.releaseCheckpoint(<-g.capture)
	}
}

func (g *Replica) finishCheckpoint(result checkpointResult) (err error) {
	defer g.releaseCheckpoint(result)
	if result.err != nil {
		g.checkpointFailed(time.Time{}, result.err)
		return nil
	}
	if result.index <= g.snapshotAt {
		return nil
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
	if err := result.artifact.Commit(g.journal.snapshotPath(result.artifact.Sum[:])); err != nil {
		g.checkpointFailed(time.Time{}, err)
		return nil
	}
	snapshot, err := g.storage.CreateSnapshot(result.index, result.conf, result.artifact.Descriptor.Encode())
	if err != nil {
		return err
	}
	if err := g.journal.compact(snapshot); err != nil {
		return err
	}
	if err := g.storage.Compact(result.index); err != nil {
		return err
	}
	g.snapshotAt = result.index
	g.logBytes -= result.logBytes
	persisted = true
	if g.cfg.CheckpointSize != nil {
		g.cfg.CheckpointSize(result.artifact.Size)
	}
	return nil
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
	if metadata.GetIndex() != g.snapshotAt || !bytes.Equal(sum, g.journal.state.SnapshotSum) {
		return false, nil
	}
	persisted := new(raftpb.SnapshotMetadata)
	if err := proto.Unmarshal(g.journal.state.Snapshot, persisted); err != nil {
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
		if index <= g.Applied() {
			match, err := g.checkpointMatches(metadata, descriptor.Sum[:])
			if err != nil || match && descriptor.Size == g.journal.state.SnapshotLen {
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
	err = g.call(ctx, func() error {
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
		if err := g.processReadyWithRestore(staged); err != nil {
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
	if err := g.enqueue(ctx, func() { reply <- install() }); err != nil {
		return err
	}
	select {
	case err := <-reply:
		return err
	case <-g.done:
		return errors.Join(ErrClosed, g.Err())
	}
}
