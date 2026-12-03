package consensus

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type checkpointTestPin struct {
	write func(context.Context, io.Writer) error
	close func()
}

func (p checkpointTestPin) Write(ctx context.Context, w io.Writer) error { return p.write(ctx, w) }
func (p checkpointTestPin) Close() error {
	p.close()
	return nil
}

type checkpointTestRestore struct{ publish func() error }

func (r checkpointTestRestore) Check() error   { return nil }
func (r checkpointTestRestore) Publish() error { return r.publish() }
func (r checkpointTestRestore) Close() error   { return nil }

func TestStreamedCheckpointPinsApplyPointWithoutBlockingApply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.db.Close() })
	started, resume, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unpause := sync.OnceFunc(func() { close(resume) })
	cfg := Config{ID: 1, InitialVoters: []uint64{1}, Dir: filepath.Join(root, "raft"), SnapshotEvery: 1_000,
		Apply: app.apply, RecoverApplied: app.applied,
		PinCheckpoint: func(index uint64) (CheckpointPin, error) {
			raw, err := app.snapshot(index)
			return checkpointTestPin{close: func() { close(released) }, write: func(ctx context.Context, w io.Writer) error {
				close(started)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-resume:
					_, err := w.Write(raw)
					return err
				}
			}}, err
		},
		PrepareRestore: func(context.Context, uint64, io.Reader, [32]byte) (PreparedRestore, error) {
			return nil, errors.New("already durable; must not restore")
		},
	}
	group, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	defer unpause()
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "single voter leadership", group.IsLeader)
	if _, err := group.Propose(ctx, []byte("captured")); err != nil {
		t.Fatal(err)
	}
	index := group.Applied()
	if err := group.EnsureCheckpoint(ctx, index); !errors.Is(err, ErrCheckpointBusy) {
		t.Fatalf("first capture admission: %v", err)
	}
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-started:
	}
	if _, err := group.Propose(ctx, []byte("after pin")); err != nil {
		t.Fatalf("capture stopped apply: %v", err)
	}
	if group.Applied() <= index {
		t.Fatal("foreground proposal was not applied while encoding was paused")
	}
	unpause()
	waitForTest(t, ctx, "snapshot file is durable", func() bool {
		return group.EnsureCheckpoint(ctx, index) == nil
	})
	select {
	case <-released:
	default:
		t.Fatal("durable capture retained its application pin")
	}
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.RequireExisting = true
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	snapshot, err := reopened.storage.Snapshot()
	if err != nil || snapshot.GetMetadata().GetIndex() != index {
		t.Fatalf("reopened checkpoint lost its applied index: %v, %v", snapshot, err)
	}
	file, _, err := reopened.OpenCheckpoint(snapshot.GetData())
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	got, err := io.ReadAll(file)
	if err != nil || string(got) != "captured" || app.value() != "after pin" {
		t.Fatalf("snapshot/user state were not retained independently: %q, %q, %v", got, app.value(), err)
	}
}

func TestStreamedInstallRecoversBetweenJournalAndStatePublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.db.Close() })
	var failPublish atomic.Bool
	publishFailure := errors.New("interrupted after journal checkpoint pointer")
	cfg := Config{ID: 2, Dir: filepath.Join(root, "raft"), Apply: app.apply, RecoverApplied: app.applied,
		PinCheckpoint: func(uint64) (CheckpointPin, error) { return nil, errors.New("unexpected capture") },
		PrepareRestore: func(_ context.Context, index uint64, r io.Reader, _ [32]byte) (PreparedRestore, error) {
			raw, err := io.ReadAll(r)
			return checkpointTestRestore{publish: func() error {
				if failPublish.Load() {
					return publishFailure
				}
				return app.restore(index, raw)
			}}, err
		},
	}
	replica, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replica.Close() })
	message := &raftpb.Message{
		Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(2), Term: proto.Uint64(2),
		Snapshot: &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
			Index: proto.Uint64(7), Term: proto.Uint64(2),
			ConfState: &raftpb.ConfState{Voters: []uint64{1, 2}},
		}},
	}
	stage := func(value string) *checkpoint.Artifact {
		t.Helper()
		file, err := checkpoint.Stage(ctx, root, 128, func(w io.Writer) error {
			_, err := io.WriteString(w, value)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	assigned, retired := func() bool { return true }, func() bool { return false }
	baseline := stage("checkpoint data")
	if err := replica.InstallCheckpoint(ctx, message, baseline, true, retired); !errors.Is(err, ErrPeerNotMember) {
		t.Fatalf("retired replica accepted staging: %v", err)
	}
	failPublish.Store(true)
	if err := replica.InstallCheckpoint(ctx, message, baseline, true, assigned); !errors.Is(err, publishFailure) {
		t.Fatalf("interrupted publication did not surface: %v", err)
	}
	if err := replica.Close(); !errors.Is(err, publishFailure) || app.value() != "" {
		t.Fatalf("application changed without publication: %v, %q", err, app.value())
	}
	failPublish.Store(false)
	cfg.RequireExisting = true
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Applied() != 7 || app.value() != "checkpoint data" {
		t.Fatalf("durable checkpoint could not complete after interruption: %d %q", reopened.Applied(), app.value())
	}
	if err := reopened.InstallCheckpoint(ctx, message, stage("checkpoint data"), true, assigned); err != nil || app.restores.Load() != 1 {
		t.Fatalf("lost-reply retry installed the artifact twice: %v", err)
	}
	if err := reopened.InstallCheckpoint(ctx, message, stage("different data"), true, assigned); !errors.Is(err, ErrSnapshotStale) {
		t.Fatalf("conflicting payload at the same index: %v", err)
	}
	inconsistent := proto.CloneOf(message)
	inconsistent.GetSnapshot().GetMetadata().ConfState.Voters = []uint64{1, 2, 3}
	if err := reopened.InstallCheckpoint(ctx, inconsistent, stage("checkpoint data"), true, assigned); !errors.Is(err, ErrSnapshotStale) {
		t.Fatalf("conflicting membership at the same index: %v", err)
	}
	if err := reopened.InstallCheckpoint(ctx, message, stage("checkpoint data"), true, retired); !errors.Is(err, ErrPeerNotMember) {
		t.Fatalf("retired replica accepted duplicate: %v", err)
	}
}

func TestCanceledCaptureDiscardsStage(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	started, finished := make(chan struct{}), make(chan struct{})
	group, err := Open(Config{ID: 1, InitialVoters: []uint64{1}, Dir: root, SnapshotEvery: 1,
		Apply: func(_ uint64, command []byte) ([]byte, error) { return command, nil },
		PinCheckpoint: func(uint64) (CheckpointPin, error) {
			return checkpointTestPin{close: func() { close(finished) }, write: func(ctx context.Context, w io.Writer) error {
				if _, err := w.Write(make([]byte, 128<<10)); err != nil {
					return err
				}
				close(started)
				<-ctx.Done()
				return ctx.Err()
			}}, nil
		},
		PrepareRestore: func(context.Context, uint64, io.Reader, [32]byte) (PreparedRestore, error) {
			return nil, errors.New("unexpected restore")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("capture did not begin")
	}
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("closing the replica left a capture pinned")
	}
	files, err := os.ReadDir(filepath.Join(root, "snapshots"))
	if err != nil || len(files) != 0 {
		t.Fatalf("partial artifact left after close: %v, %v", files, err)
	}
}
