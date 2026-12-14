package consensus

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestSharedReplicaRecoversAcknowledgedWriteAfterProcessKill(t *testing.T) {
	runSharedReplicaCrash(t, false)
}

func TestSharedReplicaRecoversVolatileACKAfterProcessKill(t *testing.T) {
	runSharedReplicaCrash(t, true)
}

func runSharedReplicaCrash(t *testing.T, volatile bool) {
	t.Helper()
	const (
		fixtureEnv = "HITCH_TEST_CRASHED_SHARED_REPLICA"
		before     = "acknowledged before crash"
	)
	root, child := os.LookupEnv(fixtureEnv)
	if !child {
		root = t.TempDir()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		process := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
		process.Env = append(os.Environ(), fixtureEnv+"="+root)
		process.Stderr = os.Stderr
		stdout, err := process.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := process.Start(); err != nil {
			t.Fatal(err)
		}
		line, readErr := bufio.NewReader(stdout).ReadString('\n')
		killErr := process.Process.Kill()
		waitErr := process.Wait()
		if line != before+"\n" || readErr != nil {
			t.Fatalf("child did not reach deferred commit after acknowledged write: %q, %v, process %v", line, readErr, waitErr)
		}
		if killErr != nil {
			t.Fatal(killErr)
		}
		var exitErr *exec.ExitError
		if !errors.As(waitErr, &exitErr) {
			t.Fatalf("child exit after forced stop = %v", waitErr)
		}
	}

	app, err := openTestApp(filepath.Join(root, "app"))
	if err != nil {
		t.Fatal(err)
	}
	defer app.db.Close()
	shared, err := OpenStoreJournal(root, true, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close()
	cfg := Config{
		ID: 1, Dir: filepath.Join(root, "raft-1"), InitialVoters: []uint64{1},
		Tick: 10 * time.Millisecond, Apply: app.apply, RecoverApplied: app.applied,
		StoreJournal: shared, RequireExisting: !child,
	}
	if child && volatile {
		// Model a worker that has not saved any application index yet.
		// The parent must recover from the journal with no Tarp witness.
		cfg.Apply = func(_ uint64, data []byte) ([]byte, error) { return data, nil }
		cfg.FlushApplied = func(uint64) error { return errors.New("unexpected flush before crash") }
	}
	group, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	if !child && volatile {
		if group.Applied() >= 2 || app.value() != "" || group.journal.observedApplied.Load() >= 2 {
			t.Fatal("unconfirmed suffix became visible before fresh quorum evidence")
		}
	} else if !child {
		if group.Applied() != 2 || app.value() != before || app.applyCount.Load() != 0 {
			t.Fatalf("reopened applied=%d value=%q actual application calls=%d", group.Applied(), app.value(), app.applyCount.Load())
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitForTest(t, ctx, "single-voter leader", group.IsLeader)
	input := before
	if !child {
		if volatile {
			waitForTest(t, ctx, "replay after election", func() bool { return group.Applied() >= 2 })
			if app.value() != before || app.applyCount.Load() < 2 {
				t.Fatalf("lost acknowledged write: value=%q calls=%d", app.value(), app.applyCount.Load())
			}
		}
		input = "acknowledged after reopening"
	}
	if _, index, err := group.ProposeAt(ctx, []byte(input)); err != nil {
		t.Fatal(err)
	} else if child {
		waitForTest(t, ctx, "deferred commit metadata staged", func() bool {
			return group.journal.pendingCommit.Load() == index
		})
		group.journal.stateMu.RLock()
		durable := group.journal.durableCommit
		group.journal.stateMu.RUnlock()
		if index != 2 || durable >= index {
			t.Fatalf("acknowledged index=%d durable commit metadata=%d", index, durable)
		}
		// The parent stops this process at the crash window. Returning from
		// this function would drain both workers and flush the deferred commit.
		fmt.Fprintln(os.Stdout, before)
		<-ctx.Done()
		t.Fatal("child was not stopped")
	}
	if app.value() != input {
		t.Fatalf("write after reopening = %q, want %q", app.value(), input)
	}
}
