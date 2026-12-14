package mvcc

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestOpenExistingNeverReinitializesSplitSeed(t *testing.T) {
	parent := openTestMachine(t, t.TempDir())
	key := []byte("z")
	applyTestPut(t, parent, 1, "default", key, []byte("seeded"), 1)
	step := testSplitStep(parent, []byte("m"))
	proof, err := parent.ProveSplit(t.Context(), step)
	requireNoError(t, err)
	applyTopologyTest(t, parent, 2, proof.Command)
	child := step.GetChild()
	seed, err := parent.SplitSeed(t.Context(), child)
	requireNoError(t, err)
	dir := t.TempDir()
	db, err := Open(dir, child.Target, child.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	requireNoError(t, db.Restore(0, seed))
	requireNoError(t, db.Close())
	current := filepath.Join(dir, "CURRENT")
	name, err := os.ReadFile(current)
	requireNoError(t, err)
	generation := filepath.Join(dir, string(name))
	requireNoError(t, os.Remove(current))
	for _, open := range []func() (*Machine, error){
		func() (*Machine, error) {
			return OpenExisting(dir, child.Target, child.Range, telemetry.TarpDatabase{})
		},
		func() (*Machine, error) { return Open(dir, child.Target, child.Range, telemetry.TarpDatabase{}) },
	} {
		if m, err := open(); err == nil {
			_ = m.Close()
			t.Fatal("recreated missing CURRENT")
		}
		for _, path := range []string{current, filepath.Join(dir, "state-initial")} {
			if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected initialization %s: %v", path, err)
			}
		}
		if _, err := os.Stat(generation); err != nil {
			t.Fatalf("seed pruned after losing CURRENT: %v", err)
		}
	}
	requireNoError(t, os.WriteFile(current, name, 0o600))
	recovered, err := OpenExisting(dir, child.Target, child.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer recovered.Close()
	if recovered.Applied() != 0 {
		t.Fatalf("unexpected seed index %d", recovered.Applied())
	}
	query := getRequest(recovered, "default", key)
	pin, err := recovered.PinCurrentRead(t.Context(), query)
	requireNoError(t, err)
	defer pin.Close()
	resp, err := pin.Get(t.Context(), query)
	requireNoError(t, err)
	if string(resp.Response.GetRecord().GetValue()) != "seeded" {
		t.Fatalf("lost seed: %v", resp)
	}
}

func TestOpenExistingRejectsMissingOrIndirectGeneration(t *testing.T) {
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	route := m.Route()
	requireNoError(t, m.Close())
	reject := func() {
		t.Helper()
		if reopened, err := OpenExisting(dir, route.Target, route.Range, telemetry.TarpDatabase{}); err == nil {
			_ = reopened.Close()
			t.Fatal("opened missing or redirected generation")
		}
	}
	current := filepath.Join(dir, "CURRENT")
	generation := filepath.Join(dir, "state-initial")
	moved := filepath.Join(t.TempDir(), "moved")
	requireNoError(t, os.Rename(current, moved))
	reject()
	requireNoError(t, os.Symlink(moved, current))
	reject()
	requireNoError(t, os.Remove(current))
	requireNoError(t, os.Rename(moved, current))
	requireNoError(t, os.Rename(generation, moved))
	reject()
	requireNoError(t, os.Symlink(moved, generation))
	reject()
}

func TestUncertainRestorePublicationFencesOldGeneration(t *testing.T) {
	source := openTestMachine(t, t.TempDir())
	key := []byte("k")
	applyTestPut(t, source, 1, "default", key, []byte("restored"), 1)
	image, err := source.Snapshot(1)
	requireNoError(t, err)
	dir := t.TempDir()
	m := openTestMachine(t, dir)
	m.EnablePersistence()
	request := getRequest(m, "default", key)
	pin, err := m.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer pin.Close()
	stage, err := m.PrepareRestore(t.Context(), 1, bytes.NewReader(image), sha256.Sum256(image))
	requireNoError(t, err)
	defer stage.Close()
	fault := errors.New("CURRENT directory sync failed")
	err = stage.publish(func(dir string) error {
		selected, err := os.ReadFile(filepath.Join(dir, "CURRENT"))
		if err != nil {
			return err
		}
		if string(selected) != stage.name {
			return errors.New("failure injected before rename")
		}
		return fault
	})
	if !errors.Is(err, fault) {
		t.Fatalf("publish: %v", err)
	}
	if _, err := pin.Get(t.Context(), request); !errors.Is(err, fault) {
		t.Fatalf("preexisting pin after uncertain switch: %v", err)
	}
	if _, err := m.PinCurrentRead(t.Context(), request); !errors.Is(err, fault) {
		t.Fatalf("new pin after uncertain switch: %v", err)
	}
	if _, err := m.ApplyBatch([]BatchEntry{{Index: 1}}); !errors.Is(err, fault) {
		t.Fatalf("write after uncertain switch: %v", err)
	}
	if err := stage.Publish(); !errors.Is(err, fault) {
		t.Fatalf("republish after uncertain switch: %v", err)
	}
	requireNoError(t, stage.Close())
	if err := m.Close(); !errors.Is(err, fault) {
		t.Fatalf("close: %v", err)
	}
	recovered, err := OpenExisting(dir, source.target, source.bounds, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer recovered.Close()
	if recovered.Applied() != 1 {
		t.Fatalf("selected generation index: %d", recovered.Applied())
	}
	newPin, err := recovered.PinCurrentRead(t.Context(), request)
	requireNoError(t, err)
	defer newPin.Close()
	result, err := newPin.Get(t.Context(), request)
	requireNoError(t, err)
	if string(result.Response.GetRecord().GetValue()) != "restored" {
		t.Fatalf("recovered wrong generation: %v", result)
	}
}
