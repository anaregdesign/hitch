package catalog

import (
	"bytes"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestTimestampReservationReplayAndSnapshot(t *testing.T) {
	identity := []byte("reservation replay")
	dir := filepath.Join(t.TempDir(), "catalog")
	open := func(dir string, existing bool) *Machine {
		t.Helper()
		m, err := Open(dir, identity, existing, telemetry.TarpDatabase{})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	check := func(out []byte, size, wantFirst, wantUpper uint64, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if first, upper, err := TimestampReservation(out, size); err != nil || first != wantFirst || upper != wantUpper {
			t.Fatalf("reservation = [%d,%d], %v, want [%d,%d]", first, upper, err, wantFirst, wantUpper)
		}
	}
	m := open(dir, false)
	direct, err := m.Apply(1, TimestampReservationCommand(2))
	check(direct, 2, 1, 2, err)
	commands := [][]byte{{AllocateCommand}, {AllocateOnePhaseCommand}, TimestampReservationCommand(256)}
	out := make([][]byte, len(commands))
	for i, command := range commands {
		out[i], err = m.Apply(uint64(i+2), command)
		if err != nil {
			t.Fatal(err)
		}
	}
	single, err := Timestamp(out[0])
	start, commit, pairErr := OnePhaseTimestamps(out[1])
	if err != nil || pairErr != nil || single != 3 || start != 4 || commit != 5 {
		t.Fatalf("legacy clocks between reservations: %d (%v), (%d,%d) (%v)", single, err, start, commit, pairErr)
	}
	check(out[2], 256, 6, 261, nil)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	m = open(dir, true)
	defer m.Close()
	replay, err := m.Apply(4, commands[2])
	check(replay, 256, 6, 261, err)
	snapshot, err := m.Snapshot(4)
	if err != nil {
		t.Fatal(err)
	}
	restored := open(filepath.Join(t.TempDir(), "restored"), false)
	defer restored.Close()
	if err := restored.Restore(4, snapshot); err != nil {
		t.Fatal(err)
	}
	replay, err = restored.Apply(4, commands[2])
	check(replay, 256, 6, 261, err)
	next, err := restored.Apply(5, TimestampReservationCommand(1))
	check(next, 1, 262, 262, err)
}

func TestTimestampReservationRejectsBadCountsAndPreservesLastScalar(t *testing.T) {
	m, err := Open(t.TempDir(), []byte("reservation boundary"), false, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for _, command := range [][]byte{
		{ReserveTimestampsCommand}, append(TimestampReservationCommand(1), 0),
		TimestampReservationCommand(0), TimestampReservationCommand(MaxTimestampWindow + 1), TimestampReservationCommand(math.MaxUint64),
	} {
		if _, err := m.Apply(1, command); err == nil {
			t.Fatalf("direct apply accepted %x", command)
		}
	}
	if err := m.persist(0, math.MaxUint64-2, 0, nil, nil, false); err != nil {
		t.Fatal(err)
	}
	marker, err := m.Apply(1, TimestampReservationCommand(2))
	_, _, near := TimestampReservation(marker, 2)
	if err != nil || !bytes.Equal(marker, []byte{0}) || !errors.Is(near, ErrExhausted) || m.timestampHighWater != math.MaxUint64-2 {
		t.Fatalf("bad fallback marker or moved high-water: %x, %v, %v, %d", marker, err, near, m.timestampHighWater)
	}
	if replay, err := m.Apply(1, TimestampReservationCommand(2)); err != nil || !bytes.Equal(replay, marker) {
		t.Fatalf("did not replay fallback marker: %x, %v", replay, err)
	}
	out := make([][]byte, 3)
	for i, command := range []byte{AllocateOnePhaseCommand, AllocateCommand, AllocateCommand} {
		out[i], err = m.Apply(uint64(i+2), []byte{command})
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := OnePhaseTimestamps(out[0]); !errors.Is(err, ErrExhausted) {
		t.Fatal("pair fit in the last scalar")
	}
	if got, err := Timestamp(out[1]); err != nil || got != math.MaxUint64-1 {
		t.Fatalf("failed pair spent final scalar: %d, %v", got, err)
	}
	if _, err := Timestamp(out[2]); !errors.Is(err, ErrExhausted) || m.timestampHighWater != math.MaxUint64 {
		t.Fatal("the exhaustion sentinel was not preserved")
	}
}
