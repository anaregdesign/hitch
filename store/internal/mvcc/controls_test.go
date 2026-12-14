//go:build benchmarkcontrols

package mvcc

import (
	"bytes"
	"encoding/binary"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anaregdesign/tarp"
)

// Measure the real asynchronous writer, including the drain, with one state
// frame per proposal. This is an isolated materialization cost, not an ACK rate.
func TestPersistenceControls(t *testing.T) {
	for _, trial := range []struct {
		name        string
		size, count int
		period      time.Duration
	}{
		{"paced", 1024, 512, 500 * time.Microsecond},
		{"burst", 1024, 512, 0},
		{"large", 64 << 10, 128, 0},
	} {
		t.Run(trial.name, func(t *testing.T) {
			dir := t.TempDir()
			m := openTestMachine(t, dir)
			m.EnablePersistence()
			var writes atomic.Int64
			apply := m.persist.write
			m.persist.write = func(db *tarp.DB, batch *tarp.WriteBatch) error {
				writes.Add(1)
				return apply(db, batch)
			}
			key := []byte("overwrite")
			value := make([]byte, trial.size)
			entries := make([]BatchEntry, trial.count)
			for i := range entries {
				index := uint64(i + 1)
				binary.BigEndian.PutUint64(value, index)
				cmd, err := ApplyCommand(singlePut(m, "default", key, value, index), index)
				requireNoError(t, err)
				entries[i] = BatchEntry{Index: index, Data: cmd}
			}
			latencies := make([]time.Duration, len(entries))
			var aged time.Duration
			maxFrames := 0
			start := time.Now()
			for i, entry := range entries {
				time.Sleep(time.Until(start.Add(time.Duration(i) * trial.period)))
				before := time.Now()
				results, err := m.ApplyBatch([]BatchEntry{entry})
				latencies[i] = time.Since(before)
				requireNoError(t, err)
				result, err := DecodeApply(results[0])
				requireNoError(t, err)
				if result.GetResponse().GetApplied() == nil {
					t.Fatalf("rejected index %d", entry.Index)
				}
				debt := m.PersistenceDebt()
				aged = max(aged, debt.Oldest)
				maxFrames = max(maxFrames, debt.Frames)
			}
			last := uint64(len(entries))
			drain := time.Now()
			requireNoError(t, m.FlushApplied(last))
			end := time.Now()
			if d := m.PersistenceDebt(); d != (PersistenceDebt{}) || writes.Load() == 0 {
				t.Fatalf("unresolved persistence debt %+v, Tarp calls %d", d, writes.Load())
			}
			requireNoError(t, m.Close())
			m = openTestMachine(t, dir)
			req := getRequest(m, "default", key)
			pin, err := m.PinCurrentRead(t.Context(), req)
			requireNoError(t, err)
			defer pin.Close()
			got, err := pin.Get(t.Context(), req)
			requireNoError(t, err)
			if m.Applied() != last || !bytes.Equal(got.Response.GetRecord().GetValue(), value) || !bytes.Equal(got.Response.GetRecord().GetRevision(), Revision(m.target.ClusterIncarnation, last)) {
				t.Fatal("reopened index, last value or revision mismatch")
			}
			slices.Sort(latencies)
			t.Logf("target=%d age_us=%d frames=%d tarp_apply=%d elapsed_us=%d drain_us=%d sampled_oldest_us=%d peak_frames=%d apply_p99_us=%d",
				targetPersistFrames, maxPersistAge.Microseconds(), last, writes.Load(), end.Sub(start).Microseconds(), end.Sub(drain).Microseconds(), aged.Microseconds(), maxFrames, latencies[(len(entries)*99+99)/100-1].Microseconds())
		})
	}
}
