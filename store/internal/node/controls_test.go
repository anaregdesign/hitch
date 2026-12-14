//go:build benchmarkcontrols && (linux || darwin)

package node

import (
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

// These process-wide readings include both endpoints and concurrent Raft work
// in the local fixture. Never compare them to per-Store production CPU.
func TestSnapshotTransferControls(t *testing.T) {
	cpu := func(t *testing.T) time.Duration {
		t.Helper()
		var u syscall.Rusage
		if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
			t.Fatal(err)
		}
		return time.Duration(u.Utime.Nano() + u.Stime.Nano())
	}
	for _, trial := range []struct {
		name           string
		forget, change bool
	}{
		{"metadata/full", true, false},
		{"metadata/reuse", false, false},
		{"changed/reuse", false, true},
		{"changed/full", true, true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			testChunkedSnapshot(t, trial.forget, trial.change, func() func() {
				startCPU, start := cpu(t), time.Now()
				return func() {
					elapsed, used := time.Since(start), cpu(t)-startCPU
					t.Logf("elapsed_us=%d process_cpu_us=%d", elapsed.Microseconds(), used.Microseconds())
				}
			})
		})
	}
}

// Charge one foreground slice before, during and after a simulated backlog.
// This measures page admission, not how many bytes a real collector reclaims.
func TestMaintenanceAdmissionControls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, adaptive := range []bool{false, true} {
			o := &Operations{deferrals: make(map[string]uint64), options: MaintenanceOptions{ForegroundPace: defaultForegroundMaintenancePace}}
			o.inflight.Store(1)
			for _, frames := range []int{31, 32, 0} {
				var slice maintenanceSlice
				want := maintenanceForegroundPages
				if adaptive {
					slice.debt = func() mvcc.PersistenceDebt { return mvcc.PersistenceDebt{Frames: frames} }
					if frames == 32 {
						want = 1
					}
				}
				for page := 1; page <= want+1; page++ {
					ok, err := slice.admit(t.Context(), o)
					if err != nil || ok != (page <= want) {
						t.Fatalf("adaptive=%v frames=%d page=%d admitted=%v err=%v", adaptive, frames, page, ok, err)
					}
				}
				t.Logf("adaptive=%v frames=%d admitted_pages=%d", adaptive, frames, slice.pages)
			}
		}
	})
}
