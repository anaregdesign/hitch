package node

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestBacklogRejectionMetrics(t *testing.T) {
	n := &Node{ctx: t.Context(), cfg: config.Config{DataDir: t.TempDir()}}
	ops := n.StartMaintenance(MaintenanceOptions{Interval: -1})
	if err := n.admission.checkBacklog(mvcc.PersistenceDebt{Frames: 32}); err != nil {
		t.Fatal("maintenance pressure rejected a foreground write")
	}
	for _, d := range []mvcc.PersistenceDebt{
		{Oldest: 250 * time.Millisecond},
		{Oldest: time.Second},
		{Frames: 48, Entries: 49151},
		{Failed: true, Frames: 64, Bytes: 32 << 20, Entries: 65535, Oldest: time.Second},
	} {
		if err := n.admission.checkBacklog(d); !errors.Is(err, errPersistenceBacklog) {
			t.Fatalf("failed to reject %+v", d)
		}
	}
	body := string(ops.renderMetrics())
	const metric = "hitch_store_write_backlog_rejected_by_reason_total"
	if strings.Count(body, metric+"{") != 31 {
		t.Fatal("expected one series per nonempty reason set")
	}
	for _, line := range []string{
		"# TYPE " + metric + " counter",
		metric + `{reasons="oldest"} 2`,
		metric + `{reasons="frames+entries"} 1`,
		metric + `{reasons="failed+frames+bytes+entries+oldest"} 1`,
		metric + `{reasons="frames"} 0`,
		"hitch_store_write_backlog_rejected_total 4",
		"hitch_store_write_disk_rejected_total 0",
	} {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("missing metric %q", line)
		}
	}
}

func TestConcurrentBacklogMetricsSumToTotal(t *testing.T) {
	var a writeAdmission
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 10000 {
			_ = a.checkBacklog(mvcc.PersistenceDebt{Frames: 48, Failed: i%2 == 0})
		}
	})
	for i := range 10 {
		if i == 9 {
			wg.Wait()
		}
		var output bytes.Buffer
		a.writeBacklogMetrics(&output)
		seen := make(map[string]bool)
		var sum, total uint64
		for line := range strings.Lines(output.String()) {
			if strings.HasPrefix(line, "#") {
				continue
			}
			name, raw, _ := strings.Cut(strings.TrimSpace(line), " ")
			count, err := strconv.ParseUint(raw, 10, 64)
			if err != nil || seen[name] {
				t.Fatalf("invalid or duplicate sample %q", line)
			}
			seen[name] = true
			if name == "hitch_store_write_backlog_rejected_total" {
				total = count
			} else {
				sum += count
			}
		}
		if sum != total || i == 9 && total != 10000 {
			t.Fatalf("scrape %d reported total=%d sum=%d", i, total, sum)
		}
	}
}

func TestConcurrentAdmissionsKeepTheVolumeReserve(t *testing.T) {
	var a writeAdmission
	now := time.Unix(1, 0)
	free := uint64(100)
	calls := 0
	measure := func(string) (uint64, error) {
		calls++
		if free == 0 {
			return 200, errors.New("failed probe")
		}
		return free, nil
	}
	admit := func(charge uint64) bool { return a.reserve(now, "", 30, charge, measure) }
	if !admit(40) || !admit(30) || admit(1) || calls != 1 {
		t.Fatal("incorrect initial credit")
	}
	a.finish(30)
	if admit(1) {
		t.Fatal("returned RPC can have consumed disk")
	}
	now = now.Add(100 * time.Millisecond)
	if admit(31) || !admit(30) {
		t.Fatal("lost the pending reservation across samples")
	}
	a.finish(40)
	a.finish(30)
	now = now.Add(time.Second)
	free = 0
	if admit(1) {
		t.Fatal("unknown disk space admitted work")
	}
	now = now.Add(time.Second)
	free = 29
	if admit(1) {
		t.Fatal("reserve underflow")
	}
	now = now.Add(time.Second)
	free = 100
	if !admit(70) {
		t.Fatal("no recovery after pressure")
	}
	a.finish(70)
	if a.inflight != 0 || a.diskRejected.Load() != 5 {
		t.Fatal("unexpected admission accounting")
	}
}
