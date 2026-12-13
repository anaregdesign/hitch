package node

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/anaregdesign/hitch/store/internal/consensus"
)

func TestStoreWALMetricsSeparateRequestsBatchesAndReplicaWrites(t *testing.T) {
	var wal storeWALMetrics
	var journal raftJournalWriteMetrics
	observe := wal.observer()
	observe(consensus.StoreWALBatchSample{
		OK: true, Trigger: consensus.StoreWALTriggerTarget, Sync: 2 * time.Millisecond,
		Requests: []consensus.StoreWALRequestSample{
			{Batchable: true, Queue: 5 * time.Millisecond, Coalesce: time.Millisecond, Sync: 2 * time.Millisecond},
			{Batchable: true, Queue: time.Millisecond, Sync: 2 * time.Millisecond},
		},
	})
	observe(consensus.StoreWALBatchSample{
		Trigger: consensus.StoreWALTriggerUrgent, Sync: 12 * time.Second,
		Requests: []consensus.StoreWALRequestSample{{Sync: 12 * time.Second}},
	})
	write := journal.observer(raftShard)
	write(consensus.JournalWriteHardStateCommitOnly, false)
	write(consensus.JournalWriteEntries, true)
	var out bytes.Buffer
	wal.write(&out)
	journal.write(&out)
	for _, line := range []string{
		`hitch_store_wal_requests_total{mode="batchable",outcome="ok"} 2`,
		`hitch_store_wal_requests_total{mode="urgent",outcome="error"} 1`,
		`hitch_store_wal_request_duration_seconds_count{mode="batchable",phase="sync"} 2`,
		`hitch_store_wal_request_duration_seconds_bucket{mode="batchable",phase="queue",le="0.002"} 1`,
		`hitch_store_wal_request_duration_seconds_bucket{mode="batchable",phase="queue",le="0.005"} 2`,
		`hitch_store_wal_request_duration_seconds_sum{mode="batchable",phase="coalesce"} 0.001`,
		`hitch_store_wal_batches_total{trigger="target",outcome="ok"} 1`,
		`hitch_store_wal_sync_duration_seconds_count{trigger="target",outcome="ok"} 1`,
		`hitch_store_wal_sync_duration_seconds_bucket{trigger="urgent",outcome="error",le="10"} 0`,
		`hitch_store_wal_sync_duration_seconds_bucket{trigger="urgent",outcome="error",le="+Inf"} 1`,
		`hitch_store_wal_batch_requests_sum 3`,
		`hitch_store_wal_batch_requests_count 2`,
		`hitch_store_raft_journal_writes_total{group="data",kind="hard_state_commit_only",action="deferred"} 1`,
		`hitch_store_raft_journal_writes_total{group="data",kind="entries",action="synced"} 1`,
	} {
		if !strings.Contains(out.String(), line+"\n") {
			t.Errorf("missing metric %q", line)
		}
	}
}
