package mvcc

import (
	"bytes"
	"encoding/binary"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

func TestScanBudgetAndDeletedIndexReclamation(t *testing.T) {
	m := openTestMachine(t, t.TempDir())
	const deleted = 4096
	key := func(i int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(i)) }
	const ks = "default"
	scan := func(label string, first int, pages int) {
		req := &cluster.ScanRequest{Target: m.Target(), Keyspace: ks, Limit: 1, PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition(ks, nil), End: KeyspaceEnd(ks)}}
		for i := 0; i < pages; i++ {
			pin, e := m.PinCurrentRead(t.Context(), req)
			requireNoError(t, e)
			var work ScanWork
			page, e := pin.ScanWithWork(t.Context(), req, &work)
			requireNoError(t, e)
			requireNoError(t, pin.Close())
			if len(page.Records) != 0 || !page.HasMore || work.Examined != maxHistoryPageRows+1 ||
				!bytes.Equal(page.PhysicalAfterKey, PhysicalPosition(ks, key((i+1)*maxHistoryPageRows-1))) {
				t.Fatalf("invalid empty page %d: %v, work=%+v", i, page, work)
			}
			req.PhysicalAfterKey = page.PhysicalAfterKey
		}
		pin, e := m.PinCurrentRead(t.Context(), req)
		requireNoError(t, e)
		defer pin.Close()
		var work ScanWork
		page, e := pin.ScanWithWork(t.Context(), req, &work)
		requireNoError(t, e)
		if len(page.Records) != 1 || !bytes.Equal(page.Records[0].Key, key(first)) || !page.HasMore || work.Examined != 2 {
			t.Fatalf("unexpected result: %v work=%+v", page, work)
		}
		t.Logf("%s examined=%d rows=%d more=%v", label, work.Examined, len(page.Records), page.HasMore)
	}
	write := func(n int, remove bool) {
		for start := 0; start < n; start += 64 {
			i := m.Applied() + 1
			req := singlePut(m, ks, key(start), []byte{1}, i)
			for j := start + 1; j < min(n, start+64); j++ {
				req.Request.Mutations = append(req.Request.Mutations, put(key(j), []byte{1}))
			}
			if remove {
				for _, mut := range req.Request.Mutations {
					mut.Operation = &kv.Mutation_Delete{Delete: &kv.Delete{}}
				}
			}
			cmd, e := ApplyCommand(req, i)
			requireNoError(t, e)
			resp, e := DecodeApply(applyHistoryTest(t, m, cmd))
			requireNoError(t, e)
			if resp.GetResponse().GetApplied() == nil {
				t.Fatal(resp)
			}
		}
	}
	write(deleted+2, false)
	scan("all-live", 0, 0)
	write(deleted, true)
	scan("after-delete", deleted, 4)
	raiseHistoryFloor(t, m, m.Applied()+1)
	var cursor []byte
	for {
		page, e := m.PlanHistory(t.Context(), cursor)
		requireNoError(t, e)
		if len(page.Command) > 0 {
			applyHistoryTest(t, m, page.Command)
		}
		cursor = page.Before
		if cursor == nil {
			break
		}
	}
	_, e := m.CompactKeyOrder(t.Context())
	requireNoError(t, e)
	scan("history-swept-and-compacted", deleted, 0)
}
