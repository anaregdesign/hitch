package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

const (
	scaleoutDocsPerPrefix = 512
	scaleoutDocValueBytes = 1024
	scaleout2PCValueBytes = 128
	scaleoutScanLimit     = 32
	scaleoutSliceDuration = 5 * time.Second

	scaleoutOpGet      = "scaleout_get"
	scaleoutOpScan     = "scaleout_scan"
	scaleoutOpWrite1PC = "scaleout_write_1pc"
	scaleoutOpWrite2PC = "scaleout_write_2pc"
)

// Four prefixes sit in the initial lower Data Shard [0x00, 0x80) (80% of traffic)
// and one prefix sits in the upper Data Shard [0x80, "") (20% of traffic).
// Recursive binary splits at ~0x50, ~0x30, and ~0x70 divide the lower range into
// four equal 20% shards, producing five 20% Data Shards across up to six Stores.
var scaleoutPrefixes = [5]byte{0x10, 0x30, 0x50, 0x70, 0xb0}

type scaleoutProfileSpec struct {
	commitMode string
	scanLimit  int
}

type scaleoutSliceSummary struct {
	SliceIndex       int               `json:"slice_index"`
	OffsetStartMS    int64             `json:"offset_start_ms"`
	OffsetEndMS      int64             `json:"offset_end_ms"`
	DurationMS       int64             `json:"duration_ms"`
	Attempted        int               `json:"attempted"`
	Successful       int               `json:"successful"`
	AttemptedPerSec  float64           `json:"attempted_per_sec"`
	SuccessfulPerSec float64           `json:"successful_per_sec"`
	Outcomes         map[string]int    `json:"outcomes"`
	SuccessLatency   *workloadQuantile `json:"successful_latency_ms,omitempty"`
	AllLatency       *workloadQuantile `json:"all_latency_ms,omitempty"`
}

type scaleoutReceiptID struct {
	nonce   [8]byte
	window  uint32
	worker  uint32
	attempt uint32
}

type scaleoutAcked1PC struct {
	key []byte
	id  scaleoutReceiptID
}

type scaleoutAcked2PC struct {
	keyA []byte
	keyB []byte
	id   scaleoutReceiptID
}

type scaleoutTracker struct {
	mu       sync.Mutex
	acked1PC []scaleoutAcked1PC
	acked2PC []scaleoutAcked2PC
}

func (tr *scaleoutTracker) record1PC(entry scaleoutAcked1PC) {
	if tr == nil {
		return
	}
	tr.mu.Lock()
	tr.acked1PC = append(tr.acked1PC, entry)
	tr.mu.Unlock()
}

func (tr *scaleoutTracker) record2PC(entry scaleoutAcked2PC) {
	if tr == nil {
		return
	}
	tr.mu.Lock()
	tr.acked2PC = append(tr.acked2PC, entry)
	tr.mu.Unlock()
}

type scaleoutVerificationSummary struct {
	IntactOrderedScan  bool  `json:"intact_ordered_scan"`
	ScannedRecords     int   `json:"scanned_records"`
	ScanPages          int   `json:"scan_pages"`
	SeededDocsExpected int   `json:"seeded_docs_expected"`
	SeededDocsVerified int   `json:"seeded_docs_verified"`
	Acked1PCTotal      int   `json:"acked_1pc_total"`
	Acked1PCVerified   int   `json:"acked_1pc_verified"`
	LostAcked1PC       int   `json:"lost_acked_1pc"`
	Acked2PCTotal      int   `json:"acked_2pc_total"`
	Acked2PCVerified   int   `json:"acked_2pc_verified"`
	LostAcked2PC       int   `json:"lost_acked_2pc"`
	Committed2PCPairs  int   `json:"committed_2pc_pairs"`
	Partial2PCCommits  int   `json:"partial_2pc_commits"`
	ElapsedMS          int64 `json:"elapsed_ms"`
}

func scaleoutWorkers(t *testing.T, fallback int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv("HITCH_SCALEOUT_WORKERS"))
	if raw == "" {
		return fallback
	}
	workers, err := strconv.Atoi(raw)
	if err != nil || workers < 1 || workers > 256 {
		t.Fatalf("HITCH_SCALEOUT_WORKERS must be an integer between 1 and 256, got %q", raw)
	}
	return workers
}

func scaleoutTransitionOfferRate(t *testing.T, fallback int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv("HITCH_SCALEOUT_TRANSITION_OFFER_RATE"))
	if raw == "" {
		return fallback
	}
	rate, err := strconv.Atoi(raw)
	if err != nil || rate < 0 || rate > int(time.Second) {
		t.Fatalf("HITCH_SCALEOUT_TRANSITION_OFFER_RATE must be an integer >= 0, got %q", raw)
	}
	return rate
}

func scaleoutProfiles(t *testing.T) []workloadProfile {
	t.Helper()
	var transitionDuration time.Duration
	if strings.TrimSpace(os.Getenv("HITCH_SCALEOUT_TRANSITION_DURATION")) != "" {
		transitionDuration = workloadDuration(t, "HITCH_SCALEOUT_TRANSITION_DURATION", 0, time.Second, 2*time.Hour)
	}
	defaultTransitionRate := 0
	if transitionDuration > time.Minute {
		defaultTransitionRate = 400
	}
	transitionOfferRate := scaleoutTransitionOfferRate(t, defaultTransitionRate)
	mixedShares := []workloadShare{
		{Operation: scaleoutOpGet, Percent: 65},
		{Operation: scaleoutOpScan, Percent: 15},
		{Operation: scaleoutOpWrite1PC, Percent: 15},
		{Operation: scaleoutOpWrite2PC, Percent: 5},
	}
	return []workloadProfile{
		{
			name:      "scaleout-live-transition",
			workers:   scaleoutWorkers(t, 16),
			offerRate: transitionOfferRate,
			duration:  transitionDuration,
			payload:   scaleoutDocValueBytes,
			mix:       mixedShares,
			scaleout: &scaleoutProfileSpec{
				commitMode: "mixed",
				scanLimit:  scaleoutScanLimit,
			},
		},
		{
			name:    "scaleout-write-1pc",
			workers: scaleoutWorkers(t, 64),
			payload: scaleoutDocValueBytes,
			mix:     []workloadShare{{Operation: scaleoutOpWrite1PC, Percent: 100}},
			scaleout: &scaleoutProfileSpec{
				commitMode: "1pc",
			},
		},
		{
			name:    "scaleout-read-scan",
			workers: scaleoutWorkers(t, 64),
			payload: scaleoutDocValueBytes,
			mix: []workloadShare{
				{Operation: scaleoutOpGet, Percent: 75},
				{Operation: scaleoutOpScan, Percent: 25},
			},
			scaleout: &scaleoutProfileSpec{
				commitMode: "read",
				scanLimit:  scaleoutScanLimit,
			},
		},
		{
			name:    "scaleout-mixed-80r-20w",
			workers: scaleoutWorkers(t, 64),
			payload: scaleoutDocValueBytes,
			mix:     mixedShares,
			scaleout: &scaleoutProfileSpec{
				commitMode: "mixed",
				scanLimit:  scaleoutScanLimit,
			},
		},
	}
}

func scaleoutDocKey(prefix byte, doc int) []byte {
	return binary.BigEndian.AppendUint32([]byte{prefix, 's', 'd'}, uint32(doc))
}

func scaleoutDocValue(prefix byte, doc int) []byte {
	rng := rand.New(rand.NewPCG(uint64(prefix)+0x5343, uint64(doc)+1))
	return workloadValue(rng, scaleoutDocValueBytes)
}

func encodeScaleoutReceiptKey(prefix, kind, subbucket byte, id scaleoutReceiptID) []byte {
	key := make([]byte, 0, 4+8+4+4+4)
	key = append(key, prefix, 's', kind, subbucket)
	key = append(key, id.nonce[:]...)
	key = binary.BigEndian.AppendUint32(key, id.window)
	key = binary.BigEndian.AppendUint32(key, id.worker)
	key = binary.BigEndian.AppendUint32(key, id.attempt)
	return key
}

func parseScaleoutReceiptID(key []byte) (scaleoutReceiptID, bool) {
	if len(key) != 24 || key[1] != 's' {
		return scaleoutReceiptID{}, false
	}
	var id scaleoutReceiptID
	copy(id.nonce[:], key[4:12])
	id.window = binary.BigEndian.Uint32(key[12:16])
	id.worker = binary.BigEndian.Uint32(key[16:20])
	id.attempt = binary.BigEndian.Uint32(key[20:24])
	return id, true
}

func scaleoutReceipt1PCValue(id scaleoutReceiptID) []byte {
	seedA := binary.BigEndian.Uint64(id.nonce[:]) ^ (uint64(id.window)<<32 | uint64(id.worker))
	seedB := uint64(id.attempt) + 0x9e3779b97f4a7c15
	return workloadValue(rand.New(rand.NewPCG(seedA, seedB)), scaleoutDocValueBytes)
}

func scaleoutReceipt2PCValues(id scaleoutReceiptID, keyA, keyB []byte) ([]byte, []byte) {
	seedA := binary.BigEndian.Uint64(id.nonce[:]) ^ (uint64(id.window)<<32 | uint64(id.worker))
	seedB := uint64(id.attempt) + 0x517cc1b727220a95
	body := workloadValue(rand.New(rand.NewPCG(seedA, seedB)), scaleout2PCValueBytes-len(keyA))
	valA := append(slices.Clone(keyB), body...)
	valB := append(slices.Clone(keyA), body...)
	return valA, valB
}

func seedScaleout(t *testing.T, space kvKeyspace) {
	t.Helper()
	for _, prefix := range scaleoutPrefixes {
		for start := 0; start < scaleoutDocsPerPrefix; start += 32 {
			req := &kv.ApplyRequest{Mutations: make([]*kv.Mutation, 0, 32)}
			for doc := start; doc < min(start+32, scaleoutDocsPerPrefix); doc++ {
				req.Mutations = append(req.Mutations, baselinePut(scaleoutDocKey(prefix, doc), scaleoutDocValue(prefix, doc)))
			}
			resp, err := space.Apply(t.Context(), req)
			if err != nil || resp.GetApplied() == nil {
				t.Fatalf("seed scaleout prefix 0x%02x from %d: %v, %v", prefix, start, resp, err)
			}
		}
	}
}

func verifyScaleoutSeed(t *testing.T, space kvKeyspace) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, prefix := range scaleoutPrefixes {
		for _, doc := range []int{0, scaleoutDocsPerPrefix - 1} {
			key := scaleoutDocKey(prefix, doc)
			resp, err := space.Get(ctx, &kv.GetRequest{Key: key})
			if err != nil {
				t.Fatalf("verify preseeded scaleout key %x: %v", key, err)
			}
			rec := resp.GetRecord()
			want := scaleoutDocValue(prefix, doc)
			if !bytes.Equal(rec.GetKey(), key) || !bytes.Equal(rec.GetValue(), want) || len(rec.GetRevision()) == 0 {
				t.Fatalf("preseeded scaleout key %x missing or mismatched", key)
			}
		}
	}
}

func (w *workloadWorker) invokeScaleout(ctx context.Context, profile workloadProfile) {
	started := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()

	operation := workloadSelect(w.rng.IntN(100), profile.mix)
	prefix := scaleoutPrefixes[w.rng.IntN(len(scaleoutPrefixes))]
	var sample workloadCall

	switch operation {
	case scaleoutOpGet:
		doc := w.rng.IntN(scaleoutDocsPerPrefix)
		key := scaleoutDocKey(prefix, doc)
		begin := time.Now()
		resp, err := w.space.Get(callCtx, &kv.GetRequest{Key: key})
		sample.outcome = w.noteRPC("Get", begin, err)
		if err == nil {
			rec := resp.GetRecord()
			if !bytes.Equal(rec.GetKey(), key) || !bytes.Equal(rec.GetValue(), scaleoutDocValue(prefix, doc)) {
				sample.outcome = workloadBadFixture
			} else {
				sample.records = 1
				sample.bytes = len(rec.GetValue())
			}
		}

	case scaleoutOpScan:
		startDoc := w.rng.IntN(scaleoutDocsPerPrefix - scaleoutScanLimit + 1)
		startKey := scaleoutDocKey(prefix, startDoc)
		endKey := scaleoutDocKey(prefix, startDoc+scaleoutScanLimit)
		req := &kv.ScanRequest{
			Limit: uint32(scaleoutScanLimit),
			Range: &kv.KeyRange{Start: startKey, End: endKey},
		}
		var collected []*kv.Record
		sample.outcome = "ok"
		for {
			begin := time.Now()
			resp, err := w.space.Scan(callCtx, req)
			outcome := w.noteRPC("Scan", begin, err)
			if err != nil {
				sample.outcome = outcome
				break
			}
			collected = append(collected, resp.GetRecords()...)
			token := resp.GetNextPageToken()
			if len(token) == 0 || len(collected) >= scaleoutScanLimit {
				break
			}
			req.PageToken = token
		}
		if sample.outcome == "ok" {
			if len(collected) != scaleoutScanLimit {
				sample.outcome = workloadBadFixture
			} else {
				var prev []byte
				for i, rec := range collected {
					wantKey := scaleoutDocKey(prefix, startDoc+i)
					if (prev != nil && bytes.Compare(prev, rec.GetKey()) >= 0) ||
						!bytes.Equal(rec.GetKey(), wantKey) ||
						!bytes.Equal(rec.GetValue(), scaleoutDocValue(prefix, startDoc+i)) {
						sample.outcome = workloadBadFixture
						break
					}
					prev = rec.GetKey()
					sample.bytes += len(rec.GetValue())
				}
				if sample.outcome == "ok" {
					sample.records = len(collected)
				}
			}
		}

	case scaleoutOpWrite1PC:
		w.writes++
		id := scaleoutReceiptID{
			nonce:   w.nonce,
			window:  uint32(w.window),
			worker:  uint32(w.id),
			attempt: uint32(w.attempt),
		}
		subbucket := byte(w.rng.IntN(256))
		key := encodeScaleoutReceiptKey(prefix, 'w', subbucket, id)
		value := scaleoutReceipt1PCValue(id)
		req := &kv.ApplyRequest{
			Checks: []*kv.Check{
				{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}},
			},
			Mutations: []*kv.Mutation{baselinePut(key, value)},
		}
		sample = w.applyMeasured(callCtx, req, key, value, len(value))
		if sample.outcome == "ok" {
			w.scaleoutTracker.record1PC(scaleoutAcked1PC{key: key, id: id})
		}

	case scaleoutOpWrite2PC:
		w.writes++
		id := scaleoutReceiptID{
			nonce:   w.nonce,
			window:  uint32(w.window),
			worker:  uint32(w.id),
			attempt: uint32(w.attempt),
		}
		companionPrefix := byte(0xb0)
		if prefix == 0xb0 {
			companionPrefix = scaleoutPrefixes[w.rng.IntN(4)]
		}
		subA := byte(w.rng.IntN(256))
		subB := byte(w.rng.IntN(256))
		keyA := encodeScaleoutReceiptKey(prefix, 'a', subA, id)
		keyB := encodeScaleoutReceiptKey(companionPrefix, 'b', subB, id)
		valA, valB := scaleoutReceipt2PCValues(id, keyA, keyB)
		req := &kv.ApplyRequest{
			Checks: []*kv.Check{
				{Key: keyA, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}},
				{Key: keyB, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}},
			},
			Mutations: []*kv.Mutation{
				baselinePut(keyA, valA),
				baselinePut(keyB, valB),
			},
		}
		sample = w.applyMeasured(callCtx, req, keyA, valA, len(valA)+len(valB))
		if sample.outcome == "ok" {
			w.scaleoutTracker.record2PC(scaleoutAcked2PC{keyA: keyA, keyB: keyB, id: id})
		}
	}

	completed := time.Now()
	sample.operation = operation
	sample.latency = completed.Sub(started)
	sample.completed = completed
	w.operations = append(w.operations, sample)
}

func summarizeScaleoutSlices(samples []workloadCall, started time.Time, duration time.Duration) []scaleoutSliceSummary {
	if duration <= 0 {
		return nil
	}
	count := max(1, int((duration+scaleoutSliceDuration-1)/scaleoutSliceDuration))
	type bucket struct {
		outcomes     map[string]int
		allLatencies []time.Duration
		okLatencies  []time.Duration
		attempted    int
		successful   int
	}
	buckets := make([]bucket, count)
	for i := range buckets {
		buckets[i].outcomes = make(map[string]int)
	}
	for _, sample := range samples {
		ts := sample.completed
		if ts.IsZero() {
			ts = started.Add(sample.latency)
		}
		offset := ts.Sub(started)
		idx := int(offset / scaleoutSliceDuration)
		if idx < 0 {
			idx = 0
		} else if idx >= count {
			idx = count - 1
		}
		b := &buckets[idx]
		b.attempted++
		b.outcomes[sample.outcome]++
		b.allLatencies = append(b.allLatencies, sample.latency)
		if sample.outcome == "ok" {
			b.successful++
			b.okLatencies = append(b.okLatencies, sample.latency)
		}
	}
	out := make([]scaleoutSliceSummary, 0, count)
	for i := range buckets {
		sliceStart := time.Duration(i) * scaleoutSliceDuration
		sliceEnd := min(duration, sliceStart+scaleoutSliceDuration)
		sliceDur := sliceEnd - sliceStart
		if sliceDur <= 0 {
			sliceDur = scaleoutSliceDuration
		}
		b := &buckets[i]
		out = append(out, scaleoutSliceSummary{
			SliceIndex:       i,
			OffsetStartMS:    sliceStart.Milliseconds(),
			OffsetEndMS:      sliceEnd.Milliseconds(),
			DurationMS:       sliceDur.Milliseconds(),
			Attempted:        b.attempted,
			Successful:       b.successful,
			AttemptedPerSec:  float64(b.attempted) / sliceDur.Seconds(),
			SuccessfulPerSec: float64(b.successful) / sliceDur.Seconds(),
			Outcomes:         b.outcomes,
			SuccessLatency:   workloadQuantiles(b.okLatencies),
			AllLatency:       workloadQuantiles(b.allLatencies),
		})
	}
	return out
}

func (f *workloadFixture) scaleoutLayout(t *testing.T) workloadLayout {
	t.Helper()
	keyspacePrefix := []byte("default\x00")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	for ctx.Err() == nil {
		var layout workloadLayout
		cursor := slices.Clone(keyspacePrefix)
		failed := false
		for step := 0; step < 64; step++ {
			var found *cluster.ShardRoute
			var catalogLeader uint64
			for i, probe := range f.probes {
				call, stop := context.WithTimeout(ctx, time.Second)
				reply, err := probe.LookupShard(call, connect.NewRequest(&cluster.LookupShardRequest{
					PhysicalKey: cursor,
				}))
				stop()
				if err != nil {
					continue
				}
				route := reply.Msg.GetRoute()
				if route.GetTarget().GetShardId() == 0 {
					continue
				}
				found = route
				catalogLeader = uint64(i + 1)
				break
			}
			if found == nil || (layout.Catalog != 0 && layout.Catalog != catalogLeader) {
				failed = true
				break
			}
			layout.Catalog = catalogLeader
			layout.Routes = append(layout.Routes, found)
			end := found.GetRange().GetEnd()
			if len(end) == 0 || !bytes.HasPrefix(end, keyspacePrefix) || bytes.Compare(end, cursor) <= 0 {
				break
			}
			cursor = slices.Clone(end)
		}
		if !failed && len(layout.Routes) >= 2 {
			layout.populateBalance()
			return layout
		}
		workloadQuiet(ctx, 50*time.Millisecond)
	}
	t.Fatal("timed out walking full shard layout across Catalog origins")
	return workloadLayout{}
}

func verifyScaleoutPostWindow(t *testing.T, space kvKeyspace, tracker *scaleoutTracker) scaleoutVerificationSummary {
	t.Helper()
	started := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	type committed2PC struct {
		keyA []byte
		valA []byte
		keyB []byte
		valB []byte
	}
	committed1PC := make(map[scaleoutReceiptID]*kv.Record)
	committed2PCMap := make(map[scaleoutReceiptID]*committed2PC)

	summary := scaleoutVerificationSummary{
		IntactOrderedScan:  true,
		SeededDocsExpected: len(scaleoutPrefixes) * scaleoutDocsPerPrefix,
	}

	req := &kv.ScanRequest{
		Limit: 128,
		Range: &kv.KeyRange{
			Start: []byte{0x10},
			End:   []byte{0xb1},
		},
	}
	var prevKey []byte
	for {
		callCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		resp, err := space.Scan(callCtx, req)
		stop()
		if err != nil {
			t.Fatalf("post-window cross-shard ordered Scan failed after %d pages: %v", summary.ScanPages, err)
		}
		summary.ScanPages++
		for _, rec := range resp.GetRecords() {
			key := rec.GetKey()
			val := rec.GetValue()
			if prevKey != nil && bytes.Compare(prevKey, key) >= 0 {
				summary.IntactOrderedScan = false
				t.Errorf("non-increasing Scan order across shard boundaries: prev=%x cur=%x", prevKey, key)
			}
			prevKey = slices.Clone(key)
			summary.ScannedRecords++

			if len(key) == 7 && key[1] == 's' && key[2] == 'd' && slices.Contains(scaleoutPrefixes[:], key[0]) {
				doc := int(binary.BigEndian.Uint32(key[3:7]))
				if doc >= 0 && doc < scaleoutDocsPerPrefix && bytes.Equal(val, scaleoutDocValue(key[0], doc)) {
					summary.SeededDocsVerified++
				} else {
					t.Errorf("corrupted seeded scaleout record at key %x", key)
				}
				continue
			}
			if len(key) == 24 && key[1] == 's' {
				id, ok := parseScaleoutReceiptID(key)
				if !ok {
					continue
				}
				switch key[2] {
				case 'w':
					committed1PC[id] = &kv.Record{Key: slices.Clone(key), Value: slices.Clone(val)}
				case 'a':
					entry := committed2PCMap[id]
					if entry == nil {
						entry = &committed2PC{}
						committed2PCMap[id] = entry
					}
					entry.keyA = slices.Clone(key)
					entry.valA = slices.Clone(val)
				case 'b':
					entry := committed2PCMap[id]
					if entry == nil {
						entry = &committed2PC{}
						committed2PCMap[id] = entry
					}
					entry.keyB = slices.Clone(key)
					entry.valB = slices.Clone(val)
				}
			}
		}
		token := resp.GetNextPageToken()
		if len(token) == 0 {
			break
		}
		req.PageToken = token
	}

	if summary.SeededDocsVerified != summary.SeededDocsExpected {
		t.Errorf("seeded docs verified = %d, want %d", summary.SeededDocsVerified, summary.SeededDocsExpected)
	}

	if tracker != nil {
		tracker.mu.Lock()
		acked1PC := slices.Clone(tracker.acked1PC)
		acked2PC := slices.Clone(tracker.acked2PC)
		tracker.mu.Unlock()

		summary.Acked1PCTotal = len(acked1PC)
		for _, ack := range acked1PC {
			rec := committed1PC[ack.id]
			if rec != nil && bytes.Equal(rec.GetKey(), ack.key) && bytes.Equal(rec.GetValue(), scaleoutReceipt1PCValue(ack.id)) {
				summary.Acked1PCVerified++
			} else {
				summary.LostAcked1PC++
			}
		}
		if summary.LostAcked1PC > 0 {
			t.Errorf("lost or corrupted %d/%d acknowledged 1PC writes", summary.LostAcked1PC, summary.Acked1PCTotal)
		}

		summary.Acked2PCTotal = len(acked2PC)
		for _, ack := range acked2PC {
			entry := committed2PCMap[ack.id]
			wantA, wantB := scaleoutReceipt2PCValues(ack.id, ack.keyA, ack.keyB)
			if entry != nil &&
				bytes.Equal(entry.keyA, ack.keyA) && bytes.Equal(entry.valA, wantA) &&
				bytes.Equal(entry.keyB, ack.keyB) && bytes.Equal(entry.valB, wantB) {
				summary.Acked2PCVerified++
			} else {
				summary.LostAcked2PC++
			}
		}
		if summary.LostAcked2PC > 0 {
			t.Errorf("lost or corrupted %d/%d acknowledged 2PC writes", summary.LostAcked2PC, summary.Acked2PCTotal)
		}
	}

	for id, entry := range committed2PCMap {
		if len(entry.keyA) == 0 || len(entry.keyB) == 0 {
			summary.Partial2PCCommits++
			continue
		}
		wantA, wantB := scaleoutReceipt2PCValues(id, entry.keyA, entry.keyB)
		if !bytes.Equal(entry.valA, wantA) || !bytes.Equal(entry.valB, wantB) {
			summary.Partial2PCCommits++
			continue
		}
		summary.Committed2PCPairs++
	}
	if summary.Partial2PCCommits > 0 {
		t.Errorf("detected %d partial or mismatched 2PC commits", summary.Partial2PCCommits)
	}

	summary.ElapsedMS = time.Since(started).Milliseconds()
	workloadEvent(t, "HITCH_SCALEOUT_VERIFICATION", summary)
	if summary.LostAcked1PC > 0 || summary.LostAcked2PC > 0 || summary.Partial2PCCommits > 0 || !summary.IntactOrderedScan {
		t.Fatalf("scaleout post-window verification failed: %s", fmt.Sprintf("%+v", summary))
	}
	return summary
}

func TestScaleoutLayoutWalksMultipleShards(t *testing.T) {
	mkRoute := func(shardID, leaderStore uint64, voters [3]uint64, start, end []byte) *cluster.ShardRoute {
		reps := make([]*cluster.ShardReplica, 0, 3)
		for idx, st := range voters {
			reps = append(reps, &cluster.ShardReplica{
				ReplicaId: shardID*10 + uint64(idx+1),
				Store:     &cluster.StoreEndpoint{StoreId: st, Origin: fmt.Sprintf("https://store-%d:8443", st)},
			})
		}
		var leaderReplica uint64
		for _, r := range reps {
			if r.Store.StoreId == leaderStore {
				leaderReplica = r.ReplicaId
			}
		}
		return &cluster.ShardRoute{
			Target:          &cluster.ShardTarget{ShardId: shardID, RangeEpoch: 3, MembershipVersion: 1},
			Range:           &cluster.PhysicalKeyRange{Start: start, End: end},
			Replicas:        reps,
			LeaderReplicaId: leaderReplica,
		}
	}
	routes := []*cluster.ShardRoute{
		mkRoute(2, 2, [3]uint64{1, 2, 3}, nil, physicalKeyFor("default", []byte{0x30})),
		mkRoute(5, 5, [3]uint64{1, 3, 5}, physicalKeyFor("default", []byte{0x30}), physicalKeyFor("default", []byte{0x50})),
		mkRoute(4, 4, [3]uint64{2, 3, 4}, physicalKeyFor("default", []byte{0x50}), physicalKeyFor("default", []byte{0x70})),
		mkRoute(6, 6, [3]uint64{2, 4, 6}, physicalKeyFor("default", []byte{0x70}), physicalKeyFor("default", []byte{0x80})),
		mkRoute(3, 3, [3]uint64{1, 2, 3}, physicalKeyFor("default", []byte{0x80}), nil),
	}
	server := httptest.NewServer(connect.NewUnaryHandler(clusterv1connect.PlacementServiceLookupShardProcedure,
		func(_ context.Context, req *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
			key := req.Msg.GetPhysicalKey()
			for _, rt := range routes {
				start, end := rt.GetRange().GetStart(), rt.GetRange().GetEnd()
				if (len(start) == 0 || bytes.Compare(key, start) >= 0) && (len(end) == 0 || bytes.Compare(key, end) < 0) {
					return connect.NewResponse(&cluster.LookupShardResponse{Route: rt}), nil
				}
			}
			return connect.NewResponse(&cluster.LookupShardResponse{}), nil
		}))
	defer server.Close()

	fixture := workloadFixture{
		probes: []clusterv1connect.PlacementServiceClient{
			clusterv1connect.NewPlacementServiceClient(http.DefaultClient, server.URL),
		},
	}
	layout := fixture.scaleoutLayout(t)
	if len(layout.Routes) != 5 || layout.Catalog != 1 || !layout.DataShardsBalanced || !layout.JointLeadersBalanced {
		t.Fatalf("unexpected 5-shard 6-Store layout: %+v", layout)
	}
}

type inMemoryScaleoutSpace struct {
	kvKeyspace
	records []*kv.Record
}

func (m *inMemoryScaleoutSpace) Apply(_ context.Context, req *kv.ApplyRequest) (*kv.ApplyResponse, error) {
	for _, mut := range req.GetMutations() {
		m.records = append(m.records, &kv.Record{
			Key:      slices.Clone(mut.GetKey()),
			Value:    slices.Clone(mut.GetPutValue()),
			Revision: []byte("rev"),
		})
	}
	slices.SortFunc(m.records, func(a, b *kv.Record) int { return bytes.Compare(a.GetKey(), b.GetKey()) })
	return &kv.ApplyResponse{Result: &kv.ApplyResponse_Applied{Applied: &kv.Applied{Revision: []byte("rev")}}}, nil
}

func (m *inMemoryScaleoutSpace) Scan(_ context.Context, req *kv.ScanRequest) (*kv.ScanResponse, error) {
	start := req.GetRange().GetStart()
	if tok := req.GetPageToken(); len(tok) > 0 {
		start = tok
	}
	end := req.GetRange().GetEnd()
	limit := int(req.GetLimit())
	var page []*kv.Record
	var next []byte
	for _, rec := range m.records {
		if len(start) > 0 && bytes.Compare(rec.GetKey(), start) < 0 {
			continue
		}
		if len(end) > 0 && bytes.Compare(rec.GetKey(), end) >= 0 {
			break
		}
		if len(page) == limit {
			next = slices.Clone(rec.GetKey())
			break
		}
		page = append(page, rec)
	}
	return &kv.ScanResponse{Records: page, NextPageToken: next, ReadView: []byte("rv")}, nil
}

func TestVerifyScaleoutPostWindowConfirmsReceiptsAndOrder(t *testing.T) {
	space := &inMemoryScaleoutSpace{}
	seedScaleout(t, space)
	tracker := &scaleoutTracker{}

	id1 := scaleoutReceiptID{nonce: [8]byte{1, 2, 3, 4, 5, 6, 7, 8}, window: 0, worker: 1, attempt: 1}
	key1 := encodeScaleoutReceiptKey(0x30, 'w', 7, id1)
	_, _ = space.Apply(t.Context(), &kv.ApplyRequest{Mutations: []*kv.Mutation{baselinePut(key1, scaleoutReceipt1PCValue(id1))}})
	tracker.record1PC(scaleoutAcked1PC{key: key1, id: id1})

	id2 := scaleoutReceiptID{nonce: [8]byte{1, 2, 3, 4, 5, 6, 7, 8}, window: 0, worker: 2, attempt: 9}
	keyA := encodeScaleoutReceiptKey(0x50, 'a', 3, id2)
	keyB := encodeScaleoutReceiptKey(0xb0, 'b', 4, id2)
	valA, valB := scaleoutReceipt2PCValues(id2, keyA, keyB)
	_, _ = space.Apply(t.Context(), &kv.ApplyRequest{Mutations: []*kv.Mutation{baselinePut(keyA, valA), baselinePut(keyB, valB)}})
	tracker.record2PC(scaleoutAcked2PC{keyA: keyA, keyB: keyB, id: id2})

	got := verifyScaleoutPostWindow(t, space, tracker)
	if !got.IntactOrderedScan || got.SeededDocsVerified != 5*scaleoutDocsPerPrefix ||
		got.Acked1PCVerified != 1 || got.Acked2PCVerified != 1 || got.Partial2PCCommits != 0 {
		t.Fatalf("unexpected scaleout verification summary: %+v", got)
	}
}

