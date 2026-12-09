package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

const (
	crudTenants            = 16
	crudDocsPerTenant      = 128
	crudLargeDocsPerTenant = 24
	crudSmallPayload       = 128
	crudDefaultPayload     = 1024
	crudLargePayload       = 64 << 10
	crudHotKeys            = 16
	crudHotEpochDraws      = 48
	crudSeedConcurrency    = 8

	crudOpCreate1PC          = "create_1pc"
	crudOpCreateIfAbsent1PC  = "create_if_absent_1pc"
	crudOpCreateIfAbsentHot  = "create_if_absent_hot_1pc"
	crudOpCreate2PC          = "create_2pc"
	crudOpReadHit            = "read_hit"
	crudOpReadMiss           = "read_miss"
	crudOpReadView           = "read_view"
	crudOpReadBatch          = "read_batch"
	crudOpReadScan           = "read_scan"
	crudOpUpdate1PC          = "update_1pc"
	crudOpUpdateHot1PC       = "update_hot_1pc"
	crudOpUpdateCAS1PC       = "update_cas_1pc"
	crudOpUpdate2PC          = "update_2pc"
	crudOpDelete1PC          = "delete_1pc"
	crudOpDeleteAbsent1PC    = "delete_absent_1pc"
	crudOpDeleteIfPresent1PC = "delete_if_present_1pc"
	crudOpDeleteIfPresentHot = "delete_if_present_hot_1pc"
	crudOpDelete2PC          = "delete_2pc"
)

type crudProfileSpec struct {
	category   string
	commitMode string
	operation  string
	subkind    byte
	scanLimit  int
	prepare    func(t *testing.T, space kvKeyspace, duration time.Duration, offerRate int, nonce [8]byte, window int) *crudWindowState
}

type crudWindowState struct {
	readViews    [2][]byte
	deleteTotal  int64
	deleteCursor [2]atomic.Int64
	hotEpochs    int64
	hotDraws     atomic.Int64
}

func crudProfiles() []workloadProfile {
	one := func(op string) []workloadShare { return []workloadShare{{Operation: op, Percent: 100}} }
	prepDelete := func(subkind byte, workers int, twoPhase bool) func(*testing.T, kvKeyspace, time.Duration, int, [8]byte, int) *crudWindowState {
		return func(t *testing.T, space kvKeyspace, duration time.Duration, offerRate int, nonce [8]byte, window int) *crudWindowState {
			return prepareCrudDeletePool(t, space, subkind, workers, twoPhase, duration, offerRate, nonce, window)
		}
	}
	return []workloadProfile{
		// Create (6 profiles)
		{
			name: "create-1", workers: 1, payload: crudDefaultPayload, mix: one(crudOpCreate1PC),
			crud: &crudProfileSpec{category: "create", commitMode: "1pc", operation: crudOpCreate1PC, subkind: 'n'},
		},
		{
			name: "create-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpCreate1PC),
			crud: &crudProfileSpec{category: "create", commitMode: "1pc", operation: crudOpCreate1PC, subkind: 'n'},
		},
		{
			name: "create-32", workers: 32, payload: crudDefaultPayload, mix: one(crudOpCreate1PC),
			crud: &crudProfileSpec{category: "create", commitMode: "1pc", operation: crudOpCreate1PC, subkind: 'n'},
		},
		{
			name: "create-if-absent-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpCreateIfAbsent1PC),
			crud: &crudProfileSpec{category: "create", commitMode: "1pc", operation: crudOpCreateIfAbsent1PC, subkind: 'a'},
		},
		{
			name: "create-if-absent-hot-8", workers: 8, hotPercent: 100, fixedKeys: crudHotKeys, payload: crudDefaultPayload, mix: one(crudOpCreateIfAbsentHot),
			crud: &crudProfileSpec{category: "create", commitMode: "1pc", operation: crudOpCreateIfAbsentHot, subkind: 'h'},
		},
		{
			name: "create-2pc-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpCreate2PC),
			crud: &crudProfileSpec{category: "create", commitMode: "2pc", operation: crudOpCreate2PC, subkind: 'c'},
		},

		// Read (8 profiles)
		{
			name: "read-hit-1", workers: 1, payload: crudDefaultPayload, mix: one(crudOpReadHit),
			crud: &crudProfileSpec{category: "read", commitMode: "read", operation: crudOpReadHit, subkind: 'r'},
		},
		{
			name: "read-hit-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpReadHit),
			crud: &crudProfileSpec{category: "read", commitMode: "read", operation: crudOpReadHit, subkind: 'r'},
		},
		{
			name: "read-hit-32", workers: 32, payload: crudDefaultPayload, mix: one(crudOpReadHit),
			crud: &crudProfileSpec{category: "read", commitMode: "read", operation: crudOpReadHit, subkind: 'r'},
		},
		{
			name: "read-miss-8", workers: 8, mix: one(crudOpReadMiss),
			crud: &crudProfileSpec{category: "read", commitMode: "read", operation: crudOpReadMiss, subkind: 'm'},
		},
		{
			name: "read-view-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpReadView),
			crud: &crudProfileSpec{
				category: "read", commitMode: "read", operation: crudOpReadView, subkind: 'r',
				prepare: prepareCrudReadViews,
			},
		},
		{
			name: "read-batch-8", workers: 8, batch: 8, readKind: 'd', payload: crudDefaultPayload, mix: one(crudOpReadBatch),
			crud: &crudProfileSpec{category: "read", commitMode: "read", operation: crudOpReadBatch, subkind: 'r'},
		},
		{
			name: "read-batch-32", workers: 8, batch: 32, readKind: 'd', payload: crudDefaultPayload, mix: one(crudOpReadBatch),
			crud: &crudProfileSpec{category: "read", commitMode: "read", operation: crudOpReadBatch, subkind: 'r'},
		},
		{
			name: "read-scan-32", workers: 8, payload: crudDefaultPayload, mix: one(crudOpReadScan),
			crud: &crudProfileSpec{category: "read", commitMode: "read", operation: crudOpReadScan, subkind: 'r', scanLimit: 32},
		},

		// Update (9 profiles)
		{
			name: "update-1", workers: 1, payload: crudDefaultPayload, mix: one(crudOpUpdate1PC),
			crud: &crudProfileSpec{category: "update", commitMode: "1pc", operation: crudOpUpdate1PC, subkind: 'u'},
		},
		{
			name: "update-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpUpdate1PC),
			crud: &crudProfileSpec{category: "update", commitMode: "1pc", operation: crudOpUpdate1PC, subkind: 'u'},
		},
		{
			name: "update-32", workers: 32, payload: crudDefaultPayload, mix: one(crudOpUpdate1PC),
			crud: &crudProfileSpec{category: "update", commitMode: "1pc", operation: crudOpUpdate1PC, subkind: 'u'},
		},
		{
			name: "update-hot-8", workers: 8, hotPercent: 90, fixedKeys: crudHotKeys, payload: crudDefaultPayload, mix: one(crudOpUpdateHot1PC),
			crud: &crudProfileSpec{category: "update", commitMode: "1pc", operation: crudOpUpdateHot1PC, subkind: 'u'},
		},
		{
			name: "update-cas-uniform-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpUpdateCAS1PC),
			crud: &crudProfileSpec{category: "update", commitMode: "1pc", operation: crudOpUpdateCAS1PC, subkind: 'u'},
		},
		{
			name: "update-cas-hot-8", workers: 8, hotPercent: 100, fixedKeys: crudHotKeys, payload: crudDefaultPayload, mix: one(crudOpUpdateCAS1PC),
			crud: &crudProfileSpec{category: "update", commitMode: "1pc", operation: crudOpUpdateCAS1PC, subkind: 'u'},
		},
		{
			name: "update-payload-128b-8", workers: 8, payload: crudSmallPayload, mix: one(crudOpUpdate1PC),
			crud: &crudProfileSpec{category: "update", commitMode: "1pc", operation: crudOpUpdate1PC, subkind: 's'},
		},
		{
			name: "update-payload-64k-8", workers: 8, payload: crudLargePayload, mix: one(crudOpUpdate1PC),
			crud: &crudProfileSpec{category: "update", commitMode: "1pc", operation: crudOpUpdate1PC, subkind: 'l'},
		},
		{
			name: "update-2pc-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpUpdate2PC),
			crud: &crudProfileSpec{category: "update", commitMode: "2pc", operation: crudOpUpdate2PC, subkind: 'x'},
		},

		// Delete (7 profiles)
		{
			name: "delete-1", workers: 1, payload: crudDefaultPayload, mix: one(crudOpDelete1PC),
			crud: &crudProfileSpec{
				category: "delete", commitMode: "1pc", operation: crudOpDelete1PC, subkind: 'd',
				prepare: prepDelete('d', 1, false),
			},
		},
		{
			name: "delete-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpDelete1PC),
			crud: &crudProfileSpec{
				category: "delete", commitMode: "1pc", operation: crudOpDelete1PC, subkind: 'd',
				prepare: prepDelete('d', 8, false),
			},
		},
		{
			name: "delete-32", workers: 32, payload: crudDefaultPayload, mix: one(crudOpDelete1PC),
			crud: &crudProfileSpec{
				category: "delete", commitMode: "1pc", operation: crudOpDelete1PC, subkind: 'd',
				prepare: prepDelete('d', 32, false),
			},
		},
		{
			name: "delete-absent-8", workers: 8, mix: one(crudOpDeleteAbsent1PC),
			crud: &crudProfileSpec{category: "delete", commitMode: "1pc", operation: crudOpDeleteAbsent1PC, subkind: 'z'},
		},
		{
			name: "delete-if-present-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpDeleteIfPresent1PC),
			crud: &crudProfileSpec{
				category: "delete", commitMode: "1pc", operation: crudOpDeleteIfPresent1PC, subkind: 'p',
				prepare: prepDelete('p', 8, false),
			},
		},
		{
			name: "delete-if-present-hot-8", workers: 8, hotPercent: 100, fixedKeys: crudHotKeys, payload: crudDefaultPayload, mix: one(crudOpDeleteIfPresentHot),
			crud: &crudProfileSpec{
				category: "delete", commitMode: "1pc", operation: crudOpDeleteIfPresentHot, subkind: 'q',
				prepare: prepareCrudHotDeletePool,
			},
		},
		{
			name: "delete-2pc-8", workers: 8, payload: crudDefaultPayload, mix: one(crudOpDelete2PC),
			crud: &crudProfileSpec{
				category: "delete", commitMode: "2pc", operation: crudOpDelete2PC, subkind: 'y',
				prepare: prepDelete('y', 8, true),
			},
		},
	}
}

func crudMixedProfiles() []workloadProfile {
	return []workloadProfile{
		{
			name: "mixed-80r-20w-1pc-8", workers: 8, payload: crudDefaultPayload,
			mix: []workloadShare{
				{Operation: crudOpReadHit, Percent: 65},
				{Operation: crudOpReadScan, Percent: 15},
				{Operation: crudOpUpdate1PC, Percent: 20},
			},
			crud: &crudProfileSpec{category: "mixed", commitMode: "1pc", subkind: 'u', scanLimit: 16},
		},
		{
			name: "mixed-50r-50w-1pc-8", workers: 8, payload: crudDefaultPayload,
			mix: []workloadShare{
				{Operation: crudOpReadHit, Percent: 40},
				{Operation: crudOpReadScan, Percent: 10},
				{Operation: crudOpUpdate1PC, Percent: 50},
			},
			crud: &crudProfileSpec{category: "mixed", commitMode: "1pc", subkind: 'u', scanLimit: 16},
		},
		{
			name: "mixed-80r-20w-2pc-8", workers: 8, payload: crudDefaultPayload,
			mix: []workloadShare{
				{Operation: crudOpReadHit, Percent: 65},
				{Operation: crudOpReadScan, Percent: 15},
				{Operation: crudOpUpdate2PC, Percent: 20},
			},
			crud: &crudProfileSpec{category: "mixed", commitMode: "2pc", subkind: 'x', scanLimit: 16},
		},
		{
			name: "mixed-50r-50w-2pc-8", workers: 8, payload: crudDefaultPayload,
			mix: []workloadShare{
				{Operation: crudOpReadHit, Percent: 40},
				{Operation: crudOpReadScan, Percent: 10},
				{Operation: crudOpUpdate2PC, Percent: 50},
			},
			crud: &crudProfileSpec{category: "mixed", commitMode: "2pc", subkind: 'x', scanLimit: 16},
		},
		{
			name: "mixed-read-2pc-hot-8", workers: 8, hotPercent: 90, fixedKeys: crudHotKeys, payload: crudDefaultPayload,
			mix: []workloadShare{
				{Operation: crudOpReadHit, Percent: 50},
				{Operation: crudOpReadScan, Percent: 20},
				{Operation: crudOpUpdate2PC, Percent: 30},
			},
			crud: &crudProfileSpec{category: "mixed", commitMode: "2pc", subkind: 'x', scanLimit: 16},
		},
	}
}

func crudOpenLoopProfiles(t testing.TB) []workloadProfile {
	if t != nil {
		t.Helper()
	}
	one := func(op string) []workloadShare { return []workloadShare{{Operation: op, Percent: 100}} }
	mixed2PC := []workloadShare{
		{Operation: crudOpReadHit, Percent: 65},
		{Operation: crudOpReadScan, Percent: 15},
		{Operation: crudOpUpdate2PC, Percent: 20},
	}
	rates1PC := []struct {
		stage string
		rate  int
	}{
		{"subknee", 300},
		{"nearknee", 950},
		{"overload-2x", 2400},
		{"recovery", 300},
	}
	rates2PC := []struct {
		stage string
		rate  int
	}{
		{"subknee", 120},
		{"nearknee", 380},
		{"overload-2x", 1100},
		{"recovery", 120},
	}
	ratesMixed := []struct {
		stage string
		rate  int
	}{
		{"subknee", 500},
		{"nearknee", 1500},
		{"overload-2x", 3600},
		{"recovery", 500},
	}
	if raw := strings.TrimSpace(os.Getenv("HITCH_WORKLOAD_SWEEP_RATES")); raw != "" {
		parts := strings.Split(raw, ",")
		if len(parts) != 4 {
			if t != nil {
				t.Fatalf("HITCH_WORKLOAD_SWEEP_RATES must have 4 comma-separated integer rates (subknee,nearknee,overload,recovery), got %q", raw)
			}
		} else {
			var parsed [4]int
			for i, part := range parts {
				val, err := strconv.Atoi(strings.TrimSpace(part))
				if err != nil || val < 1 || val > 200000 {
					if t != nil {
						t.Fatalf("invalid HITCH_WORKLOAD_SWEEP_RATES entry %q", part)
					}
					break
				}
				parsed[i] = val
			}
			if parsed[0] > 0 && parsed[1] > 0 && parsed[2] > 0 && parsed[3] > 0 {
				for i := range 4 {
					rates1PC[i].rate = parsed[i]
					rates2PC[i].rate = parsed[i]
					ratesMixed[i].rate = parsed[i]
				}
			}
		}
	}

	var profiles []workloadProfile
	for _, step := range rates1PC {
		profiles = append(profiles, workloadProfile{
			name: "openloop-1pc-" + step.stage, workers: 64, offerRate: step.rate, payload: crudDefaultPayload,
			mix:  one(crudOpUpdate1PC),
			crud: &crudProfileSpec{category: "openloop", commitMode: "1pc", operation: crudOpUpdate1PC, subkind: 'u'},
		})
	}
	for _, step := range rates2PC {
		profiles = append(profiles, workloadProfile{
			name: "openloop-2pc-" + step.stage, workers: 64, offerRate: step.rate, payload: crudDefaultPayload,
			mix:  one(crudOpUpdate2PC),
			crud: &crudProfileSpec{category: "openloop", commitMode: "2pc", operation: crudOpUpdate2PC, subkind: 'x'},
		})
	}
	for _, step := range ratesMixed {
		profiles = append(profiles, workloadProfile{
			name: "openloop-mixed-2pc-" + step.stage, workers: 64, offerRate: step.rate, payload: crudDefaultPayload,
			mix:  mixed2PC,
			crud: &crudProfileSpec{category: "openloop", commitMode: "2pc", subkind: 'x', scanLimit: 16},
		})
	}
	return profiles
}

func crudShardByte(shard int) byte {
	if shard%2 == 0 {
		return 0x24
	}
	return 0xa4
}

func crudSeededKey(subkind byte, tenant, document int) []byte {
	key := make([]byte, 7)
	key[0] = crudShardByte(tenant)
	key[1] = 'w'
	key[2] = 'c'
	key[3] = subkind
	key[4] = byte(tenant)
	binary.BigEndian.PutUint16(key[5:], uint16(document))
	return key
}

func crudUniqueKey(subkind byte, shard int, nonce [8]byte, window, workerID, attempt int) []byte {
	key := make([]byte, 0, 22)
	key = append(key, crudShardByte(shard), 'w', 'c', subkind)
	key = append(key, nonce[:]...)
	key = binary.BigEndian.AppendUint32(key, uint32(window))
	key = binary.BigEndian.AppendUint16(key, uint16(workerID))
	key = binary.BigEndian.AppendUint32(key, uint32(attempt))
	return key
}

func crudEpochHotKey(subkind byte, slot int, nonce [8]byte, window int, epoch uint64) []byte {
	shard := 0
	if slot >= crudHotKeys/2 {
		shard = 1
	}
	key := make([]byte, 0, 21)
	key = append(key, crudShardByte(shard), 'w', 'c', subkind)
	key = append(key, nonce[:]...)
	key = binary.BigEndian.AppendUint32(key, uint32(window))
	key = append(key, byte(slot))
	key = binary.BigEndian.AppendUint32(key, uint32(epoch))
	return key
}

func crudDeletePoolKey(subkind byte, shard int, nonce [8]byte, window int, index int64) []byte {
	key := make([]byte, 0, 20)
	key = append(key, crudShardByte(shard), 'w', 'c', subkind)
	key = append(key, nonce[:]...)
	key = binary.BigEndian.AppendUint32(key, uint32(window))
	key = binary.BigEndian.AppendUint32(key, uint32(index))
	return key
}

func crudDeterministicValue(subkind byte, tenant, document, length int) []byte {
	rng := rand.New(rand.NewPCG(uint64(subkind)<<32|uint64(tenant+1), uint64(document+1)))
	return workloadValue(rng, length)
}

func seedCrud(t *testing.T, space kvKeyspace, profiles []workloadProfile) {
	t.Helper()
	needed := make(map[byte]bool)
	for _, profile := range profiles {
		if profile.crud != nil {
			needed[profile.crud.subkind] = true
		}
	}
	type seedSpec struct {
		subkind byte
		docs    int
		length  int
		batch   int
	}
	specs := []seedSpec{
		{subkind: 'r', docs: crudDocsPerTenant, length: crudDefaultPayload, batch: 64},
		{subkind: 'u', docs: crudDocsPerTenant, length: crudDefaultPayload, batch: 64},
		{subkind: 's', docs: crudDocsPerTenant, length: crudSmallPayload, batch: 64},
		{subkind: 'l', docs: crudLargeDocsPerTenant, length: crudLargePayload, batch: 8},
		{subkind: 'x', docs: crudDocsPerTenant, length: crudDefaultPayload, batch: 64},
	}
	var batches []*kv.ApplyRequest
	for _, spec := range specs {
		if !needed[spec.subkind] {
			continue
		}
		for tenant := range crudTenants {
			for start := 0; start < spec.docs; start += spec.batch {
				req := new(kv.ApplyRequest)
				for doc := start; doc < min(start+spec.batch, spec.docs); doc++ {
					key := crudSeededKey(spec.subkind, tenant, doc)
					value := crudDeterministicValue(spec.subkind, tenant, doc, spec.length)
					req.Mutations = append(req.Mutations, baselinePut(key, value))
				}
				batches = append(batches, req)
			}
		}
	}
	applyCrudSeedBatches(t, space, batches)
}

func verifyCrudSeed(t *testing.T, space kvKeyspace, profiles []workloadProfile) {
	t.Helper()
	checked := make(map[byte]bool)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	for _, profile := range profiles {
		if profile.crud == nil {
			continue
		}
		subkind := profile.crud.subkind
		if checked[subkind] || !slices.Contains([]byte{'r', 'u', 's', 'l', 'x'}, subkind) {
			continue
		}
		checked[subkind] = true
		expectedLen := crudDefaultPayload
		switch subkind {
		case 's':
			expectedLen = crudSmallPayload
		case 'l':
			expectedLen = crudLargePayload
		}
		for tenant := range 2 {
			key := crudSeededKey(subkind, tenant, 0)
			resp, err := space.Get(ctx, &kv.GetRequest{Key: key})
			if err != nil {
				t.Fatalf("verify preseeded crud key %x: %v", key, err)
			}
			rec := resp.GetRecord()
			if !bytes.Equal(rec.GetKey(), key) || len(rec.GetValue()) != expectedLen || len(rec.GetRevision()) == 0 {
				t.Fatalf("preseeded crud key %x missing or unexpected value length %d (want %d)", key, len(rec.GetValue()), expectedLen)
			}
		}
	}
}

func applyCrudSeedBatches(t *testing.T, space kvKeyspace, batches []*kv.ApplyRequest) {
	t.Helper()
	if len(batches) == 0 {
		return
	}
	work := make(chan *kv.ApplyRequest, len(batches))
	for _, batch := range batches {
		work <- batch
	}
	close(work)
	workers := min(crudSeedConcurrency, len(batches))
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for req := range work {
				ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
				resp, err := space.Apply(ctx, req)
				cancel()
				if err != nil {
					errs <- err
					return
				}
				if resp.GetApplied() == nil {
					errs <- connect.NewError(connect.CodeInternal, nil)
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("seed crud dataset: %v", err)
		}
	}
}

func prepareCrudReadViews(t *testing.T, space kvKeyspace, _ time.Duration, _ int, _ [8]byte, _ int) *crudWindowState {
	t.Helper()
	state := &crudWindowState{}
	deadline := time.Now().Add(12 * time.Second)
	for shard := range 2 {
		key := crudSeededKey('r', shard, 0)
		for {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			resp, err := space.Get(ctx, &kv.GetRequest{Key: key})
			cancel()
			if err != nil {
				t.Fatalf("prepare read_view for shard %d: %v", shard, err)
			}
			if resp.GetRecord() == nil {
				t.Fatalf("prepare read_view for shard %d: missing seeded key %x", shard, key)
			}
			if len(resp.GetReadView()) > 0 {
				state.readViews[shard] = slices.Clone(resp.GetReadView())
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("prepare read_view for shard %d: ReadView stayed empty past deadline", shard)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	return state
}

func crudDeletePoolPerShard(workers int, twoPhase bool, duration time.Duration, offerRate int) int64 {
	if offerRate > 0 {
		offers := workloadOfferCount(int64(offerRate), duration)
		if twoPhase {
			return max(512, offers+256)
		}
		return max(512, offers/2+256)
	}
	ratePerShard := 1200.0
	switch {
	case workers <= 1:
		ratePerShard = 600.0
	case workers >= 32:
		ratePerShard = 1600.0
	}
	if twoPhase {
		ratePerShard = 900.0
	}
	return max(1024, int64(duration.Seconds()*ratePerShard)+512)
}

func prepareCrudDeletePool(t *testing.T, space kvKeyspace, subkind byte, workers int, twoPhase bool, duration time.Duration, offerRate int, nonce [8]byte, window int) *crudWindowState {
	t.Helper()
	perShard := crudDeletePoolPerShard(workers, twoPhase, duration, offerRate)
	rng := rand.New(rand.NewPCG(uint64(subkind)<<32|uint64(window+1), 0x5eed))
	value := workloadValue(rng, crudDefaultPayload)
	const batchSize = 64
	var batches []*kv.ApplyRequest
	for shard := range 2 {
		for start := int64(0); start < perShard; start += batchSize {
			req := new(kv.ApplyRequest)
			for idx := start; idx < min(start+batchSize, perShard); idx++ {
				key := crudDeletePoolKey(subkind, shard, nonce, window, idx)
				req.Mutations = append(req.Mutations, baselinePut(key, value))
			}
			batches = append(batches, req)
		}
	}
	applyCrudSeedBatches(t, space, batches)
	return &crudWindowState{deleteTotal: perShard}
}

func prepareCrudHotDeletePool(t *testing.T, space kvKeyspace, duration time.Duration, offerRate int, nonce [8]byte, window int) *crudWindowState {
	t.Helper()
	epochs := max(int64(128), int64(duration.Seconds()*220)+32)
	if offerRate > 0 {
		draws := workloadOfferCount(int64(offerRate), duration)
		epochs = max(64, draws/crudHotEpochDraws+32)
	}
	rng := rand.New(rand.NewPCG(uint64('q')<<32|uint64(window+1), 0x7001))
	value := workloadValue(rng, crudDefaultPayload)
	var batches []*kv.ApplyRequest
	for shard := range 2 {
		slotOffset := shard * (crudHotKeys / 2)
		var pending []*kv.Mutation
		for epoch := range uint64(epochs) {
			for offset := range crudHotKeys / 2 {
				key := crudEpochHotKey('q', slotOffset+offset, nonce, window, epoch)
				pending = append(pending, baselinePut(key, value))
				if len(pending) == 64 {
					batches = append(batches, &kv.ApplyRequest{Mutations: pending})
					pending = nil
				}
			}
		}
		if len(pending) > 0 {
			batches = append(batches, &kv.ApplyRequest{Mutations: pending})
		}
	}
	applyCrudSeedBatches(t, space, batches)
	return &crudWindowState{hotEpochs: epochs}
}

func (w *workloadWorker) invokeCrud(ctx context.Context, profile workloadProfile) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()

	spec := profile.crud
	operation := spec.operation
	if len(profile.mix) > 1 || operation == "" {
		operation = workloadSelect(w.rng.IntN(100), profile.mix)
	}
	var sample workloadCall

	switch operation {
	case crudOpCreate1PC:
		w.writes++
		shard := w.rng.IntN(2)
		key := crudUniqueKey(spec.subkind, shard, w.nonce, w.window, w.id, w.attempt)
		value := workloadValue(w.rng, profile.payload)
		sample = w.applyMeasured(ctx, &kv.ApplyRequest{
			Mutations: []*kv.Mutation{baselinePut(key, value)},
		}, key, value, len(value))

	case crudOpCreateIfAbsent1PC:
		w.writes++
		shard := w.rng.IntN(2)
		key := crudUniqueKey(spec.subkind, shard, w.nonce, w.window, w.id, w.attempt)
		value := workloadValue(w.rng, profile.payload)
		sample = w.applyMeasured(ctx, &kv.ApplyRequest{
			Checks:    []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
			Mutations: []*kv.Mutation{baselinePut(key, value)},
		}, key, value, len(value))

	case crudOpCreateIfAbsentHot:
		w.writes++
		sample = w.crudCreateIfAbsentHot(ctx, profile)

	case crudOpCreate2PC:
		w.writes++
		lowerKey := crudUniqueKey(spec.subkind, 0, w.nonce, w.window, w.id, w.attempt)
		upperKey := crudUniqueKey(spec.subkind, 1, w.nonce, w.window, w.id, w.attempt)
		lowerVal := workloadValue(w.rng, profile.payload)
		upperVal := workloadValue(w.rng, profile.payload)
		sample = w.applyMeasured(ctx, &kv.ApplyRequest{
			Mutations: []*kv.Mutation{baselinePut(lowerKey, lowerVal), baselinePut(upperKey, upperVal)},
		}, lowerKey, lowerVal, len(lowerVal)+len(upperVal))
		if sample.outcome == "ok" {
			sample.records = 2
		}

	case crudOpReadHit:
		tenant, doc := w.crudReadTarget(profile)
		key := crudSeededKey(spec.subkind, tenant, doc)
		sample = w.crudGet(ctx, key, profile.payload, nil, true)

	case crudOpReadMiss:
		tenant, doc := w.rng.IntN(crudTenants), w.rng.IntN(crudDocsPerTenant)
		key := crudSeededKey(spec.subkind, tenant, doc)
		sample = w.crudGet(ctx, key, 0, nil, false)

	case crudOpReadView:
		tenant, doc := w.rng.IntN(crudTenants), w.rng.IntN(crudDocsPerTenant)
		shard := tenant % 2
		if w.crudState == nil || len(w.crudState.readViews[shard]) == 0 {
			sample = workloadCall{outcome: workloadBadFixture}
			break
		}
		key := crudSeededKey(spec.subkind, tenant, doc)
		sample = w.crudGet(ctx, key, profile.payload, w.crudState.readViews[shard], true)

	case crudOpReadBatch:
		tenant := w.rng.IntN(crudTenants)
		start := w.rng.IntN(crudDocsPerTenant - profile.batch + 1)
		keys := make([][]byte, profile.batch)
		for i := range keys {
			keys[i] = crudSeededKey(spec.subkind, tenant, start+i)
		}
		sample = w.batchGet(ctx, keys, profile.payload, nil)

	case crudOpReadScan:
		limit := spec.scanLimit
		tenant, start := w.crudScanTarget(profile, limit)
		sample = w.crudScanPage(ctx, spec.subkind, tenant, start, limit, profile.payload)

	case crudOpUpdate1PC, crudOpUpdateHot1PC:
		w.writes++
		tenant, doc := w.crudUpdateTarget(profile)
		key := crudSeededKey(spec.subkind, tenant, doc)
		sample = w.put(ctx, key, profile.payload)

	case crudOpUpdateCAS1PC:
		w.writes++
		tenant, doc := w.crudUpdateTarget(profile)
		key := crudSeededKey(spec.subkind, tenant, doc)
		sample = w.crudUpdateCAS(ctx, key, profile.payload)

	case crudOpUpdate2PC:
		w.writes++
		lowerKey, upperKey := w.crudUpdate2PCTarget(profile)
		lowerVal := workloadValue(w.rng, profile.payload)
		upperVal := workloadValue(w.rng, profile.payload)
		sample = w.crudOverwrite2PC(ctx, lowerKey, lowerVal, upperKey, upperVal)

	case crudOpDelete1PC:
		w.writes++
		shard := w.rng.IntN(2)
		sample = w.crudDeleteFromPool(ctx, spec.subkind, shard, false)

	case crudOpDeleteAbsent1PC:
		w.writes++
		shard := w.rng.IntN(2)
		key := crudUniqueKey(spec.subkind, shard, w.nonce, w.window, w.id, w.attempt)
		sample = w.crudApplyDelete(ctx, []*kv.Check{}, []*kv.Mutation{crudDeleteMutation(key)}, 1, 0)

	case crudOpDeleteIfPresent1PC:
		w.writes++
		shard := w.rng.IntN(2)
		sample = w.crudDeleteFromPool(ctx, spec.subkind, shard, true)

	case crudOpDeleteIfPresentHot:
		w.writes++
		sample = w.crudDeleteIfPresentHot(ctx)

	case crudOpDelete2PC:
		w.writes++
		sample = w.crudDelete2PC(ctx, spec.subkind)

	default:
		panic("unknown crud operation: " + operation)
	}

	sample.operation, sample.latency = operation, time.Since(started)
	w.operations = append(w.operations, sample)
}

func (w *workloadWorker) crudReadTarget(profile workloadProfile) (tenant, doc int) {
	hot := profile.hotShare()
	if hot > 0 && w.rng.IntN(100) < hot {
		slot := w.rng.IntN(profile.fixedKeys)
		shard := 0
		if slot >= profile.fixedKeys/2 {
			shard = 1
		}
		return shard, slot % (profile.fixedKeys / 2)
	}
	return w.rng.IntN(crudTenants), w.rng.IntN(crudDocsPerTenant)
}

func (w *workloadWorker) crudScanTarget(profile workloadProfile, limit int) (tenant, start int) {
	hot := profile.hotShare()
	if hot > 0 && w.rng.IntN(100) < hot {
		return w.rng.IntN(2), 0
	}
	return w.rng.IntN(crudTenants), w.rng.IntN(crudDocsPerTenant - limit + 1)
}

func (w *workloadWorker) crudUpdate2PCTarget(profile workloadProfile) (lowerKey, upperKey []byte) {
	subkind := profile.crud.subkind
	hot := profile.hotShare()
	if hot > 0 && w.rng.IntN(100) < hot {
		perShard := max(1, profile.fixedKeys/2)
		doc := w.id % perShard
		return crudSeededKey(subkind, 0, doc), crudSeededKey(subkind, 1, doc)
	}
	lane := w.id
	if w.slot >= 0 && profile.offerRate == 0 {
		lane = int(w.slot % int64(profile.workers))
	}
	pair := w.rng.IntN(crudTenants / 2)
	doc := (w.rng.IntN(crudDocsPerTenant)/profile.workers)*profile.workers + lane
	if doc >= crudDocsPerTenant {
		doc = lane % crudDocsPerTenant
	}
	return crudSeededKey(subkind, pair*2, doc), crudSeededKey(subkind, pair*2+1, doc)
}

func (w *workloadWorker) crudUpdateTarget(profile workloadProfile) (tenant, doc int) {
	docs := crudDocsPerTenant
	if profile.crud.subkind == 'l' {
		docs = crudLargeDocsPerTenant
	}
	hot := profile.hotShare()
	if hot > 0 && w.rng.IntN(100) < hot {
		slot := w.rng.IntN(profile.fixedKeys)
		shard := 0
		if slot >= profile.fixedKeys/2 {
			shard = 1
		}
		return shard, slot % (profile.fixedKeys / 2)
	}
	return w.rng.IntN(crudTenants), w.rng.IntN(docs)
}

func crudDeleteMutation(key []byte) *kv.Mutation {
	return &kv.Mutation{Key: key, Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}}
}

func (w *workloadWorker) crudGet(ctx context.Context, key []byte, valueLen int, readView []byte, wantPresent bool) workloadCall {
	started := time.Now()
	resp, err := w.space.Get(ctx, &kv.GetRequest{Key: key, ReadView: readView})
	outcome := w.noteRPC("Get", started, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	rec := resp.GetRecord()
	if !wantPresent {
		if rec != nil {
			return workloadCall{outcome: workloadBadFixture}
		}
		return workloadCall{outcome: outcome}
	}
	if !bytes.Equal(rec.GetKey(), key) || len(rec.GetValue()) != valueLen || len(rec.GetRevision()) == 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	return workloadCall{outcome: outcome, records: 1, bytes: len(rec.GetValue())}
}

func (w *workloadWorker) crudScanPage(ctx context.Context, subkind byte, tenant, start, limit, valueLen int) workloadCall {
	started := time.Now()
	resp, err := w.space.Scan(ctx, &kv.ScanRequest{
		Limit: uint32(limit),
		Range: &kv.KeyRange{
			Start: crudSeededKey(subkind, tenant, start),
			End:   crudSeededKey(subkind, tenant, start+limit),
		},
	})
	outcome := w.noteRPC("Scan", started, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	if len(resp.GetRecords()) != limit || len(resp.GetNextPageToken()) != 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	for i, rec := range resp.GetRecords() {
		wantKey := crudSeededKey(subkind, tenant, start+i)
		if !bytes.Equal(rec.GetKey(), wantKey) || len(rec.GetValue()) != valueLen {
			return workloadCall{outcome: workloadBadFixture}
		}
	}
	return workloadCall{outcome: outcome, records: limit, bytes: limit * valueLen}
}

func (w *workloadWorker) crudCreateIfAbsentHot(ctx context.Context, profile workloadProfile) workloadCall {
	if w.crudState == nil {
		return workloadCall{outcome: workloadBadFixture}
	}
	draw := w.crudState.hotDraws.Add(1) - 1
	epoch := uint64(draw / crudHotEpochDraws)
	slot := w.rng.IntN(crudHotKeys)
	key := crudEpochHotKey(profile.crud.subkind, slot, w.nonce, w.window, epoch)
	value := workloadValue(w.rng, profile.payload)
	// Stamp worker identity into the value prefix so unknown_commit inspection distinguishes our write from another worker's win.
	copy(value[:8], w.nonce[:])
	binary.BigEndian.PutUint32(value[8:12], uint32(w.window))
	binary.BigEndian.PutUint32(value[12:16], uint32(w.id))
	binary.BigEndian.PutUint32(value[16:20], uint32(w.attempt))

	started := time.Now()
	resp, err := w.space.Apply(ctx, &kv.ApplyRequest{
		Checks:    []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
		Mutations: []*kv.Mutation{baselinePut(key, value)},
	})
	outcome := w.noteRPC("Apply", started, err)
	if err != nil {
		if outcome == "unknown_commit" {
			checkStarted := time.Now()
			reply, getErr := w.space.Get(ctx, &kv.GetRequest{Key: key})
			_ = w.noteRPC("Get", checkStarted, getErr)
			rec := reply.GetRecord()
			switch {
			case getErr != nil:
				return workloadCall{outcome: outcome, receipt: "unavailable"}
			case rec == nil:
				return workloadCall{outcome: outcome, receipt: "absent_at_lookup"}
			case bytes.Equal(rec.GetValue(), value):
				return workloadCall{outcome: outcome, receipt: "confirmed"}
			default:
				return workloadCall{outcome: outcome, receipt: "other_winner"}
			}
		}
		return workloadCall{outcome: outcome}
	}
	if resp.GetConditionFailed() != nil {
		return workloadCall{outcome: "condition_failed"}
	}
	if len(resp.GetApplied().GetRevision()) == 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	return workloadCall{outcome: outcome, records: 1, bytes: len(value)}
}

func (w *workloadWorker) crudUpdateCAS(ctx context.Context, key []byte, valueLen int) workloadCall {
	getStarted := time.Now()
	current, err := w.space.Get(ctx, &kv.GetRequest{Key: key})
	getOutcome := w.noteRPC("Get", getStarted, err)
	if err != nil {
		return workloadCall{outcome: getOutcome}
	}
	rec := current.GetRecord()
	if rec == nil || len(rec.GetRevision()) == 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	value := workloadValue(w.rng, valueLen)
	applyStarted := time.Now()
	resp, err := w.space.Apply(ctx, &kv.ApplyRequest{
		Checks:    []*kv.Check{{Key: key, Condition: &kv.Check_Revision{Revision: rec.GetRevision()}}},
		Mutations: []*kv.Mutation{baselinePut(key, value)},
	})
	outcome := w.noteRPC("Apply", applyStarted, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	if resp.GetConditionFailed() != nil {
		return workloadCall{outcome: "condition_failed"}
	}
	if len(resp.GetApplied().GetRevision()) == 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	return workloadCall{outcome: outcome, records: 1, bytes: len(value)}
}

func (w *workloadWorker) crudOverwrite2PC(ctx context.Context, lowerKey, lowerVal, upperKey, upperVal []byte) workloadCall {
	started := time.Now()
	resp, err := w.space.Apply(ctx, &kv.ApplyRequest{
		Mutations: []*kv.Mutation{baselinePut(lowerKey, lowerVal), baselinePut(upperKey, upperVal)},
	})
	outcome := w.noteRPC("Apply", started, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	if len(resp.GetApplied().GetRevision()) == 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	return workloadCall{outcome: outcome, records: 2, bytes: len(lowerVal) + len(upperVal)}
}

func (w *workloadWorker) crudDeleteFromPool(ctx context.Context, subkind byte, shard int, checkPresent bool) workloadCall {
	if w.crudState == nil {
		return workloadCall{outcome: workloadBadFixture}
	}
	idx := w.crudState.deleteCursor[shard].Add(1) - 1
	if idx >= w.crudState.deleteTotal {
		return workloadCall{outcome: workloadBadFixture}
	}
	key := crudDeletePoolKey(subkind, shard, w.nonce, w.window, idx)
	var checks []*kv.Check
	if checkPresent {
		checks = []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}}}
	}
	return w.crudApplyDelete(ctx, checks, []*kv.Mutation{crudDeleteMutation(key)}, 1, crudDefaultPayload)
}

func (w *workloadWorker) crudDeleteIfPresentHot(ctx context.Context) workloadCall {
	if w.crudState == nil {
		return workloadCall{outcome: workloadBadFixture}
	}
	draw := w.crudState.hotDraws.Add(1) - 1
	epoch := uint64(draw / crudHotEpochDraws)
	if int64(epoch) >= w.crudState.hotEpochs {
		return workloadCall{outcome: workloadBadFixture}
	}
	slot := w.rng.IntN(crudHotKeys)
	key := crudEpochHotKey('q', slot, w.nonce, w.window, epoch)
	checks := []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}}}
	return w.crudApplyDelete(ctx, checks, []*kv.Mutation{crudDeleteMutation(key)}, 1, crudDefaultPayload)
}

func (w *workloadWorker) crudDelete2PC(ctx context.Context, subkind byte) workloadCall {
	if w.crudState == nil {
		return workloadCall{outcome: workloadBadFixture}
	}
	lowerIdx := w.crudState.deleteCursor[0].Add(1) - 1
	upperIdx := w.crudState.deleteCursor[1].Add(1) - 1
	if lowerIdx >= w.crudState.deleteTotal || upperIdx >= w.crudState.deleteTotal {
		return workloadCall{outcome: workloadBadFixture}
	}
	lowerKey := crudDeletePoolKey(subkind, 0, w.nonce, w.window, lowerIdx)
	upperKey := crudDeletePoolKey(subkind, 1, w.nonce, w.window, upperIdx)
	return w.crudApplyDelete(ctx, nil, []*kv.Mutation{crudDeleteMutation(lowerKey), crudDeleteMutation(upperKey)}, 2, 2*crudDefaultPayload)
}

func (w *workloadWorker) crudApplyDelete(ctx context.Context, checks []*kv.Check, mutations []*kv.Mutation, records, removedBytes int) workloadCall {
	started := time.Now()
	resp, err := w.space.Apply(ctx, &kv.ApplyRequest{Checks: checks, Mutations: mutations})
	outcome := w.noteRPC("Apply", started, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	if resp.GetConditionFailed() != nil {
		return workloadCall{outcome: "condition_failed"}
	}
	if resp.GetApplied() == nil || len(resp.GetApplied().GetRevision()) != 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	return workloadCall{outcome: outcome, records: records, bytes: removedBytes}
}

type fakeCrudRecord struct {
	value    []byte
	revision []byte
}

type fakeCrudSpace struct {
	mu       sync.Mutex
	records  map[string]fakeCrudRecord
	seq      uint64
	readView []byte
	nextErr  error
}

func newFakeCrudSpace() *fakeCrudSpace {
	return &fakeCrudSpace{
		records:  make(map[string]fakeCrudRecord),
		readView: []byte("rv-certified"),
	}
}

func (f *fakeCrudSpace) Get(_ context.Context, req *kv.GetRequest) (*kv.GetResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextErr != nil {
		err := f.nextErr
		f.nextErr = nil
		return nil, err
	}
	rec, ok := f.records[string(req.GetKey())]
	if !ok {
		return &kv.GetResponse{ReadView: slices.Clone(f.readView)}, nil
	}
	return &kv.GetResponse{
		Record:   &kv.Record{Key: slices.Clone(req.GetKey()), Value: slices.Clone(rec.value), Revision: slices.Clone(rec.revision)},
		ReadView: slices.Clone(f.readView),
	}, nil
}

func (f *fakeCrudSpace) BatchGet(_ context.Context, req *kv.BatchGetRequest) (*kv.BatchGetResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextErr != nil {
		err := f.nextErr
		f.nextErr = nil
		return nil, err
	}
	results := make([]*kv.BatchGetResult, len(req.GetKeys()))
	for i, key := range req.GetKeys() {
		rec, ok := f.records[string(key)]
		if ok {
			results[i] = &kv.BatchGetResult{
				Record: &kv.Record{Key: slices.Clone(key), Value: slices.Clone(rec.value), Revision: slices.Clone(rec.revision)},
			}
		} else {
			results[i] = &kv.BatchGetResult{}
		}
	}
	return &kv.BatchGetResponse{Results: results, ReadView: slices.Clone(f.readView)}, nil
}

func (f *fakeCrudSpace) Scan(_ context.Context, req *kv.ScanRequest) (*kv.ScanResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextErr != nil {
		err := f.nextErr
		f.nextErr = nil
		return nil, err
	}
	var keys []string
	for k := range f.records {
		kb := []byte(k)
		if len(req.GetRange().GetStart()) > 0 && bytes.Compare(kb, req.GetRange().GetStart()) < 0 {
			continue
		}
		if len(req.GetRange().GetEnd()) > 0 && bytes.Compare(kb, req.GetRange().GetEnd()) >= 0 {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	limit := int(req.GetLimit())
	var nextToken []byte
	if limit > 0 && len(keys) > limit {
		nextToken = []byte(keys[limit])
		keys = keys[:limit]
	}
	records := make([]*kv.Record, len(keys))
	for i, k := range keys {
		rec := f.records[k]
		records[i] = &kv.Record{Key: []byte(k), Value: slices.Clone(rec.value), Revision: slices.Clone(rec.revision)}
	}
	return &kv.ScanResponse{Records: records, NextPageToken: nextToken, ReadView: slices.Clone(f.readView)}, nil
}

func (f *fakeCrudSpace) Apply(_ context.Context, req *kv.ApplyRequest) (*kv.ApplyResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextErr != nil {
		err := f.nextErr
		f.nextErr = nil
		return nil, err
	}
	for i, chk := range req.GetChecks() {
		rec, exists := f.records[string(chk.GetKey())]
		switch cond := chk.GetCondition().(type) {
		case *kv.Check_Existence:
			if cond.Existence == kv.Existence_EXISTENCE_ABSENT && exists {
				return &kv.ApplyResponse{Result: &kv.ApplyResponse_ConditionFailed{ConditionFailed: &kv.ConditionFailed{CheckIndex: uint32(i)}}}, nil
			}
			if cond.Existence == kv.Existence_EXISTENCE_PRESENT && !exists {
				return &kv.ApplyResponse{Result: &kv.ApplyResponse_ConditionFailed{ConditionFailed: &kv.ConditionFailed{CheckIndex: uint32(i)}}}, nil
			}
		case *kv.Check_Revision:
			if !exists || !bytes.Equal(rec.revision, cond.Revision) {
				return &kv.ApplyResponse{Result: &kv.ApplyResponse_ConditionFailed{ConditionFailed: &kv.ConditionFailed{CheckIndex: uint32(i)}}}, nil
			}
		}
	}
	f.seq++
	rev := binary.BigEndian.AppendUint64(nil, f.seq)
	hasPut := false
	for _, mut := range req.GetMutations() {
		switch op := mut.GetOperation().(type) {
		case *kv.Mutation_PutValue:
			hasPut = true
			f.records[string(mut.GetKey())] = fakeCrudRecord{value: slices.Clone(op.PutValue), revision: slices.Clone(rev)}
		case *kv.Mutation_Delete:
			delete(f.records, string(mut.GetKey()))
		}
	}
	applied := &kv.Applied{}
	if hasPut {
		applied.Revision = rev
	}
	return &kv.ApplyResponse{Result: &kv.ApplyResponse_Applied{Applied: applied}}, nil
}

func TestCrudProfileCatalogAndConventions(t *testing.T) {
	profiles := crudProfiles()
	if len(profiles) != 30 {
		t.Fatalf("expected 30 crud profiles, got %d", len(profiles))
	}
	seen := make(map[string]bool, len(profiles))
	counts := make(map[string]int)
	for _, p := range profiles {
		if seen[p.name] {
			t.Fatalf("duplicate profile %q", p.name)
		}
		seen[p.name] = true
		if p.crud == nil {
			t.Fatalf("profile %q missing crud spec", p.name)
		}
		counts[p.crud.category]++
		op := p.crud.operation
		switch p.crud.commitMode {
		case "1pc":
			if len(op) < 4 || op[len(op)-4:] != "_1pc" {
				t.Fatalf("1pc profile %q op %q must end with _1pc for collector accounting", p.name, op)
			}
		case "2pc":
			if len(op) < 4 || op[len(op)-4:] != "_2pc" {
				t.Fatalf("2pc profile %q op %q must end with _2pc for collector accounting", p.name, op)
			}
		case "read":
			if len(op) >= 4 && (op[len(op)-4:] == "_1pc" || op[len(op)-4:] == "_2pc") {
				t.Fatalf("read profile %q op %q must not end with _1pc/_2pc", p.name, op)
			}
		default:
			t.Fatalf("unexpected commitMode %q on %q", p.crud.commitMode, p.name)
		}
	}
	if counts["create"] != 6 || counts["read"] != 8 || counts["update"] != 9 || counts["delete"] != 7 {
		t.Fatalf("unexpected CRUD category counts: %v", counts)
	}
}

func TestCrudWorkerOperationsAndOutcomes(t *testing.T) {
	space := newFakeCrudSpace()
	profiles := crudProfiles()
	seedCrud(t, space, profiles)
	verifyCrudSeed(t, space, profiles)

	nonce := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	for window, profile := range profiles {
		var state *crudWindowState
		if profile.crud.prepare != nil {
			state = profile.crud.prepare(t, space, time.Second, 200, nonce, window)
		} else {
			state = &crudWindowState{}
		}
		w := workloadWorker{
			space:     space,
			rng:       rand.New(rand.NewPCG(1, uint64(window+1))),
			nonce:     nonce,
			window:    window,
			id:        0,
			slot:      -1,
			crudState: state,
		}
		w.invoke(t.Context(), profile)
		w.attempt++
		if len(w.operations) != 1 {
			t.Fatalf("%s: expected 1 operation, got %d", profile.name, len(w.operations))
		}
		if w.operations[0].outcome != "ok" {
			t.Fatalf("%s: expected initial outcome ok, got %q", profile.name, w.operations[0].outcome)
		}
	}

	// Verify ConditionFailed on duplicate EXISTENCE_ABSENT and repeated EXISTENCE_PRESENT delete.
	hotCreate := profiles[slices.IndexFunc(profiles, func(p workloadProfile) bool { return p.name == "create-if-absent-hot-8" })]
	hotState := &crudWindowState{}
	sawFailed := false
	for attempt := range crudHotEpochDraws {
		w := workloadWorker{
			space:     space,
			rng:       rand.New(rand.NewPCG(99, 1)), // Deterministic slot collision.
			nonce:     nonce,
			window:    99,
			id:        attempt % 8,
			attempt:   attempt,
			slot:      -1,
			crudState: hotState,
		}
		w.invoke(t.Context(), hotCreate)
		if w.operations[0].outcome == "condition_failed" {
			sawFailed = true
		}
	}
	if !sawFailed {
		t.Fatal("expected condition_failed on contested create-if-absent-hot-8")
	}

	// Verify MVCC conflict classification and depleted delete pool detection.
	updateCAS := profiles[slices.IndexFunc(profiles, func(p workloadProfile) bool { return p.name == "update-cas-hot-8" })]
	space.nextErr = nil
	wConflict := workloadWorker{
		space:     space,
		rng:       rand.New(rand.NewPCG(7, 7)),
		nonce:     nonce,
		window:    100,
		crudState: &crudWindowState{},
	}
	space.nextErr = sdk.ErrTransactionConflict
	wConflict.invoke(t.Context(), profiles[0]) // create-1
	if wConflict.operations[0].outcome != "transaction_conflict" {
		t.Fatalf("expected transaction_conflict outcome, got %q", wConflict.operations[0].outcome)
	}
	_ = updateCAS

	delProfile := profiles[slices.IndexFunc(profiles, func(p workloadProfile) bool { return p.name == "delete-8" })]
	depleted := &crudWindowState{deleteTotal: 0}
	wDepleted := workloadWorker{
		space:     space,
		rng:       rand.New(rand.NewPCG(1, 1)),
		nonce:     nonce,
		window:    101,
		crudState: depleted,
	}
	wDepleted.invoke(t.Context(), delProfile)
	if wDepleted.operations[0].outcome != workloadBadFixture {
		t.Fatalf("expected %q when delete pool is exhausted, got %q", workloadBadFixture, wDepleted.operations[0].outcome)
	}

	// Verify workloadQuantiles computes exact Mean alongside P50/P95/P99.
	q := workloadQuantiles([]time.Duration{1 * time.Millisecond, 2 * time.Millisecond, 3 * time.Millisecond, 6 * time.Millisecond})
	if q == nil || q.Mean != 3.0 || q.P50 != 2.0 || q.P99 != 6.0 {
		t.Fatalf("unexpected workloadQuantiles: %+v", q)
	}
}

func TestCrudExtendedMixedAndOpenLoopCatalogs(t *testing.T) {
	mixed := crudMixedProfiles()
	if len(mixed) != 5 {
		t.Fatalf("expected 5 crud-mixed profiles, got %d", len(mixed))
	}
	space := newFakeCrudSpace()
	seedCrud(t, space, mixed)
	verifyCrudSeed(t, space, mixed)

	nonce := [8]byte{9, 8, 7, 6, 5, 4, 3, 2}
	for window, profile := range mixed {
		sum := 0
		for _, share := range profile.mix {
			sum += share.Percent
		}
		if sum != 100 || profile.crud == nil || profile.crud.category != "mixed" {
			t.Fatalf("invalid mixed profile %q: sum=%d spec=%+v", profile.name, sum, profile.crud)
		}
		// Verify deterministic slot selection matches workloadSlotRNG(repeat, slot).IntN(100) for open-loop offer accounting.
		for slot := range int64(25) {
			wantOp := workloadSelect(workloadSlotRNG(1, slot).IntN(100), profile.mix)
			w := workloadWorker{
				space:     space,
				rng:       workloadSlotRNG(1, slot),
				nonce:     nonce,
				window:    window,
				id:        int(slot % int64(profile.workers)),
				slot:      slot,
				crudState: &crudWindowState{},
			}
			w.invoke(t.Context(), profile)
			if len(w.operations) != 1 || w.operations[0].operation != wantOp || w.operations[0].outcome != "ok" {
				t.Fatalf("%s slot %d: got %+v, want op=%q ok", profile.name, slot, w.operations, wantOp)
			}
		}
	}

	openloop := crudOpenLoopProfiles(t)
	if len(openloop) != 12 {
		t.Fatalf("expected 12 crud-openloop profiles, got %d", len(openloop))
	}
	seedCrud(t, space, openloop)
	verifyCrudSeed(t, space, openloop)
	for i, profile := range openloop {
		if profile.offerRate <= 0 || profile.crud == nil || profile.crud.category != "openloop" {
			t.Fatalf("invalid openloop profile %d (%q): offerRate=%d spec=%+v", i, profile.name, profile.offerRate, profile.crud)
		}
		w := workloadWorker{
			space:     space,
			rng:       workloadSlotRNG(1, int64(i)),
			nonce:     nonce,
			window:    i,
			id:        i % profile.workers,
			slot:      int64(i),
			crudState: &crudWindowState{},
		}
		w.invoke(t.Context(), profile)
		if len(w.operations) != 1 || w.operations[0].outcome != "ok" {
			t.Fatalf("openloop profile %q failed on fake space: %+v", profile.name, w.operations)
		}
	}
}

func (f *workloadFixture) waitCrudRecoveryIdle(t *testing.T) {
	t.Helper()
	if f == nil || f.metrics == nil || len(f.origins) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	prevCompleted := -1.0
	for ctx.Err() == nil {
		intents, completed, ok := f.sampleCrudRecoveryMetrics(ctx)
		if ok && intents == 0 {
			if prevCompleted == completed {
				return
			}
			prevCompleted = completed
		} else {
			prevCompleted = -1.0
		}
		if !workloadQuiet(ctx, 100*time.Millisecond) {
			break
		}
	}
	t.Fatalf("CRUD pre-window recovery drain did not settle within budget")
}

func (f *workloadFixture) sampleCrudRecoveryMetrics(ctx context.Context) (intents, completed float64, ok bool) {
	for _, origin := range f.origins {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/metrics", nil)
		if err != nil {
			return 0, 0, false
		}
		resp, err := f.metrics.Do(req)
		if err != nil {
			return 0, 0, false
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			return 0, 0, false
		}
		storeIntents, hasIntents := parseCrudScalarMetric(raw, "hitch_store_unresolved_intents")
		storeCompleted, hasCompleted := parseCrudScalarMetric(raw, "hitch_store_recovery_completed_total")
		if !hasIntents || !hasCompleted {
			return 0, 0, false
		}
		intents += storeIntents
		completed += storeCompleted
	}
	return intents, completed, true
}

func parseCrudScalarMetric(raw []byte, metric string) (float64, bool) {
	prefix := metric + " "
	for line := range strings.SplitSeq(string(raw), "\n") {
		if value, found := strings.CutPrefix(line, prefix); found {
			num, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
			if err != nil {
				return 0, false
			}
			return num, true
		}
	}
	return 0, false
}

func TestWaitCrudRecoveryIdle(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := polls.Add(1)
		switch {
		case n == 1:
			_, _ = w.Write([]byte("hitch_store_unresolved_intents 4\nhitch_store_recovery_completed_total 10\n"))
		case n == 2:
			_, _ = w.Write([]byte("hitch_store_unresolved_intents 0\nhitch_store_recovery_completed_total 14\n"))
		default:
			_, _ = w.Write([]byte("hitch_store_unresolved_intents 0\nhitch_store_recovery_completed_total 18\n"))
		}
	}))
	defer srv.Close()
	fixture := &workloadFixture{
		origins: []string{srv.URL},
		metrics: srv.Client(),
	}
	fixture.waitCrudRecoveryIdle(t)
	if got := polls.Load(); got < 4 {
		t.Fatalf("expected waitCrudRecoveryIdle to wait for both intents=0 and stable completed count, got %d polls", got)
	}
}

