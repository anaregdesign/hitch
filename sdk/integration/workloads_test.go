package integration

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	sdkkv "github.com/anaregdesign/hitch/sdk/internal/kv"
)

const (
	workloadTenants     = 16
	workloadTenantDocs  = 96
	workloadDocumentLen = 1024
	workloadSummaryLen  = 64
	workloadPageSize    = 16
	workloadPages       = 2
	workloadWriteLimit  = 4096
	workloadOfferLimit  = 1_000_000
)

type workloadProfile struct {
	name            string
	workers         int
	offerRate       int
	duration        time.Duration
	batch           int
	readKind        byte
	skew            bool
	crossShardBatch bool
	updateReadKeys  bool
	hotPercent      int
	fixedKeys       int
	payload         int
	mix             []workloadShare
	crud            *crudProfileSpec
	matrix          *matrixSpec
	coldSession     workloadSession
	scaleout        *scaleoutProfileSpec
}

type workloadShare struct {
	Operation string `json:"operation"`
	Percent   int    `json:"percent"`
}

func (p workloadProfile) hotShare() int {
	if p.skew && p.hotPercent == 0 {
		return 90
	}
	return p.hotPercent
}

const (
	workloadGet        = "get"
	workloadBatch      = "batch_get"
	workloadList       = "index_list"
	workloadHydrate    = "index_hydrate"
	workloadPut        = "put_1pc"
	workloadReserve    = "reservation_1pc"
	workloadReserve2PC = "reservation_2pc"
	workloadQueue      = "queue_claim_1pc"
	workloadRangeScan  = "range_scan"
	workloadBadFixture = "fixture_mismatch"
)

func workloadProfiles() []workloadProfile {
	return []workloadProfile{
		{name: "point-1", workers: 1, mix: []workloadShare{{workloadGet, 100}}},
		{name: "point-8", workers: 8, mix: []workloadShare{{workloadGet, 100}}},
		{name: "point-32", workers: 32, mix: []workloadShare{{workloadGet, 100}}},
		{name: "batch-8", workers: 8, batch: 8, readKind: 'd', mix: []workloadShare{{workloadBatch, 100}}},
		{name: "batch-32", workers: 8, batch: 32, readKind: 'd', mix: []workloadShare{{workloadBatch, 100}}},
		{name: "batch-32-projection", workers: 8, batch: 32, readKind: 's', mix: []workloadShare{{workloadBatch, 100}}},
		{name: "batch-32-cross-shard", workers: 8, batch: 32, readKind: 'd', crossShardBatch: true, mix: []workloadShare{{workloadBatch, 100}}},
		{name: "index-list", workers: 8, mix: []workloadShare{{workloadList, 100}}},
		{name: "index-hydrate", workers: 8, mix: []workloadShare{{workloadHydrate, 100}}},
		{name: "put-1", workers: 1, mix: []workloadShare{{workloadPut, 100}}},
		{name: "reservation-1pc", workers: 8, mix: []workloadShare{{workloadReserve, 100}}},
		{name: "reservation-2pc", workers: 8, mix: []workloadShare{{workloadReserve2PC, 100}}},
		{name: "reservation-2pc-primary-group", workers: 8, updateReadKeys: true, mix: []workloadShare{{workloadReserve2PC, 100}}},
		{name: "mixed-uniform", workers: 8, batch: 8, readKind: 'd', mix: []workloadShare{{workloadGet, 70}, {workloadBatch, 15}, {workloadReserve, 10}, {workloadReserve2PC, 5}}},
		{name: "mixed-skew", workers: 8, batch: 8, readKind: 'd', skew: true, mix: []workloadShare{{workloadGet, 70}, {workloadBatch, 15}, {workloadReserve, 10}, {workloadReserve2PC, 5}}},
		{name: "write-heavy-skew", workers: 16, batch: 8, readKind: 'd', skew: true, mix: []workloadShare{{workloadGet, 30}, {workloadBatch, 10}, {workloadReserve, 25}, {workloadReserve2PC, 35}}},
		{name: "mixed-index-skew", workers: 16, batch: 8, readKind: 'd', skew: true, mix: []workloadShare{{workloadGet, 25}, {workloadBatch, 15}, {workloadList, 20}, {workloadReserve, 20}, {workloadReserve2PC, 20}}},
		{name: "mixed-index-overlap", workers: 16, batch: 8, readKind: 'd', skew: true, updateReadKeys: true, mix: []workloadShare{{workloadGet, 25}, {workloadBatch, 15}, {workloadList, 20}, {workloadReserve, 20}, {workloadReserve2PC, 20}}},
	}
}

func TestComposeWorkloads(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_WORKLOAD_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_WORKLOAD_ENV to a running three-Store and two-Gateway fixture")
	}
	dataMode := os.Getenv("HITCH_WORKLOAD_DATA_MODE")
	if dataMode == "" {
		dataMode = "seed-and-run"
	}
	switch dataMode {
	case "seed-and-run", "seed-only", "preseeded":
	default:
		t.Fatalf("HITCH_WORKLOAD_DATA_MODE must be seed-and-run, seed-only or preseeded, got %q", dataMode)
	}
	duration := workloadDuration(t, "HITCH_WORKLOAD_DURATION", 6*time.Second, time.Second, 2*time.Hour)
	pause := workloadDuration(t, "HITCH_WORKLOAD_PAUSE", 3*time.Second, 3*time.Second, time.Minute)
	offerRate := workloadOfferRate(t)
	repeats := 2
	if raw := os.Getenv("HITCH_WORKLOAD_REPEATS"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 10 {
			t.Fatalf("HITCH_WORKLOAD_REPEATS must be an integer from 1 to 10, got %q", raw)
		}
		repeats = value
	}
	suite := strings.TrimSpace(os.Getenv("HITCH_WORKLOAD_SUITE"))
	if suite == "" {
		suite = "baseline"
	}
	var profiles []workloadProfile
	switch suite {
	case "baseline":
		profiles = workloadProfiles()
	case "capacity":
		profiles = capacityProfiles()
	case "crud":
		profiles = crudProfiles()
	case "crud-mixed":
		profiles = crudMixedProfiles()
	case "crud-openloop":
		profiles = crudOpenLoopProfiles(t)
	case "matrix":
		if dataMode != "seed-and-run" || os.Getenv("HITCH_WORKLOAD_PROFILES") != "" || offerRate != 0 {
			t.Fatal("matrix requires seed-and-run, no HITCH_WORKLOAD_PROFILES and per-profile offer rates")
		}
		var err error
		profiles, err = matrixProfiles(os.Getenv("HITCH_WORKLOAD_MATRIX"))
		if err != nil {
			t.Fatal(err)
		}
	case "scaleout":
		profiles = scaleoutProfiles(t)
	default:
		t.Fatalf("HITCH_WORKLOAD_SUITE must be baseline, capacity, crud, crud-mixed, crud-openloop, matrix or scaleout, got %q", suite)
	}
	sequence := os.Getenv("HITCH_WORKLOAD_PROFILES")
	if suite != "matrix" && os.Getenv("HITCH_WORKLOAD_MATRIX") != "" {
		t.Fatal("HITCH_WORKLOAD_MATRIX requires HITCH_WORKLOAD_SUITE=matrix")
	}
	if sequence != "" {
		catalog := append(append(workloadProfiles(), capacityProfiles()...), crudProfiles()...)
		catalog = append(catalog, crudMixedProfiles()...)
		catalog = append(catalog, crudOpenLoopProfiles(t)...)
		catalog = append(catalog, scaleoutProfiles(t)...)
		var selected []workloadProfile
		for name := range strings.SplitSeq(sequence, ",") {
			name = strings.TrimSpace(name)
			index := slices.IndexFunc(catalog, func(profile workloadProfile) bool { return profile.name == name })
			if index < 0 {
				t.Fatalf("unknown workload profile %q", name)
			}
			selected = append(selected, catalog[index])
		}
		profiles = selected
	}
	var nonce [8]byte
	if _, err := cryptorand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	var readbacks workloadReadbacks
	dir := filepath.Dir(env)
	fixture := newWorkloadFixture(t, dir)
	spaces := fixture.spaces
	var matrix *matrixSpec
	if suite == "matrix" {
		if err := bindMatrixSessions(profiles, fixture); err != nil {
			t.Fatal(err)
		}
		matrix = profiles[0].matrix
	}
	for _, space := range spaces {
		if matrix != nil && matrix.groupCount() > 2 {
			for shard := range matrix.groupCount() {
				waitGet(t, t.Context(), space, matrix.key(shard, 0))
			}
			continue
		}
		for tenant := range 2 {
			waitGet(t, t.Context(), space, workloadDocumentKey(tenant, 'd', 0))
		}
	}
	hasLegacy := slices.ContainsFunc(profiles, func(profile workloadProfile) bool { return profile.crud == nil && profile.scaleout == nil })
	hasCrud := slices.ContainsFunc(profiles, func(profile workloadProfile) bool { return profile.crud != nil && profile.matrix == nil })
	hasScaleout := slices.ContainsFunc(profiles, func(profile workloadProfile) bool { return profile.scaleout != nil })
	var scaleoutReceipts *scaleoutTracker
	if hasScaleout {
		scaleoutReceipts = &scaleoutTracker{}
	}
	if dataMode == "preseeded" {
		if hasLegacy {
			verifyWorkloadSeed(t, spaces[0])
		}
		if hasCrud {
			verifyCrudSeed(t, spaces[0], profiles)
		}
		if hasScaleout {
			verifyScaleoutSeed(t, spaces[0])
		}
	} else {
		if hasLegacy {
			seedWorkload(t, spaces[0])
			seedCapacity(t, spaces[0], profiles)
		}
		if hasCrud {
			seedCrud(t, spaces[0], profiles)
		}
		if hasScaleout {
			seedScaleout(t, spaces[0])
		}
	}
	sampleLayout := func() workloadLayout {
		t.Helper()
		lookup := fixture.layout
		if hasScaleout || (matrix != nil && matrix.groupCount() > 2) {
			lookup = fixture.scaleoutLayout
		}
		layout := lookup(t)
		if matrix != nil {
			if err := matrix.checkLayout(layout); err != nil {
				t.Fatal(err)
			}
		}
		return layout
	}
	layout := sampleLayout()
	workloadEvent(t, "HITCH_WORKLOAD_CONFIG", map[string]any{
		"keyspace": sdk.DefaultKeyspace, "suite": suite, "path": fixture.path, "stores": fixture.origins, "initial_layout": layout,
		"data_mode": dataMode, "profile_sequence": sequence,
		"tenants": workloadTenants, "documents_per_tenant": workloadTenantDocs,
		"document_value_bytes": workloadDocumentLen, "projection_value_bytes": workloadSummaryLen, "index_pages": workloadPages,
		"index_records_per_page": workloadPageSize, "duration_ms": duration.Milliseconds(), "quiet_ms": pause.Milliseconds(),
		"repetitions": repeats, "offer_rate": offerRate, "closed_loop_write_limit_per_worker": workloadWriteLimit, "operation_timeout_ms": 6000,
	})
	if dataMode == "seed-only" {
		return
	}
	window := 0
	// Alternate the default baseline order. Explicit sequences and structured suites keep canonical order.
	for repeat := range repeats {
		for offset := range profiles {
			index := offset
			if sequence == "" && suite == "baseline" && repeat%2 != 0 {
				index = len(profiles) - 1 - offset
			}
			profile := profiles[index]
			effectiveDuration := duration
			if profile.duration > 0 {
				effectiveDuration = profile.duration
			}
			effectiveOfferRate := offerRate
			if effectiveOfferRate == 0 {
				effectiveOfferRate = profile.offerRate
			}
			if (effectiveDuration > time.Minute && effectiveOfferRate == 0) || workloadOfferCount(int64(effectiveOfferRate), effectiveDuration) > workloadOfferLimit {
				t.Fatalf("longer windows require pacing; at most %d paced offers per window", workloadOfferLimit)
			}
			name := fmt.Sprintf("%s/run-%d", profile.name, repeat+1)
			t.Run(name, func(t *testing.T) {
				var crudState *crudWindowState
				if profile.crud != nil && profile.crud.prepare != nil {
					if window > 0 && !workloadQuiet(t.Context(), pause) {
						t.Fatal(t.Context().Err())
					}
					crudState = profile.crud.prepare(t, spaces[0], effectiveDuration, effectiveOfferRate, nonce, window)
				} else if profile.crud != nil {
					crudState = &crudWindowState{}
				}
				if profile.matrix != nil || (window > 0 && profile.crud != nil) {
					fixture.waitCrudRecoveryIdle(t)
				}
				if !workloadQuiet(t.Context(), pause) {
					t.Fatal(t.Context().Err())
				}
				runWorkloadWithState(t, fixture, profile, crudState, scaleoutReceipts, repeat+1, effectiveDuration, pause, nonce, window, effectiveOfferRate, &readbacks)
				window++
			})
		}
	}
	if !workloadQuiet(t.Context(), pause) {
		t.Fatal(t.Context().Err())
	}
	endLayout := sampleLayout()
	workloadEvent(t, "HITCH_WORKLOAD_LAYOUT", map[string]any{"final": endLayout, "changed": !layout.equal(endLayout)})
	readbacks.verify(t, spaces[0])
	if hasScaleout {
		verifyScaleoutPostWindow(t, spaces[0], scaleoutReceipts)
	}
}

func workloadOfferRate(t *testing.T) int {
	t.Helper()
	const name = "HITCH_WORKLOAD_OFFER_RATE"
	raw := os.Getenv(name)
	if raw == "" {
		return 0
	}
	rate, err := strconv.Atoi(raw)
	if err != nil || rate < 1 || rate > int(time.Second) {
		t.Fatalf("%s must be an integer between 1 and %d, got %q", name, time.Second.Nanoseconds(), raw)
	}
	return rate
}

func workloadDuration(t *testing.T, name string, fallback, minimum, maximum time.Duration) time.Duration {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value < minimum || value > maximum {
		t.Fatalf("%s must be a duration between %s and %s, got %q", name, minimum, maximum, raw)
	}
	return value
}

func workloadQuiet(ctx context.Context, duration time.Duration) bool {
	select {
	case <-time.After(duration):
		return true
	case <-ctx.Done():
		return false
	}
}

func workloadPrefix(tenant int, kind byte) []byte {
	// Default Compose split is ["default", 0x80]. A tenant is shard-local.
	partition := byte(0x24) | byte(tenant%2)<<7
	return append(binary.BigEndian.AppendUint16([]byte{partition, 'w', 'b'}, uint16(tenant)), kind)
}

func workloadDocumentKey(tenant int, kind byte, document int) []byte {
	return binary.BigEndian.AppendUint32(workloadPrefix(tenant, kind), uint32(document))
}

func workloadIndexKey(tenant, status, order int) []byte {
	return binary.BigEndian.AppendUint32(append(workloadPrefix(tenant, 'i'), byte(status)), uint32(order))
}

func seedWorkload(t *testing.T, space kvKeyspace) {
	t.Helper()
	for tenant := range workloadTenants {
		for start := 0; start < workloadTenantDocs; start += 24 {
			request := &kv.ApplyRequest{}
			for document := start; document < start+24; document++ {
				rng := rand.New(rand.NewPCG(uint64(tenant+1), uint64(document+1)))
				value := workloadDocumentValue(rng)
				key := workloadDocumentKey(tenant, 'd', document)
				request.Mutations = append(request.Mutations,
					baselinePut(key, value),
					baselinePut(workloadDocumentKey(tenant, 's', document), value[:workloadSummaryLen]),
					baselinePut(workloadIndexKey(tenant, document%2, document/2), key),
					baselinePut(workloadDocumentKey(tenant, 'r', document), []byte("available")),
				)
			}
			response, err := space.Apply(t.Context(), request)
			if err != nil || response.GetApplied() == nil {
				t.Fatalf("populate workload tenant %d from document %d: %v, %v", tenant, start, response, err)
			}
		}
	}
}

// Check that both workload ranges contain initial data. Full dataset equality
// is established by the live cut verifier, not by these two reads.
func verifyWorkloadSeed(t *testing.T, space kvKeyspace) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	for tenant := range 2 {
		key := workloadDocumentKey(tenant, 'd', 0)
		result, err := space.Get(ctx, &kv.GetRequest{Key: key})
		if err != nil {
			t.Fatalf("check preseeded workload key %x: %v", key, err)
		}
		want := workloadDocumentValue(rand.New(rand.NewPCG(uint64(tenant+1), 1)))
		record := result.GetRecord()
		if !bytes.Equal(record.GetKey(), key) || !bytes.Equal(record.GetValue(), want) || len(record.GetRevision()) == 0 {
			t.Fatalf("preseeded workload key %x is missing or differs from the initial seed", key)
		}
	}
}

func workloadDocumentValue(rng *rand.Rand) []byte {
	return workloadValue(rng, workloadDocumentLen)
}

func workloadValue(rng *rand.Rand, length int) []byte {
	value := make([]byte, length)
	offset := 0
	for ; offset+8 <= length; offset += 8 {
		binary.BigEndian.PutUint64(value[offset:], rng.Uint64())
	}
	if offset < length {
		var tail [8]byte
		binary.BigEndian.PutUint64(tail[:], rng.Uint64())
		copy(value[offset:], tail[:])
	}
	return value
}

type workloadCall struct {
	operation string
	outcome   string
	latency   time.Duration
	completed time.Time
	records   int
	bytes     int
	receipt   string
	readback  *workloadReceipt
}

type workloadWorker struct {
	space               kvKeyspace
	rng                 *rand.Rand
	operations          []workloadCall
	rpcs                []workloadCall
	nonce               [8]byte
	window, id, attempt int
	slot                int64
	writes              int
	crudState           *crudWindowState
	scaleoutTracker     *scaleoutTracker
}

func (w *workloadWorker) noteRPC(operation string, started time.Time, err error) string {
	outcome := baselineOutcome(err)
	if errors.Is(err, sdk.ErrReadViewChanged) {
		outcome = "read_view_changed"
	} else if errors.Is(err, sdk.ErrCrossShard) {
		outcome = "cross_shard"
	}
	w.rpcs = append(w.rpcs, workloadCall{operation: operation, latency: time.Since(started), outcome: outcome})
	return outcome
}

func (w *workloadWorker) invoke(ctx context.Context, profile workloadProfile) {
	if profile.matrix != nil {
		w.invokeMatrix(ctx, profile)
		return
	}
	if profile.crud != nil {
		w.invokeCrud(ctx, profile)
		return
	}
	if profile.scaleout != nil {
		w.invokeScaleout(ctx, profile)
		return
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	operation := workloadSelect(w.rng.IntN(100), profile.mix)
	tenant, document := w.rng.IntN(workloadTenants), w.rng.IntN(workloadTenantDocs)
	hot := profile.hotShare()
	if hot > 0 && w.rng.IntN(100) < hot {
		tenant, document = w.rng.IntN(2), w.rng.IntN(8)
	}
	var sample workloadCall
	switch operation {
	case workloadGet:
		key := workloadDocumentKey(tenant, 'd', document)
		begin := time.Now()
		response, err := w.space.Get(ctx, &kv.GetRequest{Key: key})
		sample.outcome = w.noteRPC("Get", begin, err)
		if err == nil {
			record := response.GetRecord()
			if !bytes.Equal(record.GetKey(), key) || len(record.GetValue()) != workloadDocumentLen {
				sample.outcome = workloadBadFixture
			} else {
				sample.records, sample.bytes = 1, len(record.Value)
			}
		}
	case workloadBatch:
		// The cross-shard control alternates across the fixture split.
		start := document % (workloadTenantDocs - profile.batch + 1)
		keys := make([][]byte, profile.batch)
		for i := range keys {
			keyTenant := tenant
			if profile.crossShardBatch {
				keyTenant ^= i % 2
			}
			keys[i] = workloadDocumentKey(keyTenant, profile.readKind, start+i)
		}
		width := workloadDocumentLen
		if profile.readKind == 's' {
			width = workloadSummaryLen
		}
		if profile.crossShardBatch {
			sample = w.rejectCrossShardBatch(ctx, keys)
		} else {
			sample = w.batchGet(ctx, keys, width, nil)
		}
	case workloadList, workloadHydrate:
		sample = w.index(ctx, tenant, operation == workloadHydrate)
	case workloadPut:
		w.writes++
		key, length := workloadDocumentKey(tenant, 'd', document), workloadDocumentLen
		if profile.payload != 0 {
			key, length = capacityDocument(profile, tenant, document), profile.payload
		}
		sample = w.put(ctx, key, length)
	case workloadQueue:
		w.writes++
		sample = w.claim(ctx, tenant)
	case workloadRangeScan:
		sample = w.scanDocuments(ctx, profile, tenant, document)
	case workloadReserve, workloadReserve2PC:
		w.writes++
		if len(profile.mix) == 1 {
			// Disjoint stock keys isolate the protocol difference in the paired control.
			lane := w.id
			if w.slot >= 0 {
				lane = int(w.slot % int64(profile.workers))
			}
			document = (document/profile.workers)*profile.workers + lane
			if profile.updateReadKeys {
				// Keep the stock, document, and index on the primary side.
				tenant &^= 1
			}
		}
		sample = w.reserve(ctx, tenant, document, operation == workloadReserve2PC, profile.updateReadKeys)
	}
	sample.operation, sample.latency = operation, time.Since(started)
	w.operations = append(w.operations, sample)
}

func (w *workloadWorker) put(ctx context.Context, key []byte, length int) workloadCall {
	value := workloadValue(w.rng, length)
	started := time.Now()
	response, err := w.space.Apply(ctx, &kv.ApplyRequest{Mutations: []*kv.Mutation{baselinePut(key, value)}})
	outcome := w.noteRPC("Apply", started, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	if len(response.GetApplied().GetRevision()) == 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	return workloadCall{outcome: outcome, records: 1, bytes: len(value)}
}

func workloadSelect(draw int, mix []workloadShare) string {
	for _, share := range mix {
		if draw < share.Percent {
			return share.Operation
		}
		draw -= share.Percent
	}
	panic("workload operation mix does not sum to 100 percent")
}

func (w *workloadWorker) rejectCrossShardBatch(ctx context.Context, keys [][]byte) workloadCall {
	started := time.Now()
	_, err := w.space.BatchGet(ctx, &kv.BatchGetRequest{Keys: keys})
	outcome := w.noteRPC("BatchGet", started, err)
	switch {
	case errors.Is(err, sdk.ErrCrossShard):
		return workloadCall{outcome: "ok"}
	case err == nil, connect.CodeOf(err) == connect.CodeFailedPrecondition:
		return workloadCall{outcome: workloadBadFixture}
	default:
		return workloadCall{outcome: outcome}
	}
}

func (w *workloadWorker) batchGet(ctx context.Context, keys [][]byte, valueLen int, readView []byte) workloadCall {
	started := time.Now()
	response, err := w.space.BatchGet(ctx, &kv.BatchGetRequest{Keys: keys, ReadView: readView})
	outcome := w.noteRPC("BatchGet", started, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	if len(response.Results) != len(keys) {
		return workloadCall{outcome: workloadBadFixture}
	}
	for i, result := range response.Results {
		record := result.GetRecord()
		if !bytes.Equal(record.GetKey(), keys[i]) || len(record.GetValue()) != valueLen {
			return workloadCall{outcome: workloadBadFixture}
		}
	}
	return workloadCall{outcome: outcome, records: len(keys), bytes: len(keys) * valueLen}
}

func (w *workloadWorker) index(ctx context.Context, tenant int, hydrate bool) workloadCall {
	count := workloadPageSize * workloadPages
	status := w.rng.IntN(2)
	start := w.rng.IntN(workloadTenantDocs/2 - count + 1)
	request := &kv.ScanRequest{Limit: workloadPageSize, Range: &kv.KeyRange{
		Start: workloadIndexKey(tenant, status, start), End: workloadIndexKey(tenant, status, start+count),
	}}
	result := workloadCall{outcome: "ok"}
	for page := range workloadPages {
		started := time.Now()
		response, err := w.space.Scan(ctx, request)
		outcome := w.noteRPC("Scan", started, err)
		if err != nil {
			return workloadCall{outcome: outcome}
		}
		if len(response.Records) != workloadPageSize || (page+1 < workloadPages) != (len(response.GetNextPageToken()) != 0) {
			return workloadCall{outcome: workloadBadFixture}
		}
		keys := make([][]byte, 0, workloadPageSize)
		for i, record := range response.Records {
			order := start + page*workloadPageSize + i
			if !bytes.Equal(record.GetKey(), workloadIndexKey(tenant, status, order)) ||
				!bytes.Equal(record.GetValue(), workloadDocumentKey(tenant, 'd', 2*order+status)) {
				return workloadCall{outcome: workloadBadFixture}
			}
			keys = append(keys, record.Value)
		}
		if hydrate {
			if len(response.GetReadView()) == 0 {
				return workloadCall{outcome: "read_view_unavailable"}
			}
			batch := w.batchGet(ctx, keys, workloadDocumentLen, response.ReadView)
			if batch.outcome != "ok" {
				return batch
			}
			result.records += batch.records
			result.bytes += batch.bytes
		} else {
			result.records += len(keys)
			for _, key := range keys {
				result.bytes += len(key)
			}
		}
		request.PageToken = response.GetNextPageToken()
	}
	return result
}

func (w *workloadWorker) reserve(ctx context.Context, tenant, document int, crossShard, updateReadKeys bool) workloadCall {
	stock := workloadDocumentKey(tenant, 'r', document)
	partition := stock[0]
	if crossShard {
		partition ^= 0x80
	}
	receipt := append([]byte{partition, 'w', 'r'}, w.nonce[:]...)
	receipt = binary.BigEndian.AppendUint32(receipt, uint32(w.window))
	receipt = binary.BigEndian.AppendUint32(receipt, uint32(w.id))
	receipt = binary.BigEndian.AppendUint32(receipt, uint32(w.attempt))
	value := append([]byte("reservation/"), receipt[3:]...)
	request := &kv.ApplyRequest{
		Checks: []*kv.Check{
			{Key: stock, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT}},
			{Key: receipt, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}},
		},
		Mutations: []*kv.Mutation{baselinePut(stock, value), baselinePut(receipt, value)},
	}
	valueBytes := 2 * len(value)
	if crossShard && updateReadKeys {
		key := workloadDocumentKey(tenant, 'd', document)
		index := workloadIndexKey(tenant, document%2, document/2)
		updated := workloadDocumentValue(w.rng)
		request.Mutations = append(request.Mutations, baselinePut(key, updated), baselinePut(index, key))
		valueBytes += len(updated) + len(key)
	}
	return w.applyMeasured(ctx, request, receipt, value, valueBytes)
}

func (w *workloadWorker) applyMeasured(ctx context.Context, request *kv.ApplyRequest, receipt, value []byte, valueBytes int) workloadCall {
	started := time.Now()
	response, err := w.space.Apply(ctx, request)
	outcome := w.noteRPC("Apply", started, err)
	result := workloadCall{outcome: outcome}
	if err == nil {
		switch {
		case response.GetApplied() != nil:
			result.records, result.bytes = len(request.Mutations), valueBytes
		case response.GetConditionFailed() != nil:
			result.outcome = "condition_failed"
			w.rpcs[len(w.rpcs)-1].outcome = result.outcome
		default:
			result.outcome = workloadBadFixture
		}
	} else if outcome == "unknown_commit" {
		started = time.Now()
		check, err := w.space.Get(ctx, &kv.GetRequest{Key: receipt})
		w.noteRPC("Get", started, err)
		identity := &workloadReceipt{Key: receipt, value: value}
		switch result.receipt = identity.observe(check, err); result.receipt {
		case "unavailable", "absent_at_lookup":
			result.readback = identity
		case "mismatch":
			result.outcome = workloadBadFixture
		}
	}
	return result
}

type workloadTiming struct {
	Path               string          `json:"path"`
	Clock              string          `json:"clock_domain,omitempty"`
	Suite              string          `json:"suite,omitempty"`
	Matrix             *matrixSpec     `json:"matrix,omitempty"`
	CrudCategory       string          `json:"crud_category,omitempty"`
	CommitMode         string          `json:"commit_mode,omitempty"`
	Profile            string          `json:"profile"`
	Repetition         int             `json:"repetition"`
	Workers            int             `json:"workers"`
	BatchSize          int             `json:"batch_size,omitempty"`
	BatchValueBytes    int             `json:"batch_value_bytes,omitempty"`
	ScanLimit          int             `json:"scan_limit,omitempty"`
	CrossShardBatch    bool            `json:"cross_shard_batch,omitempty"`
	UpdatesReadKeys    bool            `json:"updates_read_keys,omitempty"`
	Skewed             bool            `json:"skewed"`
	HotPercent         int             `json:"hot_percent,omitempty"`
	FixedKeys          int             `json:"fixed_keys,omitempty"`
	Payload            int             `json:"put_value_bytes,omitempty"`
	Mix                []workloadShare `json:"mix_percent"`
	DurationMS         int64           `json:"requested_duration_ms"`
	QuietMS            int64           `json:"quiet_ms"`
	OfferRate          int             `json:"offer_rate,omitempty"`
	StartedUnixMS      int64           `json:"started_unix_ms"`
	OfferedUntilUnixMS int64           `json:"offered_until_unix_ms"`
}

// The same driver may be compiled against a baseline SDK predating both
// retry events. Check the linked coordinator without calling the new method.
func workloadRetryEventsObserved(path string, coordinator any) bool {
	_, supported := coordinator.(interface {
		SetTransactionRetryObserver(func(string, string))
	})
	return path == "direct" && supported
}

type workloadResult struct {
	workloadTiming
	RetryEventsObserved bool                      `json:"sdk_retry_events_observed,omitempty"`
	EndedUnixMS         int64                     `json:"ended_unix_ms"`
	ElapsedMS           float64                   `json:"elapsed_ms"`
	LimitedWorkers      int                       `json:"limited_workers"`
	Offered             int64                     `json:"offered"`
	Attempted           int                       `json:"attempted"`
	AttemptedPerSec     float64                   `json:"attempted_per_sec"`
	SkippedBusy         int64                     `json:"skipped_busy"`
	SkippedLate         int64                     `json:"skipped_late"`
	SuccessLatency      *workloadQuantile         `json:"successful_latency_ms,omitempty"`
	AllLatency          *workloadQuantile         `json:"all_latency_ms,omitempty"`
	Operations          map[string]*workloadStats `json:"operations"`
	RPC                 map[string]*workloadStats `json:"rpc"`
	SDK                 map[string]*workloadStats `json:"sdk_events,omitempty"`
	Slices              []scaleoutSliceSummary    `json:"slices,omitempty"`
	ScheduledLatency    *workloadQuantile         `json:"scheduled_latency_ms,omitempty"`
}

type workloadStats struct {
	Offered         int                          `json:"offered"`
	OfferedPerSec   float64                      `json:"offered_per_sec"`
	Attempted       int                          `json:"attempted"`
	Successful      int                          `json:"successful"`
	Outcomes        map[string]int               `json:"outcomes"`
	Receipts        map[string]int               `json:"receipt_observations,omitempty"`
	Records         int                          `json:"records"`
	ValueBytes      int                          `json:"logical_value_bytes"`
	AttemptedPerSec float64                      `json:"attempted_per_sec"`
	SuccessPerSec   float64                      `json:"successful_per_sec"`
	SuccessLatency  *workloadQuantile            `json:"successful_latency_ms,omitempty"`
	AllLatency      *workloadQuantile            `json:"all_latency_ms,omitempty"`
	OutcomeLatency  map[string]*workloadQuantile `json:"outcome_latency_ms,omitempty"`
	// Kept only while calculating exact nearest-rank quantiles for this window.
	latencies    []time.Duration
	outcomeTimes map[string][]time.Duration
}

type workloadQuantile struct {
	P50  float64 `json:"p50"`
	P95  float64 `json:"p95"`
	P99  float64 `json:"p99"`
	P999 float64 `json:"p999"`
	Max  float64 `json:"max"`
	Mean float64 `json:"mean"`
}

func summarizeWorkload(samples []workloadCall, elapsed time.Duration) map[string]*workloadStats {
	stats := make(map[string]*workloadStats)
	for _, sample := range samples {
		stat := stats[sample.operation]
		if stat == nil {
			stat = &workloadStats{Outcomes: make(map[string]int), outcomeTimes: make(map[string][]time.Duration)}
			stats[sample.operation] = stat
		}
		stat.Attempted++
		stat.Outcomes[sample.outcome]++
		stat.latencies = append(stat.latencies, sample.latency)
		stat.outcomeTimes[sample.outcome] = append(stat.outcomeTimes[sample.outcome], sample.latency)
		if sample.outcome == "ok" {
			stat.Successful++
			stat.Records += sample.records
			stat.ValueBytes += sample.bytes
		}
		if sample.receipt != "" {
			if stat.Receipts == nil {
				stat.Receipts = make(map[string]int)
			}
			stat.Receipts[sample.receipt]++
		}
	}
	for _, stat := range stats {
		stat.AttemptedPerSec = float64(stat.Attempted) / elapsed.Seconds()
		stat.SuccessPerSec = float64(stat.Successful) / elapsed.Seconds()
		stat.AllLatency = workloadQuantiles(stat.latencies)
		stat.OutcomeLatency = make(map[string]*workloadQuantile, len(stat.outcomeTimes))
		for outcome, times := range stat.outcomeTimes {
			if len(times) == stat.Attempted {
				stat.OutcomeLatency[outcome] = stat.AllLatency
			} else {
				stat.OutcomeLatency[outcome] = workloadQuantiles(times)
			}
		}
		stat.SuccessLatency = stat.OutcomeLatency["ok"]
		stat.latencies, stat.outcomeTimes = nil, nil
	}
	return stats
}

func workloadQuantiles(times []time.Duration) *workloadQuantile {
	if len(times) == 0 {
		return nil
	}
	slices.Sort(times)
	var totalNS float64
	for _, sample := range times {
		totalNS += float64(sample)
	}
	quantile := func(p int) float64 { return float64(times[(len(times)*p+999)/1000-1]) / float64(time.Millisecond) }
	return &workloadQuantile{
		P50:  quantile(500),
		P95:  quantile(950),
		P99:  quantile(990),
		P999: quantile(999),
		Max:  quantile(1000),
		Mean: totalNS / float64(len(times)) / float64(time.Millisecond),
	}
}

func runWorkload(t *testing.T, fixture *workloadFixture, profile workloadProfile, repeat int, duration, pause time.Duration, nonce [8]byte, window, offerRate int, readbacks *workloadReadbacks) {
	t.Helper()
	runWorkloadWithState(t, fixture, profile, nil, nil, repeat, duration, pause, nonce, window, offerRate, readbacks)
}

func runWorkloadWithCrud(t *testing.T, fixture *workloadFixture, profile workloadProfile, crudState *crudWindowState, repeat int, duration, pause time.Duration, nonce [8]byte, window, offerRate int, readbacks *workloadReadbacks) {
	t.Helper()
	runWorkloadWithState(t, fixture, profile, crudState, nil, repeat, duration, pause, nonce, window, offerRate, readbacks)
}

func runWorkloadWithState(t *testing.T, fixture *workloadFixture, profile workloadProfile, crudState *crudWindowState, scaleoutReceipts *scaleoutTracker, repeat int, duration, pause time.Duration, nonce [8]byte, window, offerRate int, readbacks *workloadReadbacks) {
	t.Helper()
	spaces := fixture.spaces
	started := time.Now()
	offeredUntil := started.Add(duration)
	meta := workloadTiming{Path: fixture.path, Clock: os.Getenv("HITCH_WORKLOAD_CLOCK"), Profile: profile.name, Repetition: repeat, Workers: profile.workers, BatchSize: profile.batch,
		CrossShardBatch: profile.crossShardBatch, UpdatesReadKeys: profile.updateReadKeys, Skewed: profile.hotShare() != 0, Mix: profile.mix, DurationMS: duration.Milliseconds(), QuietMS: pause.Milliseconds(),
		HotPercent: profile.hotShare(), FixedKeys: profile.fixedKeys, Payload: profile.payload,
		OfferRate: offerRate, StartedUnixMS: started.UnixMilli(), OfferedUntilUnixMS: offeredUntil.UnixMilli()}
	if profile.crud != nil {
		meta.Suite = "crud"
		if profile.matrix != nil {
			meta.Suite, meta.Matrix = "matrix", profile.matrix
			meta.Skewed = profile.matrix.Distribution == "hot" || profile.matrix.Distribution == "zipf"
		}
		meta.CrudCategory = profile.crud.category
		meta.CommitMode = profile.crud.commitMode
		meta.ScanLimit = profile.crud.scanLimit
	} else if profile.scaleout != nil {
		meta.Suite = "scaleout"
		meta.CommitMode = profile.scaleout.commitMode
		meta.ScanLimit = profile.scaleout.scanLimit
	}
	if profile.batch > 0 {
		meta.BatchValueBytes = workloadDocumentLen
		if profile.readKind == 's' {
			meta.BatchValueBytes = workloadSummaryLen
		}
	}
	workloadEvent(t, "HITCH_WORKLOAD_START", meta)
	ctx := t.Context()
	completed := make(chan workloadWorker, profile.workers)
	var jobs chan int64
	if offerRate > 0 {
		jobs = make(chan int64)
	}
	writeLimit := workloadWriteLimit
	if profile.crud != nil || profile.scaleout != nil {
		writeLimit = max(workloadWriteLimit, int(duration/time.Second)*8192)
	}
	// A paced worker may change between runs. Bind both the operation
	// and its data to the slot, including when counting unsent offers.
	seed := repeat
	if profile.matrix != nil {
		seed ^= int(profile.matrix.Seed)
	}
	var scheduled []time.Duration
	if jobs != nil && profile.matrix != nil {
		scheduled = make([]time.Duration, workloadOfferCount(int64(offerRate), duration))
	}
	fixture.observer.start()
	for id := range profile.workers {
		worker := workloadWorker{
			space: spaces[id%len(spaces)], rng: workloadSlotRNG(seed, int64(id)),
			nonce: nonce, window: window, id: id, slot: -1, crudState: crudState, scaleoutTracker: scaleoutReceipts,
		}
		go func() {
			invoke := func() {
				worker.invoke(ctx, profile)
				worker.attempt++
			}
			if jobs == nil {
				for worker.writes < writeLimit && time.Now().Before(offeredUntil) && ctx.Err() == nil {
					invoke()
				}
			} else {
				for slot := range jobs {
					if !time.Now().Before(offeredUntil) || ctx.Err() != nil {
						break
					}
					worker.slot, worker.rng = slot, workloadSlotRNG(seed, slot)
					invoke()
					if scheduled != nil {
						scheduled[slot] = time.Since(started) - workloadOfferOffset(int64(offerRate), slot)
					}
				}
			}
			completed <- worker
		}()
	}
	var offers workloadOffers
	if jobs != nil {
		offers = paceWorkload(ctx, started, duration, offerRate, jobs)
		close(jobs)
	}
	var operations, rpcs []workloadCall
	limited := 0
	for range profile.workers {
		worker := <-completed
		operations = append(operations, worker.operations...)
		rpcs = append(rpcs, worker.rpcs...)
		if jobs == nil && worker.writes == writeLimit {
			limited++
		}
	}
	ended := time.Now()
	elapsed := ended.Sub(started)
	sdkCalls := fixture.observer.stop()
	if jobs == nil {
		offers.scheduled = int64(len(operations))
	}
	skippedLate := offers.scheduled - int64(len(operations)) - offers.busy
	allLatencies := make([]time.Duration, 0, len(operations))
	successLatencies := make([]time.Duration, 0, len(operations))
	for _, sample := range operations {
		allLatencies = append(allLatencies, sample.latency)
		if sample.outcome == "ok" {
			successLatencies = append(successLatencies, sample.latency)
		}
	}
	result := workloadResult{workloadTiming: meta, EndedUnixMS: ended.UnixMilli(), ElapsedMS: float64(elapsed) / float64(time.Millisecond),
		LimitedWorkers: limited, Offered: offers.scheduled, Attempted: len(operations),
		AttemptedPerSec: float64(len(operations)) / duration.Seconds(),
		SkippedBusy:     offers.busy, SkippedLate: skippedLate,
		SuccessLatency: workloadQuantiles(successLatencies), AllLatency: workloadQuantiles(allLatencies),
		Operations: summarizeWorkload(operations, duration), RPC: summarizeWorkload(rpcs, duration),
		SDK:                 summarizeWorkload(sdkCalls, duration),
		RetryEventsObserved: workloadRetryEventsObserved(fixture.path, (*sdkkv.Coordinator)(nil))}
	if scheduled != nil {
		// Slots handed to at most one worker. Keep missed slots out of
		// quantiles and visible in skipped_busy / skipped_late.
		attempted := slices.DeleteFunc(scheduled, func(d time.Duration) bool { return d == 0 })
		if len(attempted) != len(operations) {
			t.Fatal("scheduled latency accounting mismatch")
		}
		result.ScheduledLatency = workloadQuantiles(attempted)
	}
	if profile.scaleout != nil {
		result.Slices = summarizeScaleoutSlices(operations, started, duration)
	}
	if jobs == nil {
		for _, stat := range result.Operations {
			stat.Offered = stat.Attempted
		}
	} else {
		for slot := range offers.scheduled {
			var op string
			if len(profile.mix) > 0 {
				op = workloadSelect(workloadSlotRNG(seed, slot).IntN(100), profile.mix)
			} else if profile.crud != nil {
				op = profile.crud.operation
			}
			if result.Operations[op] == nil {
				result.Operations[op] = &workloadStats{Outcomes: make(map[string]int)}
			}
			result.Operations[op].Offered++
		}
	}
	for _, stat := range result.Operations {
		stat.OfferedPerSec = float64(stat.Offered) / duration.Seconds()
		if stat.Attempted > stat.Offered {
			t.Errorf("attempted %d %v calls but only offered %d", stat.Attempted, stat.Outcomes, stat.Offered)
		}
	}
	workloadEvent(t, "HITCH_WORKLOAD_WINDOW", result)
	readbacks.record(meta, operations)
	for name, stat := range result.Operations {
		if stat.Outcomes[workloadBadFixture] > 0 {
			t.Errorf("%s returned %d fixture mismatches", name, stat.Outcomes[workloadBadFixture])
		}
	}
	if len(operations) == 0 {
		t.Error("the window submitted no operations")
	}
}

func workloadSlotRNG(repeat int, slot int64) *rand.Rand {
	return rand.New(rand.NewPCG(uint64(repeat), uint64(slot+1)))
}

func workloadEvent(t *testing.T, name string, payload any) {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("%s %s\n", name, body)
}
