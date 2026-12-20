package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"regexp"
	"testing"
	"time"

	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

// matrixSpec is echoed in every window. Records counts keys per data shard,
// independently of the number of keys in a transaction. ScanPercent is the
// part of ReadPercent assigned to scans (both are percentages of all calls).
type matrixSpec struct {
	Name         string `json:"name"`
	Seed         int64  `json:"seed"`
	Workers      int    `json:"workers"`
	Keys         int    `json:"keys"`
	Shards       int    `json:"shards"`
	Groups       int    `json:"groups,omitempty"`
	Cold         bool   `json:"cold,omitempty"`
	KeyBytes     int    `json:"key_bytes"`
	ValueBytes   int    `json:"value_bytes"`
	Distribution string `json:"distribution"`
	Mutation     string `json:"mutation"`
	DeleteState  string `json:"delete_state,omitempty"`
	ReadPercent  int    `json:"read_percent"`
	ScanPercent  int    `json:"scan_percent"`
	OfferRate    int    `json:"offer_rate"`
	Records      int    `json:"records"`

	namespace uint16
}

var matrixName = regexp.MustCompile(`^matrix-[a-z0-9][a-z0-9-]{0,62}$`)

func matrixProfiles(raw string) ([]workloadProfile, error) {
	var specs []matrixSpec
	if !json.Valid([]byte(raw)) {
		return nil, fmt.Errorf("HITCH_WORKLOAD_MATRIX requires a JSON array")
	}
	d := json.NewDecoder(bytes.NewBufferString(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&specs); err != nil {
		return nil, err
	}
	if len(specs) == 0 || len(specs) > 256 {
		return nil, fmt.Errorf("expected 1..256 matrix profiles")
	}
	seen := make(map[string]bool)
	var profiles []workloadProfile
	for i := range specs {
		m := &specs[i]
		if !matrixName.MatchString(m.Name) || seen[m.Name] {
			return nil, fmt.Errorf("invalid or duplicate matrix profile %q", m.Name)
		}
		seen[m.Name] = true
		if err := m.validate(); err != nil {
			return nil, fmt.Errorf("%s: %w", m.Name, err)
		}
		if m.groupCount() != specs[0].groupCount() {
			return nil, fmt.Errorf("all profiles must use the same matrix group count")
		}
		m.namespace = uint16(i + 1)
		mode := "1pc"
		if m.Shards > 1 {
			mode = "2pc"
		}
		p := workloadProfile{
			name: m.Name, matrix: m, workers: m.Workers, payload: m.ValueBytes, offerRate: m.OfferRate,
			crud: &crudProfileSpec{category: "matrix", commitMode: mode, prepare: m.prepare},
		}
		if m.Distribution == "hot" {
			p.hotPercent = 90
			p.fixedKeys = 1
		}
		if m.ReadPercent > m.ScanPercent {
			p.mix = append(p.mix, workloadShare{"matrix_get", m.ReadPercent - m.ScanPercent})
		}
		if m.ScanPercent > 0 {
			p.mix = append(p.mix, workloadShare{"matrix_scan", m.ScanPercent})
			p.crud.scanLimit = min(16, m.Records, (2<<20)/(m.KeyBytes+m.ValueBytes+128))
		}
		if m.ReadPercent < 100 {
			p.mix = append(p.mix, workloadShare{"matrix_" + m.Mutation + "_" + mode, 100 - m.ReadPercent})
		}
		profiles = append(profiles, p)
	}
	return profiles, nil
}

func bindMatrixSessions(profiles []workloadProfile, fixture *workloadFixture) error {
	for i, p := range profiles {
		if !p.matrix.Cold {
			continue
		}
		if fixture.path != "direct" || fixture.newDirect == nil {
			return fmt.Errorf("%s: cold sessions require a direct SDK fixture", p.name)
		}
		profiles[i].coldSession = fixture.newDirect
	}
	return nil
}

func (m *matrixSpec) validate() error {
	if m.Seed < 0 || m.Workers < 1 || m.Workers > 256 || m.OfferRate < 0 || m.OfferRate > 200000 ||
		m.ScanPercent < 0 || m.ScanPercent > m.ReadPercent || m.ReadPercent > 100 {
		return fmt.Errorf("invalid seed, worker count, read mix or offer rate")
	}
	switch m.groupCount() {
	case 2, 4, 8:
	default:
		return fmt.Errorf("matrix requires 2, 4 or 8 data groups")
	}
	if m.Shards < 1 || m.Shards > m.groupCount() || m.Keys < m.Shards || m.Keys > 128 || m.Records < m.Keys || m.Records > 1_000_000 {
		return fmt.Errorf("invalid shard, key or record count")
	}
	if m.KeyBytes < 8 || m.KeyBytes > 16<<10 || m.ValueBytes < 0 || m.ValueBytes > 512<<10 ||
		(m.KeyBytes+m.ValueBytes+128)*m.Keys+m.KeyBytes > 4_000_000 ||
		int64(m.groupCount())*int64(m.KeyBytes+m.ValueBytes)*int64(m.Records) > 256<<20 {
		return fmt.Errorf("invalid key, value, request or seed size")
	}
	switch m.Distribution {
	case "uniform", "hot", "zipf", "sequential":
	default:
		return fmt.Errorf("unknown distribution %q", m.Distribution)
	}
	if m.DeleteState != "" && ((m.DeleteState != "present" && m.DeleteState != "absent") ||
		m.Mutation != "delete" || m.Keys != 1 || m.Distribution != "sequential" ||
		m.ReadPercent != 0 || m.OfferRate == 0) {
		return fmt.Errorf("delete_state requires present or absent and a paced sequential single-key Delete-only workload")
	}
	switch m.Mutation {
	case "put", "delete":
	case "checked", "reject", "cas":
		if m.Keys > 127 {
			return fmt.Errorf("check plus mutations exceeds operation limit")
		}
	case "mixed":
		if m.Keys < 2 {
			return fmt.Errorf("a mixed transaction needs at least two mutations")
		}
	default:
		return fmt.Errorf("unknown mutation %q", m.Mutation)
	}
	return nil
}

// The group count describes the cluster, while Shards counts participants
// per transaction. A two-phase transaction can involve more than two groups.
func (m *matrixSpec) groupCount() int {
	if m.Groups == 0 {
		return 2
	}
	return m.Groups
}

func (m *matrixSpec) band(shard int) byte {
	if m.groupCount() == 2 {
		return crudShardByte(shard)
	}
	// Place each band at the midpoint of an equal-width logical range.
	return byte((2*shard + 1) * 128 / m.groupCount())
}

// Validate the complete matrix key bands before any mutation. A matching
// route count alone cannot detect a misplaced split inside a profile's data.
func (m *matrixSpec) checkLayout(layout workloadLayout) error {
	if len(layout.Routes) != m.groupCount() {
		return fmt.Errorf("matrix requires %d distinct data groups, found %d", m.groupCount(), len(layout.Routes))
	}
	seen := make(map[uint64]bool)
	for shard, route := range layout.Routes {
		id := route.GetTarget().GetShardId()
		bounds := route.GetRange()
		first := physicalKeyFor(sdk.DefaultKeyspace, []byte{m.band(shard)})
		end := physicalKeyFor(sdk.DefaultKeyspace, []byte{m.band(shard) + 1})
		if id == 0 || seen[id] || bounds == nil || bytes.Compare(bounds.Start, first) > 0 ||
			(len(bounds.End) > 0 && bytes.Compare(end, bounds.End) > 0) {
			return fmt.Errorf("matrix band %02x requires a distinct, unsplit route, got shard %d", m.band(shard), id)
		}
		seen[id] = true
	}
	return nil
}

func (m *matrixSpec) key(shard, index int) []byte {
	key := make([]byte, m.KeyBytes)
	key[0], key[1] = m.band(shard), 'm'
	binary.BigEndian.PutUint16(key[2:], m.namespace)
	binary.BigEndian.PutUint32(key[4:], uint32(index))
	return key
}

// Every window, including repeats of destructive workloads, gets a new seed.
func (m *matrixSpec) prepare(t *testing.T, space kvKeyspace, duration time.Duration, rate int, _ [8]byte, _ int) *crudWindowState {
	t.Helper()
	if m.DeleteState != "" {
		if err := m.checkDeleteSchedule(duration, rate); err != nil {
			t.Fatal(err)
		}
	}
	batchSize := min(64, (1<<20)/(m.KeyBytes+m.ValueBytes+128))
	for shard := range m.groupCount() {
		rng := rand.New(rand.NewPCG(uint64(m.Seed), uint64(shard)))
		var batches []*kv.ApplyRequest
		for start := 0; start < m.Records; start += batchSize {
			req := new(kv.ApplyRequest)
			for index := start; index < min(start+batchSize, m.Records); index++ {
				req.Mutations = append(req.Mutations, baselinePut(m.key(shard, index), workloadValue(rng, m.ValueBytes)))
			}
			batches = append(batches, req)
			if len(batches) == crudSeedConcurrency || start+batchSize >= m.Records {
				applyCrudSeedBatches(t, space, batches)
				batches = nil
			}
		}
	}
	if m.DeleteState != "" {
		m.prepareDeletes(t, space, int(workloadOfferCount(int64(rate), duration)), batchSize)
	}
	return &crudWindowState{}
}

// A slot determines the key, independent of worker order or missed offers.
// Wraparound would turn a later present-key Delete into a possible no-op.
func (m *matrixSpec) checkDeleteSchedule(duration time.Duration, rate int) error {
	offers := workloadOfferCount(int64(rate), duration)
	if rate != m.OfferRate || offers < 1 || offers > int64(m.groupCount()*m.Records) {
		return fmt.Errorf("delete_state requires 1..%d offers at the planned rate", m.groupCount()*m.Records)
	}
	return nil
}

// Apply does not report whether a Delete found a record. Establish and check
// each scheduled key's state before the timed window, without adding checks
// or reads to the measured request.
func (m *matrixSpec) prepareDeletes(t *testing.T, space kvKeyspace, offers, batchSize int) {
	t.Helper()
	for slot := 0; slot < offers; {
		shard, index := m.sequentialTarget(slot)
		count := min(offers-slot, m.Records-index, batchSize)
		keys := make([][]byte, count)
		for i := range keys {
			keys[i] = m.key(shard, index+i)
		}
		if m.DeleteState == "absent" {
			req := &kv.ApplyRequest{}
			for _, key := range keys {
				req.Mutations = append(req.Mutations, crudDeleteMutation(key))
			}
			applyCrudSeedBatches(t, space, []*kv.ApplyRequest{req})
		}
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		resp, err := space.BatchGet(ctx, &kv.BatchGetRequest{Keys: keys})
		cancel()
		if err != nil || len(resp.GetResults()) != count {
			t.Fatalf("verify Delete fixture at slot %d: %d of %d results, err=%v", slot, len(resp.GetResults()), count, err)
		}
		for i, result := range resp.Results {
			rec := result.GetRecord()
			if result == nil || (m.DeleteState == "present" && !m.validRecord(rec, keys[i])) ||
				(m.DeleteState == "absent" && rec != nil) {
				t.Fatalf("expected %s Delete key at slot %d", m.DeleteState, slot+i)
			}
		}
		slot += count
	}
}

func (m *matrixSpec) sequentialTarget(seq int) (int, int) {
	return (seq / m.Records) % m.groupCount(), seq % m.Records
}

// Uniform and skewed traffic use a common population across workers. No lane
// reservation masks conflicts. A paced sequence depends only on the offer
// slot, never on which worker received it.
func (m *matrixSpec) target(w *workloadWorker) (shard, index int) {
	switch m.Distribution {
	case "hot":
		if w.rng.IntN(100) < 90 {
			return 0, 0
		}
	case "zipf":
		z := rand.NewZipf(w.rng, 1.2, 1, uint64(m.Records-1))
		return w.rng.IntN(m.groupCount()), int(z.Uint64())
	case "sequential":
		seq := int(w.slot)
		if seq < 0 {
			seq = w.attempt*m.Workers + w.id
		}
		return m.sequentialTarget(seq)
	}
	return w.rng.IntN(m.groupCount()), w.rng.IntN(m.Records)
}

func (w *workloadWorker) invokeMatrix(ctx context.Context, p workloadProfile) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	m := p.matrix
	op := workloadSelect(w.rng.IntN(100), p.mix)
	shard, index := m.target(w)
	var call workloadCall
	if !m.Cold {
		call = w.matrixCall(ctx, p, op, shard, index)
	} else if p.coldSession == nil {
		call.outcome = workloadBadFixture
	} else {
		// One fresh client per logical operation, including CAS Get+Apply.
		// Charge client creation, transport/mTLS and draining Close to this
		// call. Never retain clients for t.Cleanup across a whole window.
		space, closeSession, err := p.coldSession()
		if err != nil {
			call.outcome = workloadBadFixture
		} else {
			shared := w.space
			w.space = space
			call = w.matrixCall(ctx, p, op, shard, index)
			closeSession()
			w.space = shared
		}
	}
	call.operation, call.latency = op, time.Since(started)
	w.operations = append(w.operations, call)
}

func (w *workloadWorker) matrixCall(ctx context.Context, p workloadProfile, op string, shard, index int) workloadCall {
	m := p.matrix
	var call workloadCall
	switch op {
	case "matrix_get":
		rec, outcome := w.matrixGet(ctx, m, m.key(shard, index))
		call.outcome = outcome
		if rec != nil && outcome == "ok" {
			call.records, call.bytes = 1, len(rec.GetValue())
		}
	case "matrix_scan":
		call = w.matrixScan(ctx, m, shard, index, p.crud.scanLimit)
	default:
		w.writes++
		call = w.matrixApply(ctx, m, shard, index)
	}
	return call
}

func (m *matrixSpec) permitsAbsent() bool { return m.Mutation == "delete" || m.Mutation == "mixed" }

func (m *matrixSpec) validRecord(rec *kv.Record, key []byte) bool {
	return bytes.Equal(rec.GetKey(), key) && len(rec.GetValue()) == m.ValueBytes && len(rec.GetRevision()) > 0
}

func (w *workloadWorker) matrixGet(ctx context.Context, m *matrixSpec, key []byte) (*kv.Record, string) {
	start := time.Now()
	resp, err := w.space.Get(ctx, &kv.GetRequest{Key: key})
	outcome := w.noteRPC("Get", start, err)
	if err != nil {
		return nil, outcome
	}
	rec := resp.GetRecord()
	if resp == nil || !(rec == nil && m.permitsAbsent()) && !m.validRecord(rec, key) {
		return nil, workloadBadFixture
	}
	return rec, outcome
}

func (w *workloadWorker) matrixScan(ctx context.Context, m *matrixSpec, shard, index, limit int) workloadCall {
	end := min(index+limit, m.Records)
	bounds := &kv.KeyRange{Start: m.key(shard, index), End: m.key(shard, end)}
	start := time.Now()
	resp, err := w.space.Scan(ctx, &kv.ScanRequest{Range: bounds, Limit: uint32(limit)})
	outcome := w.noteRPC("Scan", start, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	records := resp.GetRecords()
	if resp == nil || len(resp.GetNextPageToken()) != 0 || len(records) > end-index || !m.permitsAbsent() && len(records) != end-index {
		return workloadCall{outcome: workloadBadFixture}
	}
	for _, rec := range records {
		key := rec.GetKey()
		if len(key) != m.KeyBytes {
			return workloadCall{outcome: workloadBadFixture}
		}
		i := int(binary.BigEndian.Uint32(key[4:]))
		if i < index || i >= end || !m.validRecord(rec, m.key(shard, i)) {
			return workloadCall{outcome: workloadBadFixture}
		}
		index = i + 1
	}
	return workloadCall{outcome: "ok", records: len(records), bytes: len(records) * m.ValueBytes}
}

func (w *workloadWorker) matrixApply(ctx context.Context, m *matrixSpec, shard, index int) workloadCall {
	req := new(kv.ApplyRequest)
	puts := 0
	for i := range m.Keys {
		key := m.key((shard+i%m.Shards)%m.groupCount(), (index+i/m.Shards)%m.Records)
		if m.Mutation == "delete" || (m.Mutation == "mixed" && i%2 == 1) {
			req.Mutations = append(req.Mutations, crudDeleteMutation(key))
		} else {
			req.Mutations = append(req.Mutations, baselinePut(key, workloadValue(w.rng, m.ValueBytes)))
			puts++
		}
	}
	key := req.Mutations[0].GetKey()
	switch m.Mutation {
	case "checked", "reject":
		existence := kv.Existence_EXISTENCE_PRESENT
		if m.Mutation == "reject" {
			existence = kv.Existence_EXISTENCE_ABSENT
		}
		req.Checks = []*kv.Check{{Key: key, Condition: &kv.Check_Existence{Existence: existence}}}
	case "cas":
		rec, outcome := w.matrixGet(ctx, m, key)
		if outcome != "ok" {
			return workloadCall{outcome: outcome}
		}
		req.Checks = []*kv.Check{{Key: key, Condition: &kv.Check_Revision{Revision: rec.GetRevision()}}}
	}
	start := time.Now()
	resp, err := w.space.Apply(ctx, req)
	outcome := w.noteRPC("Apply", start, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	if failed := resp.GetConditionFailed(); failed != nil && failed.GetCheckIndex() == 0 && (m.Mutation == "reject" || m.Mutation == "cas") {
		return workloadCall{outcome: "condition_failed"}
	}
	applied := resp.GetApplied()
	if applied == nil || m.Mutation == "reject" || (len(applied.GetRevision()) > 0) != (puts > 0) {
		return workloadCall{outcome: workloadBadFixture}
	}
	return workloadCall{outcome: "ok", records: m.Keys, bytes: puts * m.ValueBytes}
}
