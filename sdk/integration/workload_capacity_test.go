package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"google.golang.org/protobuf/proto"
)

func capacityProfiles() []workloadProfile {
	puts := []workloadShare{{workloadPut, 100}}
	return []workloadProfile{
		{name: "update-uniform", workers: 8, mix: puts},
		{name: "update-skew", workers: 8, hotPercent: 90, mix: puts},
		{name: "overwrite-fixed", workers: 8, fixedKeys: 8, payload: 64 << 10, mix: puts},
		{name: "ordered-queue", workers: 8, mix: []workloadShare{{workloadQueue, 100}}},
		{name: "scan-under-write", workers: 8, mix: []workloadShare{{workloadPut, 75}, {workloadRangeScan, 25}}},
		{name: "held-out-mix", workers: 8, hotPercent: 65, payload: 8 << 10,
			mix: []workloadShare{{workloadPut, 60}, {workloadRangeScan, 25}, {workloadReserve2PC, 15}}},
	}
}

func capacityDocument(profile workloadProfile, tenant, document int) []byte {
	if profile.fixedKeys > 0 {
		return workloadDocumentKey(tenant%profile.fixedKeys, 'o', 0)
	}
	return workloadDocumentKey(tenant, 'h', document)
}

func seedCapacity(t *testing.T, space kvKeyspace, profiles []workloadProfile) {
	t.Helper()
	done := make(map[string]bool)
	for _, profile := range profiles {
		if profile.crud != nil || profile.scaleout != nil || done[profile.name] || (profile.payload == 0 && profile.name != "ordered-queue") {
			continue
		}
		done[profile.name] = true
		for tenant := range workloadTenants {
			documents := workloadTenantDocs
			if profile.fixedKeys > 0 {
				if tenant >= profile.fixedKeys {
					break
				}
				documents = 1
			}
			for start := 0; start < documents; start += 24 {
				request := new(kv.ApplyRequest)
				for document := start; document < min(start+24, documents); document++ {
					key := queueJobKey(tenant, uint64(document))
					value := []byte("ready")
					if profile.payload != 0 {
						key = capacityDocument(profile, tenant, document)
						value = workloadValue(rand.New(rand.NewPCG(uint64(tenant+1), uint64(document+1))), profile.payload)
					}
					request.Mutations = append(request.Mutations, baselinePut(key, value))
				}
				result, err := space.Apply(t.Context(), request)
				if err != nil || result.GetApplied() == nil {
					t.Fatalf("seed %s: %v, %v", profile.name, result, err)
				}
			}
		}
	}
}

func queueJobKey(tenant int, sequence uint64) []byte {
	return binary.BigEndian.AppendUint64(workloadPrefix(tenant, 'q'), sequence)
}

func (w *workloadWorker) claim(ctx context.Context, tenant int) workloadCall {
	prefix := workloadPrefix(tenant, 'q')
	begin := time.Now()
	page, err := w.space.Scan(ctx, &kv.ScanRequest{Limit: 1, Range: &kv.KeyRange{
		Start: prefix, End: workloadPrefix(tenant, 'r'),
	}})
	outcome := w.noteRPC("Scan", begin, err)
	if err != nil {
		return workloadCall{outcome: outcome}
	}
	if len(page.GetRecords()) != 1 {
		return workloadCall{outcome: workloadBadFixture}
	}
	job := page.Records[0]
	if !bytes.HasPrefix(job.Key, prefix) || len(job.Key) != len(prefix)+8 || len(job.Revision) == 0 {
		return workloadCall{outcome: workloadBadFixture}
	}
	serial := uint64(w.slot)
	if w.slot < 0 {
		serial = uint64(w.id)<<32 | uint64(w.attempt)
	}
	sequence := uint64(w.window+1)<<48 | serial
	receipt := binary.BigEndian.AppendUint64(append(workloadPrefix(tenant, 'l'), w.nonce[:]...), sequence)
	next := queueJobKey(tenant, sequence)
	return w.applyMeasured(ctx, &kv.ApplyRequest{
		Checks: []*kv.Check{{Key: job.Key, Condition: &kv.Check_Revision{Revision: job.Revision}}, {
			Key: receipt, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
		}},
		Mutations: []*kv.Mutation{
			{Key: job.Key, Operation: &kv.Mutation_Delete{Delete: &kv.Delete{}}},
			baselinePut(next, job.Value), baselinePut(receipt, job.Key),
		},
	}, receipt, job.Key, len(job.Key)+len(job.Value))
}

func (w *workloadWorker) scanDocuments(ctx context.Context, profile workloadProfile, tenant, document int) workloadCall {
	width := workloadDocumentLen
	key := func(document int) []byte { return workloadDocumentKey(tenant, 'd', document) }
	if profile.payload != 0 {
		width = profile.payload
		key = func(document int) []byte { return capacityDocument(profile, tenant, document) }
	}
	count := workloadPageSize * workloadPages
	first := document % (workloadTenantDocs - count + 1)
	request := &kv.ScanRequest{Limit: workloadPageSize, Range: &kv.KeyRange{Start: key(first), End: key(first + count)}}
	for page := range workloadPages {
		begin := time.Now()
		result, err := w.space.Scan(ctx, request)
		outcome := w.noteRPC("Scan", begin, err)
		if err != nil {
			return workloadCall{outcome: outcome}
		}
		if len(result.GetRecords()) != workloadPageSize || (len(result.GetNextPageToken()) != 0) != (page+1 < workloadPages) {
			return workloadCall{outcome: workloadBadFixture}
		}
		for i, record := range result.Records {
			if !bytes.Equal(record.Key, key(first+page*workloadPageSize+i)) || len(record.Value) != width {
				return workloadCall{outcome: workloadBadFixture}
			}
		}
		request.PageToken = result.NextPageToken
	}
	return workloadCall{outcome: "ok", records: count, bytes: count * width}
}

type workloadReceipt struct {
	Key   []byte `json:"receipt"`
	value []byte
}

func (r workloadReceipt) observe(reply *kv.GetResponse, err error) string {
	record := reply.GetRecord()
	switch {
	case err != nil:
		return "unavailable"
	case record == nil:
		return "absent_at_lookup"
	case !bytes.Equal(record.Key, r.Key) || !bytes.Equal(record.Value, r.value) || len(record.Revision) == 0:
		return "mismatch"
	default:
		return "confirmed"
	}
}

type workloadReadback struct {
	workloadReceipt
	Profile     string `json:"profile"`
	Repetition  int    `json:"repetition"`
	Operation   string `json:"operation"`
	Observation string `json:"observation"`
	Revision    []byte `json:"revision,omitempty"`
	RPCOutcome  string `json:"rpc_outcome,omitempty"`
}

func (r *workloadReadback) lookup(ctx context.Context, space kvKeyspace) {
	reply, err := space.Get(ctx, &kv.GetRequest{Key: r.Key})
	r.Observation = r.observe(reply, err)
	if err != nil {
		r.RPCOutcome = baselineOutcome(err)
	}
	if r.Observation == "confirmed" {
		r.Revision = reply.GetRecord().Revision
	}
}

type workloadReadbacks struct {
	pending []workloadReadback
	skipped int
}

func (r *workloadReadbacks) record(window workloadTiming, samples []workloadCall) {
	for _, sample := range samples {
		if sample.readback == nil {
			continue
		}
		if len(r.pending) >= 128 {
			r.skipped++
			continue
		}
		r.pending = append(r.pending, workloadReadback{
			workloadReceipt: *sample.readback, Profile: window.Profile, Repetition: window.Repetition, Operation: sample.operation,
		})
	}
}

func (r *workloadReadbacks) verify(t *testing.T, space kvKeyspace) {
	t.Helper()
	if len(r.pending) == 0 {
		return
	}
	// A receipt read may trigger recovery. Run these reads after the last quiet
	// interval and tell the collector where passive intent-drain evidence ends.
	workloadEvent(t, "HITCH_WORKLOAD_READBACK_START", map[string]int64{
		"started_unix_ms": time.Now().UnixMilli(), "skipped": int64(r.skipped),
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for i := range r.pending {
		entry := &r.pending[i]
		if ctx.Err() != nil {
			entry.Observation = "budget_exhausted"
		} else {
			call, stop := context.WithTimeout(ctx, 2*time.Second)
			entry.lookup(call, space)
			stop()
		}
		workloadEvent(t, "HITCH_WORKLOAD_RECEIPT", entry)
		if entry.Observation == "mismatch" {
			t.Errorf("%s returned a mismatched receipt in post-window verification", entry.Operation)
		}
	}
}

func TestWorkloadReceiptReadbackUsesFreshDeadline(t *testing.T) {
	receipt := []byte("reservation-receipt")
	value := []byte("reservation")
	space := &workloadReceiptTestSpace{record: &kv.Record{Key: receipt, Value: value, Revision: []byte("committed")}}
	worker := workloadWorker{space: space}
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	sample := worker.applyMeasured(expired, new(kv.ApplyRequest), receipt, value, len(value))
	if sample.outcome != "unknown_commit" || sample.receipt != "unavailable" || sample.readback == nil {
		t.Fatalf("the lost response was not retained for verification: %+v", sample)
	}
	sample.operation = workloadReserve2PC
	var pending workloadReadbacks
	pending.record(workloadTiming{Profile: "held-out-mix", Repetition: 2}, []workloadCall{sample})
	if len(pending.pending) != 1 {
		t.Fatal("expected a single pending receipt")
	}
	entry := &pending.pending[0]
	entry.lookup(t.Context(), space)
	stats := summarizeWorkload([]workloadCall{sample}, time.Second)[sample.operation]
	if entry.Observation != "confirmed" || !bytes.Equal(entry.Revision, []byte("committed")) ||
		!bytes.Equal(space.lastKey, receipt) || space.applies != 1 ||
		stats.Successful != 0 || stats.Outcomes["unknown_commit"] != 1 || stats.Receipts["unavailable"] != 1 {
		t.Fatalf("readback changed the original attempt or failed to confirm its exact receipt: %+v", entry)
	}
	space.record = nil
	absent := workloadReadback{workloadReceipt: *sample.readback}
	absent.lookup(t.Context(), space)
	if absent.Observation != "absent_at_lookup" || len(absent.Revision) != 0 {
		t.Fatalf("an absent receipt was reported as settled: %+v", absent)
	}
}

type workloadReceiptTestSpace struct {
	kvKeyspace
	record  *kv.Record
	lastKey []byte
	applies int
}

func (s *workloadReceiptTestSpace) Apply(context.Context, *kv.ApplyRequest) (*kv.ApplyResponse, error) {
	s.applies++
	return nil, sdk.ErrUnknownCommit
}

func (s *workloadReceiptTestSpace) Get(ctx context.Context, request *kv.GetRequest) (*kv.GetResponse, error) {
	s.lastKey = request.Key
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &kv.GetResponse{Record: s.record}, nil
}

type workloadObserver struct {
	mu      sync.Mutex
	active  bool
	samples []workloadCall
}

func (o *workloadObserver) record(event sdk.Event) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.active {
		o.samples = append(o.samples, workloadCall{
			operation: string(event.Kind) + "/" + event.Operation, outcome: event.Outcome, latency: event.Duration,
		})
	}
}

func (o *workloadObserver) start() {
	o.mu.Lock()
	o.active = true
	o.mu.Unlock()
}

func (o *workloadObserver) stop() []workloadCall {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.active = false
	values := o.samples
	o.samples = nil
	return values
}

type workloadSession func() (kvKeyspace, func(), error)

type workloadFixture struct {
	newDirect workloadSession
	path      string
	origins   []string
	spaces    []kvKeyspace
	probes    []clusterv1connect.PlacementServiceClient
	metrics   *http.Client
	observer  workloadObserver
}

func newWorkloadFixture(t *testing.T, dir string) *workloadFixture {
	t.Helper()
	path := os.Getenv("HITCH_WORKLOAD_PATH")
	if path == "" {
		path = "gateway"
	}
	stores := os.Getenv("HITCH_WORKLOAD_STORE_ORIGINS")
	if stores == "" {
		stores = "https://localhost:18441,https://localhost:18442,https://localhost:18443"
	}
	f := &workloadFixture{path: path, origins: strings.Split(stores, ",")}
	if len(f.origins) != 3 {
		t.Fatal("HITCH_WORKLOAD_STORE_ORIGINS requires three Catalog origins in Store ID order")
	}
	roots := loadRoots(t, dir)
	admin := newFixtureTransport(roots, loadCertificate(t, filepath.Join(dir, "operator")))
	t.Cleanup(admin.CloseIdleConnections)
	f.metrics = &http.Client{Transport: admin, Timeout: 2 * time.Second}
	for _, origin := range f.origins {
		f.probes = append(f.probes, clusterv1connect.NewPlacementServiceClient(&http.Client{Transport: admin}, origin))
	}
	switch path {
	case "direct":
		seeds := make([]sdk.SeedStore, 0, len(f.origins))
		for i, origin := range f.origins {
			seeds = append(seeds, sdk.SeedStore{StoreID: uint64(i + 1), Origin: origin})
		}
		cfg := sdk.DirectConfig{SeedStores: seeds, Credentials: sdk.Credentials{
			Certificate: loadCertificate(t, filepath.Join(dir, "coordinator")), RootCAs: roots,
		}, Observe: f.observer.record}
		f.newDirect = func() (kvKeyspace, func(), error) {
			client, err := sdk.NewDirectClient(cfg)
			if err != nil {
				return nil, nil, err
			}
			space, err := client.Keyspace(sdk.DefaultKeyspace)
			if err != nil {
				client.Close()
				return nil, nil, err
			}
			return space, client.Close, nil
		}
		space, closeSession, err := f.newDirect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeSession)
		f.spaces = []kvKeyspace{space}
	case "gateway":
		values := os.Getenv("HITCH_WORKLOAD_GATEWAY_ORIGINS")
		if values == "" {
			values = "https://localhost:18451,https://localhost:18452"
		}
		gateways := strings.Split(values, ",")
		cert := loadCertificate(t, filepath.Join(dir, "client"))
		for i := range gateways {
			order := append(append([]string(nil), gateways[i:]...), gateways[:i]...)
			f.spaces = append(f.spaces, keyspace(t, newGatewayClient(t, roots, cert, order...), sdk.DefaultKeyspace))
		}
	default:
		t.Fatalf("HITCH_WORKLOAD_PATH must be direct or gateway; got %q", path)
	}
	return f
}

type workloadLayout struct {
	Catalog              uint64                `json:"catalog_store"`
	Routes               []*cluster.ShardRoute `json:"routes"`
	DataShardsBalanced   bool                  `json:"data_shards_balanced"`
	JointLeadersBalanced bool                  `json:"joint_leaders_balanced"`
}

func (l *workloadLayout) populateBalance() {
	l.DataShardsBalanced = false
	l.JointLeadersBalanced = false
	if l.Catalog == 0 || len(l.Routes) == 0 {
		return
	}
	voterSet := map[uint64]bool{l.Catalog: true}
	dataByStore := make(map[uint64]int)
	totalByStore := map[uint64]int{l.Catalog: 1}
	for _, route := range l.Routes {
		leadID := route.GetLeaderReplicaId()
		if leadID == 0 {
			return
		}
		var leadStore uint64
		for _, replica := range route.GetReplicas() {
			storeID := replica.GetStore().GetStoreId()
			if !replica.GetLearner() && storeID != 0 {
				voterSet[storeID] = true
			}
			if replica.GetReplicaId() == leadID {
				leadStore = storeID
			}
		}
		if leadStore == 0 {
			return
		}
		dataByStore[leadStore]++
		totalByStore[leadStore]++
	}
	numStores := len(voterSet)
	if numStores == 0 {
		return
	}
	numData := len(l.Routes)
	numTotal := numData + 1
	minData, maxData := numData, 0
	minTotal, maxTotal := numTotal, 0
	for storeID := range voterSet {
		d := dataByStore[storeID]
		tot := totalByStore[storeID]
		minData = min(minData, d)
		maxData = max(maxData, d)
		minTotal = min(minTotal, tot)
		maxTotal = max(maxTotal, tot)
	}
	l.DataShardsBalanced = minData >= numData/numStores && maxData <= (numData+numStores-1)/numStores
	l.JointLeadersBalanced = l.DataShardsBalanced &&
		minTotal >= numTotal/numStores && maxTotal <= (numTotal+numStores-1)/numStores
}

func (l workloadLayout) equal(other workloadLayout) bool {
	if l.Catalog != other.Catalog || len(l.Routes) != len(other.Routes) ||
		l.DataShardsBalanced != other.DataShardsBalanced ||
		l.JointLeadersBalanced != other.JointLeadersBalanced {
		return false
	}
	for i, route := range l.Routes {
		if !proto.Equal(route, other.Routes[i]) {
			return false
		}
	}
	return true
}

func (f *workloadFixture) layout(t *testing.T) workloadLayout {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	layout := workloadLayout{}
	for position, key := range []byte{0x24, 0xa4} {
		physical := physicalKeyFor(sdk.DefaultKeyspace, []byte{key})
		for ctx.Err() == nil {
			for i, client := range f.probes {
				hop, stop := context.WithTimeout(ctx, 600*time.Millisecond)
				reply, err := client.LookupShard(hop, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: physical}))
				stop()
				if err != nil {
					continue
				}
				route := reply.Msg.GetRoute()
				if route.GetTarget().GetShardId() == 0 {
					continue
				}
				catalog := uint64(i + 1)
				if layout.Catalog != 0 && layout.Catalog != catalog {
					t.Fatal("Catalog changed leaders while sampling the layout")
				}
				layout.Catalog = catalog
				layout.Routes = append(layout.Routes, route)
				break
			}
			if len(layout.Routes) > position {
				break
			}
			workloadQuiet(ctx, 50*time.Millisecond)
		}
	}
	if len(layout.Routes) != 2 || layout.Routes[0].Target.ShardId == layout.Routes[1].Target.ShardId {
		t.Fatalf("capacity fixture requires separately placed lower and upper workload keys: %+v", layout)
	}
	layout.populateBalance()
	return layout
}

func TestWorkloadLayoutWithoutLeaderHint(t *testing.T) {
	lower := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 1}, LeaderReplicaId: 1,
	}
	upper := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 2},
		Replicas: []*cluster.ShardReplica{
			{ReplicaId: 4, Store: &cluster.StoreEndpoint{StoreId: 4, Origin: "https://store-4:8443"}},
		},
	}
	server := httptest.NewServer(connect.NewUnaryHandler(clusterv1connect.PlacementServiceLookupShardProcedure,
		func(_ context.Context, req *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
			switch string(req.Msg.GetPhysicalKey()) {
			case "default\x00\x24":
				return connect.NewResponse(&cluster.LookupShardResponse{Route: lower}), nil
			case "default\x00\xa4":
				return connect.NewResponse(&cluster.LookupShardResponse{Route: upper}), nil
			default:
				t.Errorf("unexpected lookup key: %x", req.Msg.GetPhysicalKey())
				return connect.NewResponse(&cluster.LookupShardResponse{}), nil
			}
		}))
	defer server.Close()
	f := workloadFixture{probes: []clusterv1connect.PlacementServiceClient{
		clusterv1connect.NewPlacementServiceClient(server.Client(), server.URL),
	}}
	want := workloadLayout{Catalog: 1, Routes: []*cluster.ShardRoute{lower, upper}}
	if got := f.layout(t); !got.equal(want) {
		t.Fatalf("layout = %+v, want %+v", got, want)
	}
}
