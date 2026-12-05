package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	hitch "github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const diagProbeCount = 16

func TestQualificationCatalogTimestampDiagnosis(t *testing.T) {
	f := newQualificationCluster(t, "execute", false, "00000002,000000026d")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	f.ctx = ctx
	var ledger diagReceiptLedger
	f.observeRequest = func(r *http.Request) { ledger.observe(t, r) }
	pki := os.Getenv("HITCH_NATIVE_PKI_DIR")
	f.stores[1].cfg.SplitControllerTLS = identity.Files{CAFile: filepath.Join(pki, "ca.pem"),
		CertFile: filepath.Join(pki, "split-controller-1", "cert.pem"), KeyFile: filepath.Join(pki, "split-controller-1", "key.pem")}
	incarnation := make([]byte, 16)
	rand.Read(incarnation)
	for id := uint64(1); id <= 3; id++ {
		f.stores[id].cfg.Incarnation = incarnation
		f.start(id)
	}
	cat := periodicPlaceLeader(f, catalogGroupID, 3)
	routes := cat.node.catalog.Routes()
	if len(routes) != 3 {
		t.Fatalf("expected the target and two calibration ranges: %d", len(routes))
	}
	for i, peer := range []uint64{1, 2, 1} {
		periodicPlaceLeader(f, routes[i].Target.ShardId, peer)
	}
	actualIncarnation := routes[0].GetTarget().GetClusterIncarnation()
	f.start(4)
	f.topology(&cluster.SubmitTopologyChangeRequest{
		Id: qualificationChangeID(actualIncarnation, 4),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: f.stores[4].origin,
		}},
	})
	main, aux := periodicSDK(f, pki, func(e hitch.Event) {
		if e.Kind == hitch.EventCatalog && e.Operation == "allocate_timestamp" {
			ledger.recordEvent(e)
		}
	})
	seed := func(space *hitch.Keyspace, key, value []byte) *kv.Record {
		reply, err := space.Apply(ctx, &kv.ApplyRequest{Mutations: []*kv.Mutation{periodicMutation(key, value)}})
		r := reply.GetApplied().GetRevision()
		if err != nil || len(r) != 24 {
			ledger.reconcile(f, space, key, [][]byte{key}, value, err)
			t.Fatalf("seed %s: expected ACK: %v", key, err)
		}
		return &kv.Record{Key: key, Value: value, Revision: r}
	}
	left := seed(main, []byte("alpha"), bytes.Repeat([]byte{0x12}, 1024))
	right := seed(main, []byte("zulu"), bytes.Repeat([]byte{0x34}, 1024))
	readCal := seed(aux, []byte("b"), bytes.Repeat([]byte{0x56}, 1024))
	periodicGet(t, ctx, main, left)
	periodicGet(t, ctx, main, right)
	periodicGet(t, ctx, aux, readCal)
	warmKeys := [][]byte{[]byte("c-warm"), []byte("y-warm")}
	warmValue := []byte("diagnostic warmup")
	warmReply, warmErr := aux.Apply(ctx, &kv.ApplyRequest{Mutations: []*kv.Mutation{
		periodicMutation(warmKeys[0], warmValue), periodicMutation(warmKeys[1], warmValue),
	}})
	if warmErr != nil || len(warmReply.GetApplied().GetRevision()) != 24 {
		ledger.reconcile(f, aux, warmKeys[0], warmKeys, warmValue, warmErr)
		t.Fatalf("warmup: no exact 2PC ACK: %v", warmErr)
	}
	for _, key := range warmKeys {
		periodicGet(t, ctx, aux, &kv.Record{Key: key, Value: warmValue, Revision: warmReply.GetApplied().GetRevision()})
	}
	if cat.node.catalog.AutomaticPolicy() != nil {
		t.Fatal("unexpected active or staged operator policy")
	}
	t.Logf("runtime=%s/%s go=%s GOMAXPROCS=%d Catalog=Store3 target=Store1 primary=Store2 secondary=Store1",
		runtime.GOOS, runtime.GOARCH, runtime.Version(), runtime.GOMAXPROCS(0))
	periodicCatalog := cat.node.localReplica(catalogGroupID).raft
	catalogEpoch := periodicCatalog.OperationalState().Elections
	transport := f.writer.ClientTransport(identity.Store(cat.ID))
	defer transport.CloseIdleConnections()
	client := clusterv1connect.NewPlacementServiceClient(&http.Client{Transport: transport}, cat.origin)
	var lastTS uint64
	allocate := func(label string) (uint64, string) {
		hop, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		req := connect.NewRequest(&cluster.AllocateTimestampRequest{})
		req.Header().Set("X-Hitch-Diagnostic-Probe", label)
		out, err := client.AllocateTimestamp(hop, req)
		if err != nil {
			return 0, connect.CodeOf(err).String()
		}
		if got := out.Msg.GetTimestamp(); got > lastTS && bytes.Equal(out.Msg.GetClusterIncarnation(), actualIncarnation) {
			lastTS = got
			return got, "ok"
		}
		return 0, "invalid_ack"
	}
	if _, outcome := allocate("warmup"); outcome != "ok" {
		t.Fatalf("warmup: %s", outcome)
	}
	arms := []string{"idle", "load", "load", "idle"}
	switch os.Getenv("HITCH_CATALOG_DIAG_ORDER") {
	case "", "abba":
	case "ba":
		arms = []string{"load", "idle"}
	default:
		t.Fatal("unsupported diagnostic arm order")
	}
	for arm, mode := range arms {
		start := time.Now().Add(500 * time.Millisecond)
		end := start.Add(diagProbeCount * time.Second)
		var lanes sync.WaitGroup
		var got [4]int
		var writes []*kv.Record
		run := func(lane int, delay, spacing time.Duration, invoke func(int) error) {
			lanes.Go(func() {
				if err := periodicSlots(ctx, start.Add(delay), end, spacing, func(slot int) error {
					if err := invoke(slot); err != nil {
						return err
					}
					got[lane]++
					return nil
				}); err != nil {
					t.Errorf("arm %d lane %d: %v", arm, lane, err)
				}
			})
		}
		if mode == "load" {
			run(0, 25*time.Millisecond, 250*time.Millisecond, func(slot int) error {
				return periodicRead(ctx, main, []*kv.Record{left, right}[slot%2])
			})
			run(1, 125*time.Millisecond, 250*time.Millisecond, func(_ int) error {
				return periodicRead(ctx, aux, readCal)
			})
			run(2, 2500*time.Millisecond, 10*time.Second, func(slot int) error {
				value := fmt.Appendf(nil, "diagnostic write %d/%d", arm, slot)
				apply := func(keys ...[]byte) error {
					var mutations []*kv.Mutation
					for _, key := range keys {
						mutations = append(mutations, periodicMutation(key, value))
					}
					out, err := aux.Apply(ctx, &kv.ApplyRequest{Mutations: mutations})
					r := out.GetApplied().GetRevision()
					if err != nil || len(r) != 24 {
						ledger.reconcile(f, aux, keys[0], keys, value, err)
						return fmt.Errorf("no exact SDK ACK for %s: %v", keys[0], err)
					}
					for _, key := range keys {
						writes = append(writes, &kv.Record{Key: key, Value: value, Revision: r})
					}
					return nil
				}
				if err := apply(fmt.Appendf(nil, "c-diag-%d-%d", arm, slot), fmt.Appendf(nil, "y-diag-%d-%d", arm, slot)); err != nil {
					return err
				}
				if err := apply(fmt.Appendf(nil, "f-diag-%d-%d", arm, slot)); err != nil {
					return err
				}
				scan, err := aux.Scan(ctx, &kv.ScanRequest{Range: &kv.KeyRange{Start: []byte("b"), End: []byte("ba")}, Limit: 1})
				if err != nil || len(scan.GetRecords()) != 1 || !proto.Equal(scan.GetRecords()[0], readCal) {
					return fmt.Errorf("calibration Scan did not read the exact row: %v", err)
				}
				return nil
			})
		}
		baseline := diagSnapshot(f)
		var samples []diagProbe
		run(3, 190*time.Millisecond, time.Second, func(slot int) error {
			id := fmt.Sprintf("%d/%d", arm, slot)
			pre := diagSnapshot(f)
			begin := time.Now()
			ts, outcome := allocate(id)
			ended := time.Now()
			post := diagSnapshot(f)
			samples = append(samples, diagProbe{ID: id, Arm: arm, Mode: mode, Slot: slot, OfferedNS: start.Add(190*time.Millisecond + time.Duration(slot)*time.Second).UnixNano(),
				StartNS: begin.UnixNano(), EndNS: ended.UnixNano(), ElapsedNS: ended.Sub(begin).Nanoseconds(), TS: ts, Outcome: outcome, Pre: pre, Post: post})
			return nil
		})
		lanes.Wait()
		time.Sleep(max(0, time.Until(end)))
		f.wait("Catalog durable apply on each voter through end of arm", func() bool {
			target := periodicCatalog.Applied()
			for _, p := range f.stores[1:4] {
				r := p.node.localReplica(catalogGroupID)
				if r == nil || r.raft.Applied() < target {
					return false
				}
			}
			return true
		})
		drained := diagSnapshot(f)
		for _, s := range samples {
			diagLog(t, "probe", s)
		}
		diagLog(t, "arm", struct {
			Arm, Offered, Writes int
			Mode                 string
			Attempts             [4]int
			Start, End           int64
			Pre, Post            []diagStoreMetrics
		}{arm, diagProbeCount, len(writes), mode, got, start.UnixNano(), end.UnixNano(), baseline, drained})
		for _, r := range writes {
			periodicGet(t, ctx, aux, r)
		}
		if !periodicCatalog.IsLeader() || periodicCatalog.OperationalState().Elections != catalogEpoch {
			t.Fatalf("Catalog term/leader differed between measured arms (arm %d)", arm)
		}
	}
	f.wait("both calibration shards drain all intents", func() bool {
		for _, p := range f.stores[1:4] {
			for _, route := range routes[1:] {
				if r := p.node.localReplica(route.Target.ShardId); r == nil || r.shardState.AppliedIntents() != 0 {
					return false
				}
			}
		}
		return true
	})
	diagLog(t, "sdk_timestamp", ledger.events)
}

type diagProbe struct {
	ID                                   string
	Arm, Slot                            int
	Mode                                 string
	OfferedNS, StartNS, EndNS, ElapsedNS int64
	TS                                   uint64
	Outcome                              string
	Pre, Post                            []diagStoreMetrics
}

type diagPoint struct {
	Count uint64
	NS    int64
}

type diagStoreMetrics struct {
	Store, Leader, Commit, Applied, Elections uint64
	MeasuredNS                                int64
	Catalog                                   map[string]diagPoint
}

func diagSnapshot(f *qualificationCluster) []diagStoreMetrics {
	out := make([]diagStoreMetrics, 0, 3)
	for _, peer := range f.stores[1:4] {
		stamp := time.Now().UnixNano()
		s := peer.node.localReplica(catalogGroupID).raft.OperationalState()
		group := make(map[string]diagPoint)
		for i, p := range periodicCatalogProposals(peer) {
			group["raft/"+raftProposalPhases[i]] = diagPoint{p.count, int64(p.seconds * float64(time.Second))}
		}
		for l, m := range peer.node.tarpMetrics.Snapshot().Series {
			if l.Group == "catalog" {
				group["tarp/"+l.Database+"/"+l.Phase+"/"+l.Path+"/"+l.Outcome] = diagPoint{m.Count, int64(m.TotalNanoseconds)}
			}
		}
		out = append(out, diagStoreMetrics{peer.ID, s.Leader, s.Committed, s.Applied, s.Elections, stamp, group})
	}
	return out
}

func diagLog(t *testing.T, kind string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("DIAG %s %s", kind, raw)
}

type diagReceiptLedger struct {
	mu     sync.Mutex
	refs   []*cluster.TxnRef
	events []diagSDKTimestamp
}

type diagSDKTimestamp struct {
	EndNS, ElapsedNS int64
	Outcome          string
}

func (l *diagReceiptLedger) recordEvent(e hitch.Event) {
	l.mu.Lock()
	l.events = append(l.events, diagSDKTimestamp{time.Now().UnixNano(), e.Duration.Nanoseconds(), e.Outcome})
	l.mu.Unlock()
}

func (l *diagReceiptLedger) observe(t *testing.T, r *http.Request) {
	type txnRequest interface {
		proto.Message
		GetTransaction() *cluster.TxnRef
	}
	var req txnRequest
	switch r.URL.Path {
	case clusterv1connect.TransactionServicePrewriteProcedure:
		req = &cluster.PrewriteRequest{}
	case clusterv1connect.StoreKVServiceApplyProcedure:
		req = &cluster.ApplyRequest{}
	default:
		return
	}
	body, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(body))
	if err != nil || r.Header.Get("Content-Type") != "application/proto" || r.Header.Get("Content-Encoding") != "" || proto.Unmarshal(body, req) != nil {
		t.Errorf("receipt tap could not decode %s", r.URL.Path)
		return
	}
	if ref := req.GetTransaction(); ref != nil {
		l.mu.Lock()
		l.refs = append(l.refs, ref)
		l.mu.Unlock()
	}
}

func (l *diagReceiptLedger) reconcile(f *qualificationCluster, space *hitch.Keyspace, key []byte, keys [][]byte, value []byte, cause error) {
	l.reconcileSince(f, space, key, keys, value, cause, 0)
}

func (l *diagReceiptLedger) mark() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.refs)
}

func (l *diagReceiptLedger) reconcileSince(f *qualificationCluster, space *hitch.Keyspace, key []byte, keys [][]byte, value []byte, cause error, mark int) {
	l.mu.Lock()
	refs := slices.Clone(l.refs[mark:])
	l.mu.Unlock()
	ctx, cancel := context.WithTimeout(f.ctx, 3*time.Second)
	defer cancel()
	seen := make(map[uint64]bool)
	for _, ref := range refs {
		if !bytes.Equal(ref.PrimaryKey, key) || seen[ref.StartTs] {
			continue
		}
		seen[ref.StartTs] = true
		for _, peer := range f.stores[1:4] {
			target := peer.node.catalog.Lookup(mvcc.PhysicalPosition(ref.KeyspaceId, key)).GetTarget()
			if target == nil {
				continue
			}
			replica := peer.node.localReplica(target.ShardId)
			if replica == nil {
				continue
			}
			decision, err := replica.shardState.TerminalPrimary(ctx, target, ref)
			if err != nil || decision == nil {
				continue
			}
			if decision.GetRolledBack() != nil {
				f.t.Logf("original durable receipt key=%s start_ts=%d replica=%d result=rolled_back; SDK=%v", key, ref.StartTs, peer.ID, cause)
				break
			}
			stamp := decision.GetCommitted().GetCommitTs()
			revision := binary.BigEndian.AppendUint64(bytes.Clone(ref.ClusterIncarnation), stamp)
			var errRead error
			for _, k := range keys {
				if errRead = periodicRead(ctx, space, &kv.Record{Key: k, Value: value, Revision: revision}); errRead != nil {
					break
				}
			}
			f.t.Logf("original durable receipt key=%s start_ts=%d replica=%d result=committed commit_ts=%d exact_readback_error=%v; SDK=%v",
				key, ref.StartTs, peer.ID, stamp, errRead, cause)
			break
		}
	}
	f.t.Logf("SDK no ACK key=%s original_start_timestamps=%v; if no durable result above keep unknown: %v", key, seen, cause)
}
