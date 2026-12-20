//go:build ignore

// Workspace Tier 1 suite (imports sibling sdk module): cd store && go test -tags=tier1 ./internal/node/*.go

package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"go.etcd.io/raft/v3"
	"google.golang.org/protobuf/proto"
)

const tier1Splits = "default:64,default:68,default:6c"

var tier1Leaders = [...]uint64{3, 1, 2, 3, 1}
var tier1Prefixes = [...]string{"a", "d", "h", "l"}

type tier1Options struct {
	WAL, Terminal, Batch, Cache bool
	Parallel, Window            int
	Shipping                    bool
}

var tier1Core = tier1Options{WAL: true, Terminal: true, Batch: true, Cache: true, Parallel: 4}

type tier1Profile struct {
	Name                                   string
	Writers, Readers, CohortReaders, Slots int
	Period, ReadEvery                      time.Duration
	OnePhase, Skew                         bool
}

var tier1Profiles = []tier1Profile{
	{Name: "cross", Writers: 4, Slots: 6, Period: 850 * time.Millisecond},
	{Name: "multi_intent", Writers: 6, CohortReaders: 4, Slots: 6, Period: 1100 * time.Millisecond},
	{Name: "skew_holdout", Writers: 2, Readers: 3, Slots: 12, Period: 900 * time.Millisecond, ReadEvery: 180 * time.Millisecond, Skew: true},
	{Name: "one_phase", Writers: 3, Slots: 8, Period: 700 * time.Millisecond, OnePhase: true},
	{Name: "pure_read", Readers: 3, Slots: 12, Period: 240 * time.Millisecond, ReadEvery: 240 * time.Millisecond},
}

const (
	tier1WarmSlots    = 2
	tier1CohortShards = 2
)

func tier1Must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type tier1Frame struct {
	Store, Group, Leader, Term, Applied, Commit uint64
}

func tier1State(f *qualificationCluster) ([]tier1Frame, error) {
	frames := make([]tier1Frame, 0, 15)
	for _, p := range f.stores[1:4] {
		for i := range tier1Leaders {
			group := uint64(i + 1)
			g := p.node.localReplica(group).raft
			ctx, cancel := context.WithTimeout(f.ctx, 400*time.Millisecond)
			status, err := g.Status(ctx)
			cancel()
			if err != nil {
				return nil, err
			}
			frames = append(frames, tier1Frame{p.ID, group, status.Lead, status.GetTerm(), g.Applied(), status.GetCommit()})
		}
	}
	return frames, nil
}

func tier1SameTerm(before, after []tier1Frame) bool {
	if len(before) != 15 || len(after) != len(before) {
		return false
	}
	for i, a := range before {
		b := after[i]
		if a.Store != b.Store || a.Group != b.Group || a.Term != b.Term ||
			a.Leader != tier1Leaders[a.Group-1] || b.Leader != a.Leader {
			return false
		}
	}
	return true
}

func tier1Align(f *qualificationCluster) error {
	for i, target := range tier1Leaders {
		group := uint64(i + 1)
		for attempt := 0; attempt < 7; attempt++ {
			ctx, cancel := context.WithTimeout(f.ctx, 1400*time.Millisecond)
			var moved bool
			for ctx.Err() == nil {
				seen := true
				for _, p := range f.stores[1:4] {
					g := p.node.localReplica(group).raft
					seen = seen && g.Leader() == target && g.Applied() > 0
				}
				if seen {
					moved = true
					break
				}
				for _, p := range f.stores[1:4] {
					g := p.node.localReplica(group).raft
					if p.ID == target || !g.IsLeader() {
						continue
					}
					st, err := g.Status(ctx)
					if err != nil {
						break
					}
					progress, ok := st.Progress[target]
					if st.RaftState == raft.StateLeader && st.LeadTransferee == 0 &&
						ok && !progress.IsLearner && progress.Match >= st.GetCommit() &&
						f.stores[target].node.localReplica(group).raft.Applied() >= st.GetCommit() {
						if err := g.TransferLeader(ctx, target); err != nil {
							if !errors.Is(err, consensus.ErrNotLeader) && ctx.Err() == nil {
								cancel()
								return err
							}
						}
					}
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			cancel()
			if moved {
				break
			}
			if attempt == 6 {
				return fmt.Errorf("could not converge group %d on voter %d after guarded retries", group, target)
			}
		}
	}
	return nil
}

type tier1Event struct {
	Store, Group, Index          uint64
	Job, Count                   int
	Kind, Stage, Outcome, Source string
	EndNS, DurationNS            int64
	First, Upper                 uint64
}

type tier1Trace struct {
	zero time.Time
	open atomic.Bool
	mu   sync.Mutex
	rows []tier1Event
}

func (r *tier1Trace) ns() int64 { return time.Since(r.zero).Nanoseconds() }

func (r *tier1Trace) record(e tier1Event) {
	if r == nil || !r.open.Load() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.open.Load() {
		r.rows = append(r.rows, e)
	}
}

func tier1Error(err error) string {
	if err == nil {
		return "ok"
	}
	return connect.CodeOf(err).String()
}

func (r *tier1Trace) hooks(store uint64) *appliedTrialConfig {
	return &appliedTrialConfig{
		observeApplied: func(group, index uint64, command, result []byte) {
			if group == 0 || group > uint64(len(tier1Leaders)) || store != tier1Leaders[group-1] || !r.open.Load() {
				return
			}
			var stage string
			var start, commit uint64
			var outcome string
			count := 1
			if group == catalogGroupID {
				if len(command) != 0 {
					switch command[0] {
					case catalog.AllocateCommand:
						stage = "allocate"
					case catalog.ReserveTimestampsCommand:
						stage = "reserve"
					}
				}
			} else {
				var err error
				stage, count, err = mvcc.TrialAppliedCommand(command)
				if err != nil {
					r.record(tier1Event{Store: store, Group: group, Index: index, Kind: "invalid_applied", Outcome: err.Error(), EndNS: r.ns()})
				}
				if stage != "" {
					if err := mvcc.CheckOutcome(result); err != nil {
						outcome = err.Error()
					} else if stage == "finish_primary" {
						start, commit, err = mvcc.TrialPrimaryDecision(command, result)
						if err != nil {
							r.record(tier1Event{Store: store, Group: group, Index: index, Kind: "invalid_applied", Outcome: err.Error(), EndNS: r.ns()})
						}
					}
				}
			}
			if stage != "" {
				r.record(tier1Event{Store: store, Group: group, Index: index, Kind: "applied", Stage: stage, Outcome: outcome,
					Count: count, EndNS: r.ns(), First: start, Upper: commit})
			}
		},
		observeTimestamp: func(e timestampTrialEvent) {
			r.record(tier1Event{Store: store, Group: catalogGroupID, Kind: "timestamp", Stage: e.Operation, Count: int(e.Count),
				Outcome: tier1Error(e.Err), EndNS: e.End.Sub(r.zero).Nanoseconds(),
				DurationNS: e.End.Sub(e.Start).Nanoseconds(), First: e.First, Upper: e.Upper})
		},
		observeRecovery: func(e recoveryTrialEvent) {
			var first uint64
			if e.Txn != nil {
				first = e.Txn.StartTs
			}
			r.record(tier1Event{Store: store, Kind: "recovery", Stage: e.Operation, Count: e.Count, First: first,
				Outcome: tier1Error(e.Err), Source: e.Source, EndNS: e.End.Sub(r.zero).Nanoseconds(), DurationNS: e.End.Sub(e.Start).Nanoseconds()})
		},
		observeTerminalRead: func(e terminalReadTrialEvent) {
			r.record(tier1Event{Store: store, Group: e.Group, Kind: e.Stage, Stage: e.Operation, Count: e.Count,
				Outcome: tier1Error(e.Err), Source: e.Source, EndNS: e.End.Sub(r.zero).Nanoseconds(), DurationNS: e.End.Sub(e.Start).Nanoseconds()})
		},
	}
}

func tier1Start(t *testing.T, opt tier1Options, restore string, trace *tier1Trace) *qualificationCluster {
	return tier1StartWith(t, opt, restore, trace, nil)
}

func tier1StartWith(t *testing.T, opt tier1Options, restore string, trace *tier1Trace, fault func(uint64, http.Handler) http.Handler) *qualificationCluster {
	t.Helper()
	splits := tier1Splits
	if restore != "" {
		splits = ""
	}
	f := newQualificationClusterFromDefaults(t, "off", splits, 4)
	for _, p := range f.stores[1:4] {
		if !opt.Shipping {
			p.cfg.ReclaimTransactions = false
			p.cfg.SharedStoreJournal, p.cfg.ResolveTerminalIntentsOnRead = opt.WAL, opt.Terminal
			p.cfg.BatchTerminalResolution, p.cfg.CatalogTimestampWindow = opt.Batch, opt.Window
		} else if !p.cfg.ReclaimTransactions || p.cfg.CheckBeforePropose {
			t.Fatalf("unexpected Store defaults: reclaim=%t precheck=%t", p.cfg.ReclaimTransactions, p.cfg.CheckBeforePropose)
		}
		p.cfg.RestoreBackupDir = restore
		var hooks *appliedTrialConfig
		var wrap func(http.Handler) http.Handler
		if trace != nil {
			hooks = trace.hooks(p.ID)
			wrap = func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.ProtoMajor != 2 || r.TLS == nil || r.TLS.NegotiatedProtocol != "h2" {
						http.Error(w, "Tier 1 fixture requires authenticated HTTP/2", http.StatusBadRequest)
						return
					}
					if !trace.open.Load() {
						next.ServeHTTP(w, r)
						return
					}
					begin := trace.ns()
					caller, err := identity.Peer(r.TLS)
					source := string(caller.Role)
					if err != nil {
						source = "invalid"
					}
					defer func() {
						end := trace.ns()
						trace.record(tier1Event{Store: p.ID, Kind: "http2", Stage: r.URL.Path, Source: source,
							EndNS: end, DurationNS: end - begin})
					}()
					next.ServeHTTP(w, r)
				})
			}
		}
		if fault != nil {
			measured := wrap
			wrap = func(next http.Handler) http.Handler {
				if measured != nil {
					next = measured(next)
				}
				return fault(p.ID, next)
			}
		}
		f.startWith(p.ID, hooks, wrap)
	}
	return f
}

func tier1Client(f *qualificationCluster, opt tier1Options, observe func(sdk.Event)) *sdk.Keyspace {
	t := f.t
	t.Helper()
	dir := os.Getenv("HITCH_NATIVE_PKI_DIR")
	files := filepath.Join(dir, "coordinator")
	cert, err := tls.LoadX509KeyPair(filepath.Join(files, "cert.pem"), filepath.Join(files, "key.pem"))
	tier1Must(t, err)
	root, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	tier1Must(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(root) {
		t.Fatal("Tier 1 fixture CA missing")
	}
	cfg := sdk.DirectConfig{SeedStores: []sdk.SeedStore{
		{StoreID: 1, Origin: f.stores[1].origin}, {StoreID: 2, Origin: f.stores[2].origin}, {StoreID: 3, Origin: f.stores[3].origin},
	}, Credentials: sdk.Credentials{Certificate: cert, RootCAs: roots}, Observe: observe}
	if !opt.Shipping {
		cfg.DisableCachedPrimaryFinishRoute = !opt.Cache
		cfg.ParallelSecondaryPrewriteLimit = max(opt.Parallel, 1)
	}
	client, err := sdk.NewDirectClient(cfg)
	tier1Must(t, err)
	t.Cleanup(client.Close)
	space, err := client.Keyspace("default")
	tier1Must(t, err)
	for _, prefix := range tier1Prefixes {
		_, err := space.Get(f.ctx, &pb.GetRequest{Key: []byte(prefix + "/warm")})
		if err != nil {
			t.Fatalf("warm fixture route %q: %v", prefix, err)
		}
	}
	return space
}

type tier1Scrape struct {
	Store          uint64
	StartNS, EndNS int64
	Protocol, Body string
}

func tier1Scrapes(f *qualificationCluster, trace *tier1Trace) []tier1Scrape {
	f.t.Helper()
	var rows []tier1Scrape
	for _, p := range f.stores[1:4] {
		begin := trace.ns()
		req, err := http.NewRequestWithContext(f.ctx, http.MethodGet, p.origin+"/metrics", nil)
		tier1Must(f.t, err)
		reply, err := f.client(p, f.operator).Do(req)
		tier1Must(f.t, err)
		raw, err := io.ReadAll(io.LimitReader(reply.Body, (2<<20)+1))
		tier1Must(f.t, errors.Join(err, reply.Body.Close()))
		if reply.StatusCode != http.StatusOK || reply.ProtoMajor != 2 || reply.TLS == nil ||
			reply.TLS.NegotiatedProtocol != "h2" || len(raw) > 2<<20 ||
			!bytes.Contains(raw, []byte("hitch_store_raft_ready_persist_duration_seconds")) {
			f.t.Fatalf("invalid Store %d metrics response: %s, %s, %d bytes", p.ID, reply.Status, reply.Proto, len(raw))
		}
		rows = append(rows, tier1Scrape{p.ID, begin, trace.ns(), reply.Proto, string(raw)})
	}
	return rows
}

type tier1Job struct {
	ID, Slot, Worker                                 int
	ScheduledNS, OfferNS, StartNS, ApplyEndNS, EndNS int64
	Kind, Outcome                                    string
	Keys                                             [][]byte
	Value, Revision                                  []byte
	Error                                            string `json:",omitempty"`
	Reads                                            []tier1Read
	Completed                                        chan struct{} `json:"-"`
}

type tier1Read struct {
	Wave            int
	Operation       string
	StartNS, EndNS  int64
	Count, Expected int
	Exact           bool
	Error           string `json:",omitempty"`
}

func tier1Apply(ctx context.Context, space *sdk.Keyspace, job *tier1Job) {
	request := &pb.ApplyRequest{}
	for _, key := range job.Keys {
		request.Checks = append(request.Checks, &pb.Check{Key: key, Condition: &pb.Check_Existence{Existence: pb.Existence_EXISTENCE_ABSENT}})
		request.Mutations = append(request.Mutations, &pb.Mutation{Key: key, Operation: &pb.Mutation_PutValue{PutValue: job.Value}})
	}
	reply, err := space.Apply(ctx, request)
	switch {
	case errors.Is(err, sdk.ErrUnknownCommit):
		job.Outcome = "unknown"
	case errors.Is(err, sdk.ErrTransactionConflict):
		job.Outcome = "conflict"
	case errors.Is(err, context.DeadlineExceeded) || connect.CodeOf(err) == connect.CodeDeadlineExceeded:
		job.Outcome = "timeout"
	case err != nil:
		job.Outcome = "error"
	case reply.GetConditionFailed() != nil:
		job.Outcome = "condition"
	case len(reply.GetApplied().GetRevision()) == 24:
		job.Outcome, job.Revision = "ack", reply.GetApplied().GetRevision()
	default:
		job.Outcome = "invalid_reply"
	}
	if err != nil {
		job.Error = err.Error()
	}
}

func tier1ReadWave(ctx context.Context, space *sdk.Keyspace, want []*pb.Record, low, high []byte, wave int, r *tier1Trace) []tier1Read {
	var rows []tier1Read
	key := want[0].Key
	do := func(operation string, expected []*pb.Record, call func() ([]*pb.Record, error)) {
		start := r.ns()
		got, err := call()
		event := tier1Read{Wave: wave, Operation: operation, StartNS: start, EndNS: r.ns(), Count: len(got),
			Expected: len(expected), Exact: err == nil && slices.EqualFunc(got, expected, func(a, b *pb.Record) bool {
				return proto.Equal(a, b)
			})}
		if err != nil {
			event.Error = err.Error()
		}
		rows = append(rows, event)
	}
	do("batch_get", want, func() ([]*pb.Record, error) {
		keys := make([][]byte, len(want))
		for i, record := range want {
			keys[i] = record.Key
		}
		reply, err := space.BatchGet(ctx, &pb.BatchGetRequest{Keys: keys})
		var result []*pb.Record
		for _, row := range reply.GetResults() {
			result = append(result, row.GetRecord())
		}
		return result, err
	})
	do("scan", want, func() ([]*pb.Record, error) {
		reply, err := space.Scan(ctx, &pb.ScanRequest{Range: &pb.KeyRange{Start: low, End: high}, Limit: 16})
		if err == nil && len(reply.GetNextPageToken()) != 0 {
			err = errors.New("fixture range unexpectedly paginated")
		}
		return reply.GetRecords(), err
	})
	do("get", want[:1], func() ([]*pb.Record, error) {
		reply, err := space.Get(ctx, &pb.GetRequest{Key: key})
		return []*pb.Record{reply.GetRecord()}, err
	})
	return rows
}

type tier1Cut struct {
	Store, Group, Index, Term uint64
	Voters                    []uint64
}

type tier1Trial struct {
	Contrast, Arm, Rejected                     string
	Sequence, Attempt                           int
	Profile                                     tier1Profile
	Options                                     tier1Options
	OfferNS, ForegroundEndNS, SettledNS         int64
	WarmJobs, Jobs                              []tier1Job
	Events                                      []tier1Event
	Before, After, Settled                      []tier1Frame
	BeforeScrapes, AfterScrapes, SettledScrapes []tier1Scrape
	RecoveryBefore, RecoveryAfter               [3]uint64
	Cuts                                        []tier1Cut
	BackupSHA                                   string
	BackupClock, PostRestoreTimestamp           uint64
	Restored, OriginalRecords                   int
	Passed                                      bool
}

func tier1Readback(f *qualificationCluster, space *sdk.Keyspace, expected map[string]*pb.Record) int {
	f.t.Helper()
	var token, last []byte
	count := 0
	for range 20 {
		page, err := space.Scan(f.ctx, &pb.ScanRequest{Limit: 19, PageToken: token})
		tier1Must(f.t, err)
		for _, got := range page.GetRecords() {
			if bytes.Compare(last, got.Key) >= 0 || !proto.Equal(got, expected[string(got.Key)]) {
				f.t.Fatalf("ordered readback differs at key %q", got.Key)
			}
			last, count = got.Key, count+1
		}
		token = page.GetNextPageToken()
		if len(token) == 0 && count == len(expected) {
			return count
		}
		if len(token) == 0 {
			break
		}
	}
	f.t.Fatalf("ordered readback saw %d of %d records", count, len(expected))
	return 0
}

func tier1CutAndRestore(f *qualificationCluster, row *tier1Trial, expected map[string]*pb.Record) {
	t := f.t
	t.Helper()
	const cutID = "tier1-causal-integration"
	incarnation := bytes.Clone(f.stores[1].node.cfg.Incarnation)
	seeds := make(map[uint64]string, 3)
	for id := uint64(1); id <= 3; id++ {
		seeds[id] = f.stores[id].origin
	}
	destination := filepath.Join(t.TempDir(), "online-cut")
	cut, err := backup.CaptureOnline(f.ctx, backup.OnlineConfig{
		Seeds:       seeds,
		Incarnation: incarnation,
		Credentials: f.operator,
		Destination: destination,
		CutID:       cutID,
	})
	tier1Must(t, err)
	row.BackupSHA, row.BackupClock = fmt.Sprintf("%x", cut.LogicalHash), cut.Timestamp
	var total uint64
	for _, shard := range cut.Shards {
		total += shard.Records
	}
	if total != uint64(len(expected)) {
		t.Fatalf("backup record population mismatch: %d != %d", total, len(expected))
	}

	// CaptureOnline requests pin release before returning. A Store may
	// still have a ReconcileStore call in flight with its previous hold. Let
	// every voter complete two fresh polls before recording the exact cut.
	catalogLeader := f.stores[tier1Leaders[0]].node
	pollBoundary := time.Now()
	for poll := 1; poll <= 2; poll++ {
		f.wait(fmt.Sprintf("post-backup Store reconciliation poll %d", poll), func() bool {
			catalogLeader.storeContactsMu.RLock()
			defer catalogLeader.storeContactsMu.RUnlock()
			for _, p := range f.stores[1:4] {
				if !catalogLeader.storeContacts[p.ID].After(pollBoundary) {
					return false
				}
			}
			return true
		})
		pollBoundary = time.Now()
	}
	f.wait("all Store backup holds durably released", func() bool {
		if catalogLeader.catalog.MinActiveBackupTs(0) != 0 {
			return false
		}
		for _, p := range f.stores[1:4] {
			if p.node.appliedBackupHoldTs.Load() != 0 || catalogLeader.catalog.AppliedBackupHoldChanged(p.ID, 0) {
				return false
			}
		}
		return true
	})

	var indexes [5]uint64
	for i, store := range tier1Leaders {
		group := uint64(i + 1)
		tier1Must(t, f.stores[store].node.localReplica(group).raft.QuorumReadBarrier(f.ctx))
	}
	f.wait("all 15 durable cuts aligned", func() bool {
		for i, store := range tier1Leaders {
			group := uint64(i + 1)
			index := f.stores[store].node.localReplica(group).raft.Applied()
			for _, p := range f.stores[1:4] {
				g := p.node.localReplica(group).raft
				if g.Applied() != index || g.Leader() != store {
					return false
				}
			}
			indexes[i] = index
		}
		return true
	})
	var dirs []string
	// Cut peer traffic before stopping any voter so the surviving pair
	// cannot elect a leader and append a new entry during shutdown.
	for _, p := range f.stores[1:4] {
		p.pauseRaft.Store(true)
	}
	for _, p := range f.stores[1:4] {
		dirs = append(dirs, p.cfg.DataDir)
		tier1Must(t, p.http.Shutdown(f.ctx))
		p.node.cancel()
	}
	for _, p := range f.stores[1:4] {
		p.node.worker.Wait()
		f.stop(p)
	}
	var terms [5]uint64
	for j, dir := range dirs {
		for i, index := range indexes {
			group, store := uint64(i+1), uint64(j+1)
			cutPos, err := consensus.InspectCut(f.ctx, filepath.Join(dir, fmt.Sprintf("raft-%d", group)), store)
			tier1Must(t, err)
			if j == 0 {
				terms[i] = cutPos.Term
			}
			if cutPos.Index != index || cutPos.Term != terms[i] || !slices.Equal(cutPos.Conf.GetVoters(), []uint64{1, 2, 3}) {
				t.Fatalf("stopped cut Store %d group %d differs: %+v; want index %d term %d voters [1 2 3]",
					store, group, cutPos, index, terms[i])
			}
			row.Cuts = append(row.Cuts, tier1Cut{store, group, cutPos.Index, cutPos.Term, cutPos.Conf.GetVoters()})
		}
	}
	restored := tier1Start(t, row.Options, destination, nil)
	leader := restored.leader(catalogGroupID)
	next := leader.node.cfg.Incarnation
	if bytes.Equal(next, incarnation) || len(next) != 16 {
		t.Fatal("backup did not restore into a fresh incarnation")
	}
	for _, p := range restored.stores[1:4] {
		if !bytes.Equal(p.node.cfg.Incarnation, next) {
			t.Fatal("fresh voters disagree on incarnation")
		}
	}
	// Catalog leadership alone does not make all restored shards readable.
	for i := range tier1Leaders {
		group := uint64(i + 1)
		if err := restored.leader(group).node.localReplica(group).raft.QuorumReadBarrier(restored.ctx); err != nil {
			t.Fatalf("restored group %d read barrier: %v", group, err)
		}
	}
	client := clusterv1connect.NewPlacementServiceClient(restored.client(leader, restored.writer), leader.origin)
	post, err := client.AllocateTimestamp(restored.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	tier1Must(t, err)
	row.PostRestoreTimestamp = post.Msg.FirstTimestamp
	if row.PostRestoreTimestamp <= row.BackupClock {
		t.Fatal("restored allocator is behind stopped backup clock")
	}
	rebound := make(map[string]*pb.Record, len(expected))
	for key, record := range expected {
		want := proto.CloneOf(record)
		ts := binary.BigEndian.Uint64(record.Revision[16:])
		if ts > row.BackupClock {
			t.Fatal("backup clock predates an acknowledged revision")
		}
		want.Revision = mvcc.Revision(next, ts)
		rebound[key] = want
	}
	row.OriginalRecords, row.Restored = len(expected), tier1Readback(restored, tier1Client(restored, row.Options, nil), rebound)
}

type tier1Offer struct {
	job    *tier1Job
	offset time.Duration
}

func tier1ScheduledWork(f *qualificationCluster, p tier1Profile, firstSlot, slots int, seed []*pb.Record,
	spaces []*sdk.Keyspace, active []atomic.Int64, trace *tier1Trace,
) (jobs []tier1Job, start, end int64) {
	activeShards := tier1Prefixes[:3]
	rounds := 0
	if p.Readers != 0 {
		rounds = int(p.Period / p.ReadEvery)
	}
	jobsPerSlot := p.Writers + p.CohortReaders + p.Readers*rounds
	jobs = make([]tier1Job, slots*jobsPerSlot)
	var offers []tier1Offer
	for slot := range slots {
		slotNumber := firstSlot + slot
		group := jobs[slot*jobsPerSlot : (slot+1)*jobsPerSlot]
		for i := range group {
			group[i] = tier1Job{ID: slotNumber*jobsPerSlot + i + 1, Slot: slotNumber}
		}
		due := time.Duration(slot) * p.Period
		for worker := range p.Writers {
			job := &group[worker]
			job.Worker, job.Kind, job.Completed = worker, "cross", make(chan struct{})
			prefixes, length := activeShards, 16
			if p.OnePhase {
				job.Kind, prefixes = "one_phase", activeShards[worker:worker+1]
			} else if p.Skew {
				prefixes, length = []string{"d", "d", "d", "h"}, 1024
			}
			job.Value = bytes.Repeat([]byte{byte('a' + job.ID%26)}, length)
			for j, prefix := range prefixes {
				job.Keys = append(job.Keys, []byte(fmt.Sprintf("%s/window/%02d/%03d/%d", prefix, slotNumber, job.ID, j)))
			}
			offers = append(offers, tier1Offer{job, due})
		}
		for reader := range p.CohortReaders {
			job := &group[p.Writers+reader]
			job.Worker, job.Kind = p.Writers+p.Readers+reader, "cohort_read"
			offers = append(offers, tier1Offer{job, due})
		}
		for round := range rounds {
			for reader := range p.Readers {
				job := &group[p.Writers+p.CohortReaders+round*p.Readers+reader]
				job.Worker, job.Kind = p.Writers+reader, "read"
				index := (slotNumber + round + reader) % len(activeShards)
				if p.Skew && job.ID%5 != 0 {
					index = 1
				}
				job.Keys = [][]byte{seed[index].Key}
				stride := p.ReadEvery / time.Duration(p.Readers)
				phase := time.Duration((slotNumber*37+11)%int(stride/time.Millisecond)) * time.Millisecond
				offers = append(offers, tier1Offer{job, due + time.Duration(round)*p.ReadEvery + time.Duration(reader)*stride + phase})
			}
		}
	}
	slices.SortStableFunc(offers, func(a, b tier1Offer) int {
		return int(a.offset - b.offset)
	})
	busy := make([]atomic.Bool, len(spaces))
	var workers sync.WaitGroup
	clock := time.Now().Add(15 * time.Millisecond)
	start = clock.Sub(trace.zero).Nanoseconds()
	for _, offer := range offers {
		due, job := clock.Add(offer.offset), offer.job
		time.Sleep(time.Until(due))
		if job.Kind != "cohort_read" {
			job.ScheduledNS, job.OfferNS = due.Sub(trace.zero).Nanoseconds(), trace.ns()
			if !busy[job.Worker].CompareAndSwap(false, true) {
				job.Outcome, job.EndNS = "busy", trace.ns()
				if job.Completed != nil {
					close(job.Completed)
				}
				continue
			}
		}
		workers.Go(func() {
			worker, space := job.Worker, spaces[job.Worker]
			var want []*pb.Record
			var wave int
			if job.Kind == "cohort_read" {
				// Start after these ACKs, not after secondary cleanup. Each
				// reader looks at several distinct intents on one secondary.
				index := worker - p.Writers - p.Readers
				cohort := index / tier1CohortShards
				size := p.Writers * tier1CohortShards / p.CohortReaders
				begin := (job.Slot-firstSlot)*jobsPerSlot + cohort*size
				limit := begin + size
				for i := begin; i < limit; i++ {
					<-jobs[i].Completed
				}
				job.ScheduledNS, job.OfferNS, wave = trace.ns(), trace.ns(), 1
				if !busy[worker].CompareAndSwap(false, true) {
					job.Outcome, job.EndNS = "busy", trace.ns()
					return
				}
				for i := begin; i < limit; i++ {
					w := &jobs[i]
					if w.Outcome != "ack" {
						job.Outcome, job.EndNS = "blocked_by_write", trace.ns()
						busy[worker].Store(false)
						return
					}
					key := w.Keys[1+index%tier1CohortShards]
					job.Keys = append(job.Keys, key)
					want = append(want, &pb.Record{Key: key, Value: w.Value, Revision: w.Revision})
				}
			}
			defer busy[worker].Store(false)
			if job.Completed != nil {
				defer close(job.Completed)
			}
			active[worker].Store(int64(job.ID))
			defer active[worker].Store(0)
			job.StartNS = trace.ns()
			ctx, cancel := context.WithTimeout(f.ctx, 4*time.Second)
			defer cancel()
			if job.Completed != nil {
				tier1Apply(ctx, space, job)
				job.ApplyEndNS = trace.ns()
			} else {
				if job.Kind == "read" {
					for _, rec := range seed {
						if bytes.Equal(rec.Key, job.Keys[0]) {
							want = []*pb.Record{rec}
							break
						}
					}
				}
				job.Reads = tier1ReadWave(ctx, space, want, want[0].Key, append(bytes.Clone(want[len(want)-1].Key), 0), wave, trace)
				job.Outcome = "read_ok"
				for _, read := range job.Reads {
					if !read.Exact {
						job.Outcome = "read_error"
					}
				}
			}
			job.EndNS = trace.ns()
		})
	}
	workers.Wait()
	return jobs, start, trace.ns()
}

func tier1RequireOutcomes(t *testing.T, jobs []tier1Job, records map[string]*pb.Record) uint64 {
	t.Helper()
	var completed uint64
	for _, job := range jobs {
		switch job.Outcome {
		case "ack":
			if job.Kind == "cross" {
				completed++
			}
			for _, key := range job.Keys {
				records[string(key)] = &pb.Record{Key: key, Value: job.Value, Revision: job.Revision}
			}
		case "read_ok":
		default:
			t.Errorf("offer %d outcome %s: %s", job.ID, job.Outcome, job.Error)
		}
		for _, read := range job.Reads {
			if !read.Exact {
				t.Errorf("offer %d %s wave %d did not return exact key/value/revision: %s", job.ID, read.Operation, read.Wave, read.Error)
			}
		}
	}
	return completed
}

func tier1Recovery(f *qualificationCluster, before [3]uint64) (after [3]uint64, done, intents uint64) {
	for i, s := range f.stores[1:4] {
		after[i] = s.node.RecoveryStats().Completed
		done += after[i] - before[i]
		for g := 2; g <= 5; g++ {
			intents += s.node.localReplica(uint64(g)).shardState.AppliedIntents()
		}
	}
	return
}

func tier1Run(t *testing.T, r *tier1Trial) {
	t.Helper()
	p, opt := r.Profile, r.Options
	trace := &tier1Trace{zero: time.Now()}
	defer func() {
		trace.open.Store(false)
		trace.mu.Lock()
		r.Events = slices.Clone(trace.rows)
		trace.mu.Unlock()
	}()
	f := tier1Start(t, opt, "", trace)
	tier1Must(t, tier1Align(f))
	seeder := tier1Client(f, opt, nil)
	expected := make(map[string]*pb.Record)
	var seed []*pb.Record
	for _, prefix := range tier1Prefixes {
		job := tier1Job{Keys: [][]byte{[]byte(prefix + "/control")}, Value: []byte("fixture-control")}
		tier1Apply(f.ctx, seeder, &job)
		if job.Outcome != "ack" {
			t.Fatalf("warm fixture seed: %+v", job)
		}
		rec := &pb.Record{Key: job.Keys[0], Value: job.Value, Revision: job.Revision}
		seed = append(seed, rec)
		expected[string(rec.Key)] = rec
	}
	spaces := make([]*sdk.Keyspace, p.Writers+p.Readers+p.CohortReaders)
	active := make([]atomic.Int64, len(spaces))
	for i := range spaces {
		spaces[i] = tier1Client(f, opt, func(e sdk.Event) {
			if id := active[i].Load(); id != 0 {
				trace.record(tier1Event{Job: int(id), Kind: string(e.Kind), Stage: e.Operation, Outcome: e.Outcome,
					EndNS: trace.ns(), DurationNS: e.Duration.Nanoseconds()})
			}
		})
	}
	r.WarmJobs, _, _ = tier1ScheduledWork(f, p, 0, tier1WarmSlots, seed, spaces, active, trace)
	warm := tier1RequireOutcomes(t, r.WarmJobs, expected)
	if t.Failed() {
		return
	}
	f.wait("warm decisions settle before baseline", func() bool {
		_, done, intents := tier1Recovery(f, [3]uint64{})
		return done == warm && intents == 0
	})
	r.RecoveryBefore, _, _ = tier1Recovery(f, [3]uint64{})
	r.BeforeScrapes = tier1Scrapes(f, trace)
	var err error
	r.Before, err = tier1State(f)
	tier1Must(t, err)
	if !tier1SameTerm(r.Before, r.Before) {
		r.Rejected = "unintended_election_warmup"
		return
	}
	trace.open.Store(true)
	r.Jobs, r.OfferNS, r.ForegroundEndNS = tier1ScheduledWork(f, p, tier1WarmSlots, p.Slots, seed, spaces, active, trace)
	r.AfterScrapes = tier1Scrapes(f, trace)
	r.After, err = tier1State(f)
	tier1Must(t, err)
	if !tier1SameTerm(r.Before, r.After) {
		r.Rejected = "unintended_election_foreground"
		return
	}
	var completed uint64
	for _, job := range r.Jobs {
		if job.Outcome == "ack" && job.Kind == "cross" {
			completed++
		}
	}
	settleDeadline := time.Now().Add(15 * time.Second)
	for {
		var done, intents uint64
		r.RecoveryAfter, done, intents = tier1Recovery(f, r.RecoveryBefore)
		if done == completed && intents == 0 {
			break
		}
		changed := false
		for _, a := range r.Before {
			if f.stores[a.Store].node.localReplica(a.Group).raft.Leader() != a.Leader {
				changed = true
				break
			}
		}
		if done > completed || changed || time.Now().After(settleDeadline) {
			r.Settled, err = tier1State(f)
			tier1Must(t, err)
			if !tier1SameTerm(r.Before, r.Settled) {
				r.Rejected = "unintended_election_drain"
				return
			}
			t.Fatalf("durable recovery did not settle exactly: completed=%d intended=%d residual_intents=%d", done, completed, intents)
		}
		time.Sleep(60 * time.Millisecond)
	}
	r.SettledNS = trace.ns()
	r.Settled, err = tier1State(f)
	tier1Must(t, err)
	trace.open.Store(false)
	r.SettledScrapes = tier1Scrapes(f, trace)
	if !tier1SameTerm(r.Before, r.Settled) {
		r.Rejected = "unintended_election_drain"
		return
	}
	tier1RequireOutcomes(t, r.Jobs, expected)
	tier1Readback(f, seeder, expected)
	tier1CutAndRestore(f, r, expected)
	r.Passed = !t.Failed()
}

func tier1MeasureFootprint(t *testing.T) {
	t.Helper()
	root := os.Getenv("HITCH_TIER1_STORAGE_ROOT")
	if root == "" {
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "du", "-skx", root).Output()
	tier1Must(t, err)
	fields := strings.Fields(string(out))
	if len(fields) != 2 || fields[1] != root {
		t.Fatalf("invalid private footprint sample: %q", out)
	}
	kib, err := strconv.ParseInt(fields[0], 10, 64)
	tier1Must(t, err)
	t.Logf("tier1_footprint_bytes %d", kib*1024)
	if kib >= 1664*1024 {
		t.Fatalf("private volume exceeded the between-window guard: %d KiB", kib)
	}
}

func TestTier1Matrix(t *testing.T) {
	if os.Getenv("HITCH_TIER1_MATRIX") != "1" {
		t.Skip("explicitly run the isolated Tier 1 matrix")
	}
	arms := "ABAB"
	if os.Getenv("HITCH_TIER1_PILOT") == "1" {
		arms = "AB"
	}
	for _, c := range []struct {
		name string
		a, b tier1Options
	}{
		{"journal", tier1Options{}, tier1Options{WAL: true}},
		{"terminal", tier1Options{}, tier1Options{Terminal: true}},
		{"batch", tier1Options{Terminal: true}, tier1Options{Terminal: true, Batch: true}},
		{"window", tier1Options{}, tier1Options{Window: 256}},
		{"parallel", tier1Options{}, tier1Options{Parallel: 4}},
		{"cache", tier1Options{}, tier1Options{Cache: true}},
		{"defaults", tier1Options{}, tier1Options{Shipping: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, p := range tier1Profiles {
				t.Run(p.Name, func(t *testing.T) {
					for i, arm := range arms {
						opt := c.a
						if arm == 'B' {
							opt = c.b
						}
						var accepted bool
						for attempt := 1; attempt <= 3 && !accepted; attempt++ {
							t.Run(fmt.Sprintf("%d-%c-%d", i+1, arm, attempt), func(t *testing.T) {
								trial := tier1Trial{Contrast: c.name, Arm: string(arm), Sequence: i + 1, Attempt: attempt, Profile: p, Options: opt}
								defer func() {
									accepted = trial.Rejected == ""
									raw, err := json.Marshal(trial)
									tier1Must(t, err)
									t.Logf("tier1_trial %s", raw)
								}()
								tier1Run(t, &trial)
							})
							tier1MeasureFootprint(t)
						}
						if !accepted {
							t.Fatalf("no election-free trial for sequence %d", i+1)
						}
					}
				})
			}
		})
	}
}
