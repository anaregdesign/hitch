package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk"
)

const tierDeadline = 2 * time.Second

type tierAttempt struct {
	Path            string `json:"path"`
	Operation       string `json:"operation"`
	Start           int64  `json:"start_ns"`
	End             int64  `json:"end_ns"`
	Outcome         string `json:"outcome"`
	Code            string `json:"rpc_code,omitempty"`
	Error           string `json:"error,omitempty"`
	Receipt         string `json:"receipt,omitempty"`
	Revision        []byte `json:"revision,omitempty"`
	Settled         string `json:"settled,omitempty"`
	SettledRevision []byte `json:"settled_revision,omitempty"`
	write           *receiptWrite
}

func tierApplyOutcome(reply *kv.ApplyResponse, err error) string {
	switch {
	case err == nil && len(reply.GetApplied().GetRevision()) > 0:
		return "ACK"
	case err == nil && reply.GetConditionFailed() != nil:
		return "conflict"
	case errors.Is(err, sdk.ErrUnknownCommit), tierRPCOutcome(err) == "timeout":
		return "unknown"
	default:
		return tierRPCOutcome(err)
	}
}

func tierRPCOutcome(err error) string {
	if err == nil {
		return "unexpected"
	}
	if errors.Is(err, sdk.ErrTransactionConflict) || errors.Is(err, sdk.ErrReadViewChanged) {
		return "conflict"
	}
	if errors.Is(err, context.DeadlineExceeded) || connect.CodeOf(err) == connect.CodeDeadlineExceeded {
		return "timeout"
	}
	switch connect.CodeOf(err) {
	case connect.CodeResourceExhausted:
		return "busy"
	case connect.CodeUnavailable:
		return "unavailable"
	case connect.CodeAborted:
		return "aborted"
	case connect.CodeCanceled:
		return "canceled"
	default:
		return "unexpected"
	}
}

func tierMutation(key, value []byte) *kv.Mutation {
	return &kv.Mutation{Key: key, Operation: &kv.Mutation_PutValue{PutValue: value}}
}

func tierAttemptOne(ctx context.Context, epoch time.Time, space kvKeyspace, path, kind string, readKey []byte,
	write *receiptWrite, request *kv.ApplyRequest) tierAttempt {
	result := tierAttempt{Path: path, Operation: kind, Start: time.Since(epoch).Nanoseconds(), write: write}
	hop, cancel := context.WithTimeout(ctx, tierDeadline)
	defer cancel()
	var err error
	switch kind {
	case "get":
		var reply *kv.GetResponse
		reply, err = space.Get(hop, &kv.GetRequest{Key: readKey})
		if err == nil && bytes.Equal(reply.GetRecord().GetValue(), readKey) {
			result.Outcome = "ACK"
		} else {
			result.Outcome = tierRPCOutcome(err)
		}
	case "scan":
		var reply *kv.ScanResponse
		reply, err = space.Scan(hop, &kv.ScanRequest{Range: &kv.KeyRange{Start: readKey, End: append(bytes.Clone(readKey), 0)}, Limit: 1})
		if err == nil && len(reply.GetRecords()) == 1 && bytes.Equal(reply.Records[0].Key, readKey) &&
			bytes.Equal(reply.Records[0].Value, readKey) {
			result.Outcome = "ACK"
		} else {
			result.Outcome = tierRPCOutcome(err)
		}
	default:
		var reply *kv.ApplyResponse
		reply, err = space.Apply(hop, request)
		result.Outcome = tierApplyOutcome(reply, err)
		result.Revision = reply.GetApplied().GetRevision()
		if write != nil {
			result.Receipt = fmt.Sprintf("%x", write.receipt)
		}
	}
	result.End = time.Since(epoch).Nanoseconds()
	if err != nil {
		result.Code = connect.CodeOf(err).String()
		result.Error = err.Error()
	}
	return result
}

type tierCounts struct {
	Offered   int            `json:"offered"`
	Attempted int            `json:"attempted"`
	Outcomes  map[string]int `json:"outcomes"`
	P95MS     float64        `json:"p95_ms"`
	MaxMS     float64        `json:"max_ms"`
}

func tierCountsFor(offered int, attempts []tierAttempt) tierCounts {
	s := tierCounts{Offered: offered, Attempted: len(attempts), Outcomes: make(map[string]int)}
	spans := make([]int64, 0, len(attempts))
	for _, a := range attempts {
		s.Outcomes[a.Outcome]++
		spans = append(spans, a.End-a.Start)
	}
	if len(spans) != 0 {
		slices.Sort(spans)
		s.P95MS = float64(spans[(95*len(spans)+99)/100-1]) / float64(time.Millisecond)
		s.MaxMS = float64(spans[len(spans)-1]) / float64(time.Millisecond)
	}
	return s
}

func (f *tierFixture) checkPairRoutes(ctx context.Context) {
	f.t.Helper()
	a := f.shardRoute(ctx, []byte{0x10}).Target
	b := f.shardRoute(ctx, []byte{0xf0}).Target
	if a.ShardId == b.ShardId {
		f.t.Fatal("fixture does not span two shards")
	}
}

func (f *tierFixture) primaryStatus(ctx context.Context, ref *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
	route, err := f.txnRoute(ctx, ref)
	if err != nil {
		return nil, err
	}
	return f.atPrimary(ctx, ref, route, false)
}

func (f *tierFixture) txnRoute(ctx context.Context, ref *cluster.TxnRef) (*cluster.ShardRoute, error) {
	pos := append(binary.BigEndian.AppendUint32(nil, ref.KeyspaceId), ref.PrimaryKey...)
	var last error
	for id := uint64(1); id <= 3 && ctx.Err() == nil; id++ {
		client := clusterv1connect.NewPlacementServiceClient(f.coord, f.storeOrigin(id))
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		reply, err := client.LookupShard(hop, connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: pos}))
		cancel()
		if err == nil && reply.Msg.GetRoute().GetTarget().GetShardId() != 0 {
			return reply.Msg.Route, nil
		}
		last = err
	}
	return nil, fmt.Errorf("primary placement for transaction %d: %w", ref.StartTs, errors.Join(last, ctx.Err()))
}

func (f *tierFixture) atPrimary(ctx context.Context, ref *cluster.TxnRef, route *cluster.ShardRoute, fence bool) (*cluster.PrimaryStatus, error) {
	var last error
	for _, replica := range route.Replicas {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		origin := f.storeOrigin(replica.GetStore().GetStoreId())
		hop, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		var status *cluster.PrimaryStatus
		var err error
		if fence {
			httpClient := f.coordinators[ref.CoordinatorId]
			if httpClient == nil {
				cancel()
				return nil, fmt.Errorf("no fixture coordinator credential for %q", ref.CoordinatorId)
			}
			client := clusterv1connect.NewTransactionServiceClient(httpClient, origin)
			resp, gotErr := client.FinishPrimary(hop, connect.NewRequest(&cluster.FinishPrimaryRequest{
				Target: route.Target, Transaction: ref, Decision: &cluster.FinishPrimaryRequest_Rollback{
					Rollback: &cluster.RollbackPrimary{Mode: cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR},
				},
			}))
			err = gotErr
			if err == nil {
				status = resp.Msg.Status
			}
		} else {
			client := clusterv1connect.NewTransactionServiceClient(f.peer, origin)
			resp, gotErr := client.GetPrimaryStatus(hop, connect.NewRequest(&cluster.GetPrimaryStatusRequest{Target: route.Target, Transaction: ref}))
			err = gotErr
			if err == nil {
				status = resp.Msg.Status
			}
		}
		cancel()
		if status != nil {
			return status, nil
		}
		last = err
	}
	return nil, fmt.Errorf("no authoritative primary status for %d: %v", ref.StartTs, last)
}

func (f *tierFixture) settle(ctx context.Context, key []byte, reply string) (string, []byte, error) {
	dispatched := make(map[uint64]*cluster.TxnRef)
	for _, event := range f.wire.forKey(key) {
		if event.Forwarded && event.Outcome != "route_rejected" && event.Outcome != "no_connection" &&
			(event.Procedure == clusterv1connect.StoreKVServiceApplyProcedure ||
				event.Procedure == clusterv1connect.TransactionServicePrewriteProcedure+"/primary" ||
				event.Procedure == clusterv1connect.TransactionServiceFinishPrimaryProcedure+"/commit") {
			dispatched[event.Start] = event.ref
		}
	}
	if len(dispatched) == 0 {
		return "no dispatch", nil, nil
	}
	var committed []byte
	for _, ref := range dispatched {
		wait, cancel := context.WithTimeout(ctx, 8*time.Second)
		var last error
		err := tierPoll(wait, func() (bool, error) {
			route, err := f.txnRoute(wait, ref)
			last = err
			if err != nil {
				return false, nil
			}
			// Ordering a rollback after the workload certifies no effect
			// or returns the immutable, already durable commit.
			status, err := f.atPrimary(wait, ref, route, true)
			last = err
			if err != nil {
				return false, nil
			}
			switch primaryOutcome(status) {
			case "committed":
				if committed != nil {
					return false, errors.New("more than one committed identity for a receipt")
				}
				if status.GetCommitted() != nil {
					committed = binary.BigEndian.AppendUint64(bytes.Clone(ref.ClusterIncarnation), status.GetCommitted().CommitTs)
				} else {
					committed = status.GetOnePhaseResult().GetApplied().Revision
				}
				return true, nil
			case "condition_failed", "rolled_back":
				return true, nil
			default:
				return false, nil
			}
		})
		cancel()
		if err != nil {
			return "", nil, fmt.Errorf("%s attempt %d did not settle: %w", reply, ref.StartTs, errors.Join(err, last))
		}
	}
	if committed != nil {
		return "committed", committed, nil
	}
	return "no-effect decision", nil, nil
}

func (f *tierFixture) verifyPairs(ctx context.Context, attempts []tierAttempt) (lost, partial, unresolved int) {
	for i := range attempts {
		a := &attempts[i]
		if a.write == nil {
			continue
		}
		expected := a.Revision
		if a.Outcome == "unknown" || a.Outcome == "unavailable" {
			settled, revision, err := f.settle(ctx, a.write.key, a.Outcome)
			if err != nil {
				f.t.Error(err)
				unresolved++
				continue
			}
			a.Settled, a.SettledRevision, expected = settled, revision, revision
		}
		for _, space := range []kvKeyspace{f.direct, f.gateway} {
			result, err := a.write.verify(ctx, space, expected)
			if err != nil {
				f.t.Errorf("receipt %x: %v", a.write.receipt, err)
				if errors.Is(err, errReceiptInvariant) {
					partial++
					if a.Outcome == "ACK" {
						lost++
					}
				} else {
					unresolved++
				}
			} else if (len(expected) != 0) != (result == "receipt confirmed") {
				f.t.Errorf("%s settled as %q, receipt readback %q", a.Operation, a.Settled, result)
				unresolved++
			}
		}
	}
	return lost, partial, unresolved
}

func TestTier2RollingRestart(t *testing.T) {
	tierRun(t, "gate5-rolling-restart", func(ctx context.Context, t *testing.T, dir string, evidence map[string]any) {
		f := newTierFixture(ctx, t, dir, true, false, false, false)
		f.checkPairRoutes(ctx)
		readKey := []byte{0x10, 'r'}
		put(t, ctx, f.direct, readKey, readKey)
		client := keyspace(t, newGatewayClient(t, f.roots, f.client, f.origins[1], f.origins[0]), 1)

		epoch := time.Now()
		var workers sync.WaitGroup
		var mu sync.Mutex
		var attempts []tierAttempt
		stop := make(chan struct{})
		for paths, lane := range []struct {
			name  string
			space kvKeyspace
		}{{"Direct", f.direct}, {"Gateway-1", f.gateway}, {"Gateway-2", client}} {
			for operations, kind := range []string{"get", "1pc", "2pc"} {
				workers.Go(func() {
					tierSleep(ctx, time.Duration(3*paths+operations)*65*time.Millisecond)
					for seq := 0; ; seq++ {
						select {
						case <-stop:
							return
						default:
						}
						var write *receiptWrite
						var request *kv.ApplyRequest
						if kind != "get" {
							entry := f.pair(lane.name+"-"+kind, seq, kind == "2pc")
							write, request = &entry, entry.request()
						}
						attempt := tierAttemptOne(ctx, epoch, lane.space, lane.name, kind, readKey, write, request)
						mu.Lock()
						attempts = append(attempts, attempt)
						mu.Unlock()
						if !tierSleep(ctx, 550*time.Millisecond) {
							return
						}
					}
				})
			}
		}
		defer func() {
			if stop != nil {
				close(stop)
				workers.Wait()
			}
		}()
		type roll struct {
			Process string                `json:"process"`
			Start   int64                 `json:"start_ns"`
			Down    int64                 `json:"stopped_ns"`
			End     int64                 `json:"end_ns"`
			During  map[string]tierCounts `json:"during"`
		}
		var rolls []roll
		tierSleep(ctx, 2*time.Second)
		mu.Lock()
		warm := make(map[string]int)
		for _, a := range attempts {
			if a.Outcome == "ACK" {
				warm[a.Path+"/"+a.Operation]++
			}
		}
		mu.Unlock()
		evidence["warm_acks"] = warm
		if len(warm) != 9 {
			t.Errorf("normal load must complete all protocols on all paths before rolling: %v", warm)
		}
		for _, p := range []*tierProcess{f.stores[1], f.stores[2], f.stores[3], f.gateways[0], f.gateways[1]} {
			window := roll{Process: p.name, Start: time.Since(epoch).Nanoseconds()}
			if err := p.stop(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			window.Down = time.Since(epoch).Nanoseconds()
			tierSleep(ctx, 1800*time.Millisecond)
			if err := p.start(ctx); err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(p.name, "gateway-") {
				origin := f.origins[0]
				if p == f.gateways[1] {
					origin = f.origins[1]
				}
				waitGet(t, ctx, f.keyspace(origin), readKey)
			} else {
				f.waitStoreReady(ctx, p)
			}
			tierSleep(ctx, 600*time.Millisecond)
			window.End = time.Since(epoch).Nanoseconds()
			rolls = append(rolls, window)
		}
		close(stop)
		workers.Wait()
		stop = nil
		evidence["attempts"] = attempts
		evidence["rolls"] = rolls
		evidence["counts"] = tierCountsFor(len(attempts), attempts)
		for at := range rolls {
			window := &rolls[at]
			window.During = make(map[string]tierCounts)
			for _, a := range attempts {
				if a.Start >= window.Down && a.End <= window.End {
					path := a.Path
					if path != "Direct" {
						path = "Gateway"
					}
					key := path + "/" + a.Operation
					s := window.During[key]
					if s.Outcomes == nil {
						s.Outcomes = make(map[string]int)
					}
					s.Offered++
					s.Attempted++
					s.Outcomes[a.Outcome]++
					window.During[key] = s
				}
			}
			for _, path := range []string{"Direct", "Gateway"} {
				for _, operation := range []string{"get", "1pc", "2pc"} {
					key := path + "/" + operation
					if window.During[key].Outcomes["ACK"] == 0 {
						t.Errorf("%s made no %s progress during %s restart", path, operation, window.Process)
					}
				}
			}
		}
		s := tierCountsFor(len(attempts), attempts)
		if s.MaxMS > (tierDeadline+250*time.Millisecond).Seconds()*1000 || s.Outcomes["unexpected"] != 0 {
			t.Errorf("unbounded or unexpected restart result: %+v", s)
		}
		requireContinuousAcks(t, attempts, rolls[len(rolls)-1].End)
		lost, partial, unresolved := f.verifyPairs(ctx, attempts)
		evidence["lost_ack_reads"], evidence["partial_pair_reads"], evidence["unresolved"] = lost, partial, unresolved
	})
}

func requireContinuousAcks(t *testing.T, attempts []tierAttempt, end int64) {
	t.Helper()
	for _, path := range []string{"Direct", "Gateway"} {
		for _, kind := range []string{"get", "1pc", "2pc"} {
			var ends []int64
			for _, a := range attempts {
				if a.Outcome == "ACK" && a.Operation == kind && (a.Path == "Direct") == (path == "Direct") {
					ends = append(ends, a.End)
				}
			}
			slices.Sort(ends)
			maxGap, previous := int64(0), int64(0)
			for _, next := range append(ends, end) {
				maxGap = max(maxGap, next-previous)
				previous = next
			}
			if time.Duration(maxGap) > 3*time.Second {
				t.Errorf("%s/%s made no successful progress for %v", path, kind, time.Duration(maxGap))
			}
		}
	}
}
