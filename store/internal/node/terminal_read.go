package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	resolveLocksOperation   = "resolve_locks"
	maxResolutionFlights    = 64
	maxResolutionReceipts   = 256
	maxResolutionAdmissions = 3
)

type terminalResolutionID struct {
	shard, epoch, membership, replica uint64
	txn                               [32]byte
}

type terminalResolutionSet struct {
	mu                     sync.Mutex
	stopping               bool
	running                sync.WaitGroup
	active                 map[terminalResolutionID]*terminalResolution
	receipts               map[terminalResolutionID]*resolutionReceipt
	pipelines              map[resolutionShard]*resolutionPipeline
	batchItems, batchBytes int
}

type terminalResolution struct {
	done    chan struct{}
	request *cluster.ResolveLocksRequest
	keys    map[[32]byte]struct{}
	err     error
}

type resolutionReceipt struct {
	commit uint64
	index  uint64
	keys   map[[32]byte]struct{}
}

func (set *terminalResolutionSet) stop() {
	set.mu.Lock()
	set.stopping = true
	set.mu.Unlock()
	set.running.Wait()
}

func (n *Node) resolveCurrentRead(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, request proto.Message, operation string, overlap *mvcc.ReadIntentOverlap) (*mvcc.ReadPin, error) {
	start := n.terminalTrialStart()
	n.traceTerminalRead(start, operation, "read_overlap", "", target.ShardId, overlap.Intents[0].Transaction, len(overlap.Intents), nil)
	if err := n.resolveReadOverlaps(ctx, current, target, operation, overlap); err != nil {
		// Only the current secondary leader can run the ordinary fallback.
		if err := n.validateExactReadReplica(current, target); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, proposalError(err)
		}
		return nil, nil
	}
	if err := n.validateExactReadReplica(current, target); err != nil {
		return nil, err
	}
	// The original quorum barrier preceded the first snapshot. Applying the
	// terminal resolution advanced that snapshot; there is no second fence.
	start = n.terminalTrialStart()
	pin, err := current.shardState.PinCurrentRead(ctx, request)
	n.traceTerminalRead(start, operation, "repin", "", target.ShardId, nil, 1, err)
	if routeErr := n.validateExactReadReplica(current, target); routeErr != nil {
		if pin != nil {
			pin.Close()
		}
		return nil, routeErr
	}
	if errors.Is(err, mvcc.ErrReadIntentOverlap) {
		return nil, nil
	}
	return pin, stateError(err, current)
}

func (n *Node) resolveReadOverlaps(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, operation string, overlap *mvcc.ReadIntentOverlap) error {
	if n.cfg.BatchTerminalResolution {
		for start := 0; start < len(overlap.Intents); start += mvcc.MaxTerminalBatch {
			chunk := overlap.Intents[start:min(start+mvcc.MaxTerminalBatch, len(overlap.Intents))]
			entries := make([]*cluster.ResolveLocksEntry, len(chunk))
			for i, intent := range chunk {
				entries[i] = &cluster.ResolveLocksEntry{Transaction: intent.Transaction, Keys: intent.Keys}
			}
			if err := n.resolveTerminalItems(ctx, current, target, entries, operation, true); err != nil {
				return err
			}
		}
		return nil
	}
	for _, intent := range overlap.Intents {
		req := mvcc.SingleResolveRequest(target, intent.Transaction, intent.Keys)
		if err := n.resolveTerminalBatch(ctx, current, req, operation); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) resolveTerminalBatch(ctx context.Context, current *raftReplica, request *cluster.ResolveLocksRequest, operation string) (err error) {
	entry := request.GetEntries()[0]
	target, txn := request.Target, entry.GetTransaction()
	start := n.terminalTrialStart()
	count := len(entry.GetKeys())
	defer func() {
		n.traceTerminalRead(start, operation, "resolve", "", target.ShardId, txn, count, err)
	}()
	if err := current.shardState.CheckResolution(request); err != nil {
		return stateError(err, current)
	}
	id, err := resolutionID(current, target, txn)
	if err != nil {
		return stateError(err, current)
	}
	background := operation == resolveLocksOperation
	for range maxResolutionAdmissions {
		if err := ctx.Err(); err != nil {
			return proposalError(err)
		}
		if err := n.validateExactReadReplica(current, target); err != nil {
			return err
		}
		curEntry := request.Entries[0]
		flight, receipt, joined, err := n.admitResolution(ctx, current, request, operation, id)
		if err != nil {
			return err
		}
		switch {
		case receipt != nil:
			resolved, err := n.confirmResolved(ctx, current, request, operation, receipt.commit)
			if err != nil || resolved {
				return err
			}
			n.terminalResolutions.forget(id, receipt)
		case flight != nil:
			start := n.terminalTrialStart()
			if joined {
				n.traceTerminalRead(start, operation, "join", "", target.ShardId, txn, len(curEntry.Keys), nil)
			}
			select {
			case <-ctx.Done():
				err = proposalError(ctx.Err())
			case <-n.ctx.Done():
				err = proposalError(consensus.ErrClosed)
			case <-flight.done:
				err = flight.err
			}
			if !joined {
				if err != nil {
					return err
				}
				return n.validateExactReadReplica(current, target)
			}
			n.traceTerminalRead(start, operation, "coalesced", "", target.ShardId, txn, len(curEntry.Keys), err)
			if err != nil {
				// An inconclusive read probe or a conflict on another caller's
				// extra keys is not proof that this request cannot be resolved.
				if !background || ctx.Err() != nil || n.ctx.Err() != nil {
					return err
				}
				continue
			}
			var missing [][]byte
			for _, key := range curEntry.Keys {
				if _, ok := flight.keys[sha256.Sum256(key)]; !ok {
					missing = append(missing, key)
				}
			}
			if len(missing) != 0 {
				request = &cluster.ResolveLocksRequest{
					Target: target,
					Entries: []*cluster.ResolveLocksEntry{{
						Transaction:         txn,
						Keys:                missing,
						PushedPrimaryStatus: curEntry.PushedPrimaryStatus,
					}},
				}
				continue
			}
			if background {
				// The shared proposal may have applied just before this caller
				// joined; it still needs authority in its own request interval.
				return n.confirmReceiptAuthority(ctx, current, target, operation, txn, 1)
			}
			return nil
		default:
			return n.resolutionAdmissionFallback(ctx, current, request, operation)
		}
	}
	return n.resolutionAdmissionFallback(ctx, current, request, operation)
}

func (n *Node) admitResolution(ctx context.Context, current *raftReplica, request *cluster.ResolveLocksRequest, operation string, id terminalResolutionID) (*terminalResolution, *resolutionReceipt, bool, error) {
	entry := request.Entries[0]
	set := &n.terminalResolutions
	set.mu.Lock()
	defer set.mu.Unlock()
	if set.stopping || n.ctx.Err() != nil {
		return nil, nil, false, proposalError(consensus.ErrClosed)
	}
	pushedCommit, hasPushed := mvcc.TerminalDecisionCommitTs(entry.Transaction, entry.GetPushedPrimaryStatus())
	if flight := set.active[id]; flight != nil {
		flightEntry := flight.request.Entries[0]
		flightCommit, flightHasPushed := mvcc.TerminalDecisionCommitTs(flightEntry.Transaction, flightEntry.GetPushedPrimaryStatus())
		if !hasPushed || !flightHasPushed || pushedCommit == flightCommit {
			return flight, nil, true, nil
		}
	}
	if receipt := set.receipts[id]; receipt != nil && receipt.covers(entry.Keys) && (!hasPushed || pushedCommit == receipt.commit) {
		return nil, receipt, false, nil
	}
	if len(set.active) == maxResolutionFlights {
		return nil, nil, false, nil
	}
	flight := &terminalResolution{done: make(chan struct{}), request: proto.CloneOf(request), keys: make(map[[32]byte]struct{}, len(entry.Keys))}
	for _, key := range entry.Keys {
		flight.keys[sha256.Sum256(key)] = struct{}{}
	}
	if set.active == nil {
		set.active = make(map[terminalResolutionID]*terminalResolution)
	}
	set.active[id] = flight
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), transactionRPCBudget)
	stop := context.AfterFunc(n.ctx, cancel)
	set.running.Go(func() {
		defer cancel()
		defer stop()
		commit, err := n.executeResolution(work, current, flight.request, operation)
		set.mu.Lock()
		defer set.mu.Unlock()
		if err == nil {
			set.remember(id, commit, 0, flight.keys)
		}
		flight.err = err
		delete(set.active, id)
		close(flight.done)
	})
	return flight, nil, false, nil
}

func (r *resolutionReceipt) covers(keys [][]byte) bool {
	for _, key := range keys {
		if _, ok := r.keys[sha256.Sum256(key)]; !ok {
			return false
		}
	}
	return true
}

func (set *terminalResolutionSet) forget(id terminalResolutionID, stale *resolutionReceipt) {
	set.mu.Lock()
	defer set.mu.Unlock()
	if set.receipts[id] == stale {
		delete(set.receipts, id)
	}
}

// A decided key identifies only (keyspace, key, start timestamp). Retain
// bounded evidence of the full reference and specific keys we resolved.
func (set *terminalResolutionSet) remember(id terminalResolutionID, commit, index uint64, keys map[[32]byte]struct{}) {
	old := set.receipts[id]
	if set.receipts == nil {
		set.receipts = make(map[terminalResolutionID]*resolutionReceipt)
	} else if old == nil && len(set.receipts) == maxResolutionReceipts {
		for victim := range set.receipts {
			delete(set.receipts, victim)
			break
		}
	}
	receipt := &resolutionReceipt{commit: commit, index: index, keys: make(map[[32]byte]struct{}, len(keys))}
	for key := range keys {
		receipt.keys[key] = struct{}{}
	}
	if old != nil && old.commit == commit {
		for key := range old.keys {
			if len(receipt.keys) == mvcc.MaxOperations {
				break
			}
			receipt.keys[key] = struct{}{}
		}
	}
	set.receipts[id] = receipt
}

func (n *Node) confirmResolved(ctx context.Context, current *raftReplica, request *cluster.ResolveLocksRequest, operation string, commit uint64) (resolved bool, err error) {
	entry := request.Entries[0]
	start := n.terminalTrialStart()
	defer func() {
		if resolved || err != nil {
			n.traceTerminalRead(start, operation, "already_resolved", "", request.Target.ShardId, entry.Transaction, len(entry.Keys), err)
		}
	}()
	ok, err := current.shardState.AlreadyResolved(ctx, request, commit)
	if err != nil || !ok {
		return false, stateError(err, current)
	}
	if operation == resolveLocksOperation {
		if err := n.confirmReceiptAuthority(ctx, current, request.Target, operation, entry.Transaction, 1); err != nil {
			return false, err
		}
		ok, err = current.shardState.AlreadyResolved(ctx, request, commit)
		if err != nil || !ok {
			return false, stateError(err, current)
		}
	}
	if err := n.validateExactReadReplica(current, request.Target); err != nil {
		return false, err
	}
	return true, nil
}

func (n *Node) confirmReceiptAuthority(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, operation string, txn *cluster.TxnRef, count int) error {
	start := n.terminalTrialStart()
	err := n.confirmResolutionAuthority(ctx, current, target)
	n.traceTerminalRead(start, operation, "already_resolved_barrier", "", target.ShardId, txn, count, err)
	return err
}

func resolutionID(current *raftReplica, target *cluster.ShardTarget, txn *cluster.TxnRef) (terminalResolutionID, error) {
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(txn)
	return terminalResolutionID{target.ShardId, target.RangeEpoch, target.MembershipVersion, current.replicaID, sha256.Sum256(data)}, err
}

func (n *Node) confirmResolutionAuthority(ctx context.Context, current *raftReplica, target *cluster.ShardTarget) error {
	if err := current.raft.QuorumReadBarrier(ctx); err != nil {
		return proposalError(err)
	}
	return n.validateExactReadReplica(current, target)
}

func (n *Node) resolutionAdmissionFallback(ctx context.Context, current *raftReplica, request *cluster.ResolveLocksRequest, operation string) error {
	if operation != resolveLocksOperation {
		return rpcError(connect.CodeUnavailable, "terminal resolution flight budget exhausted")
	}
	_, err := n.executeResolution(ctx, current, request, operation)
	return err
}

func (n *Node) executeResolution(ctx context.Context, current *raftReplica, request *cluster.ResolveLocksRequest, operation string) (uint64, error) {
	entry := request.Entries[0]
	txn, group := entry.Transaction, request.Target.ShardId
	var status *cluster.PrimaryStatus
	var err error
	if operation == resolveLocksOperation {
		if _, ok := mvcc.TerminalDecisionCommitTs(txn, entry.GetPushedPrimaryStatus()); ok {
			status = entry.GetPushedPrimaryStatus()
		} else {
			status, err = n.observePrimaryLookup(ctx, txn, "resolve_primary_status")
		}
	} else {
		status, err = n.lookupTerminalPrimary(ctx, txn, group, operation)
	}
	if err != nil {
		return 0, err
	}
	if status.GetCommitted() == nil && status.GetRolledBack() == nil {
		return 0, rpcError(connect.CodeUnavailable, "primary has no durable terminal decision")
	}
	if err := n.validateExactReadReplica(current, request.Target); err != nil {
		return 0, err
	}
	start := n.terminalTrialStart()
	_, err = n.proposeResolution(ctx, current, mvcc.SingleResolveRequest(request.Target, txn, entry.Keys), status)
	n.traceTerminalRead(start, operation, "proposal", "", group, txn, len(entry.Keys), err)
	return status.GetCommitted().GetCommitTs(), err
}
