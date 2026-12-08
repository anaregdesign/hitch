package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/terminalpb"
	"google.golang.org/protobuf/proto"
)

type resolutionShard struct {
	replica           *raftReplica
	epoch, membership uint64
}

type resolutionPipeline struct {
	active, queued []*resolutionTask
}

type resolutionTask struct {
	id        terminalResolutionID
	item      *terminalpb.TerminalResolution
	status    *cluster.PrimaryStatus
	operation string
	keys      map[[32]byte]struct{}
	bytes     int
	done      chan struct{}
	err       error
}

type resolutionRequest struct {
	id          terminalResolutionID
	item        *terminalpb.SecondaryKeys
	status      *cluster.PrimaryStatus
	seenReceipt *resolutionReceipt
	reuse       [][]byte
	wait        []*resolutionTask
}

func resolutionProof(item *terminalpb.SecondaryKeys, keys [][]byte, commit uint64) *terminalpb.TerminalResolution {
	return &terminalpb.TerminalResolution{
		Secondary: &terminalpb.SecondaryKeys{Transaction: item.Transaction, Keys: keys},
		CommitTs:  commit,
	}
}

func (n *Node) resolveTerminalItems(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, items []*terminalpb.SecondaryKeys, operation string, read bool) error {
	if err := n.validateExactReadReplica(current, target); err != nil {
		return err
	}
	set := &n.terminalResolutions
	requests := make([]resolutionRequest, len(items))
	var candidates []*terminalpb.TerminalResolution
	var receipts []*resolutionReceipt
	var indexes []int
	for i, item := range items {
		if err := current.shardState.CheckResolution(&cluster.ResolveLocksRequest{Target: target, Transaction: item.Transaction, Keys: item.Keys}); err != nil {
			return stateError(err, current)
		}
		id, err := resolutionID(current, target, item.Transaction)
		if err != nil {
			return stateError(err, current)
		}
		requests[i] = resolutionRequest{id: id, item: item}
		set.mu.Lock()
		receipt := set.receipts[id]
		set.mu.Unlock()
		requests[i].seenReceipt = receipt
		if receipt != nil && receipt.index <= current.raft.Applied() && receipt.covers(item.Keys) {
			candidates = append(candidates, resolutionProof(item, item.Keys, receipt.commit))
			receipts, indexes = append(receipts, receipt), append(indexes, i)
		}
	}

	var authority []*terminalpb.TerminalResolution
	if len(candidates) != 0 {
		found, err := current.shardState.AlreadyResolvedBatch(ctx, target, candidates)
		if err != nil {
			return stateError(err, current)
		}
		for i, ok := range found {
			request := &requests[indexes[i]]
			if !ok {
				set.forget(request.id, receipts[i])
				continue
			}
			authority = append(authority, candidates[i])
			request.reuse = request.item.Keys
		}
	}
	checked := len(authority)
	var primaryRefs []*cluster.TxnRef
	indexes = indexes[:0]
	for i := range requests {
		if read || requests[i].reuse == nil {
			primaryRefs = append(primaryRefs, requests[i].item.Transaction)
			indexes = append(indexes, i)
		}
	}
	statuses, failures := n.lookupTerminalPrimaries(ctx, primaryRefs, operation, target.ShardId)
	var firstErr error
	for i, status := range statuses {
		err := failures[i]
		if err == nil && status.GetRolledBack() == nil && status.GetCommitted().GetCommitTs() <= primaryRefs[i].StartTs {
			err = rpcError(connect.CodeUnavailable, "primary has no durable terminal decision")
		}
		if err != nil {
			if read {
				// Do not enqueue even the terminal subset of a mixed read.
				return err
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if requests[indexes[i]].reuse == nil {
			requests[indexes[i]].status = status
		}
	}
	if err := ctx.Err(); err != nil {
		return proposalError(err)
	}
	if err := n.admitTerminalItems(current, target, requests, operation); err != nil {
		return err
	}
	for _, request := range requests {
		if request.status == nil {
			continue
		}
		start := n.terminalTrialStart()
		var failed error
		for _, task := range request.wait {
			select {
			case <-ctx.Done():
				return proposalError(ctx.Err())
			case <-n.ctx.Done():
				return proposalError(consensus.ErrClosed)
			case <-task.done:
				if failed == nil {
					failed = task.err
				}
			}
		}
		if failed != nil && firstErr == nil {
			firstErr = failed
		}
		if len(request.reuse) != 0 {
			n.traceTerminalRead(start, operation, "coalesced", "", target.ShardId, request.item.Transaction, len(request.reuse), failed)
			if failed == nil {
				authority = append(authority, resolutionProof(request.item, request.reuse, request.status.GetCommitted().GetCommitTs()))
			}
		}
	}
	if firstErr != nil {
		return firstErr
	}
	if !read && len(authority) != 0 {
		// One authority interval covers both receipt hits and any exact keys
		// obtained by joining another caller's proposal.
		verify := func(proofs []*terminalpb.TerminalResolution) error {
			if len(proofs) == 0 {
				return nil
			}
			found, err := current.shardState.AlreadyResolvedBatch(ctx, target, proofs)
			if err != nil {
				return stateError(err, current)
			}
			if slices.Contains(found, false) {
				return rpcError(connect.CodeAborted, "shared resolution no longer has all durable markers")
			}
			return nil
		}
		if err := verify(authority[checked:]); err != nil {
			return err
		}
		if err := n.confirmReceiptAuthority(ctx, current, target, operation, authority[0].Secondary.Transaction, len(authority)); err != nil {
			return err
		}
		if err := verify(authority); err != nil {
			return err
		}
	}
	return n.validateExactReadReplica(current, target)
}

func (n *Node) admitTerminalItems(current *raftReplica, target *cluster.ShardTarget, requests []resolutionRequest, operation string) error {
	set := &n.terminalResolutions
	set.mu.Lock()
	defer set.mu.Unlock()
	if set.stopping || n.ctx.Err() != nil {
		return proposalError(consensus.ErrClosed)
	}
	shard := resolutionShard{current, target.RangeEpoch, target.MembershipVersion}
	pipeline := set.pipelines[shard]
	if pipeline == nil {
		pipeline = new(resolutionPipeline)
	}
	var pending []*resolutionTask
	size := 0
	for i := range requests {
		request := &requests[i]
		if request.status == nil {
			continue
		}
		commit := request.status.GetCommitted().GetCommitTs()
		receipt := set.receipts[request.id]
		var missing [][]byte
		for _, key := range request.item.Keys {
			digest := sha256.Sum256(key)
			if receipt != nil && receipt != request.seenReceipt && receipt.commit == commit && receipt.index <= current.raft.Applied() {
				if _, ok := receipt.keys[digest]; ok {
					request.reuse = append(request.reuse, key)
					continue
				}
			}
			var shared *resolutionTask
			for _, tasks := range [][]*resolutionTask{pipeline.active, pipeline.queued} {
				for _, task := range tasks {
					if task.id == request.id && task.item.CommitTs == commit {
						if _, ok := task.keys[digest]; ok {
							shared = task
							break
						}
					}
				}
				if shared != nil {
					break
				}
			}
			if shared == nil {
				missing = append(missing, key)
				continue
			}
			if !slices.Contains(request.wait, shared) {
				request.wait = append(request.wait, shared)
			}
			request.reuse = append(request.reuse, key)
		}
		if len(missing) == 0 {
			continue
		}
		item := proto.CloneOf(resolutionProof(request.item, missing, commit))
		task := &resolutionTask{
			id: request.id, item: item, status: request.status, operation: operation,
			keys: make(map[[32]byte]struct{}, len(missing)), bytes: proto.Size(item), done: make(chan struct{}),
		}
		for _, key := range missing {
			task.keys[sha256.Sum256(key)] = struct{}{}
		}
		size += task.bytes
		request.wait = append(request.wait, task)
		pending = append(pending, task)
	}
	if len(pending) == 0 {
		return nil
	}
	if set.batchItems+len(pending) > maxResolutionFlights || set.batchBytes+size > 2*mvcc.MaxCommandBytes {
		return rpcError(connect.CodeResourceExhausted, "terminal resolution pipeline is full")
	}
	set.batchItems += len(pending)
	set.batchBytes += size
	pipeline.queued = append(pipeline.queued, pending...)
	if set.pipelines[shard] != pipeline {
		if set.pipelines == nil {
			set.pipelines = make(map[resolutionShard]*resolutionPipeline)
		}
		set.pipelines[shard] = pipeline
		set.running.Go(func() { n.drainTerminalItems(shard, proto.CloneOf(target), pipeline) })
	}
	return nil
}

// Select a prefix so two decisions that touch the same logical key never
// evaluate against the same state-machine snapshot.
func planTerminalItems(target *cluster.ShardTarget, queued []*resolutionTask) (int, []byte) {
	var command []byte
	n := 1
	for i := range min(len(queued), mvcc.MaxTerminalBatch) {
		msg := &terminalpb.ApplyTerminalResolutions{Target: target}
		index := make(map[terminalResolutionID]int)
		for _, task := range queued[:i+1] {
			if j, ok := index[task.id]; ok && msg.Items[j].CommitTs == task.item.CommitTs {
				item := msg.Items[j]
				keys := append(slices.Clone(item.Secondary.Keys), task.item.Secondary.Keys...)
				msg.Items[j] = resolutionProof(item.Secondary, keys, item.CommitTs)
			} else {
				index[task.id] = len(msg.Items)
				msg.Items = append(msg.Items, task.item)
			}
		}
		var data []byte
		var err error
		if i == 0 {
			item := queued[0].item.Secondary
			data, err = mvcc.ResolveCommand(&cluster.ResolveLocksRequest{Target: target, Transaction: item.Transaction, Keys: item.Keys}, queued[0].status)
		} else {
			data, err = mvcc.BatchResolveCommand(msg)
		}
		if err != nil {
			break
		}
		n, command = i+1, data
	}
	return n, command
}

func (n *Node) drainTerminalItems(shard resolutionShard, target *cluster.ShardTarget, pipeline *resolutionPipeline) {
	set := &n.terminalResolutions
	for {
		set.mu.Lock()
		if len(pipeline.queued) == 0 {
			delete(set.pipelines, shard)
			set.mu.Unlock()
			return
		}
		count, command := planTerminalItems(target, pipeline.queued)
		active := pipeline.queued[:count:count]
		pipeline.active, pipeline.queued = active, pipeline.queued[count:]
		set.mu.Unlock()

		ctx, cancel := context.WithTimeout(n.ctx, transactionRPCBudget)
		index, rejected, err := n.proposeTerminalItems(ctx, shard.replica, target, active, command)
		indexes, failures := make([]uint64, count), make([]error, count)
		for i := range active {
			indexes[i], failures[i] = index, err
		}
		if rejected && count > 1 {
			for i := range active {
				single := active[i : i+1]
				_, data := planTerminalItems(target, single)
				indexes[i], _, failures[i] = n.proposeTerminalItems(ctx, shard.replica, target, single, data)
			}
		}
		cancel()

		set.mu.Lock()
		for i, task := range active {
			task.err = failures[i]
			if task.err == nil {
				set.remember(task.id, task.item.CommitTs, indexes[i], task.keys)
			}
			set.batchItems--
			set.batchBytes -= task.bytes
			close(task.done)
		}
		clear(active)
		pipeline.active = nil
		set.mu.Unlock()
	}
}

func (n *Node) proposeTerminalItems(ctx context.Context, current *raftReplica, target *cluster.ShardTarget, tasks []*resolutionTask, command []byte) (index uint64, rejected bool, err error) {
	start := n.terminalTrialStart()
	first := tasks[0]
	defer func() {
		n.traceTerminalRead(start, first.operation, "batch_proposal", "", target.ShardId, first.item.Secondary.Transaction, len(tasks), err)
	}()
	if err := n.validateExactReadReplica(current, target); err != nil {
		return 0, false, err
	}
	if len(command) == 0 {
		return 0, false, stateError(mvcc.ErrTooLarge, current)
	}
	result, index, err := current.raft.ProposeAt(ctx, command)
	if err != nil {
		return 0, false, proposalError(err)
	}
	if err := mvcc.CheckOutcome(result); err != nil {
		return 0, retryableBatchOutcome(err), stateError(err, current)
	}
	return index, false, nil
}

func retryableBatchOutcome(err error) bool {
	return errors.Is(err, mvcc.ErrTooLarge) || errors.Is(err, mvcc.ErrInvalid) ||
		errors.Is(err, mvcc.ErrTxnConflict) || errors.Is(err, mvcc.ErrStaleTarget) ||
		errors.Is(err, mvcc.ErrWrongShard) || errors.Is(err, mvcc.ErrPhaseSealed)
}
