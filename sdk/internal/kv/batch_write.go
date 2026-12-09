package kv

import (
	"bytes"
	"context"
	"crypto/rand"
	"slices"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const maxConcurrentBatchApplies = 8

// MutationBatch records the outcome of one single-shard 1PC mutation batch.
type MutationBatch struct {
	Mutations []*pb.Mutation
	Applied   *pb.Applied
	Err       error
}

// ApplySingleShard executes a conditional mutation batch strictly via 1PC on a
// single shard. If the keys span more than one current shard, it returns
// ERROR_REASON_CROSS_SHARD without starting two-phase commit.
func (h *Coordinator) ApplySingleShard(ctx context.Context, input *pb.ApplyRequest) (response *pb.ApplyResponse, err error) {
	if h.observeApply != nil {
		start := time.Now()
		defer func() {
			h.observeApply("1pc", time.Since(start), response, err)
		}()
	}
	if err := validateRequest(input.GetKeyspaceId(), input); err != nil {
		return nil, err
	}
	keys, err := applyKeys(input)
	if err != nil {
		return nil, err
	}
	primaryPhysicalKey := physicalPosition(input.KeyspaceId, keys[0])
	lastPhysicalKey := physicalPosition(input.KeyspaceId, keys[len(keys)-1])
	lookup := h.routes.Lookup
	var retry bool
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		usedCachedLookup := attempt == 0
		route, err := lookup(ctx, primaryPhysicalKey)
		lookup = h.routes.Refresh
		if err != nil {
			if pause(ctx, attempt) != nil {
				break
			}
			continue
		}
		if !contains(route.Range, lastPhysicalKey) {
			if usedCachedLookup {
				refreshed, refreshErr := h.routes.Refresh(ctx, primaryPhysicalKey)
				if refreshErr != nil {
					if pause(ctx, attempt) != nil {
						break
					}
					continue
				}
				route = refreshed
			}
			if !contains(route.Range, lastPhysicalKey) {
				return nil, detail(CodeFailedPrecondition, pb.ErrorReason_ERROR_REASON_CROSS_SHARD, "ApplySingleShard spans shards")
			}
		}
		incarnation := route.Target.ClusterIncarnation
		var attemptID [16]byte
		if _, err := rand.Read(attemptID[:]); err != nil {
			return nil, status(CodeInternal, "unable to generate one-phase attempt identity")
		}
		ref := &cluster.TxnRef{
			KeyspaceId: input.KeyspaceId, PrimaryKey: keys[0],
			ClusterIncarnation: incarnation, CoordinatorId: h.coordinatorID,
			AttemptId: attemptID[:],
		}
		result, retryWithNewAttempt, err := h.applyOnePhase(ctx, route, keys, &cluster.ApplyRequest{
			Transaction: ref, Request: input,
		}, retry)
		if retryWithNewAttempt {
			retry = true
			continue
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}
	return nil, unavailable(ctx)
}

// ApplyMutations validates mutations up front, partitions them by current shard
// into bounded (<= 128 operations and <= 4 MiB) single-shard 1PC batches, and
// executes them without triggering cross-shard 2PC.
func (h *Coordinator) ApplyMutations(ctx context.Context, keyspaceID uint32, mutations []*pb.Mutation) ([]MutationBatch, error) {
	if keyspaceID == 0 {
		return nil, status(CodeInvalidArgument, "a nonzero Keyspace ID is required")
	}
	if len(mutations) == 0 {
		return nil, status(CodeInvalidArgument, "ApplyMutations requires at least one mutation")
	}
	seen := make(map[string]bool, len(mutations))
	sorted := make([]*pb.Mutation, len(mutations))
	for i, mutation := range mutations {
		key := mutation.GetKey()
		if !validKey(key) || seen[string(key)] || !validMutation(mutation) {
			return nil, status(CodeInvalidArgument, "invalid or duplicate Apply mutation")
		}
		seen[string(key)] = true
		sorted[i] = proto.CloneOf(mutation)
	}
	slices.SortFunc(sorted, func(a, b *pb.Mutation) int {
		return bytes.Compare(a.Key, b.Key)
	})
	batches, err := h.partitionMutations(ctx, keyspaceID, sorted, false)
	if err != nil {
		return nil, err
	}
	if len(batches) == 1 {
		return h.executePartitionedBatch(ctx, keyspaceID, batches[0], 0), nil
	}
	slots := make([][]MutationBatch, len(batches))
	sem := make(chan struct{}, min(len(batches), maxConcurrentBatchApplies))
	var wg sync.WaitGroup
	for i, batch := range batches {
		wg.Add(1)
		go func(index int, items []*pb.Mutation) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				slots[index] = []MutationBatch{{Mutations: items, Err: unavailable(ctx)}}
				return
			}
			slots[index] = h.executePartitionedBatch(ctx, keyspaceID, items, 0)
		}(i, batch)
	}
	wg.Wait()
	var out []MutationBatch
	for _, group := range slots {
		out = append(out, group...)
	}
	return out, nil
}

func (h *Coordinator) executePartitionedBatch(ctx context.Context, keyspaceID uint32, batch []*pb.Mutation, splitDepth int) []MutationBatch {
	reply, err := h.ApplySingleShard(ctx, &pb.ApplyRequest{KeyspaceId: keyspaceID, Mutations: batch})
	if err == nil {
		return []MutationBatch{{Mutations: batch, Applied: reply.GetApplied()}}
	}
	if failure := failureOf(err); failure != nil &&
		failure.Reason == pb.ErrorReason_ERROR_REASON_CROSS_SHARD &&
		splitDepth < maxAttempts && len(batch) > 1 {
		subBatches, partErr := h.partitionMutations(ctx, keyspaceID, batch, true)
		if partErr != nil {
			return []MutationBatch{{Mutations: batch, Err: partErr}}
		}
		var out []MutationBatch
		for _, sub := range subBatches {
			out = append(out, h.executePartitionedBatch(ctx, keyspaceID, sub, splitDepth+1)...)
		}
		return out
	}
	return []MutationBatch{{Mutations: batch, Err: err}}
}

func (h *Coordinator) partitionMutations(ctx context.Context, keyspaceID uint32, sorted []*pb.Mutation, forceRefresh bool) ([][]*pb.Mutation, error) {
	baseHeaderBytes := protowire.SizeTag(1) + protowire.SizeVarint(uint64(keyspaceID))
	var batches [][]*pb.Mutation
	var current []*pb.Mutation
	var currentBytes int
	var route *cluster.ShardRoute

	for _, mutation := range sorted {
		entryBytes := protowire.SizeTag(3) + protowire.SizeBytes(proto.Size(mutation))
		if baseHeaderBytes+entryBytes > MaxMessageBytes {
			return nil, status(CodeResourceExhausted, "Apply mutation exceeds the 4 MiB request limit")
		}
		physicalKey := physicalPosition(keyspaceID, mutation.Key)
		if route == nil || !contains(route.Range, physicalKey) {
			if len(current) > 0 {
				batches = append(batches, current)
				current = nil
				currentBytes = 0
			}
			resolved, err := h.resolvePartitionRoute(ctx, physicalKey, forceRefresh)
			if err != nil {
				return nil, err
			}
			route = resolved
		}
		if len(current) >= maxOperations || baseHeaderBytes+currentBytes+entryBytes > MaxMessageBytes {
			batches = append(batches, current)
			current = nil
			currentBytes = 0
		}
		if len(current) == 0 {
			currentBytes = 0
		}
		current = append(current, mutation)
		currentBytes += entryBytes
	}
	if len(current) > 0 {
		batches = append(batches, current)
	}
	return batches, nil
}

func (h *Coordinator) resolvePartitionRoute(ctx context.Context, physicalKey []byte, forceRefresh bool) (*cluster.ShardRoute, error) {
	lookup := h.routes.Lookup
	if forceRefresh {
		lookup = h.routes.Refresh
	}
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		route, err := lookup(ctx, physicalKey)
		lookup = h.routes.Refresh
		if err == nil && route != nil && contains(route.Range, physicalKey) {
			return route, nil
		}
		if pause(ctx, attempt) != nil {
			break
		}
	}
	return nil, unavailable(ctx)
}
