package kv

import (
	"bytes"
	"context"
	"slices"
	"sync"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const maxConcurrentBatchReads = 8

type keyBatch struct {
	startIndex int
	keys       [][]byte
}

// BatchGetKeys validates keys up front, deduplicates and sorts unique keys,
// partitions them by current shard route into bounded (<= 128 keys and <= 4 MiB)
// single-shard BatchGet calls with up to 8 concurrent workers and automatic
// re-partitioning on concurrent shard splits, and returns results in the exact
// order and length of keys (cloning Record messages when an input key appears
// multiple times so caller slices do not alias).
func (h *Coordinator) BatchGetKeys(ctx context.Context, keyspace string, keys [][]byte) ([]*pb.BatchGetResult, error) {
	if !ValidKeyspace(keyspace) {
		return nil, status(CodeInvalidArgument, "a valid Keyspace name is required")
	}
	if len(keys) == 0 {
		return nil, status(CodeInvalidArgument, "BatchGetKeys requires at least one key")
	}
	seen := make(map[string]struct{}, len(keys))
	unique := make([][]byte, 0, len(keys))
	for _, key := range keys {
		if !validKey(key) {
			return nil, status(CodeInvalidArgument, "invalid logical key")
		}
		k := string(key)
		if _, exists := seen[k]; !exists {
			seen[k] = struct{}{}
			unique = append(unique, bytes.Clone(key))
		}
	}
	slices.SortFunc(unique, bytes.Compare)

	batches, err := h.partitionKeys(ctx, keyspace, 0, unique, false)
	if err != nil {
		return nil, err
	}
	uniqueRecords := make([]*pb.Record, len(unique))
	if len(batches) == 1 {
		if err := h.executePartitionedKeyBatch(ctx, keyspace, batches[0], uniqueRecords, 0); err != nil {
			return nil, err
		}
	} else {
		workCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		batchErrs := make([]error, len(batches))
		sem := make(chan struct{}, min(len(batches), maxConcurrentBatchReads))
		var wg sync.WaitGroup
		for i, batch := range batches {
			wg.Add(1)
			go func(index int, item keyBatch) {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-workCtx.Done():
					return
				}
				if workCtx.Err() != nil {
					return
				}
				if err := h.executePartitionedKeyBatch(workCtx, keyspace, item, uniqueRecords, 0); err != nil {
					batchErrs[index] = err
					cancel()
				}
			}(i, batch)
		}
		wg.Wait()
		for _, batchErr := range batchErrs {
			if batchErr != nil {
				if ctx.Err() != nil && failureOf(batchErr) == nil {
					return nil, unavailable(ctx)
				}
				return nil, batchErr
			}
		}
		if ctx.Err() != nil {
			return nil, unavailable(ctx)
		}
	}

	out := make([]*pb.BatchGetResult, len(keys))
	used := make([]bool, len(unique))
	for i, key := range keys {
		idx, _ := slices.BinarySearchFunc(unique, key, bytes.Compare)
		rec := uniqueRecords[idx]
		if rec == nil {
			out[i] = &pb.BatchGetResult{}
			continue
		}
		if used[idx] {
			rec = proto.CloneOf(rec)
		} else {
			used[idx] = true
		}
		out[i] = &pb.BatchGetResult{Record: rec}
	}
	return out, nil
}

func (h *Coordinator) executePartitionedKeyBatch(
	ctx context.Context,
	keyspace string,
	batch keyBatch,
	dest []*pb.Record,
	splitDepth int,
) error {
	reply, err := h.batchGetShard(ctx, &pb.BatchGetRequest{Keyspace: keyspace, Keys: batch.keys})
	if err == nil {
		results := reply.GetResults()
		if len(results) != len(batch.keys) {
			return status(CodeInternal, "Store returned incomplete batch results")
		}
		for i, res := range results {
			dest[batch.startIndex+i] = res.GetRecord()
		}
		return nil
	}
	failure := failureOf(err)
	if failure != nil &&
		failure.Reason == pb.ErrorReason_ERROR_REASON_CROSS_SHARD &&
		splitDepth < maxAttempts && len(batch.keys) > 1 {
		subBatches, partErr := h.partitionKeys(ctx, keyspace, batch.startIndex, batch.keys, true)
		if partErr != nil {
			return partErr
		}
		for _, sub := range subBatches {
			if err := h.executePartitionedKeyBatch(ctx, keyspace, sub, dest, splitDepth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if failure != nil && failure.Code == CodeResourceExhausted && len(batch.keys) > 1 {
		mid := len(batch.keys) / 2
		left := keyBatch{startIndex: batch.startIndex, keys: batch.keys[:mid]}
		right := keyBatch{startIndex: batch.startIndex + mid, keys: batch.keys[mid:]}
		if err := h.executePartitionedKeyBatch(ctx, keyspace, left, dest, splitDepth); err != nil {
			return err
		}
		return h.executePartitionedKeyBatch(ctx, keyspace, right, dest, splitDepth)
	}
	return err
}

func (h *Coordinator) partitionKeys(
	ctx context.Context,
	keyspace string,
	startOffset int,
	sorted [][]byte,
	forceRefresh bool,
) ([]keyBatch, error) {
	baseHeaderBytes := protowire.SizeTag(1) + protowire.SizeBytes(len(keyspace))
	var batches []keyBatch
	var current [][]byte
	currentStart := startOffset
	var currentBytes int
	var route *cluster.ShardRoute

	for i, key := range sorted {
		entryBytes := protowire.SizeTag(2) + protowire.SizeBytes(len(key))
		if baseHeaderBytes+entryBytes > MaxMessageBytes {
			return nil, status(CodeResourceExhausted, "BatchGet key exceeds the 4 MiB request limit")
		}
		physicalKey := physicalPosition(keyspace, key)
		if route == nil || !contains(route.Range, physicalKey) {
			if len(current) > 0 {
				batches = append(batches, keyBatch{startIndex: currentStart, keys: current})
				current = nil
				currentBytes = 0
			}
			resolved, err := h.resolvePartitionRoute(ctx, physicalKey, forceRefresh)
			if err != nil {
				return nil, err
			}
			route = resolved
			currentStart = startOffset + i
		}
		if len(current) >= maxOperations || baseHeaderBytes+currentBytes+entryBytes > MaxMessageBytes {
			batches = append(batches, keyBatch{startIndex: currentStart, keys: current})
			current = nil
			currentBytes = 0
			currentStart = startOffset + i
		}
		current = append(current, key)
		currentBytes += entryBytes
	}
	if len(current) > 0 {
		batches = append(batches, keyBatch{startIndex: currentStart, keys: current})
	}
	return batches, nil
}
