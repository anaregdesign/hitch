# Concurrent write and recovery contract

[Hitch #121](https://github.com/anaregdesign/hitch/issues/121) refines
[durable decisions](durable-decisions.md) together with
[Tarp #233](https://github.com/anaregdesign/tarp/issues/233). The operating
profile below changes timestamp authority. Every successful write still
requires ordered application of a durable data quorum decision.

## Time and ownership

A cached interval can reverse two non-overlapping writes on different
shards. A leader with timestamps 6–8 could accept a fresh write after a
different leader has returned 9. A local maximum, even persisted across
election, does not address this case.

The default profile keeps the quorum Catalog oracle. For a deployment
with a common bounded time source, set HITCH_STORE_CLOCK_UNCERTAINTY_US
to the same canonical positive integer D in 1..5000 on every Store. Use
Store IDs 1..2048 and a single live process per identity. Bind D to disk
identity and check it on authenticated peer requests. Provision this at
cluster creation. Do not change it on an existing cluster. An external
time authority must guarantee that real time lies within Unix microseconds
± D at every sample, including restart, suspension, failover and leap
handling. Fence the process before losing that guarantee. A configuration
value cannot detect silent clock errors. An unqualified cluster must leave
the setting unset. This profile trades a local time wait for a remote RPC.

Use 64 µs buckets of 262144 consecutive timestamps. Catalog owns offsets
0..131071 and each Store s owns 64 offsets beginning at 131072 + 64(s−1).
One 1PC turn gets 1..64 consecutive positions in a fresh local bucket
shared across the Store's data leaders. Choose a bucket strictly above the
current upper time bound, the bucket of every required fence and the
last local assignment. Do no Catalog work. Before submitting any command
or handing out a timestamp, wait for the lower time bound to reach that
bucket. Later calls see a strictly greater bucket even on a new owner
or after restart. Reject exhaustion, excessive lookahead and cancellation
without exposing an assignment. Recheck ownership and MVCC fences at
ordered apply. A delayed command loses to a later read fence.

Catalog confirms authority for each ordinary allocation. Give each call
a fresh bucket, using at most 65536 offsets. The term may reserve up to
128 buckets ahead with a quorum high-water update. Discard all unused
buckets on a new term. A Catalog high-water mark covers its own grants
and can lag 1PC. To open a snapshot or backup, exclude other Catalog
grants, burn the reserved tail and durably reserve a new aligned bucket
past current upper time. Wait before publishing the pin at the next
offset. Retries keep the original pin. Finish authority checks in the
same term. A retirement round takes a fresh time-ordered cut and still
requires all participant acknowledgements. The cut alone cannot remove
a record. Existing snapshot, backup and intent holds remain binding.

## Joint execution

1. Allocate the single-shard turn locally. For the eligible two-shard
   case use [secondary evidence and the primary decision](atomic-commit.md).
   The primary and secondary continue to use the Catalog timestamp domain.
2. [Overlap local Journal and peer replication](replication.md). Each
   participant certifies only its own command. A secondary receipt is
   insufficient for transaction success. A reply can precede Tarp
   materialization because the committed suffix is retained.
3. Coalesce state frames up to 16 frames, 256 KiB, a quarter of the
   entry budget or 6 ms from the oldest enqueue. A fence or blocked
   producer interrupts the wait. At half of any queue budget or age
   25 ms, limit each history and terminal slice on that shard to one
   page, with the original independent cursor for each. Keep the 75%
   foreground admission threshold and the hard disk and safety gates.
   Allow up to 8, 32 or 128 pages at ordinary pressure, foreground or
   idle load. A bounded queue limits RAM. Drain requires service above
   arrivals and a healthy quorum, disk and scheduler.
4. On independently qualified ordered storage only, Tarp can persist
   a group and its checked selector with one sync. Other media use
   two barriers. After an uncertain result stop and validate on reopen.
   Never install a selector for data that cannot be verified. Advance
   the durable prefix only through a successful whole group.
5. Retain the Journal through a verified cut. Reuse identical immutable
   chunks for [replica transfer](replication.md), checking actual bytes
   and the full root. Permit trimming only behind the selected checkpoint
   and every live pin. Logical GC still requires the MVCC and transaction
   floors, independently of Journal trimming.

The composition abstracts participant commands at their completed
replication boundary and counts persistence work in frames on a single
ordered stream. The witness interleaves a 1PC command with two participant
commands, groups their abstract effects, selects a checkpoint and reuses
a chunk. Separate physical groups have separate prefixes. The proof
assumes the Raft, clock, media and digest contracts. It establishes
compatibility and safety in the model. It does not establish Go refinement,
a machine's time or storage guarantees, or a latency or throughput target.
Keep the [release gates](durable-decisions.md) for the actual binaries.

## Verification

- `Hitch.ConcurrentPipeline.disjoint` separates Store lanes and ordinary grants.
- `Hitch.ConcurrentPipeline.externalOrder` orders completed and later allocations.
- `Hitch.ConcurrentPipeline.staleBlock` exhibits reversed cached intervals.
- `Hitch.ConcurrentPipeline.noEarlyTrim` rules out trimming an unverified suffix.
- `Hitch.ConcurrentPipeline.grantHandoff` discards unissued Catalog positions.
- `Hitch.ConcurrentPipeline.catalogCut` separates pin and data offsets.
- `Hitch.ConcurrentPipeline.fairSlice` bounds each eligible cursor's service.
- `Hitch.ConcurrentPipeline.drains` gives the strict service condition.
- `Hitch.ConcurrentPipeline.interleaving` preserves decision and prefix invariants.
- `Hitch.ConcurrentPipeline.simultaneous` constructs a joint successful trace.

Run clock-boundary, election, duplicate, interrupted transfer, pressure,
race and reopen tests. Measure RPCs, commands, syncs, reused bytes and
debt along with ACK rate, tail latency, unknown results and readback.
