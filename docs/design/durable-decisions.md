# Durable decisions and bounded state

[Issue #119](https://github.com/anaregdesign/hitch/issues/119) adopts this
contract for the v0.9.0 beta. It supersedes the old synchronous data-apply,
indefinite replay and single-shard public BatchGet requirements. The [release gates](../release-qualification.md#independent-performance-evidence)
separate service beta checks from independent-host qualification. A model or a green build alone does not
qualify an implementation.

## Failure model and publication

Use three voters in independent fault domains per group. Assume completed
syncs survive a crash. Tolerate loss of one Store, process crashes, partitions,
delayed, reordered and duplicated RPCs, and interrupted recovery. Require two
voters in each relevant group. A minority with no proof of authority must
wait within the deadline or fail. Multiple media loss requires a verified
backup. Keep mTLS, authorization, incarnation and Keyspace isolation.
Support one active storage format, reject unsupported data before mutation,
and use logical restore to fresh volumes for incompatible formats. Keep only
the v1 Protobuf namespaces and avoid release numbers in new application names.

A successful Apply has a unique irreversible decision reconstructible after
one failure. Every later strong read must observe it or a successor. A read
can wait for catch-up or resolve intents. A stale value or a partial write
is never an acceptable fallback. Use this same verdict for reads, retries,
recovery, CDC and relay. All mutations, business events and terminal outcome
belong to the same transaction. A failed guard returns one original zero-based
index and changes no business data. All puts share an equality-only revision
that never repeats across delete, recreate, move, split, merge or restore.

In stable, uncontended single-shard operation require one durable quorum
decision. Follow the [clock and ownership contract](concurrent-pipeline.md)
for local assignments, Catalog cuts and quorum mode. A reserved interval
alone cannot prove real-time order. Do not require a separate precheck
barrier on successful proposals.

For cross-shard commit, fix the participant set, digest of checks, effects
and publications, ownership epochs and proposed commit timestamp before
collecting final votes. Seals protect the full guarded set, including
negative and range observations. A seal binds the common timestamp and is
irrevocable. All seals on the complete manifest prove commit. A durable
rejection on one participant proves abort, and any missing vote means
unknown until resolved. Complete recovery by reading or atomically closing
missing slots on their owning quorums, with the same compare-and-set rule
as sealing. This path is mutually exclusive with the primary decision path
for a given attempt. Where only provisional prewrites are available, use the
durable primary protocol including rollback fencing. Never infer commit from
a partial list, a timeout, or unavailability of the original coordinator.

## Replica state and bounded work

See [Journal](journal.md) and [messaging](messaging.md) for persistence and
ownership transitions. Each group maintains C ≤ P ≤ A ≤ K per generation.
C is a verified checkpoint, P is the end of the durable state, A the applied
prefix and K the proven Raft commit index. Apply only committed commands.
The Journal holds terms, votes, membership and the entire suffix needed
from a retained recovery base. Persist the resulting state and P in **one**
Tarp batch. Include receipts, decisions, intents, read and admission floors,
ownership, event data and handoff progress. Advance progress on no-effect
entries. A notification wakes the worker, and the actual prefix determines
the remaining work. Replaying with fresh time or newly assigned IDs is unsafe.

Use a bounded per-replica FIFO of immutable effects and a single writer.
Drain adjacent work up to Tarp's encoded batch limit, keeping the final state
and index of each group. The initial per-shard pending budget is 32 MiB and
64 batches, with at most one additional batch under construction. Account
for the encoded operations and their count separately. Backpressure the
producer before exceeding either limit. Point reads may overlay the pending
writes on a single pinned base. Any snapshot-only reader must first fence
the entire captured prefix. Never expose an inconsistent mix of the two.
Fence before checkpoint pinning, topology changes, non-batch barriers and
generation replacement. Close drains and joins the worker. Unknown storage
outcomes stop service until reopening and revalidating P. Do not publish
the RAM index as durable evidence. Keep recovery generation and stale worker
writes mutually exclusive.

A current Scan records the applied index after the read barrier. Wait
through that index without holding either Machine lock. Cancellation
interrupts the wait. Recheck the generation, target, bounds, storage status
and pin budget before capturing the range index. A concurrent publication
can advance the snapshot beyond the original cut. Use its own intent count
and ReadView metadata even if a newer resolution is already visible in RAM.
A later pending frame alone cannot extend the required prefix. Historical
Snapshot and checkpoint fences still require their original cuts.

For a Prewrite, reserve the sorted keys immediately if they are free.
Before waiting on a busy key, release any provisional prefix and reject
only a proven irreversible conflict. After acquiring every key, subscribe
to state changes and inspect the applied view again. A wait can invalidate
a previous observation. Raft apply always checks the ordered state.

Start the materialization deadline at the enqueue time of the oldest
pending frame. Wait at most six milliseconds for more work. Stop waiting
at 16 frames, 256 KiB charged, one quarter of the entry limit, any drain barrier or any producer blocked
by capacity. The deadline bounds deliberate coalescing only. Count scheduler
and storage stalls separately. Tarp adds no delay for an isolated writer.

When a replica is already initialized, require an existing regular CURRENT,
a real generation directory and an initialized Tarp database. A lost selector
cannot be inferred from the applied index. In particular a split seed can
legitimately have index zero. Reject a missing selector before pruning any
staged generations, and fence uncertain generation publication until reopen.

Separate local restart, snapshot transfer and backup. Use immutable
content-checked checkpoint chunks with atomic root selection and reference
tracking. Every retained root must reach all required chunks and suffixes.
Collect a shared segment only after every group has released its live
intervals. Prioritize resolution, replay and GC under load, reserving space
and bandwidth before admitting foreground work. Track count, encoded bytes,
oldest age and release condition for each backlog. Keep per-shard fairness
and stop admission when projected debt exceeds the reserved budget. Temporary
overload must not require a full-store idle period to recover.

Distinguish resuming an unfinished cursor from starting a new history
pass. One fresh mutation during each pass can otherwise drive repeated
floor proposals at the shortest interval. Apply the per-shard
[maintenance schedule](../operations.md#mvcc-history-reclamation) without
extending a pending deadline on new input. Use one scan page of candidate
keys (1,024) as the initial mutation threshold. This is a scheduling
heuristic. A count of new mutations cannot bound bytes or prove that
GC service exceeds demand. Measure retained bytes and reclaim rate
together with foreground latency.

Before proposing Apply or Prewrite, refuse this dispatch with
`ResourceExhausted` if the replica's oldest unpersisted frame has waited
250 ms, a persistence limit has reached 75%, or the volume lacks projected
headroom. The client can still look up an earlier attempt. The refusal
does not certify the outcome of that attempt. Never block decision
resolution, replay, receipt lookup or maintenance on these admission checks.

Charge twice the request or command size plus 4 KiB. Deduct the Store's
minimum free-space reserve (64 MiB by default) and all outstanding charges
when sampling available space. Refresh after 100 ms or 64 MiB of charges.
Spend credit until the next sample even when a caller has returned.
Failed sampling grants zero credit. This estimate cannot prevent disk
exhaustion from follower replication, maintenance, write amplification or
unrelated processes. Honor the same storage error fences in these cases.
Expose `hitch_store_persistence_pending_bytes`, `_pending_frames`,
`_max_lag_entries` and `_oldest_seconds` with the same prefix. Count
`hitch_store_write_disk_rejected_total` and `hitch_store_write_backlog_rejected_total`
separately. The lag counts entries from P through A, excluding P.

## Retry and retention

Allocate an operation ID before dispatch, available to a replacement client.
Bind the original incarnation, authenticated subject, Keyspace, issuance
epoch, unique sequence, logical home and canonical request digest. Exclude
mutable routing fields. Recompute the binding before lookup, including on
repartition. Lookup before evaluating fresh checks. A concurrent replay
joins the same decision. Return the exact recorded result for successful,
conflicting, check-only, no-op and failed-condition outcomes. An effect-free
rejection addresses only that dispatch. An uncertain result stays Unknown
until the original decision is recovered. Never silently create a fresh ID
after uncertainty.

The initial admission window ends 60 seconds after issue. Retain the original
response for at least 600 seconds **after decision**, except for explicit
early release by its owner. Expiration never resolves a pending operation.
Advance a replicated closed-epoch floor and transfer it across topology
changes before deleting terminal records. A missing record at or below this
floor returns Expired, without inferring its old verdict. No per-operation
permanent tombstone. Use a trusted monotone time bound for retirement and
stop collection on clock uncertainty. Preserve live evidence for intents,
readers, backup, and Outbox independently of response expiration.

The concrete operation ID is 64 bytes. Encode issue time and start time as
two big-endian uint64 values, then a 16-byte random nonce and a 32-byte
SHA-256 digest. Start zero selects 1PC. Bind the authenticated coordinator,
incarnation and deterministic public body excluding its ID. The coordinator
is trusted to use only Catalog-issued nonzero starts. Its identity is
verified by mTLS. The digest alone grants no authority.

Assume clocks remain within five seconds of UTC. Account for both endpoint
errors with a 610-second minimum between observing a final outcome and
retiring it. Re-evaluate eligibility on every replica using the observation
time in the replicated command. Do not derive an expiry verdict from the SDK
clock. Carry the replicated time and certified retirement floor through
reopen, split and merge. Reject obsolete attempts and delayed rollbacks when
the receipt has been collected. Clock uncertainty suspends retirement.
For a first dispatch that is already expired, publish the replicated
clock observation with the rejection and applied index. Discard staged
mutations. This includes rejected primary prewrites. A later leader with
a clock one second behind cannot admit the same ID, even after restart.
Preserve the rollback path required to resolve orphaned secondaries.

## Read and collection semantics

Get is linearizable. BatchGet returns all keys at one serialization point,
in input order including duplicates and missing records. Single-shard reads
use one snapshot. Across shards, collect the records and then atomically
validate distinct revisions and absences in a guard-only transaction. Retry
a changed observation in full within the deadline. Reject oversized combined
responses. A shard-scoped ReadView cannot certify another shard. Independent
BulkGet and BulkApply report individual results and failures. Never silently
convert an oversized atomic operation to bulk processing. Preserve at least
128 combined checks and mutations, 4 MiB per logical request, 16 KiB per key
and 512 KiB per value.

Apply is strict serializable over the declared ReadSet and effects in one
Keyspace. Independent observations must be explicitly guarded. Validate
each range, including empty gaps, against a monotone change generation for
each covered interval, reserving the entire interval until final decision.
Revalidate ownership and prevent concurrent inserts, deletes and updates.
Cost or validation failure rejects the whole transaction. A changed coarse
generation may conservatively abort. Ordinary ReadView validation does not
pin history. An explicit Snapshot pins a common cut on all participating
shards for at most 60 seconds and fails on expiry without changing the cut.

Scan is linearizable per page. Budget 1,024 candidates or 4 MiB of candidate
keys and values plus at most one lookahead. Resume after the last fully
consumed physical position even on an empty page. Never consume a withheld
visible row or a pending intent. Bind the cursor to incarnation, Keyspace,
bounds and direction. Use a live index for current reads, retaining historical
access paths until readers, intents, read floor and backup all allow cleanup.
Retain the newest version at or below the floor until it can safely disappear.
A delete marker stored as a normal application value remains live. Avoid a
full history scan per update. Track debt by bytes and age and process a bounded
fair slice even during sustained writes.

Backup uses a separate renewable pin on a common cut and cannot publish
partial output on expiry. Include fences, unresolved work, retained outcomes,
Outbox, Topic and Group state at a consistent cut. Restore under a fresh
incarnation and reject old credentials for operation replay, revisions,
cursors and delivery tokens. Preserve existing Event IDs for reconciliation
with external effects.

## Implementation choices

In the default profile Catalog retains timestamp authority. In one Store the first
two concurrent 1PC turns proceed directly. Later arrivals can share a range
when an earlier call completes, at 64 turns or after 100 microseconds.
Allocate only for requests already waiting and discard cancelled assignments.
There is no speculative per-shard lease. An isolated turn still contacts
Catalog. The bounded clock profile assigns each 1PC turn locally.
See [cross-shard commit](atomic-commit.md) for the durable primary decision
and [replication](replication.md) for dispatch and image transfer.
The implementation uses the durable primary route for 2PC because
prewrites are provisional. Removing either quorum check requires a separate
ownership or final-vote proof.

Recovery tracks at most 64 tasks per Store and 17 per shard, including
running work. Reserve four Store slots and one shard slot for scans. The
other 16 shard slots fit one running batch of eight and one queued batch
of eight. A dropped notification leaves the work marker intact and requests
a refill on successful completion. Continue discoveries after scan batches
and retain the 150 ms periodic cursor across missed notifications. No hint
or queue entry authorizes a decision. Scan the union of the pinned Tarp
work keys and pending changes in byte order. Apply the latest operation per
key before pagination. Look up the matching primary in the same view and
revalidate authority and decision before acting. This avoids forcing a
flush solely to refill the recovery queue.

A range guard reserves the whole shard when the first protected prewrite
arrives. Require zero pre-existing intents and refuse new writes and splits
until all original intents on that shard resolve. Save that reservation in
the same state record, including during recovery. This trades concurrency
for a bounded representation with explicit protection of gaps. A guarded
scan accepts up to 128 pages with an aggregate 4 MiB encoded budget.

## Acceptance and counterexamples

Two fault histories require publishing state and progress together.
With durable zero and commands adding one and two, persisting the offset
alone recovers two, while persisting the effect alone recovers four. Only
atomic publication preserves three. Waiting on provisional prewrites gives
a second counterexample when a missing participant durably rejects. Finally,
an admission-based receipt timeout can expire before a delayed operation
completes. These failures motivate distinct progress, vote and expiry rules.

[Issue #122](https://github.com/anaregdesign/hitch/issues/122) separates
the four development targets below from the release decision. Preserve
and report misses. Require [independent workload evidence](../../benchmarks/README.md#independent-workloads)
for any performance claim or change to shipping defaults. Keep the
healthy-run safety rules, integration, failure, overload and
[artifact qualification](../release-qualification.md) checks for every beta.
Require the full independent-host endurance campaign below before a
non-beta release or production capacity claim. A downstream
client has its own adoption test and cannot substitute for Hitch workloads.

Run the short profiles on the same three-Store, two-data-shard, one-Catalog
Linux arm64 VM with fixed leaders, direct SDK, mTLS and 1 KiB per key.
Each two-shard operation updates one key per shard. Alternate the baseline
and candidate five times, 60 seconds after warm-up, including completion
drain. Meeting a development target requires all three thresholds together
in four of five runs with
zero errors, unknowns and mismatches in all healthy uncontended runs.

| Profile | Successes/s | p95 ms | p99 ms |
| --- | ---: | ---: | ---: |
| 1PC, 1 worker | 1000 | 2 | 5 |
| 1PC, 8 workers | 4000 | 4 | 10 |
| 1PC, 32 workers | 10000 | 8 | 20 |
| Two shards, 8 workers | 1500 | 12 | 30 |

Report scheduled, unsent, attempted, successful, conflicts, busy, timeout,
unknown, retries, p99.9 and maximum separately. Investigate p99 regressions
above 5% at matched actual input, including Get, misses, failing conditions,
hot keys, mixed and Scan. For downstream adoption test Flashlight's unindexed and covering writes,
composites, unchanged tuples, delete/recreate and multiple servers. Compare
complete document and query results. Test messaging off, on, multiple groups,
stalled consumer, failed relay and catch-up with separate confirmation times.

For each sustained profile use three independent hosts and live data at
least twice available RAM per replica. Fix resources, distribution and
backlog budgets before measurement. Run 24 hours at 70% of sustainable
30-minute throughput. Each five-minute window must complete 99.9% of
scheduled inputs, with zero unknowns when healthy. Final six-hour p99 must
stay within 1.2 times the first stable six hours. Run overwrite and ID churn
through at least six GC and checkpoint cycles. The final three post-GC means
must stay within 1.1 times the initial three, using one predefined collection
unit as the minimum denominator. Return to steady state within ten minutes
after all pins, delivery and retention obligations end. At twice and four
times normal load for five minutes, bound memory and queues and recover
success and p99 within 10% in 60 seconds. Lose a leader and require zero
lost acknowledged operations and service within five seconds of a healthy
quorum. Measure complete restart and restore separately. Record acknowledged
results externally and inject interrupted recovery, ENOSPC, torn tails,
delayed proposals, split, merge, restore and duplicate deliveries.

## Verification

- `Hitch.Decisions.coalesceSmallWave` bounds the default wait for a small wave after a completed pass.
- `Hitch.Decisions.resumeCursor` gives precedence to unfinished pages even with new mutations.
- `Hitch.Decisions.fixedVisit` checks that an early wakeup cannot slide a scheduled deadline.

- `Hitch.Decisions.reservedScanCounterexample` shows why a reserved slot prevents a full batch in an eight-slot queue.
- `Hitch.Decisions.pipelinedRecovery` gives the minimum capacity for two batches and a scan.
- `Hitch.Decisions.recoveryOverlaySplit` preserves the pointwise result through any publication boundary.
- `Hitch.Decisions.completionShadowsWork` removes a completed marker even when the base still contains it.

- `Hitch.Decisions.oldestDeadline` bounds collection even if arrivals continue.
- `Hitch.Decisions.scanAfterBarrier` shows that a later complete prefix includes the post-quorum cut.
- `Hitch.Decisions.scanIntentMismatch` exhibits an incorrect combination of a pinned index and newer intent metadata.
- `Hitch.Decisions.uncontendedPrewrite` checks omission of a redundant probe given irreversible conflicts.
- `Hitch.Decisions.demandDrains` removes deliberate delay on pressure or a fence.
- `Hitch.Decisions.chargedWithinSample` bounds cumulative reservations between volume probes.
- `Hitch.Decisions.observationRetention` accounts for both clocks in the post-decision window.
- `Hitch.Decisions.staleClockClosed` rules out reopening a retired operation with a stale log entry.
- `Hitch.Decisions.rejectedClockRollback` exhibits a slower leader admitting a previously rejected operation if the clock is discarded.
- `Hitch.Decisions.rejectionFence` preserves rejection with the clock included in the applied prefix.
- `Hitch.Decisions.certifiedFloorAfterMerge` transfers the closed prefix through a merge.
- `Hitch.Decisions.noPhantomBeforeDecision` excludes mutations and splits while the guard is reserved.
- `Hitch.Decisions.resolvingLastLock` identifies the exact release boundary.

- `Hitch.Decisions.crashDuringFlush` gives replay equivalence for either atomic publication outcome under deterministic evaluation.
- `Hitch.Decisions.flushPreserves` preserves the pending-prefix accounting invariant and the visible state.
- `Hitch.Decisions.offsetOnlyLoss` and the data-only example exhibit the two invalid orderings.
- `Hitch.Decisions.immutableCommit` preserves the decision under immutable final evidence with a fixed complete manifest.
- `Hitch.Decisions.noPreparedACK` excludes provisional votes from the fast path.
- `Hitch.Decisions.retiredNeverExecutes` fences an expired epoch even after the receipt has been removed.
- `Hitch.Decisions.consistentBatch` derives ordered output from successful atomic guard validation.
- `Hitch.Decisions.rangeStable` excludes cancelling changes when every range mutation increments its generation.
- `Hitch.Decisions.scanResume` preserves the visible sequence across a candidate boundary.
- `Hitch.Decisions.protectedHistory` respects the oldest reader and backup floor.
- `Hitch.Decisions.leaseCannotRenewOnRead` excludes sliding snapshot expiry.
- `Hitch.Decisions.bounded` preserves reserved capacity and upper bounds under admission.
- `Hitch.Decisions.drain` establishes strict progress given surplus service.

The models abstract storage atomicity, certificate authentication, immutable
participant sets, allocator fences and the correspondence between serialized
commands and their effects. Audit those assumptions against the Go paths and
exercise the histories above. Time and throughput targets require measurement.
