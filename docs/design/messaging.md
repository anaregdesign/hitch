# Transactional messaging

[Hitch #119](https://github.com/anaregdesign/hitch/issues/119) separates
three durability boundaries. A successful Apply or Publish means the
source decision and its obligations are recoverable. A Topic offset
identifies a durable partition append. A Group ACK records the consumer's
completed prefix. Each can survive a lost reply. Replica persistence uses
its own applied and persisted frontiers. Neither Group lag nor Topic
retention pins the Raft journal.

## Source decision

Use a dedicated authenticated coordinator per messaging principal, either in the trusted application or in every Gateway. A deployment declares bootstrap Topic identities, partitions,
publishers, bootstrap Group membership, CDC ranges, capacity and retention before
traffic. All voters must agree on that policy. Reject unauthorized
combinations of principal, Keyspace, Topic and Group. Keep peer handoff
RPCs restricted to Store identities. A credential shared by several
applications grants them the same authority. Expose no internal feed.

A Publication specifies the immutable destination, logical ordering key
and payload. Apply binds each Publication to a mutation on that key.
Standalone Publish uses the same ordering key with no user value change.
The 4 MiB logical request limit includes publications and, for prepared
requests, the standard 64-byte operation ID. For a prepared Apply through Gateway, exclude only its
verified 32-byte tag. Allow at most 128 checks and mutations combined,
128 explicit publications, 16 KiB per key and 512 KiB per payload. Reject
malformed, oversized and unauthorized requests before dispatch or durable
mutation. Never split an atomic request. There is no Topic counter in the source transaction.

Assign each event a deterministic identity from the original cluster
incarnation, authenticated operation identity, Keyspace and ordinal.
Preserve that identity when routing or restoring the obligation. Reserve
disjoint ordinals for explicit and CDC events. Retrying the same event
with different canonical bytes fails. CDC includes only committed user
mutations in registered half-open ranges. Exclude a delete of an absent
key, aborted writes, checks, internal metadata and ACKs. Explicit
publications remain distinct from the CDC projection.

Use private records addressed by the mutation's physical position. The
source participant accounts for its obligations before it can promise a
commit. Reserve outstanding bytes on prepare and convert them on commit
or release them on rollback. Reject further work that would exceed the
budget. Preserve accepted work until confirmed handoff. Unrelated keys
without a publication or CDC obligation can still commit. Confirmed
events and the user mutations share one decision. A pending intent
remains private. Recovery publishes the matching secondary obligations
only after establishing the irreversible transaction decision. The ordinary single-shard
transaction remains eligible for 1PC.

## Storage and ordered apply

[#135](https://github.com/anaregdesign/hitch/issues/135) separates the
immutable event data from the state that changes on each ACK. Use one
immutable row per event. A segment can reduce row overhead, but a mutable
tail rewrites existing payloads and couples collection of neighboring
events. Measure the extra keys and reads of individual rows.

* Route private rows by their original address, including through split,
  merge and checkpoint installation. A Topic anchor records the exclusive
  tail, retention floor, progress reference, reclamation fence, policy
  and Group references. A Group
  update writes the changed position and replaces its reference without
  copying any other Group value. The log is addressed by partition and
  offset. Offsets never wrap or restart.
* Outbox metadata records the queue generation and the live interval.
  Address immutable events by ordering key, generation and ordinal. Use
  a fresh generation after draining a key. Append only new obligations,
  retire only a verified head prefix, and charge active data and reserved
  capacity to the shard. Preserve single-participant 1PC.
* Replicate a Topic delta containing the new metadata, changed Group
  rows, newly retained events and the exclusive trim boundary. Compare
  the expected revision before applying. Keep prior metadata and
  referenced rows for every supported read or backup cut. Reclaim
  unreachable rows in bounded work below the read floor. Group lag
  retains log rows, never a Raft journal position.
* Evaluate each command against the pinned Tarp base and all earlier
  applied frames. Publish complete frames with their applied index and
  wake the matching streams only after success. The persistence worker
  may combine frames. Replay after a crash starts at the durable index.
  A stale snapshot must never resurrect a retired prefix or hide an ACK.
  Preserve the existing pressure bounds and synchronous path for an
  oversized frame. Flush before operations requiring a persisted cut.
* Allocate one timestamp per accepted transfer, retirement or Group
  transition. Use the Catalog by default. With verified clock uncertainty,
  use the Store's existing local time lane and wait out uncertainty before
  submission. Allocate after authority checks and above the shard fence.
  Reject a proposal overtaken by a fence or a later commit. Never retain
  unused timestamp grants across a backup or ownership change.

## Relay, fencing and recovery

The ordering lane is the Keyspace, immutable Topic identity and ordering
key. A single source key can serve several Topics in strict queue order.
A global timestamp cursor would lose a delayed secondary that resolves
below it. Independent keys may interleave. Partition offsets order
appends. Different partitions can expose one transaction at different
times. Use one envelope when simultaneous receipt matters.

1. Pipeline up to two jobs per destination and eight per Store. Reserve
   a key for only one local job. Combine available same-destination heads
   of one source Shard and Keyspace, without a collection delay. Bound
   each offer to 32 keys, 128 events and one queue byte budget.
2. Follow the [producer lane protocol](producer-sequence.md). Verify
   all heads at one source cut. Record the fitting prefixes in one lane
   with the existing partition tail as its sequence.
3. Replay confirmed prefixes independently of the grouping, including
   after Split or complete trim. A longer offer returns the original
   interval. Collect a lane only with proof for all its members.
4. Retire the confirmed subset together under the original target,
   term and per-key sequence and digest. Preserve suffixes. Retry a
   definitive timestamp collision once locally. Recover uncertain
   results by scanning durable heads after failure or Leader change.

Freeze routing until outstanding obligations drain and old authority is
revoked. A reused name must never acquire events for a previous Topic.

### Wakeups and recovery

[Hitch #129](https://github.com/anaregdesign/hitch/issues/129) uses
notifications to schedule work. The Outbox and the partition state remain
authoritative. Relay scans at startup and after a change of Leader. Applying
a source change wakes Relay. An applied partition change wakes the relevant
streams. A waiter registers **before** reading durable state and keeps its
registration through the read. If the scan misses a racing change, a
pending signal causes another check. Multiple signals can share one
wakeup. Clearing a signal after the read could erase the only notification.

Arm each waiter before proposing a delivery. Wake it on initial
uncertainty, a missing Group, epoch, lease or cursor change, a retention
gap, or new work it can issue within its credits. An unrelated Group ACK
alone must not force a recheck. Waiters keep hints and no event payloads.
Never clear a latched signal. A failed proposal closes the attempt.

A protected pin can keep the physical floor behind a Replay Group's
readable floor. When arming a waiter with outstanding work, sample the
acceptance time at its cursor and the effective Group TTL. On an applied
change at or beyond that expiry, recheck even a full delivery window.
For a narrower Group byte limit, also recheck on any append since the
sample. The notice carries no Event data. The quorum read determines
whether to return `OffsetExpired` ([#174](https://github.com/anaregdesign/hitch/issues/174)).

Verify source heads concurrently outside the partition writer gate.
Under that gate recheck replica, target, term, collection watermark and
individual receipts against fresh state. Preserve intervening ACKs,
trims and appends. Compare the latest revision at apply and release
the gate before stream sends.

Scan pages of up to 32 pending keys per leader shard. Let other lanes
make progress while a peer is slow. Retry blocked work even without new
writes. Recheck after 100 ms on a failed idle pass and after 5 seconds on
a quiet Store. Signals can interrupt either wait.

A backup cut includes pending sources, destination history, receipts,
transfer progress, assignments and acknowledged Group positions. A cut
between append and source retirement retains the retry evidence. Abort an
export if the cut cannot be certified. Restore preserves Event IDs and
rotates authority with the cluster incarnation. Old ACKs must fail.
Restart and Leader changes discard local signals and transport state.
Rescan the recovered state before waiting. Delivery guarantees after
restore begin at the certified cut. Reconcile external effects and any
post-cut writes separately before resuming delivery.

## Consumption and retention

See [durable subscriptions](subscriptions.md) for mixed protection, dynamic
Group grants, assignment, replay, filtering, NACK and local atomic effects.
The following bootstrap examples assume no administrative overrides or
quarantines.

`Subscribe` is a server-streaming RPC for one Group and one partition.
`Ack` remains a separate unary RPC. The first response confirms the
assignment as soon as the Store checks it. It carries either a bounded
delivery or an empty readiness frame. While idle, the Store checks its
30-second lease and sends an empty heartbeat at the half-lease interval.
Neither an empty frame nor receiving a delivery advances a Group.

After every frame the stream can act on a pending wake immediately.
Any relevant wake during a send stays latched. The next read uses the
durable Group cursor and batches already available events up to the
event and byte limits. Never delay a recheck to collect future writes.
The only scheduled waits on an open subscription are idle lease renewal
and the outstanding ACK deadline. Quorum reads, contention and network
latency can still delay delivery. Short batches can require more
replicated assignments and ACKs during a burst.

Use one protocol for windows of 1 to 16 outstanding ranges. A zero
`MaxInFlight` selects one. The event and byte credits bound the entire
window. Persist each issued range's exclusive end, unpredictable 32-byte
token, fixed deadline, encoded size and completion mark. The committed
cursor starts the first range. Each next range starts at the previous
end. The first event in a frame identifies its start. `NextOffset`
reports the durable cursor and can precede that start. A heartbeat
consumes no credit. The oldest outstanding deadline governs expiry.
New work and reconnects cannot extend an existing deadline.
If an ACK leaves ranges outstanding, the first remaining range supplies
the lease deadline. An ACK that drains the window preserves the lease
deadline in effect just before that ACK. Until renewal or a new issue,
a retry of the last successful vector is fenced at or after that deadline
([#176](https://github.com/anaregdesign/hitch/issues/176)).

ACK only durably processed whole ranges. `AckCompleted` submits a
nonempty vector of distinct tokens in one RPC. Validate the whole
request before mutation. `Ack` submits one token. Mark the matching
ranges complete and advance over only the contiguous completed prefix.
With events 10 and 12 complete and 11 outstanding, the cursor stops at
11. Completed ranges behind a gap still consume all credits. Repeating
the last successful vector in the same order and assignment is
idempotent. Owner, principal, incarnation, Topic, Group, partition and
assignment epoch fence the tokens.

Within an assignment, replay only incomplete ranges in order on
reconnect with the same boundaries, tokens and deadlines. Require
sufficient credits for the whole outstanding window. A lost ACK reply
can mean that the durable position already advanced. Expiry, takeover
or restore fences stale tokens. Start the new window at the durable
cursor and permit re-delivery of the entire uncommitted suffix, including
previously marked ranges. Each new range has a 30-second deadline.

Replay Topics apply the earlier of the time and byte retention limits.
If the next required offset has expired, return `OffsetExpired`. Never
skip silently. Protected Topics instead retain every unacknowledged event.
External delivery is at least once while retained given a stable quorum,
fair retries, adequate credits and enough recovery throughput. The consumer
must record the event identity with its business effect or use an
idempotent downstream operation. Losing an ACK after a successful charge
can cause the consumer to receive that event again.

### Protected delivery

Choose `retain_until_ack` ([#126](https://github.com/anaregdesign/hitch/issues/126))
when every configured Group needs the complete stream. Each partition starts
with an exclusive end offset of zero. A Group that has never connected counts
as having acknowledged zero events. Neither time, reassignment, nor restore
of the same cut can advance a Group. On first connection, omit the start
offset or supply zero. A nonzero initial offset is invalid. Subsequently
omit the start offset to resume the durable position.

A prefix advance commits the new exclusive position and removes exactly the
history before the minimum position across **all** configured Groups in
one quorum decision. Delivery alone frees no space. Offsets never restart
after an empty queue. Even when every Group has acknowledged the last
event, retain its handoff receipt independently. An uncertain Relay can
then recover the original offset without appending or delivering it again.
A consumer with a stale token must reacquire its assignment after restore.

If the next event would exceed the partition byte limit, reject the
append without changing the history, receipt or end offset. The source
keeps the committed obligation and retries. A successful Apply need not
wait for partition space. A stalled Group can eventually exhaust the
bounded Outbox and cause new writes carrying obligations to fail. Resume
**all** delayed consumers to free capacity. There is no timeout skip. Administrative release requires
an explicit, audited cursor check. A slow Group can block an entire partition, other
Topics on the same source key and other writers sharing the shard budget.
Relay continues scanning other keys after a rejected append. This provides
no throughput guarantee for an individual key under sustained contention.

## Store policy

Leave `HITCH_STORE_MESSAGING` unset to disable messaging. To enable it,
set the same JSON array on every Store before bootstrap. For example,
the following policy authorizes the `merchant` coordinator to publish to
`orders` and two independent Groups to consume it. The optional CDC
registration also captures keys in the half-open byte range `[a,c)`.
The example uses one partition so each Group needs only one worker.

```json
[
  {
    "keyspace": "shop",
    "id": "orders",
    "partitions": 1,
    "publishers": ["merchant"],
    "groups": {"billing": ["bank"], "audit": ["auditor"]},
    "retention_bytes": 1048576,
    "retention_millis": 60000,
    "cdc": {"start": "YQ==", "end": "Yw=="}
  }
]
```

Use the coordinator IDs in the mTLS credentials. A CDC registration
exposes committed values in its range to every authorized Group. Omit
`cdc` for explicit publications only, use `{}` for the entire Keyspace
or supply base64 endpoints. Omit publishers for a CDC-only Topic. The
bootstrap array is limited to 1 MiB. Online definitions use
[revision-pinned Topic administration](online-topics.md). Use positive
uint32 partition counts and up to 65,536 Group slots per partition,
subject to metadata capacity. Choose 1–67,108,864 retained event bytes per partition. Keep Store
clocks synchronized for assignment leases. The default replay policy
requires `retention_millis` from 1 ms to 365 days. Its partition leader
applies time expiry on access and byte expiry on append.

For a protected Topic set `retain_until_ack` to `true` and omit
`retention_millis` or set it to zero. For example, to retain up to
1.5 MiB of encoded events in each of four partitions for one Group, set
`HITCH_STORE_MESSAGING` to this array on every Store before bootstrap.

```json
[
  {
    "keyspace": "shop",
    "id": "orders",
    "partitions": 4,
    "publishers": ["merchant"],
    "groups": {"billing": ["bank"]},
    "retention_bytes": 1572864,
    "retain_until_ack": true
  }
]
```

Size each partition for the peak encoded arrival rate times the longest
expected ACK interruption, including reassignment. With 200 bytes per
event and 1,000 events/s on one partition, 1.5 MiB fills in under eight
seconds, sooner than the 30-second assignment expires. Protected delivery
then accumulates pending work at the source. Adding partitions does not
spread one hot ordering key. Test outage and recovery with production key
skew, event sizes, Group count and sustainable consumer throughput.

Store identity binds the parsed policy fingerprint. Keep array order
stable. Every Store checks that fingerprint on peer RPCs, including
Raft messages. A mismatched voter cannot participate with matching
peers. An agreeing quorum can keep serving. Restart with the original
policy. Online policy changes, Topic deletion and partition resizing
are unsupported. Use the original policy on every restore voter.
The restore mount pauses Relay, Subscribe and Ack through
[isolated verification](../operations.md#online-backup-and-isolated-restore).
Reconcile external effects before restarting without the mount and
reopening consumer access. Reissue subscriptions in the new incarnation.

## SDK examples

Here `space` is the SDK Keyspace handle for `shop`. Import
`github.com/anaregdesign/hitch/sdk`. In these snippets
`save` durably stores the complete prepared protobuf request before
dispatch. Use the publisher credential for the write.

```go
key := []byte("orders/42")
pub := &sdk.Publication{TopicId: "orders", Key: key, Payload: []byte("paid")}
op, err := space.PrepareApply(ctx, &sdk.ApplyRequest{
    Mutations:    []*sdk.Mutation{sdk.PutMutation(key, []byte("paid"))},
    Publications: []*sdk.Publication{pub},
})
if err != nil {
    return err
}
if err := save(op); err != nil {
    return err
}
result, err := space.Apply(ctx, op)
```

Inspect the Apply result for an applied decision. A failed condition
produces no events. For a standalone message use
`op, err := space.PreparePublish(ctx, pub)`, save `op`, then call
`space.Publish(ctx, op.OperationId, pub)`. For either form use
`space.LookupApply(ctx, op)` with the saved request and the same identity
after an uncertain reply. An expired or unknown result does not authorize
a fresh operation. BulkApply runs independent Apply requests, so
each publication belongs to its own request. There is no ordering
between those requests. Direct and Gateway both support Publication with
`Apply` and standalone `PreparePublish` followed by `Publish`. The
`ApplyMutations` helper cannot attach explicit publications. Registered
CDC follows committed mutations regardless of the write entry point.

Use the `bank` credential for this consumer. Persist each Event ID
atomically with its downstream effect in `processOnce`. A CDC event
has a non-nil `Change` containing the committed mutation. A Publication
has an application payload. Keep receiving after empty frames.

```go
sub := sdk.Subscription{TopicID: "orders", Partition: 0, Group: "billing", Consumer: "worker-1"}
stream, err := space.Subscribe(ctx, sub, nil, 32, 1<<20)
if err != nil {
    return err
}
defer stream.Close()
for {
    d, err := stream.Receive()
    if err != nil {
        return err
    }
    if len(d.Events) == 0 {
        continue
    }
    for _, e := range d.Events {
        if err := processOnce(e.EventId, e.Publication, e.Change); err != nil {
            return err
        }
    }
    if _, err := space.Ack(ctx, sub, d.AckToken); err != nil {
        return err
    }
}
```

Use one stream per zero-based partition and a unique Consumer name per
worker. Routing takes the first four bytes of SHA-256 of the key as a
big-endian integer modulo the partition count. Choose credits of 1–128
events and 1 byte to 4 MiB of encoded events per window. The byte
credit must fit the next event. Both credits must fit an existing range
on reconnect. Reduce the credits for future ranges if the consumer cannot
finish and ACK a full delivery within its lease.

`Subscribe` validates local arguments. The first `Receive` opens the RPC.
On a transient transport or routing failure, `Receive` retries while the
context is live, refreshing the route and backing off with jitter up to
2 seconds. By default a competing owner's `ABORTED` ends the attempt.
Set `sub.WaitForAssignment` to wait for an applied change or lease
expiry during opening. A waiting handshake allows at least 40 seconds
per attempt, subject to the caller deadline. To fence a delayed open,
set `sub.ExpectedAssignmentEpoch` from Inspect. After closing and joining
receives, call `space.ReleaseAssignment(ctx, sub, d.AssignmentEpoch)` with
`sub.ClusterIncarnation` pinned to the successful frame. See
[graceful handoff](assignment-release.md) for the complete protocol. Cancel the
context or call `Close` to stop receiving. The SDK never sends an ACK
automatically.

A nil initial offset starts at the oldest retained event, always zero for
a new Group on a protected Topic. A pointer to zero requires complete
history. The SDK preserves the requested start until the first valid
frame, including an empty one. On later reconnects it omits the start
offset so the Store resumes from the durable ACK. Use nil when reopening
an established Group yourself. On replay Topics, if
`errors.Is(err, sdk.ErrOffsetExpired)`, compare
`d.NextOffset` and `d.OldestOffset` and reconcile missing effects from
an external archive. There is no automatic reset or built-in archive.

## Implementation limits

A Store defaults to 256 local subscription streams across both APIs.
See [subscription admission](subscription-budget.md) for limits and tuning. Each authoritative
check has a 3-second budget and each stream send has a 5-second budget.
These limits bound work held by slow or disconnected consumers. A
transport failure discards local state. An unresolved range remains
available according to the Topic's retention policy.

The source queue spans Topics on the same key. An unavailable destination
can delay that key and other keys on the same destination partition.
Bound pending and reserved source bytes to 64 MiB per shard and each
encoded queue to 1.5 MiB. Account for physical keys and reservations
before acceptance. Keep the logical partition image within 1,984 KiB.
Retain only bounded working sets during transfers, replay, backup and
garbage collection. A retention deadline bounds replay visibility.
Physical cleanup depends on backup pins, the read floor and compaction.

## Observability

Use `Delivery.EndOffset - Delivery.NextOffset` for Group lag at each
frame, `Delivery.OutstandingBytes` for the unacknowledged encoded bytes
in that delivery and `Delivery.OldestOffset` for the retained floor.
These values stay scoped to the authorized Group and partition.

Compare the rates of `hitch_store_relay_scans_total` and
`hitch_store_subscription_checks_total` during idle and active periods.
`hitch_store_subscription_streams` reports the current local stream count.
Track the delay from source commit to first receipt separately from the
delay through the Group ACK.

On each Store, `hitch_store_outbox_bytes` sums reserved and pending
bytes on local shard leaders. Check `hitch_store_outbox_unsampled_leaders`
after restart and changes of ownership. A nonzero value indicates
incomplete accounting until the first scan.
`hitch_store_outbox_oldest_observed_unix_millis` reports the oldest
source admission time observed at queue heads in the previous or current
Relay scan, or zero when there is no observation. For 2PC this includes
time spent prepared. Check `hitch_store_relay_failed_attempts_total`
and `hitch_store_relay_handoffs_total` for failed scans or retries and
confirmed source retirements. Checkpoint family samples separate Topic,
Outbox, reservations and private history. Group, key and payload contents
never appear as metric labels.

## Verification

- `Hitch.Messaging.Lanes.delayed_quorum` covers same-partition appends during verification.

- `Hitch.Messaging.Progress.joint_trace` and `Hitch.Messaging.Progress.joint_recovery` preserve the joint safety invariant over legal committed transitions and restored prefixes.
- `Hitch.Messaging.Progress.materialize_prefix`, `Hitch.Messaging.Progress.replay_after_flush` and `Hitch.Messaging.Progress.no_early_release` separate visibility from permission to release journal entries.
- `Hitch.Messaging.Progress.changed_retry_shape` and `Hitch.Messaging.Progress.partial_retirement_strands_receipt` check retry and retirement boundaries.
- `Hitch.Messaging.Progress.hole_at_eleven` and `Hitch.Messaging.Progress.replay_order_matters` check completion across a gap and ordered replay.

- `Hitch.Messaging.Progress.isolated_update` preserves the log and all unrelated Group positions.
- `Hitch.Messaging.Progress.protected_minimum` and `Hitch.Messaging.Progress.unopened_pins_zero` constrain reclamation across every configured Group.
- `Hitch.Messaging.Progress.push_safe`, `Hitch.Messaging.Progress.sweep_safe` and `Hitch.Messaging.Progress.update_safe` preserve the shared partition and credit bounds.

- `Hitch.Messaging.Progress.immutable_offsets` preserves every prior log entry during append.
- `Hitch.Messaging.Progress.tail_does_not_change_proof` preserves authority for a prefix as the queue grows.
- `Hitch.Messaging.Progress.atomic_retirement` retains exactly the unconfirmed suffix.
- `Hitch.Messaging.Progress.reservation_bound` accounts for pending and reserved work through commit and rollback.
- `Hitch.Messaging.Progress.no_overlap` excludes overlapping fresh handoffs from one ordering key.
- `Hitch.Messaging.Progress.replay_after_trim` and `Hitch.Messaging.Progress.confirmed_exact` recover the original accepted interval after a lost reply.
- `Hitch.Messaging.Progress.replay_cannot_append` keeps a pending receipt until retirement.
- `Hitch.Messaging.Progress.independent_destinations` and `Hitch.Messaging.Progress.parallel_budget` permit concurrent disjoint work within limits.
- `Hitch.Messaging.Progress.issue_bounded` and `Hitch.Messaging.Progress.old_deadline_pins_window` keep new ranges within credits and prior deadlines.
- `Hitch.Messaging.Progress.prefix_only` and `Hitch.Messaging.Progress.ack_preserves_credit` keep gaps charged until the contiguous prefix completes.
- `Hitch.Messaging.Progress.ack_atomic` and `Hitch.Messaging.Progress.lost_reply` constrain vector completion and exact retry.
- `Hitch.Messaging.Progress.drained_retry` fixes the exact retry cutoff for an empty window before its next transition.
- `Hitch.Messaging.Progress.staggered_ack_deadlines` distinguishes a partial ACK from a vector that drains two ranges.
- `Hitch.Messaging.Progress.same_assignment_retry` fixes outstanding ranges within the assignment.
- `Hitch.Messaging.Progress.stale_token` and `Hitch.Messaging.Progress.overdue_ack` reject stale assignments and expired windows.

- `Hitch.Messaging.obligations_iff` characterizes the ordered explicit and registered CDC projection.
- `Hitch.Messaging.recovery_prefix` proves monotone handoff, append and epoch frontiers with an immutable history prefix across any sequence of modeled steps.
- `Hitch.Messaging.committed_deliveries` excludes aborts, unresolved attempts and internal traffic.
- `Hitch.Messaging.no_handoff_gap` accounts for pending and transferred positions including the overlap that requires a receipt.
- `Hitch.Messaging.uncertain_handoff_retries` identifies a durable append with no source confirmation.
- `Hitch.Messaging.changed_payload_rejected` excludes a conflicting body for the current head.
- `Hitch.Messaging.old_relay_fenced` excludes older epochs after a transfer of authority.
- `Hitch.Messaging.premature_retirement_loses_evidence` exhibits a gap when the source retires on send.
- `Hitch.Messaging.offer_credit` bounds a delivery under both credit limits and the retained interval.
- `Hitch.Messaging.expires_without_seek` rejects a cursor below the retained floor.
- `Hitch.Messaging.no_ack_gap` binds advancing ACKs to one current delivery.
- `Hitch.Messaging.duplicate_ack` proves idempotence of repeated ACKs.
- `Hitch.Messaging.restored_or_reassigned` protects new scope and assignment epochs.
- `Hitch.Messaging.reserved_handoff` preserves the byte budget under reservation conversion and concurrent retirement.
- `Hitch.Messaging.late_secondary_skipped` demonstrates the timestamp cursor counterexample.
- `Hitch.Messaging.redelivery` resumes an unacknowledged delivery after reassignment with adequate credits.
- `Hitch.Messaging.Protected.pressure_loses_unread` exposes two ways to skip a never-polled Group.
- `Hitch.Messaging.Protected.starting_at_tail_skips` shows why an initial seek can discard unread history.
- `Hitch.Messaging.Protected.reclaim_iff` characterizes the prefix shared by every configured Group.
- `Hitch.Messaging.Protected.reclaim_safe` removes exactly this prefix without moving the end offset or exceeding capacity.
- `Hitch.Messaging.Protected.blocked_keeps_source` rejects an oversized append without authorizing source retirement.
- `Hitch.Messaging.Protected.no_quorum_keeps_source` denies retirement when the handoff lacks quorum confirmation.
- `Hitch.Messaging.Protected.replay_after_reclaim` recovers an identical head from the independent receipt.
- `Hitch.Messaging.Protected.protected_trace` keeps every cursor within retained bounds and preserves the byte cap through arbitrary modeled transitions.
- `Hitch.Messaging.Protected.unread_suffix` preserves the sequence of encoded sizes at unread positions through append, ACK and recovery.
- `Hitch.Messaging.Stream.late_arm_loses_edge` exhibits the race between an empty read and late waiter registration.
- `Hitch.Messaging.Stream.recovery_needs_scan` shows why waiting for another signal after restart can strand durable work.
- `Hitch.Messaging.Stream.seen_or_woken` covers concurrent signals between registration and the authoritative read.
- `Hitch.Messaging.Stream.bounded_recheck` bounds the scheduled delays for idle, progressing and blocked work.
- `Hitch.Messaging.Stream.wake_rechecks_now` makes a latched change eligible for immediate recheck independent of the lease timer.
- `Hitch.Messaging.Stream.quiet_publication` covers the physical retention floor and changes to a waiting Group.
- `Hitch.Messaging.Stream.quiet_replay_visible` checks the additional time and byte limits at a replay cursor, assuming an immutable suffix between appends.
- `Hitch.Messaging.Stream.mixed_retention_wakes` covers expiry behind a protected pin with no delivery credit.
- `Hitch.Messaging.Stream.no_intervening_append` checks the stricter unchanged-tail case. Producer verification also permits independent appends when the watermark is at most the sampled tail and the head was absent at both checks.
- `Hitch.Messaging.Stream.relay_preserves_ack` preserves the latest Group cursor and requires the fresh revision when completing a handoff.
- `Hitch.Messaging.Stream.optimistic_resume_skips` loses an unacknowledged event by resuming after the locally delivered range.
- `Hitch.Messaging.Stream.naive_reoffer_extends_token` exhibits a second append invalidating the original delivery.
- `Hitch.Messaging.Stream.bounded_issue` keeps the cursor and exact outstanding range within the two credit limits.
- `Hitch.Messaging.Stream.immediate_readiness` permits an empty first frame and idle heartbeats without duplicate idle sends.
- `Hitch.Messaging.Stream.first_unread_deliverable` issues a nonempty first range when both credits suffice.
- `Hitch.Messaging.Stream.held_until_ack` suppresses repeated delivery on one connection and replays the same range on reconnect.
- `Hitch.Messaging.Stream.outstanding_deadline_stable` keeps the original deadline while an ACK is pending.
- `Hitch.Messaging.Stream.reassigned_range` bounds the new interval starting at the durable ACK.
- `Hitch.Messaging.Stream.rotated_restarts_at_ack` fences old tokens across reassignment or restore.
- `Hitch.Messaging.Stream.reconnect_uses_durable_position` preserves an initial offset only until the first frame.
- `Hitch.Messaging.Stream.timed_expiry_is_explicit` reports a replay gap below the retained floor.
- `Hitch.Messaging.Stream.cursor_prefix` requires durable processing for every position advanced across arbitrary session transitions.
- `Hitch.Messaging.Stream.protected_no_loss` accounts for each unread offset at a protected cut by a durable consumer effect or the same retained entry.
- `Hitch.Messaging.Stream.eventually_handled` derives eventual completion at any finite offset under fair progress.

The single-range Lean model projects one source lane and an individual Group's lease.
The protected partition model adds one cursor per configured Group,
including implicit zero positions. It assumes authoritative
ownership, collision-free identity binding, durable ordered decisions,
correct payload sizing and atomic transitions. Recovery preserves the
certified cut. The quorum flag models confirmation by the replication
layer. The stream and protected queue traces must agree on the Group
position at both cuts. The queue models each immutable entry by its
encoded size at that offset. The consumer must durably complete every
event before authorizing its ACK.

Fair progress requires a stable quorum, eventual service of each pending
source, space at the destination, usable routes, sufficient credits and a
consumer that can keep completing and acknowledging nonempty prefixes.
Neither protection nor the model guarantees a deadline for delivery.
Compare idle scans and first-receipt latency at matched load. Exercise an
empty handshake, delayed ACK, reconnect with an outstanding range,
consumer takeover and Leader loss on a protected Topic. Test expiry
separately on a replay Topic. Kill a Relay after append and
a consumer after processing. Exercise concurrent reassignment, delayed
old owners, route changes, expiry, backup and restore. Compare no
publication, publication, CDC, multiple Groups, stopped consumers and
stopped Relay under the same workload. Report successful KV latency,
handoff time, Group ACK time, pending bytes, oldest age, redeliveries and
recovery separately. Verify zero missing events inside retention, the
single-key 1PC path and progress for unrelated keys.
