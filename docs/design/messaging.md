# Transactional messaging

[Hitch #119](https://github.com/anaregdesign/hitch/issues/119) separates
three durability boundaries. A successful Apply or Publish means the
source decision and its obligations are recoverable. A Topic offset
identifies a durable partition append. A Group ACK records the consumer's
completed prefix. Each can survive a lost reply. Replica persistence uses
its own applied and persisted frontiers. Neither Group lag nor Topic
retention pins the Raft journal.

## Source decision

Use a dedicated authenticated Direct SDK coordinator for each messaging
principal. A deployment declares immutable Topic identities, partitions,
publishers, Group membership, CDC ranges, capacity and retention before
traffic. All voters must agree on that policy. Reject unauthorized
combinations of principal, Keyspace, Topic and Group. Keep peer handoff
RPCs restricted to Store identities. A credential shared by several
applications grants them the same authority. Expose no internal feed.

A Publication specifies the immutable destination, logical ordering key
and payload. Apply binds each Publication to a mutation on that key.
Standalone Publish uses the same ordering key with no user value change.
Use the public 4 MiB request limit including publications, at most 128
checks and mutations combined, 128 explicit publications, 16 KiB per key
and 512 KiB per payload. Reject malformed, oversized and unauthorized
requests before dispatch or durable mutation. Never split an atomic
request. There is no Topic counter in the source transaction.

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

## Relay, fencing and recovery

Relay reads the oldest pending event in each ordering lane. The lane is
the tuple of Keyspace, immutable Topic identity and ordering key.
Serialize predecessors, including unresolved intents. A global maximum
commit timestamp cannot serve as a resume cursor. A secondary at an
earlier timestamp can materialize after another key's later timestamp.

1. The active source owner proposes its head to the destination. The
   destination verifies the sender and the current source authority.
   Fence delayed requests at the receiver. Bind validation to a generation
   that cannot be reused after a handoff, ownership change or restore.
2. The destination durably appends the event and a receipt binding its
   identity, content and offset. A retry returns the same offset. Reject
   conflicting content. Only that durable result authorizes removal of the
   matching source head.
3. If either side stops between those decisions, resume at the unapplied
   head. Reclaim receipts only after durable source progress and fencing
   stale deliveries. Replay history may expire independently of a receipt.
   A released receipt can never authorize another copy.

Keep the logical lane with its owner through split, merge, transfer and
recovery. Freeze the routing of a Topic until pending sources drain and
old authority is revoked. Reject removal with outstanding obligations.
A reused display name cannot receive an older Topic's events. Partition
offsets order appends. Different ordering keys can interleave, and
separate partitions can expose one transaction at different times. Use
one envelope when simultaneous receipt matters.

### Wakeups and recovery

[Hitch #129](https://github.com/anaregdesign/hitch/issues/129) uses
notifications to schedule work. The Outbox and the partition state remain
authoritative. Relay scans at startup and after a change of Leader. Applying
a source change wakes Relay. An applied partition change wakes the relevant
streams. A waiter registers **before** reading durable state and keeps its
registration through the read. If the scan misses a racing change, a
pending signal causes another check. Multiple signals can share one
wakeup. Clearing a signal after the read could erase the only notification.

Only a change that can affect a stream needs a quorum recheck. Before
proposing a delivery, arm the waiter with its expected Group epoch,
cursor, lease and pending status. A failed proposal ends that attempt.
Never clear an earlier wake. Wake on initial uncertainty, missing Group,
epoch, cursor or lease changes, elapsed lease, or a retention gap. Wake
an idle stream on available history. An append beyond an outstanding
range alone cannot change that range. An ACK must wake its own stream
even at the tail so that idle lease renewal resumes. These hints confer
no authority and keep no event payloads.

Each partition admits one Relay at a time. It obtains a quorum read
and records the tail and last receipt before verifying the previous
retirement and the incoming source. This verification holds no writer
gate, so a slow peer cannot exclude ACKs or new assignments. Source
inspection takes neither gate. After acquiring the writer gate, check
the same replica, target and term, reopen the latest applied state,
and reject a changed tail or receipt (ID, digest or key). The tail
cannot wrap. Every distinct append increments it. Assignment, ACK and
retention changes preserve the receipt even when history empties.
Reevaluate capacity and retention against the fresh state and preserve
all intervening Group progress. The proposal checks the original term
and the full digest of the fresh record. A new attempt always starts
with new authority checks. The writer gate still serializes the local
read, transition and proposal. It never spans a stream write or a wait
for consumer input.

Relay reads pages of up to 32 keys per shard. It continues immediately
when making progress, schedules a retry after 100 ms for blocked or failed
work and rechecks idle state after 5 seconds. A remote partition can regain
space without changing the local Outbox. The retry path must work even if
no other write arrives. These are scheduling delays. RPC execution,
contention and loss of quorum can extend delivery time.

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

The Store persists a single outstanding range and sends it once on that
stream. The ACK token binds the authenticated owner, incarnation, Keyspace,
Topic, Group, partition, assignment epoch and delivered interval. ACK the
whole range after processing it durably. New appends cannot extend that
range. Until ACK, the same assignment can replay its exact delivery on
reconnect. A new range gets a 30-second deadline. Neither a wakeup nor
reconnecting to the same outstanding range renews that deadline. After
expiry a new assignment starts at the durable Group position and fences
old tokens even when the Consumer name is unchanged. New credits or a
changed tail can make the new range shorter or longer, with the same start.

If a connection breaks before an ACK commits, expect redelivery. If the
ACK commits and its reply is lost, the next stream can already be past
that delivery. A repeated last ACK within the assignment returns the same
position. Other Groups have independent cursors.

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

An ACK commits the Group's new exclusive position and removes exactly the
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
**all** delayed consumers to free capacity. There is no timeout or
administrative skip. A slow Group can block an entire partition, other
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
policy supports up to 64 Topics, 1–256 partitions and 1–128 Groups per
Topic. Choose 1–1,572,864 retained event bytes per partition. Keep Store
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

## Direct SDK examples

Here `space` is the Direct SDK Keyspace handle for `shop`. Import
`github.com/anaregdesign/hitch/sdk` and alias
`github.com/anaregdesign/hitch/pb/hitch/kv/v1` as `kv`. In these snippets
`save` durably stores the complete prepared protobuf request before
dispatch. Use the publisher credential for the write.

```go
key := []byte("orders/42")
pub := &kv.Publication{TopicId: "orders", Key: key, Payload: []byte("paid")}
op, err := space.PrepareApply(ctx, &kv.ApplyRequest{
    Mutations:    []*kv.Mutation{sdk.PutMutation(key, []byte("paid"))},
    Publications: []*kv.Publication{pub},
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
between those requests. Explicit publication through ApplyMutations
and the Gateway is unsupported. Registered CDC follows the underlying committed
mutations regardless of the write entry point.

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
events and 1 byte to 4 MiB of encoded events per delivery. The byte
credit must fit the next event. Both credits must fit an existing range
on reconnect. Reduce the credits for future ranges if the consumer cannot
finish and ACK a full delivery within its lease.

`Subscribe` validates local arguments. The first `Receive` opens the RPC.
On a transient transport or routing failure, `Receive` retries while the
context is live, refreshing the route and backing off with jitter up to
2 seconds. A competing owner's `ABORTED` ends the attempt. Cancel the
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

A Store admits at most 256 local subscription streams. Each authoritative
check has a 3-second budget and each stream send has a 5-second budget.
These limits bound work held by slow or disconnected consumers. A
transport failure discards local state. An unresolved range remains
available according to the Topic's retention policy.

All Topics sharing a logical key share its source queue. This gives
stronger ordering across Topics on that key and can introduce head-of-line
blocking. Outbox admission budgets pending and reserved bytes together
at 64 MiB per shard. A queue and the total private rewrite work of a
participant each have a 1.5 MiB ceiling. Encoded headers, previous queue
images and reservation sizing can limit an operation before the public
request limit. Individual events must fit the configured retention
including offset and time metadata. A full queue requires backoff.

Relay walks bounded pages of pending keys. A partition retains a single
outstanding handoff receipt until the source advances. A stalled source
can therefore delay other keys on that partition. The implementation
replicates a bounded partition image on each change. Its prior images
use MVCC history space until the backup and read floors permit GC.
Budget for this write amplification separately from retained event bytes.
Retention governs replay visibility. It does not guarantee physical
erasure at the deadline.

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
- `Hitch.Messaging.Stream.quiet_publication` shows which changes cannot affect a waiting Group.
- `Hitch.Messaging.Stream.no_intervening_append` excludes a distinct append during successful source verification.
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

The Lean model projects one source lane and an individual Group's lease.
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
