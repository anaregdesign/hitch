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

A backup cut includes pending sources, destination history, receipts,
transfer progress, assignments and acknowledged Group positions. A cut
between append and source retirement retains the retry evidence. Abort an
export if the cut cannot be certified. Restore preserves Event IDs and
rotates authority with the cluster incarnation. Old ACKs must fail.
Reconcile external effects before resuming delivery.

## Consumption and retention

Subscribe pulls a bounded prefix from one partition with a Group,
starting position, count credit and byte credit. Persist the assignment
and one outstanding range. Redeliver from the durable ACK on disconnect.
An ACK token binds the authenticated owner, incarnation, Keyspace, Topic,
Group, partition, assignment epoch and delivered interval. Advance only
the contiguous completed prefix. A duplicate ACK is harmless. Reassignment
invalidates an older token even for the same principal. Other Groups have
independent cursors.

Apply the earlier of the Topic's time and byte retention limits.
If the next required offset has expired, return `OffsetExpired`. Never
skip silently. External delivery is at least once within retention given
a stable quorum, fair retries and enough recovery throughput. The consumer
must record the event identity with its business effect or use an
idempotent downstream operation. Losing an ACK after a successful charge
can cause the consumer to receive that event again.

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

The Lean model projects one lane and one Group. It assumes authoritative
ownership, collision-free identity binding, durable ordered decisions,
correct payload sizing and atomic transitions. Test those boundaries in
the implementation with fault injection. Kill a Relay after append and
a consumer after processing. Exercise concurrent reassignment, delayed
old owners, route changes, expiry, backup and restore. Compare no
publication, publication, CDC, multiple Groups, stopped consumers and
stopped Relay under the same workload. Report successful KV latency,
handoff time, Group ACK time, pending bytes, oldest age, redeliveries and
recovery separately. Verify zero missing events inside retention, the
single-key 1PC path and progress for unrelated keys.
