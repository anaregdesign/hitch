# Durable subscriptions

This is the beta contract for [#139](https://github.com/anaregdesign/hitch/issues/139)
and [#140](https://github.com/anaregdesign/hitch/issues/140). It extends
[transactional messaging](messaging.md). The unit of administration, delivery,
ordering and recovery is one (Keyspace, Topic, partition, Group). There is no
global Group position. The destination data shard owns the Group and log.
Use one quorum preimage and condition the Raft change on that exact preimage.
Re-evaluate on contention. A leader change reloads committed rows. Tarp
persists the resulting batch and has no subscription or delivery policy.

## Routing and migration

Store bootstrap owns Topic names, partition count, publishers, CDC ranges,
default Groups and physical limits. All voters must have identical policy
digests. A Group override takes precedence over the bootstrap grant, including
when it is a tombstone. Neither ACK nor administration needs Catalog to
serialize progress. Putting mutable routing in Catalog alone would leave
prepared source writes and Relay retries on different configurations.

**Do not expand a live Topic by changing the partition modulus.** A source
can lose the reply after append and before retirement. The new destination
has no receipt. Even with identical payloads the result can be two appends
and two delivery orders for one key.

For Topic creation, removal, publisher changes or expansion, stop admitting
writes, resolve pending transactions and uncertain client results, drain
Outbox transfers and confirm retirement. Drain every required Group, handle
quarantines and record any explicit releases. Verify the cut against the
source of truth. Preserve original volumes and the operator record. Move
application data through a verified export into a fresh cluster with a new
incarnation and matching bootstrap configuration on every voter. Reconcile
application effects and start new producers only after switching readers.
Abort on an incomplete cut. Restoring a backup under a changed policy or
carrying old offsets into the new log is unsafe. A live routing change would
need a durable revision fence across all affected participants. Only Group
administration is online in this release.

## Retention and sizing

Use a positive retention_millis for replay. With the same setting, list
bootstrap Groups in protected_groups to retain their unacknowledged suffix
even after time or byte expiry. For example, set groups to
`{"billing":["merchant"],"dashboard":["analytics"]}`, protected_groups to
`["billing"]`, retention_millis to 60000 and retention_bytes to 1048576.
Alternatively use retain_until_ack with no replay time or protected_groups
for a queue containing only protected Groups. A never-opened protected
bootstrap Group starts at zero. A newly created protected subscription
starts at the explicitly selected available offset.

* Account encoded TopicEvent bytes once, up to 1,572,864 per partition.
  The mandatory suffix begins at the minimum of the end, every live
  protected cursor and every held dead-letter offset. A replay reader
  contributes no pin. Time expiry and byte pressure can remove only a prefix
  before that minimum. On a pure queue remove that entire prefix. Preserve
  the handoff receipt through reclamation.
* Expose only the replay suffix allowed by **both** age and bytes even if
  protected readers retain older data. Group replay_millis and replay_bytes
  of zero inherit the Topic limits. Positive values can only narrow them.
  Report OffsetExpired below that floor, including at ACK of expired work.
  Never advance a lagging reader implicitly. An operator must seek it.
* Budget pinned bytes plus worst-case encoded ingress during an outage,
  accounting for partition skew and the largest next event. At 4 KiB/s
  with 256 KiB already pinned, a 1 MiB partition has at most 192 seconds
  of headroom. Catch-up needs processing faster than ingress. A full
  partition leaves the source obligation pending and can eventually exhaust
  the source shard budget. Independent replay cursors avoid that pressure.
  Separate failure domains require separate capacity. A filter alone
  provides no space guarantee.

## Administration and observation

Use operator mTLS credentials for Control. Inspect accepts operators and
coordinators authorized for that live Group. Read from the current shard
owner. Inspect reports incarnation, policy digest, partition count, existence,
control revision, generation, owner, assignment, epoch, lease, range counts,
next and end offsets, readable floor, expiry, retained and pending event bytes,
capacity, oldest pending age, NACK status, quarantine and latest audit.
Pending bytes and age cover the retained part of the unacknowledged suffix
before filtering. Measure lag as end minus next and track its change over time.
A dead letter below next contributes to physical retention separately.
Do not publish per-Group labels, ACK tokens or worker credentials in metrics.

Start with Inspect. Supply expected_incarnation, expected_revision (initially
zero), a nonblank reason up to 128 bytes and the action parameters. Keep at
most 128 distinct Group names per partition including defaults and tombstones.
A dynamic policy must fit 512 encoded bytes. Use explicit, nonempty principal
grants. Use the existing Group and consumer identifier grammar. Archive
each administrative request and response externally for long-term audit.
The replicated latest audit holds actor, reason, action, time, incarnation,
revision, offsets and a request digest. Exclude the routing target from the
digest. The same actor retrying that exact latest request in the same
incarnation gets the recorded result. Reject other stale revisions. Refresh
Inspect after an uncertain or competing change. Do not blindly resubmit
against a newer revision.

| Action | Preconditions and transition |
| --- | --- |
| CREATE | Absent or deleted name, policy and explicit start. Start unmanaged with a new generation and a new roster sequence. |
| UPDATE | Replace grants and retention policy, preserve selector. Revoke current leases. Demotion requires explicit protection release. |
| SEEK | Supply expected_next and a start. Forward movement of a protected cursor requires explicit release. |
| DELETE | Tombstone the slot. Protected deletion requires explicit release. Name reuse preserves revision fencing. |
| ASSIGN | Supply a newer roster revision and an authorized principal and consumer, or both empty to park. An unchanged winner keeps its lease and tokens. |
| RELEASE_DEAD_LETTER | After remediation supply the exact held event ID and explicit release. Free the pin with the audit. |

An explicit release requires release_protection and expected_next matching
the preimage. Block UPDATE, SEEK and DELETE while quarantine is occupied.
All actions increment the control revision. Except for a stable winner and
dead-letter release, increment generation and invalidate owner, lease, issued
ranges and ACK receipt. Subscribe with the observed generation and cluster
incarnation. Recheck authorization on stream reads. Already delivered bytes
cannot be revoked. Restore rotates incarnation, fencing old operations.

Choose exactly one start. Earliest uses the readable floor and latest uses
the exclusive tail. An explicit offset must be in this closed interval.
Unix milliseconds select the first event at or after that partition
acceptance time in log order, or the tail. With a reclaimed prefix reject
times at or before the first visible timestamp, including ties, and reject
time seek on a fully reclaimed log. Return OutOfRange for lost or ambiguous
history. An offset above the tail is invalid.

Removing the last Group on a pure protected queue leaves no consumers.
Future appends keep only a handoff receipt until a new Group exists.

The deployment watches membership and invokes SDK Rebalance with at most
256 distinct workers, a monotone roster revision and the pre-read partition
revision vector. Choose highest SHA-256 of Keyspace, Topic, Group (each
NUL-terminated), big-endian uint32 partition, principal, NUL and consumer.
Break ties by lowest worker tuple. A roster change is a sequence of
partition decisions. Return the completed prefix on error. Resume the same
plan after transient failure or reconcile a newer roster against Inspect.
A parked partition remains pinned if protected. Worker failure alone
does not authorize takeover. The operator must supply the revised roster.
Unmanaged Groups continue to use leases.

## Delivery decisions

A projector may select a fixed key prefix and event kind (any, explicit
publication, CDC Put or CDC Delete). Both predicates must hold. Only skip
the initial consecutive nonmatches with no issued ranges. Deliver contiguous
matches and stop at a gap. Replay issued ranges exactly. Change selectors
through delete and create with a deliberate start. A selector is not an ACL.

For poison records configure positive max_nacks on a protected Group.
Issue single-event ranges. Only the authenticated owner can Nack the live
head token with a reason. Persist attempts per offset, revoke the window,
and reopen after worker-controlled backoff. Disconnect and lease expiry
alone never increment attempts. At the limit atomically advance one and
pin the original event in one durable quarantine slot. A second terminal
failure with the slot occupied fails without movement. Inspect the event
and its failure metadata, remediate and explicitly release. An exact retry
of the latest negative receipt by the same caller in this incarnation
does not count twice.

For a projection in Hitch, AckWithEffects binds one first incomplete range
to a nonempty conditional KV mutation batch. Use the same Keyspace and
shard as the Topic anchor. Exclude operation IDs and explicit publications.
Validate routing, checks, guards, intents, CDC and capacity before committing
the ACK and KV effects in one Raft decision. On failure neither advances.
An exact latest retry with the same token and effect bytes cannot apply the
effect twice while the lease remains valid. A changed payload cannot reuse the token. A failed condition
or nonlocal placement is a terminal FailedPrecondition. Renew routing on
typed redirects. Resolve unknown outcomes by inspecting progress and
application state. Use an application idempotency key across intentional
rewinds. Prevent CDC feedback loops in the projection design.

Independent remote writes and ACKs can fail in either order. A distributed
atomic ACK would require a new 2PC participant with fencing across prepare
and recovery. External delivery remains at least once under the liveness
assumptions in the messaging contract. Deduplicate external effects.

## Verification

- `Hitch.Messaging.Subscription.reclaim_iff` characterizes the safe trim boundary across all pins.
- `Hitch.Messaging.Subscription.missing_pins_zero` covers a protected reader that has never connected.
- `Hitch.Messaging.Subscription.mixed_trim_preserves_handoff` preserves the receipt on reclamation.
- `Hitch.Messaging.Subscription.outage_bound` gives the capacity inequality for a stalled cursor.
- `Hitch.Messaging.Subscription.accepted_time_is_global` uses ordered timestamps and excludes a reclaimed tie.
- `Hitch.Messaging.Subscription.rehash_before_retirement_duplicates` exhibits a route change that bypasses the pending receipt.
- `Hitch.Messaging.Subscription.control_authority` requires an operator, incarnation and matching preimage or exact retry.
- `Hitch.Messaging.Subscription.restore_fences_even_exact_retry` binds administrative retries to one incarnation.
- `Hitch.Messaging.Subscription.protected_release_requires_cursor` checks authorization for destructive changes.
- `Hitch.Messaging.Subscription.reuse_fences_generation` distinguishes successive definitions.
- `Hitch.Messaging.Subscription.discovery_order_irrelevant` removes roster enumeration order from assignment.
- `Hitch.Messaging.Subscription.return_requires_resubscribe` covers ownership returning to an old worker.
- `Hitch.Messaging.Subscription.roster_cannot_cross_reuse` clears the old worker roster when creating a fresh definition.
- `Hitch.Messaging.Subscription.promotion_requires_visible_cursor` rules out converting an expired replay cursor to a protected one.
- `Hitch.Messaging.Subscription.release_preserves_assignment` separates a quarantine release from worker ownership.
- `Hitch.Messaging.Subscription.filter_prefix` limits automatic skips to the contiguous rejected prefix.
- `Hitch.Messaging.Subscription.outstanding_blocks_filter` prevents filtering across an outstanding range.
- `Hitch.Messaging.Subscription.threshold_quarantines_atomically` links head movement to the quarantine pin.
- `Hitch.Messaging.Subscription.quarantine_full_blocks` rules out overwriting a held event.
- `Hitch.Messaging.Subscription.nack_lost_reply` covers a repeated negative receipt.

- `Hitch.Messaging.Subscription.effect_atomic` couples the local effect to the ordered ACK transition or exact retry.
- `Hitch.Messaging.Subscription.effect_rebinding_rejected` excludes a changed effect on the same token.
- `Hitch.Messaging.Subscription.failed_condition_no_ack` leaves the prefix intact on a rejected evaluation.
- `Hitch.Messaging.Subscription.split_writes_lose_or_duplicate` gives a counterexample for independent writes.

These are model proofs under the quorum, identity, ordered timestamp,
collision-free request identity and atomic local commit assumptions.
They do not verify Go code, Raft, durable media or worker discovery.
Exercise those boundaries separately through integration, fault and race
tests. The beta makes no independent-host throughput or durability claim.
