# Online Topic administration

This contract covers [#205](https://github.com/anaregdesign/hitch/issues/205),
[#206](https://github.com/anaregdesign/hitch/issues/206) and
[#210](https://github.com/anaregdesign/hitch/issues/210).
It extends [managed subscriptions](subscriptions.md),
[conditional release](assignment-release.md) and
[SubscribeMany](subscribe-many.md). Use matching SDK, Store and Gateway
versions. Discovery and application settlement stay outside Hitch.

## H-CAT-01. Catalog and limits

The identity is a Keyspace and Topic name. Catalog decisions are replicated.
Bootstrap is revision 1. A change requires operator authority in the Keyspace,
the current cluster incarnation, expected Topic routing revision and a stable
operation ID. Repeating the same operation cannot change the decision.
Reject a conflicting reuse of the ID or stale revision. For create at a new
name expect zero. Bound total metadata by configured capacity, including
tombstones. Stage consecutive pages and validate the whole definition before
making any part visible. A consumer or publisher can read a permitted
definition at one revision. Never use the digest of unrelated Topics for
a binding check. Enforce existing Keyspace and Group grants separately.

Acceptance examples include a 65th Topic in another Keyspace, partition
256 of a 257-partition Topic and the 129th Group. Reject duplicated or
ungranted identities and oversized metadata before installation.

## H-CAT-02. Fence the affected Topic before changing its routing

A routing change fences admission to that Topic before checking for
unfinished work. Keep the old definition usable for draining. Include
prepared publications and durable source queues, including an unretired
Relay receipt. Losing a Relay reply does not permit rehashing a retry.
Replay the original revision and use the original producer receipt until
the source acknowledges retirement. An interrupted operation resumes
under the same ID. Switch only after the old obligations have drained.
The caller may need to drain protected Group progress before retrying.
Keep other Topics available. The routing revision supplied by a caller
is an equality precondition, independent of the shard placement epoch.

## H-CAT-03. Retirement

Reject removal with unresolved protected or quarantined history. Require
explicit administrative release of any such obligation, then repeat the
conditional removal. Persist a tombstone before allowing a new definition
at the same name. Never reset the revision. Require fresh grants and
reject credentials for an obsolete Topic or cluster incarnation. An old
ACK cannot advance a new history. After restore use the new incarnation.

## H-CAT-04. Transition boundary

Reject shrinking the partition count. Online changes cannot alter the
meaning or order of existing CDC registrations. Quiesce and rebuild for
unsupported CDC changes. The stopped-cluster requirement in #139 remains
for transitions without a verified admission fence and drain barrier.
ACKs stay on the data shard. An ACK does not change the Catalog.

## H-RET-01 to H-RET-03. Retained history

The byte quota counts encoded Topic events still available for replay.
Account for the actual encoded size at admission. A 4 MiB quota can retain
more than 1.5 MiB across bounded transfers. It does not change the maximum
publication, source queue, chunk or Raft proposal size. Persist individual
rows and recover the retained offset interval and usage consistently.

The protected suffix begins at the lowest required offset, including
unopened protected Groups and quarantine pins. Reclaim only the unpinned
prefix. An exact fit succeeds. A one-byte excess with no reclaimable prefix
leaves the destination unchanged and the source obligation pending.
Replay expiry cannot release protected history. Reject an unsafe capacity
reduction. Keep independent ordering keys eligible when both their source
and destination have room. Observe pressure independently of the admission
decision.

## H-ASSIGN-01 to H-ASSIGN-03. Authorized assignment changes

Use a versioned roster from deployment discovery. An operator calls
Rebalance for a Keyspace, Topic and Group with an expected revision for
every partition. Compare every input with the same routing revision.
Use deterministic rendezvous hashing over all distinct workers, with
empty input parking delivery. There is no equal-share guarantee.
A successful prefix can commit before a later partition rejects a stale
revision. Reinspect and reconcile the remaining positions. Never move
back to an older roster. Keep the winner's lease for unchanged ownership.
On change, commit a fence before allowing a successor. A second change
back to the original winner cannot restore its old lease or token.

Unmanaged bootstrap Groups admit their configured principals. The first
assignment restricts the Consumer. Release does not relax that restriction.
A parked managed Group retains the protected cursor. One worker uses an
authorized snapshot and a change stream. A snapshot lists only eligible
input positions. An empty snapshot requires no delivery set. Resume from
a known revision or resnapshot after a gap, route change or lost stream.
Subscribe only to eligible positions. During a handoff the old process
may still have local work, but only one lease can acknowledge it.
A snapshot never grants delivery authority by itself. Preserve a live
epoch through Refresh and conditional release.

## Operator procedure and limits

Enable messaging on all voters with identical `HITCH_STORE_MESSAGING`.
Use `[]` for an initially empty registry. Bootstrap is immutable. Allocate
up to 1 MiB per JSON definition including its single-element array framing,
a 4 MiB replicated metadata budget per registry image including tombstones,
in-progress uploads and operation receipts, and 65,536 slots per partition
subject to encoded size limits. An exhausted registry rejects further
changes. Back up all shards together before provisioning additional capacity.
Use a positive uint32 partition count. No operation creates a permanent
worker for each partition.

1. Obtain the current incarnation from deployment configuration or the
   operator's `TopicMetadata`. Pin the last revision or zero for a virgin
   name. Use a new stable operation ID per request at this name. Check the
   Keyspace grants for every publisher and default Group coordinator.
2. Call `MessagingAdmin.ChangeTopic` with `TopicChange{Definition,
   OperationID, Delete}`. The SDK uploads at most 64 KiB per page. One
   bounded staging buffer accepts an upload at a time per Catalog leader.
   Retry from the beginning after interruption. No staged page is active.
   Finish topology work and release backup pins before changing routing.
3. Retry the identical request on a transient failure. The durable intent
   serializes administrative changes. Its admission fence stops only the
   target Topic. Resolve prepared writes and pending Outbox transfers. Read
   and ACK the remaining protected history under the old revision. An
   ambiguous append is retried on the same route through retirement.
4. A rejected seal cancels the cut. Handle quarantines, use conditional
   Group control with explicit protection release if authorized, and submit
   a new operation ID. Lowering capacity below current retained bytes fails
   even when optional history could later expire. A switch freezes Group
   writes briefly at seal. The Catalog decides before any shard unseals.
   An interrupted decision needs an identical client retry for completion.
   A delayed installation cannot regress a completed serial.
5. Reread the definition. Only partition expansion and changes to
   `retention_bytes` are accepted on an existing explicit Topic. Deletion
   drops access to all former grants, cursors and receipts. Recreation
   requires the tombstone revision. Consumers and writes permit an omitted routing pin only at
   revision 1. An authorized operator can discover the current revision
   in a read-only Inspect before constructing a conditional request. An ACK still requires its unpredictable live range token.
   CDC creation, changes and removal remain outside online administration.
6. Obtain usage with `InspectMany` for the caller's authorized Group,
   pinning the same routing revision as `TopicMetadata`. Check the status,
   capacity and retained byte counts separately per partition. Concurrent
   ACKs and appends can advance individual reads. Metrics never add Topic,
   Group or principal labels.

An allocation snapshot is session-local. Every wire reconnect starts
from a complete snapshot. A gap or transport loss withdraws allocations
before resynchronization. Group revisions fence each independent operator
update and the roster revision remains monotone. Overlap is bounded by
one authorized lease per position at any cut. Previously issued external
work requires application idempotency and can outlive this fence.

## Verification

The Lean model assumes serialized, durable transitions and truthful drain
and capacity observations. It proves safety of transitions with these
observations. It does not prove Go execution, leader availability, transport
timing, storage behavior, deployment discovery or convergence under
permanent churn. Compare the executable model to Go at exact limits and
exercise client, Store and Gateway with failures.

- `Hitch.TopicLifecycle.replay_before_switch` excludes a routing change with a pending old receipt.
- `Hitch.TopicLifecycle.frozen_closed` excludes admission during the fence.
- `Hitch.TopicLifecycle.retired_fenced` excludes an old revision after name reuse.
- `Hitch.TopicLifecycle.admitted_capacity` and `Hitch.TopicLifecycle.protected_preserved` cover retained bytes.
- `Hitch.TopicLifecycle.moved_fences` and `Hitch.TopicLifecycle.gap_resnapshot` cover owner changes and skipped notifications.

- `Hitch.TopicLifecycle.aba_fenced` proves an epoch increase after a return to an old owner.
- `Hitch.TopicLifecycle.stale_roster` excludes roster regression.
- `Hitch.TopicLifecycle.delayed_install_fenced` excludes an obsolete install after completion.

| Requirement | Executable comparison or fault test |
| --- | --- |
| H-CAT-01, H-CAT-04 | `TestLeanLifecycle`, `TestControlSlotLimitReservesDefaultsAndTombstones` and `TestOnlineTopicCutoverLostRelay` cover count boundaries, pinned routing and unsupported changes. |
| H-CAT-02, H-CAT-03 | The live three-Store cutover suppresses Relay replies, moves the Leader, writes another Topic, rejects reduction and deletion, checks reuse and reopens the replica. `TestTopicRegistryCut` and `TestBootstrapTopicDecisions` check backup. |
| H-ASSIGN-01, H-ASSIGN-02 | `TestRebalanceAboveBootstrapLimits` exercises 1,000 positions, 257 workers and a partial retry. `TestLeanLifecycle` compares moves and parking with the executable model. |
| H-ASSIGN-03 | `TestSubscribeManyConformance` covers both client paths with authorized withdrawal. Watch tests cover disruption, gaps and joining. The model assumes membership observations are truthful. |
| H-RET-01 through H-RET-03 | [Retained history checks](retained-history.md) and live rejection of a one-byte quota with a pending protected delivery. |
