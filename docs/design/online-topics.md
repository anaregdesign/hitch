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
