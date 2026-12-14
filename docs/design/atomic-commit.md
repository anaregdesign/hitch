# Two-shard commit with one primary command

[Hitch #121](https://github.com/anaregdesign/hitch/issues/121) specializes
the [durable primary protocol](durable-decisions.md) for a common pair of
writes. An ACK requires an irreversible decision in the primary Raft group
and a recoverable obligation in the secondary group. A secondary prepare
alone can still lose to rollback. No participant can decide independently.

## Scope and cost

Choose the protocol once per fresh Catalog start timestamp. The coordinator
can use this path for two ordinary puts in one Keyspace with distinct
logical keys on two known shards. The first key in canonical order is the
primary. Keep the ordinary protocol for explicit operation IDs, checks,
range guards, deletes, explicit publications, more participants, configured
serial prewrites and contention requiring primary-first ordering. Preserve
automatic CDC and its budget on both paths. A missing or stale route before
dispatch can select the ordinary protocol. Once dispatch starts, never
switch protocols for that attempt.

| Normal execution | Data quorum commands through ACK | Sequential data quorum rounds |
|---|---:|---:|
| Parallel prewrites, then FinishPrimary | 3 | 2 |
| Secondary prepare, then combined primary decision | 2 | 2 |

Both paths still establish a start timestamp, obtain a commit timestamp
and subsequently resolve secondary work. For eligible cached routes reserve two
consecutive timestamps together at begin. Use the second only as this
attempt's tentative commit. Mixed SDK batches reserve one or two positions
per caller and burn both on cancellation or a route change. The second
position is never cached for a later operation. With scalar allocation
overlap the commit request with the secondary prepare. A local primary precheck can reveal
contention but cannot authorize a write. Compare end-to-end latency,
throughput, primary and secondary proposal counts, rejected attempts and
the time to drain intents. The table counts commands for one successful
attempt without retries. It excludes Catalog, recovery and maintenance.

## Separating the optimizations

[Issue #122](https://github.com/anaregdesign/hitch/issues/122) requires
independent comparisons of two opportunities. A speculative timestamp
can save a Catalog call. A combined durable decision can save a primary
command. Neither implies one fewer sequential data quorum round.
Keep the current receipt restricted to the two effects it authenticates.
Never drop checks, publications, replay IDs or extra keys to obtain it.

For a proposed broader timestamp optimization, separate reservation from
receipt eligibility. Use only fresh attempts without a replay ID. Require
all votes and the maximum of every participant minimum before considering
the second timestamp. Revalidate every read, source and ownership fence,
discard the tentative value on rollback or retry and retain the ordinary
allocation whenever a bound invalidates it. Preserve the primary commit
and recovery protocol. Generalization requires an independent proof
covering delayed votes, read pushes and duplicate resolution before any
runtime change. Compare the independent switches on one- and many-key
transactions, guarded pairs, hot data and cold routes. Never infer the
benefit of either switch solely from their joint result.

## Evidence and authority

Use the existing crash-only trust model. Each request authenticates the
coordinator with mTLS. As with FinishPrimary and pushed resolution, a
trusted coordinator must relay genuine participant results. The receipt
digest detects mismatched requests and replies. It provides no protection
against a Byzantine coordinator with valid credentials. Ordinary clients
cannot submit internal participant votes through the public KV API.

1. Bind the incarnation, Keyspace, coordinator, nonzero start timestamp,
   canonical primary and secondary keys and both put effects. Use the same
   transaction reference throughout the attempt. A route refresh can
   change the target without changing these logical identities.
2. The secondary owner checks the exact active target and key ownership,
   replay and phase fences, latest version, competing intents and range
   guards. It reserves the put and any CDC obligation in one ordered
   prewrite. Bind the primary effect to the secondary intent so a retry
   with different effects cannot acquire the same reservation.
3. Only a durable prepare can issue the matching secondary receipt. Bind
   the evidence to the attempt, both effects and the secondary minimum
   commit timestamp. The minimum must exceed the start timestamp and
   applicable local read and source fences. The coordinator checks the
   response against its original request. A generic Prepared response
   without this evidence cannot authorize the combined command.
4. Join both operations before sending the primary command. Allocate again
   if the early timestamp is below the returned minimum, or abandon the
   attempt through the rollback protocol. Never lower a participant fence
   to accommodate a speculative timestamp.

The receipt promises that the secondary keeps the exact intent until
the primary chooses a winner. A split or move must preserve this obligation
at its new owner. Expiry gives recovery permission to propose rollback at
the primary. No secondary may discard an intent on a timeout, an absent
primary record or an unavailable leader.

## One ordered primary decision

The coordinator sends the primary put, complete two-key manifest,
secondary evidence and commit timestamp in the final form of Prewrite.
The primary authenticates the coordinator and checks the evidence. Use
the existing primary slot keyed by the attempt. Order the following checks
and effects in a single deterministic Raft command.

- Validate the active target, incarnation, primary ownership, request
  shape, manifest and evidence binding. A retained matching decision wins
  on replay. Refuse a conflicting binding or pending ordinary prepare.
  Reject a retired or sealed attempt before creating fresh work.
- Recheck the primary key at application. Refuse a competing intent or
  range guard, a newer version than the start or an inadmissible write.
  The commit timestamp must exceed the start and current primary read
  fence, respect source ordering and meet the secondary minimum. Recheck
  these bounds even after a successful precheck. A read or backup fence
  installed during the overlap can invalidate the early timestamp.
- From an empty slot atomically install the primary version, any CDC
  obligation, the per-key outcome, the committed status and the full
  recovery manifest and work marker. Preserve the binding across terminal
  compaction. No primary pending state or intermediate effects become
  observable. A failed evaluation publishes no partial business writes.
- Return success only for the authoritative committed status with its
  original revision. A generic prepare reply is insufficient. No separate
  FinishPrimary commit follows a successful combined decision.

## Failure and recovery

| Interruption or race | Required action |
|---|---|
| Secondary dispatched, final command absent | Coordinator rollback or authorized Store expiry can claim the vacant primary slot. Periodic secondary scans must recover orphan intents without the client. |
| Rollback reaches the primary first | Record the normal durable rollback, including when there was no primary prepare. Reject a delayed final command. Resolve the secondary against this exact outcome. |
| Final command reaches the primary first | Return the original commit on later rollback or lookup. Recover the secondary using the committed timestamp and manifest. |
| Lost final response or leadership change | Use the same transaction and authoritative primary status. A fenced rollback may race the delayed command. Return Unknown unless a terminal result is established. |
| Secondary installation lags | A strong read encountering the intent uses the primary decision or waits or fails. Recovery and Relay use the same decision. |
| Cleanup and delayed requests | Retain status and recovery work while required by any live obligation. Transfer the retirement fence across ownership changes before removing evidence. An expired lookup does not authorize a new decision. |

Apply preserves one revision across both writes. Resolve the secondary
idempotently through the ordinary path, including queue admission, lookup
after a lost push, periodic scans and crash replay. A new attempt with a
new start is safe only after the original attempt is known to have no
business effects. Keep the existing backup, read and retirement barriers.

## Verification

- `Hitch.AtomicCommit.initial_consistent` checks the empty attempt.
- `Hitch.AtomicCommit.preserve` preserves the reservation, visibility and collection invariants at each durable step.
- `Hitch.AtomicCommit.reachable` lifts those invariants to arbitrary finite executions.
- `Hitch.AtomicCommit.stable` prevents a terminal decision from changing after retries or recovery.
- `Hitch.AtomicCommit.rollback_wins` excludes a later committed reply after rollback.
- `Hitch.AtomicCommit.retirement_fences` prevents an expired lookup from reopening the slot.
- `Hitch.AtomicCommit.ack_evidence` requires a matching recoverable secondary and an immutable primary commit for an ACK.
- `Hitch.AtomicCommit.rejects_stale` checks the timestamp bounds, identity, ownership and current primary validation.
- `Hitch.AtomicCommit.delayed_receipt` proves that a genuine old receipt still protects the secondary while the primary slot remains empty.
- `Hitch.AtomicCommit.prepared_is_not_ack` exhibits a legal rollback after a durable secondary prepare.
- `Hitch.AtomicCommit.recover_terminal` shows that a known terminal decision permits settlement in at most one further modeled secondary command.
- `Hitch.AtomicCommit.no_partial_result` checks agreement of the two versions at one strong read point.
- `Hitch.AtomicCommit.two_commands` constructs the successful path through ACK before secondary installation.

The model assumes authenticated evidence, collision-free bindings, ordered
Raft commands, correct local validation, authoritative ownership and safe
retirement. A durable decision is retained as proof history after collection.
The model abstracts admission, scheduling, network loss and MVCC storage.
It proves neither timing bounds nor unconditional eventual delivery.
Runtime tests must cover changed payloads, missing evidence, stale timestamps,
both orders of rollback and commit, duplicate delivery, recovery with a lost
reply, secondary visibility and cases requiring the ordinary protocol.
