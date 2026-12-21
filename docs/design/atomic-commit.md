# Cross-shard commit

[Issue #123](https://github.com/anaregdesign/hitch/issues/123) uses one
[durable primary protocol](durable-decisions.md) for all cross-shard
writes. The number of keys, mutation types, cache hits and contention can
affect scheduling. Every commit requires durable prewrite coverage and a
separate primary decision. A single owner for all keys permits
[one-phase commit](../specification.md).

## Preparing an attempt

1. The SDK binds the request, Keyspace, incarnation, authenticated
   coordinator, logical primary key and start timestamp to the attempt.
   A retry with a saved operation ID uses its original identity. Include
   check-only keys in the manifest. Refresh placement by logical key
   while keeping the same identity and effects.
2. Each owner validates the current target, guards, versions and intents
   at ordered apply. Prewrite reserves all keys in its group and records
   any provisional effects. The primary group also records the pending
   transaction and its complete recovery manifest. An identical retry
   preserves each original intent and its minimum commit timestamp.
3. The SDK waits for acknowledgements covering every key. It may overlap
   independent prewrites or wait for the primary first under contention.
   Any check failure or conflict requires ruling out a committed result
   before reporting definite failure. Use the primary rollback protocol
   whenever an attempt could still have effects.
4. Only after coverage is complete, allocate a commit timestamp from
   Catalog in the same incarnation. Require it to exceed the start
   timestamp and meet every participant's minimum, including applicable
   read and source fences. Retain the highest minimum across regrouping.

The SDK is a trusted coordinator under the crash-only model. The primary
can verify its own pending record, identity and minimum. It cannot inspect
the other groups' acknowledgements. Public clients cannot invoke internal
participant RPCs. Preserve the coordinator's checks even when the route
cache is warm or every prewrite succeeded on the first try.

## Deciding and recovering

The primary's Raft group orders `FinishPrimary` against rollback and expiry.
A commit needs the matching pending record. It installs the primary effect
and terminal decision atomically. The first authorized terminal decision
wins. A successful Apply may return once the commit is durable and applied
at the primary. Every secondary key uses the same decision, including
keys in the primary key's prewrite batch. For example, with groups
`[A, B]` and `[C]`, finishing A leaves B and C to resolve.

| Event | Required behavior |
|---|---|
| Prewrites acknowledged, decision absent | Keep intents recoverable. An authorized rollback can still win. |
| Primary missing after a secondary prewrite | A coordinator rollback or authorized expiry can fence the absent slot. An unavailable primary provides no verdict. |
| Rollback wins | Reject any delayed commit. Resolve secondary work against the rollback and fence delayed requests. |
| Commit wins | Return the recorded commit on a later rollback or lookup. Preserve the original revision. |
| Final response lost | Query the current primary owner with the original identity. A fenced rollback may race a delayed commit. Return an unknown outcome if no terminal result is established. |
| Secondary resolution lags | Resolve strong reads using the primary decision, wait or fail. Preserve the obligation through split, relocation, restart and replay. |
| Cleanup | Collect only after resolution and all retention fences permit it. An expired lookup cannot authorize another decision. |

For two groups, a successful attempt without retries requires two data
prewrites and one primary decision. Overlapping the prewrites takes two
sequential data quorum rounds through the durable decision. The SDK then
waits for [secondary resolution (#190)](../rpc-contract.md#percolator-two-phase-commit)
within one shared budget of 200 ms. With less than 400 ms left it waits
at most half the remaining time, capped at 50 ms. Committed pushes can
continue in the background. A healthy push avoids an immediate conflict
on an unchanged revision. An interrupted push can still leave an intent
until recovery. Compare end-to-end latency with
timestamp RPCs, data quorum events, failures and time to drain intents.
See the [RPC contract](../rpc-contract.md#percolator-two-phase-commit)
for retry, identity, expiry and lookup rules.

## Verification

The [trace model](../../formal/Hitch/AtomicCommit.lean) uses the
[KV model](../../formal/Hitch/KV.lean) for group prewrites and the
coordinator's commit request. It preserves prepared keys as proof history
after the decision. The model projects late deliveries with no decision
effect onto the same transaction state. Resolution represents completion
at all owners. Retirement assumes the remaining read, backup and retention
obligations already permit it. The model assumes authorized ownership,
validated requests and ordered durable commands. It establishes safety
under those assumptions and leaves delivery and timing to runtime tests.

- `Hitch.AtomicCommit.initial_consistent` checks the empty attempt.
- `Hitch.Batch.primary_batch_witness` shows the resolution targets for commit and rollback.
- `Hitch.Batch.recovery_after_partial_delivery` and `Hitch.Batch.complete_recovery` account for any subset already resolved when recovery visits the full manifest.
- `Hitch.AtomicCommit.preserve` checks the decision and retirement invariants at each durable step.
- `Hitch.AtomicCommit.reachable` extends the invariants to arbitrary finite traces.
- `Hitch.AtomicCommit.primary_required` requires a local primary prewrite for commit.
- `Hitch.AtomicCommit.ack_evidence` requires complete manifest coverage, a timestamp meeting every minimum and a stable primary commit.
- `Hitch.KV.primary_cannot_verify_remote_prepare` isolates the trusted coordinator obligation.
- `Hitch.KV.single_step_commit_timestamp_satisfies_two_phase_bounds` checks the allocation floor and upper limit.
- `Hitch.AtomicCommit.prepared_is_not_ack` exhibits rollback before the decision.
- `Hitch.AtomicCommit.stable` preserves the terminal decision and its prepare history.
- `Hitch.AtomicCommit.rollback_wins` excludes any commit reply after rollback wins.
- `Hitch.AtomicCommit.no_partial_result` checks a committed read against the entire write set.
- `Hitch.AtomicCommit.no_early_retirement` requires a resolved terminal result before collection.
- `Hitch.AtomicCommit.retirement_fences` keeps a retired decision out of subsequent lookups.
