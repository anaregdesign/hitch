# Independent workload evidence

[Issue #122](https://github.com/anaregdesign/hitch/issues/122) checks whether a
performance claim survives a change in request shape. The
[benchmark procedure](../../benchmarks/README.md#independent-workloads)
describes the campaigns. The [Lean model](../../formal/Hitch/Benchmark.lean)
covers the following decisions.

## Before collecting results

Freeze both revisions, the generation rules, fixture, repetition count and
decision rules. Keep development and regression workloads available for
tuning. Select fresh holdouts from a predeclared domain. Compare canonical
workload shapes with the name and seed removed. A new seed can change the
request stream while repeating exactly the same optimization boundary.

Reserve the full batch and its seed in the persistent exposure history
before revealing it. Downgrade a used plan to regression even if a trial
failed. Reject repeated batch seeds, duplicated shapes and short draws.
The model represents a successful reservation as one transition. The
[generator](../../benchmarks/matrix.py) creates exclusive entries before
publishing the plan. An interrupted reservation can consume seeds and
shapes without producing a plan. Keep those entries. The proof assumes
complete history and faithful shape comparisons. It cannot establish that
two different shapes exercise different implementation paths.

For the pairwise suite, begin with all pairs of axis/value coordinates in
the feasible domain. Remove the pairs exercised by each selected row.
An empty remainder establishes coverage of the declared pairs regardless
of how greedy ties were resolved. Independently check the feasible domain
and its translation into requests. This result gives no coverage guarantee
for interactions among three or more axes.

## Checking a transaction shape

The [matrix driver](../../sdk/integration/workload_matrix_test.go) targets
`G` data groups in the fixture. Exclude the Catalog from this count.
Let the chosen origin be shard `s` and record `r`. For fanout `f`,
population `N` per shard and zero-based mutation index `i`, the target is

```text
((s + i % f) % G, (r + floor(i / f)) % N)
```

Require `1 ≤ f ≤ G`, `f ≤ keys ≤ N` and an in-range origin. For one
participant all mutations stay on the starting shard. For multiple
participants the first `f` mutations reach distinct shards. Later mutations
cycle through the same set. Even at wraparound the shard identifies the
remainder and the record identifies the quotient, so no two mutations in
the transaction alias. Workers can still collide across transactions.

The proof works for any positive group count. The driver supports 2, 4
or 8 data groups. The [fixture](../../benchmarks/matrix_fixture.py)
splits the default Keyspace at multiples of `256 / G` in the leading key
byte. The two-group prefixes `0x24` and `0xa4`, and each midpoint for
four or eight groups, lie inside their intended intervals. Verify the
split boundaries, byte encoding, all actual leaders, route mapping,
observed contention and fast path counts on the running cluster. A skew parameter alone cannot attest contention.

## Checking the paired measurements

Check a fixed-rate workload against the exact matrix, shape, seed,
repetition, interval and fixture. Record the actual data cut, clock
domain and stable leader placement. Use one entry per required slot in
each arm, normalized to plan order. Simply zipping two lists silently
truncates evidence when the last trial in one arm is missing.

Count each attempt once, even after retries or receipt reconciliation.
Apply the planned classification of expected negative results. For an
uncontended successful write the expected rejection count is zero.

```text
scheduled = attempted + skipped_busy + skipped_late
attempted = successes + expected_rejections + unexpected
```

The model compares success p99 only with positive samples, matching
scheduled and attempted counts and no unexpected outcomes. Rejections
have their own outcome and latency checks. Do not assign zero latency to
an unsent offer. Report closed-loop capacity, contention, unmatched rates
and zero-success controls separately. Preserving all offers matters even
when the attempted counts agree. Different slots could have been missed
on the two arms.

Use the same integer time unit for both tails. Investigate when
`100 × candidate p99 > 105 × baseline p99`. A clean comparison requires no
skipped offers on either side. A clean result addresses this one tail
criterion only. A speedup still requires replicated measurements, a
predeclared statistical analysis, operation-level correctness and the
independent [release checks](../release-qualification.md). The model assumes
valid input counts, quantile calculation and artifact provenance. It
does not predict throughput or prove production fitness.

## Choosing when to check a condition

The current Store has a fixed [precheck setting](../configuration.md).
When enabled, a quorum read can finish a failed condition or a delete
of an absent key before timestamp allocation and proposal. It can also
add a read barrier to a successful write. A change to the default can
therefore improve the common success path while making rejected
operations more expensive. Treat both outcomes as workloads.

The following **proposed control** has no runtime switch. An eligible
1PC request may use a bounded local hint to choose whether to invoke
the existing leader precheck. Accept arbitrary false positives, false
negatives and stale hints. A hint must never supply the reply, the
confirmed index or a cached check result. Require the same authenticated
request, leadership, ownership, applied index and MVCC checks at the
confirmed cut. Preserve the existing exclusions for operation IDs,
publications and read views. Preserve errors from the barrier and
validation. On a bypass or a valid fallthrough, propose the original
request with every check intact. Recheck all conditions in order.
No scan, unbounded per-key history or per-client policy is required.

For a fixed trace of eligible operations, use one cost unit. Let H be
the total hint cost, B the barrier cost per selected request and P the
avoidable proposal cost per early result. Classify requests by whether
the hint selected them and whether a confirmed check could finish them.

| | Early result possible | Ordinary proposal required |
|---|---|---|
| Selected | hits | extra |
| Bypassed | misses | ordinary |

In this additive model, the control beats both fixed policies precisely
when both inequalities hold.

```text
H + (hits + extra) × B < hits × P
H + misses × P < (misses + ordinary) × B
```

This assumes fixed costs and the same opportunities on each trace.
Contention, batching and a different read cut can change those inputs.
Do not infer throughput or tune a threshold from this inequality alone.
Before implementing a policy, compare both fixed settings on one build
with fresh fixtures in both orders. Vary condition success, delete
presence, contention, load and value size. Separate failed-check latency
from ACK and Get latency, and count precheck outcomes, timestamp requests,
data quorum events and missed offers. A subsequent prototype must repeat
these tests on unseen shapes and verify leadership changes, read floors,
unresolved intents, terminal receipts and stale hints.

## Verification

- `Hitch.Benchmark.selectionFresh` excludes all recorded shapes from a new draw.
- `Hitch.Benchmark.exposureRetires` prevents reuse of a reserved seed or shape and preserves earlier exclusions.
- `Hitch.Benchmark.noRepackaging` checks repeated shapes, short draws and a fresh checked workload.
- `Hitch.Benchmark.completeCoverage` requires a selected row covering each declared pair when no obligations remain.
- `Hitch.Benchmark.bandInRange` checks the driver key prefixes against the bootstrap splits for all supported group counts.
- `Hitch.Benchmark.distinctKeys` proves injectivity within the generated mutation set.
- `Hitch.Benchmark.sameParticipant` verifies that two mutation indices share a group exactly when they have equal remainders.
- `Hitch.Benchmark.participantSet` verifies that the generated transaction visits the entire requested shard set.
- `Hitch.Benchmark.oneParticipant` checks that all mutations in a single-shard request stay together.
- `Hitch.Benchmark.twoParticipants` checks that the first two mutations cross the shard boundary in a two-shard request.
- `Hitch.Benchmark.conservation` expands scheduled offers into disjoint terminal counts.
- `Hitch.Benchmark.pairedEvidence` requires a clean observed pair for each planned slot.
- `Hitch.Benchmark.matched` binds comparisons to the same slot, actual attempted count and observed fixture check.
- `Hitch.Benchmark.tailReview` verifies the strict 5% investigation threshold on matched samples.
- `Hitch.Benchmark.cleanHasNoLoss` rules out skipped slots in a clean comparison.
- `Hitch.Benchmark.boundary` distinguishes exactly 5% from a 6% increase.
- `Hitch.Benchmark.missingArm` rejects absent baseline or candidate evidence.
- `Hitch.Benchmark.fasterSurvivors` shows how discarding slow requests can make the remaining samples appear faster.
- `Hitch.Benchmark.shorterArm` rejects a truncated pair list that would pass a naive zip comparison.
- `Hitch.Benchmark.hintAuthority` restricts an early reply to an eligible, selected and applied leader cut with unchanged state and a verified precheck result.
- `Hitch.Benchmark.precheckBreakEven` gives the necessary and sufficient cost inequalities under the fixed-trace assumptions.
