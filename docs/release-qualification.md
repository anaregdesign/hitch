# Hitch release qualification

| Decision | Evidence to review |
| --- | --- |
| Evaluate a change to the shipping defaults | [Tier 1 integration and controlled comparisons](#tier-1-main-integration-and-causal-performance), followed by the Tier 2 safety checks. |
| Qualify a service release | [Tier 2 safety and resilience](#tier-2-distributed-kvs-safety-and-release) and the [published-artifact gate](#published-artifact-gate) for the exact release pins. |
| Claim physical-host HA, production capacity or automatic `execute` support | [Tier 3 independent-host qualification](#tier-3-independent-domain-production-capacity-and-execute). |
| Look up a prior release | [Hosted v0.3.0 evidence](#hosted-evidence), [v0.4.0 qualification](#hitch-v040-qualification), or [v0.1.0 qualification](#hitch-v010-qualification). |

## Independent performance evidence

Apply the [optimization policy](specification.md#optimization-policy)
from [#123](https://github.com/anaregdesign/hitch/issues/123). Keep the
four short [development targets](design/durable-decisions.md) as engineering
objectives. Record misses and investigate regressions at comparable input.
Report results for the tested cases when broader gains are unproven.
Require [independent workloads](../benchmarks/README.md#independent-workloads)
before adopting a specialization. Identify the shared cost removed and
check whether the change shifts delay or contention to other operations.
Reject benchmark-specific scheduling even if it improves a target.
Record the decision, measured cost and affected workloads in the
tracking Issue. An unexplained correctness
failure, lost ACK or incomplete commit can never be a performance tradeoff.

### Beta scope

Use the existing v0 minor tag sequence for service betas. Require Tier 1
integration, Tier 2 safety, overload, recovery and bounded churn, messaging
tests, applicable migration checks and verification of the exact public
artifacts. Report unqualified behavior and known performance limits with
the beta. Keep downstream evaluation separate.

Require [the three-host 24-hour campaign](design/durable-decisions.md#acceptance-and-counterexamples)
from [#119](https://github.com/anaregdesign/hitch/issues/119) before a
non-beta release or production capacity claim. A local run on a shared
host does not establish that result. The independent-domain Tier 3
requirements for physical-host HA and automatic execution also remain
in force. Do not reuse measurements from a different build as release
evidence.

## Qualification tiers

Every tier preserves the same safety contract: **zero lost acknowledged
writes and zero partial 2PC commits**. Record `offered` and `attempted`
separately. Count each completed attempt as `ACK`, `busy`, `conflict`,
`timeout`, `unknown`, or an explicitly reported unexpected error. Unsent
offers are not attempts; a timed-out write with no definitive outcome is
`unknown`, not an abort. Keep the original classification even after
reconciling ambiguity against exact receipts and settled durable state.
Release evidence must match the Git revisions, public Go checksums and OCI
digests in [#65](https://github.com/anaregdesign/hitch/issues/65). Use the
[benchmark reporting workflow](../benchmarks/README.md#recording-benchmark-results)
to record results and retain release baselines.

### Tier 1: `main` integration and causal performance

Run normal and `-race` Go suites across the workspace modules and pinned
Tarp, plus three-voter mTLS fault and restore tests. For a performance
candidate, use bounded, guarded `TransferLeader` retries to place Catalog and
data leaders on caught-up voters, and verify placement and terms around
order-balanced `ABAB` comparisons. Show a reproducible reduction in the
targeted stage or physical cost (for example, StoreWAL syncs, Raft proposals
or coordination RPCs). Before making a candidate the default, establish
end-to-end latency and tail benefit without regressions in outcomes or
non-target controls. A fixed 2PC-to-1PC throughput ratio is not a gate.
See [#72](https://github.com/anaregdesign/hitch/issues/72),
[#73](https://github.com/anaregdesign/hitch/issues/73),
[#74](https://github.com/anaregdesign/hitch/issues/74), and
[#76](https://github.com/anaregdesign/hitch/issues/76).

For a shipping-default decision, use a Linux block filesystem, not RAM or
a host bind mount. Exclude warmup and collect at least 24 writes in each
write window and 24 samples per read operation in each read window. Include
same-primary concurrent 2PC followed by exact multi-intent reads, steady
mixed read/write overlap on the same Store, and pure 1PC and read controls.
For batching candidates, confirm both resolution and recovery-completion
batch applies; a run with no batches does not qualify the mechanism.
Sample storage footprint outside the timed windows. Compare the actual
parsed Store and SDK defaults against explicit All-OFF overrides in the
same binary. Verify all-voter stopped cuts and a majority restore for each
accepted window. After online backup releases its pin, wait for every Store
to reconcile the released hold with Catalog before taking the final quorum
barriers. Check all stopped replicas against the same recorded indices,
terms and voters. Keep reconciliation and restore outside timed windows.
Rerun the Tier 2 gates and the full regressions on the
resulting shipping configuration, and check storage and mixed-version
compatibility separately from equal-version performance.

<a id="tier-2-distributed-kvs-safety-and-v060-release"></a>

### Tier 2: distributed-KVS safety and release

After Tier 1, run these five gates on the exact `main` revision in a
disposable, real multi-voter mTLS fixture:

1. Check concurrent single-key Linearizability, cross-shard 2PC Snapshot
   Isolation, and point-key `sdk.ReadSet` Strict Serializability (`0`
   Write-Skew violations under contending cross-shard 2PC) using timed
   histories during leader kill/isolation, `SplitShard`, `MergeShard` and
   `MoveReplica`. Require no dirty or fractured reads, valid ordered scans,
   post-merge Direct/Gateway route refresh and receipt survival, and no
   snapshot regression. Reconcile induced `unknown` outcomes against exact
   receipts after convergence.
2. Isolate a client-reachable former leader from the Raft majority, delay a
   follower, and stall a leader's StoreWAL I/O for 200–500 ms. Verify bounded
   step-down or failover, bounded RPC completion or explicit errors, no
   split-brain, and no indefinite hang.
3. Offer 2–4× saturation with hot-key 1PC, cross-shard 2PC and Scan. Check
   pressure responses, attempted 2PC progress, bounded tails and ambiguity,
   then measure throughput and p95 recovery at the original offered load.
4. Run multiple MVCC reclamation and compaction cycles over a fixed live
   keyset with overwrites, deletes, 2PC, expired intents and post-split
   history. Verify `BeginOnlineBackup` `BackupPin` holding `MinReadFloor`
   (with live `ExportBackupRange` snapshot verification at `backup_ts`)
   followed by `ReleaseOnlineBackup` and lease-expiry reclamation, sustained
   bounds on retained bytes and node-shared `tarp.CachePool` usage, safe
   retirement below the certified `phaseFloor`, and recovery after a stalled
   or abandoned `Read View`. A `Read View` is an opaque validation token, not
   a lease holding an MVCC snapshot open.
5. Gracefully restart three Stores and two Gateways one at a time at the
   same version under continuous Direct and Gateway reads, 1PC and 2PC,
   verifying `GetClusterProtocol` / `UpgradeClusterProtocol` quorum-gate
   activation and downgrade rejection across the rolling restart. Measure tail
   latency and successful progress throughout; verify all acknowledged writes
   and complete pairs after convergence.

The [minority receipt regression](https://github.com/anaregdesign/hitch/issues/172)
leaves a secondary Prewrite without a primary, changes the leader and
checks durable rollback. In the three-voter Compose fixture, record recovery
after three successful write/read probes. Before checking an unknown
operation during minority isolation, separately allow up to eight seconds
for both connected Stores to report zero unresolved intents. Fail on missing
evidence or timeout. This bound applies only to the disposable fixture.
Each receipt check keeps its five-second budget. Only the exact records
and revisions can confirm the write. After rejoin and catch-up, repeat
the checks through Gateway and Direct without replaying the write.
An absent receipt alone cannot classify an unknown operation as aborted.

Run the local gates from a checkout of the source under qualification:

```sh
bash deploy/compose/qualify-tier2.sh ./tier2-evidence
```

The output directory must not exist. The runner needs Go and Python 3. It
builds the current Store, Gateway and SDK, creates a disposable mTLS trust
root and uses ephemeral loopback listeners. Pass `-race` before the output
directory to instrument the Go test driver; the Store and Gateway binaries
still use normal builds. Use normal-run results for timing. Gate 2 builds a separate
Store binary with a fault at the actual Raft journal data sync, without a
production fault switch. Gate 4 uses the normal maintenance interval with
transaction retirement explicitly enabled. It establishes a small frozen
split seed before the two measured churn cycles. Selected MVCC Tarp `DATA`
bytes include that seed and exact transaction replay records. The byte
budget is for this finite fixture, not a bound on all Store disk usage or
transaction history over an unbounded run. Keep the per-gate `summary.json`
files, run log and exact source revision or patch. The workload budgets
apply to this fixture only; no local result claims independent-host HA.

A Scan page is shard-local. A public `BatchGet` can certify multiple shards in one call. The history fixture
checks cross-shard 2PC with a committed-pair ledger, observations bracketed
by reads on one participant, and a real two-shard revision guard. It does
not assume a public cross-shard snapshot token or order opaque Read Views.

After these gates pass and publication is approved, stage matching service
artifacts and qualify the exact artifacts below before announcing a GitHub
Release. State that automatic split/merge and voter relocation default to `off`,
require explicit operator opt-in, and are not yet Tier 3 qualified.
See [#51](https://github.com/anaregdesign/hitch/issues/51),
[#65](https://github.com/anaregdesign/hitch/issues/65),
[#88](https://github.com/anaregdesign/hitch/issues/88), and
[#99](https://github.com/anaregdesign/hitch/issues/99).

For a format transition, verify rejection of old volumes. Restore an
old-release logical backup only when its manifest is supported. For Store
format 12, verify that a format 5 manifest fails before any destination
data is written. Follow the [storage transition](specification.md#shared-raft-journal-and-recovery)
to move application data. Restore a verified format 6 cut into a fresh
incarnation to qualify same-format recovery. Test guarded writes
and readback after removing access to the cut and restarting the new Stores.
The v0.6.0 same-volume comparison in [#102](https://github.com/anaregdesign/hitch/issues/102)
applied only to releases sharing format 6. For [#116](https://github.com/anaregdesign/hitch/issues/116)
compare fresh persistent-volume runs against v0.7.2. Record placement, worker counts,
offered rates and the exact revision of each arm. Compare data and Catalog
commit times, WAL sync counts per proposal, goodput, tail latency and
outcomes. The benchmark delay setting bounds successful instrumented Tarp
Apply duration from below across multiple DBs. Gate 2 exercises the actual
journal-specific sync stall. Include a crash after an acknowledged write while commit metadata is deferred.

### Tier 3: independent-domain production capacity and `execute`

Do not require this campaign for the service tag or release announcement.
Require four approved independent host and durable-storage failure domains
before claiming one-host HA during the temporary four-voter `MoveReplica`
transition. Run each representative mix for at least one hour, observe real
host loss and verified restore with RTO, and compare `recommend`, `split-only`
and `split-plus-move` at matched cuts, placements and offered load. Report
residual state and the measured production envelope. Do not claim that
envelope or production `execute` support from single-host evidence. On the
standardized single-host Compose harness (`benchmarks/run-tier3.sh`),
[#57](https://github.com/anaregdesign/hitch/issues/57) qualified the 16-arm
matched `recommend` / `split-only` (`3` Stores) / `split-plus-move` (`3 -> 4`
and `3 -> 4 -> 6` Stores) scale-out matrix, multi-cycle MVCC/terminal GC and
`16 MiB` `Tarp` compaction soak, and live-load `log-tail` / `snapshot` catch-up
plus quiesced multi-shard backup/verify/restore RTO, while keeping
`HITCH_STORE_TRAFFIC_SPLIT_MODE="off"` as the shipping default. See the
[full single-host results](https://github.com/anaregdesign/hitch/blob/a7a25defdb3ba64e1bb04fa00f0f2d6a543c1d94/docs/capacity-regression.md#standardized-harness-qualification-57).
Record the physical-host qualification verdict separately.

Use the [capacity and placement boundaries](specification.md#capacity-and-placement-boundaries)
to design the comparison. For a catch-up run, record the returning Store's
nonempty group set before stopping it. Require a complete inspection with
the same target groups, eligibility on each group, zero reported apply lag
and zero leaderless groups. Record a later or simultaneous successful joint
balance sample separately. These polls combine asynchronous observations.
Eligibility includes current leaders and does not prove that every replica
matches one common log index. Distinguish observed snapshot installs from
log-tail replay and verify the seed and all acknowledged writes.

Report accepted and excluded Prometheus windows with reasons alongside raw
SDK windows, skipped offers and ACKs. An outage can invalidate a scrape
while clients still complete requests. Keep the recovery observation
separate from the duration of the offered workload and from sustained
steady-state capacity.

## Published-artifact gate

The [v0.24.0 beta record](../.github/qualification/releases/v0.24.0.json) pins both
[published images](https://github.com/anaregdesign/hitch/actions/runs/51018962148) to the
[service revision](https://github.com/anaregdesign/hitch/commit/cbc359fbf1881735e3872be73788c6232bd3e26b),
SDK v0.18.0 and PB v0.17.0. Store uses Tarp v0.26.1.
[Source CI](https://github.com/anaregdesign/hitch/actions/runs/51015409879) passed. The five local Tier 2 gates and
the minority receipt regression passed across the runs described below.

The first overload trial overlapped other local tests, including the Tarp
race suite. All six baseline 2PC attempts at 6 offers/s returned conflicts,
so the baseline failed the 2PC progress check. An isolated run recalibrated
to 30 offers/s. At 360 offers/s the driver attempted 674 of 1,080 offers
and received 15 2PC ACKs. The baseline and recovery windows each attempted
all 90 offers at 30 offers/s. They recorded 62 and 61 ACKs respectively.
Across all attempts, p95 was 952.2 ms before overload and 935.1 ms after.
Neither trial found a lost ACK, partial pair or unresolved outcome.

On Linux arm64, all three Stores reported v0.24.0 and storage format 13
through GetClusterProtocol. The two Gateways continued to answer
`/livez` with 204 while two voters were stopped. Both returned 503 on
`/readyz` and recovered to 204 without a restart when the voters returned.
The remaining Store stayed ready. All five private listeners returned
404 for `/metrics` and the mTLS ports required a client certificate.
Use the [updated Pod templates](../deploy/kubernetes/README.md) with the
[probe migration steps](operations.md#migrating-to-v0240). Reproduce older
releases with their matching harness revision. The independent-host
campaign in [#119](https://github.com/anaregdesign/hitch/issues/119)
remains open.

The [v0.23.1 beta record](../.github/qualification/releases/v0.23.1.json)
pins both [published images](https://github.com/anaregdesign/hitch/actions/runs/50954278504) to
[the service revision](https://github.com/anaregdesign/hitch/commit/6ffeed06f9c668007b8c25b7b25bc82f7fd32ce8),
SDK v0.18.0 and PB v0.17.0. Store uses Tarp v0.26.1.
[Source CI](https://github.com/anaregdesign/hitch/actions/runs/50953488047), the five local Tier 2 gates
and the minority receipt test passed. All three published Stores report
v0.23.1 through GetClusterProtocol. This version supersedes the staged
v0.23.0 images, whose Store reported v0.22.0. [The packaging check](https://github.com/anaregdesign/hitch/pull/217)
now rejects a mismatched build version before publishing.

For the preceding packaging revision, a concurrent Tarp race run
overlapped the first overload test. Recovery p95 exceeded the fixture
bound (562 ms after a 131 ms baseline at 10 offers/s). That revision
passed in isolation (965 ms after a 984 ms baseline at a recalibrated
48 offers/s). Neither trial recorded a lost ACK, partial pair or
unresolved outcome. At the final service revision the overload check
passed on its first attempt. At 10 offers/s, recovery p95 measured 110 ms
against a 124 ms baseline. Both windows acknowledged all 30 attempts.
The trial recorded no lost ACK, partial pair or unresolved outcome.

See [online Topics](design/online-topics.md),
[retained history](design/retained-history.md), [shared subscriptions](design/subscribe-many.md)
and [assignment batches](design/assignment-batch.md). Store format 13 and logical
backup format 7 require fresh volumes and a new cluster incarnation.
The independent-host campaign in [#119](https://github.com/anaregdesign/hitch/issues/119)
remains open.

The [v0.22.0 beta record](../.github/qualification/releases/v0.22.0.json)
pins both [published images](https://github.com/anaregdesign/hitch/actions/runs/50933495810) to
[the service revision](https://github.com/anaregdesign/hitch/commit/c1b27dd784bc3e43e51bb62dff10c8ee452b6505),
SDK v0.17.1 and PB v0.16.0. Store uses Tarp v0.26.1.
[Source CI](https://github.com/anaregdesign/hitch/actions/runs/50932227915), the five local Tier 2 gates
and the minority receipt test passed. See [#199](https://github.com/anaregdesign/hitch/issues/199)
for [SubscribeMany](design/subscribe-many.md), including the
Direct and Gateway conformance cases. Use fresh volumes and a new cluster
incarnation. Store format 12 and logical backup format 6 remain in use.
The independent-host campaign in [#119](https://github.com/anaregdesign/hitch/issues/119)
remains open.

The [v0.21.0 beta record](../.github/qualification/releases/v0.21.0.json)
pins both [published images](https://github.com/anaregdesign/hitch/actions/runs/50925655620) to
[the service revision](https://github.com/anaregdesign/hitch/commit/98dd08887ac44ffdf428dc024465e5adfd8a00e9),
SDK v0.16.0 and PB v0.15.0. Store uses Tarp v0.26.1.
[Source CI](https://github.com/anaregdesign/hitch/actions/runs/50923712771), the five local Tier 2 gates
and the minority receipt test passed. See [#195](https://github.com/anaregdesign/hitch/issues/195)
for [assignment handoff](design/assignment-release.md), including the
Direct and Gateway conformance cases. Use fresh volumes and a new cluster
incarnation. Store format 12 and logical backup format 6 remain in use.
The independent-host campaign in [#119](https://github.com/anaregdesign/hitch/issues/119)
remains open.

The [v0.20.0 beta record](../.github/qualification/releases/v0.20.0.json)
pins both [published images](https://github.com/anaregdesign/hitch/actions/runs/50769962048) to
[the service revision](https://github.com/anaregdesign/hitch/commit/c62517f656096f7dcd5ea1e60926c0600d086c9a),
SDK v0.15.2 and PB v0.14.0. Store uses Tarp v0.26.1.
[Source CI](https://github.com/anaregdesign/hitch/actions/runs/50768686697), all five local Tier 2 gates
and the minority receipt test passed. See
[#192](https://github.com/anaregdesign/hitch/pull/192) for the secondary
resolution and independent read changes. Use fresh volumes and a new
cluster incarnation. Store format 12 and logical backup format 6 remain
in use. The independent-host campaign in
[#119](https://github.com/anaregdesign/hitch/issues/119) remains open.

The [v0.19.0 record](../.github/qualification/releases/v0.19.0.json)
pins Store and Gateway from [the service revision](https://github.com/anaregdesign/hitch/commit/f68ab474b01278d47ff495839e7ab4eb98cbf99c),
SDK v0.15.1 and PB v0.14.0. Store uses Tarp v0.26.1.
[Source CI](https://github.com/anaregdesign/hitch/actions/runs/50733920352)
and all five local Tier 2 gates passed. See
[#187](https://github.com/anaregdesign/hitch/issues/187) for the exact test scope
and the published-artifact checks. Use fresh volumes and a new cluster
incarnation. Store format 12 and logical backup format 6 remain in use.
The independent-host campaign in [#119](https://github.com/anaregdesign/hitch/issues/119)
remains open.

The [v0.18.0 beta record](../.github/qualification/releases/v0.18.0.json)
pins both images from [the service commit](https://github.com/anaregdesign/hitch/commit/fa9ff2eda7c61aee3daf9d523bfdfea1203d4097),
SDK v0.15.0 and PB v0.14.0. The [main CI run](https://github.com/anaregdesign/hitch/actions/runs/50614043745)
and all five local Tier 2 gates passed. Use fresh volumes and a new cluster
incarnation. The Store keeps format 12 and logical backup format 6.
See [#169](https://github.com/anaregdesign/hitch/issues/169) for published
artifact verification and [#121](https://github.com/anaregdesign/hitch/issues/121)
for the Prewrite and Scan checks, including Get tail variation during
conditional writes. The independent-host campaign remains in
[#119](https://github.com/anaregdesign/hitch/issues/119).

The [v0.17.0 beta record](../.github/qualification/releases/v0.17.0.json)
pins both images from [the service commit](https://github.com/anaregdesign/hitch/commit/6fadb94ee237f4192cab05f926e71293a4c4c6d2),
SDK v0.14.2 and PB v0.14.0. The [main CI run](https://github.com/anaregdesign/hitch/actions/runs/50572170076)
and all five Tier 2 gates passed on that source. Use explicit Store grants,
principal-specific outbound Gateway certificates and the same signing key
on each Gateway. Deploy all components together with a fresh cluster.
See [#160](https://github.com/anaregdesign/hitch/issues/160) for measurements,
the artifact gate and qualification limits. Independent-host endurance,
production capacity and automatic topology execution remain unqualified.

The [v0.16.0 beta record](../.github/qualification/releases/v0.16.0.json)
pins the Store and Gateway from [the service commit](https://github.com/anaregdesign/hitch/commit/ba6a9640be446257ca2a6365a3bbd244bc3fb8ac),
SDK v0.12.0 and PB v0.13.0. Tarp remains at v0.26.0. Store format 12
and backup format 6 require a fresh cluster. The [producer lane
contract](design/producer-sequence.md) covers fenced progress and recovery.
See [#153](https://github.com/anaregdesign/hitch/issues/153) for the
key-count comparison, including initial refusals and the cost of sequencing.
Independent-host endurance and production capacity remain unqualified.

The [v0.15.0 beta record](../.github/qualification/releases/v0.15.0.json)
pins the Store and Gateway from [the service commit](https://github.com/anaregdesign/hitch/commit/412f186b81e9db1488a0fc0933fba8377203684b),
SDK v0.11.0 and PB v0.12.0. Tarp remains at v0.26.0. Store format 11
and backup format 5 require a fresh cluster. The [Producer sequence
contract](design/producer-sequence.md) covers fenced progress and recovery.
See [#147](https://github.com/anaregdesign/hitch/issues/147) for the
comparison, including collision recovery and the cost of reclamation.
Independent-host endurance and production capacity remain unqualified.

The [v0.14.0 beta record](../.github/qualification/releases/v0.14.0.json)
pins the Store and Gateway from [the service commit](https://github.com/anaregdesign/hitch/commit/f8396b8c503e97cbaa20245083fef7221cb8acd5),
SDK v0.10.0 and PB v0.11.0. Tarp remains at v0.26.0. Store format 10
and backup format 4 require a fresh cluster. Review the [subscription
contract](design/subscriptions.md) before assigning workers or releasing
a protected cursor. [#139](https://github.com/anaregdesign/hitch/issues/139)
and [#140](https://github.com/anaregdesign/hitch/issues/140) track recovery,
projection safety and comparison results. Independent-host endurance and
production capacity remain unqualified.

The [v0.13.0 beta record](../.github/qualification/releases/v0.13.0.json)
pins both container images from [the service commit](https://github.com/anaregdesign/hitch/commit/f5d47e7d1973679b7402c7cbc4e1d9a1936b5062),
SDK v0.9.0 and PB v0.10.0. Store format 9 and backup format 3 require
a fresh cluster. Tarp remains at v0.26.0. Review the
[messaging contract](design/messaging.md) for verified handoff prefixes,
Group windows and recovery. [#135](https://github.com/anaregdesign/hitch/issues/135)
records matched workload measurements including admission pressure,
latency regressions and scope. Local qualification excludes independent
host endurance and production capacity claims.

The [v0.12.0 beta record](../.github/qualification/releases/v0.12.0.json)
pins both service images from [the release commit](https://github.com/anaregdesign/hitch/commit/5a050dabc38bc741e9afa2664183d09d1a52a71a).
This service change reuses SDK v0.8.0, PB v0.9.0, Tarp v0.26.0 and
Store format 8. Subscription checks no longer wait for future arrivals.
See [#134](https://github.com/anaregdesign/hitch/issues/134) for the
controlled comparison and [#135](https://github.com/anaregdesign/hitch/issues/135)
for the remaining cost of the shared partition record. Review the
[handoff and wakeup contract](design/messaging.md#wakeups-and-recovery).
The independent-host qualification remains outstanding.

The [v0.11.0 beta record](../.github/qualification/releases/v0.11.0.json)
pins both service images from [the release commit](https://github.com/anaregdesign/hitch/commit/7bd42947aaf012f1f69dc71a4be5b950272bca2e),
SDK v0.8.0 and PB v0.9.0. Upgrade Store and subscribers together for
[streaming Subscribe](design/messaging.md#consumption-and-retention).
The v1 RPC now streams deliveries and requires a separate unary ACK.
[Issue #129](https://github.com/anaregdesign/hitch/issues/129) records
the replay contract, failure checks and performance observations.
Store format 8, Tarp v0.26.0 and the Topic policy are unchanged.
Independent-host endurance remains outside this beta.

The [v0.10.0 beta record](../.github/qualification/releases/v0.10.0.json)
pins both service images from [the release commit](https://github.com/anaregdesign/hitch/commit/72bf791bc521de5a992f75b951429c52ffb13feb)
and reuses SDK v0.7.0 and PB v0.8.0. Store format 8 and Tarp v0.26.0
are unchanged. Review [#126](https://github.com/anaregdesign/hitch/issues/126)
for the opt-in [protected retention contract](design/messaging.md#protected-delivery),
including the effect of a slow or unstarted Group on write availability.
Choose the Topic policy before bootstrap. Preserve the original policy
on restore. This beta does not establish independent-host endurance.

The [v0.9.0 beta record](../.github/qualification/releases/v0.9.0.json)
pins the [service revision](https://github.com/anaregdesign/hitch/commit/eae30a1626394126b524dbc7ac7e9aa467f3452b),
both Store and Gateway image platforms, SDK v0.7.0 and PB v0.8.0.
See [#123](https://github.com/anaregdesign/hitch/issues/123) for the
integration, migration and public artifact checks. Follow the
[storage transition](specification.md#durable-write-path) to restore a
verified v0.8.0 backup into a fresh format 8 cluster. The [beta scope](#beta-scope)
excludes independent-host endurance and production capacity claims.

See the [v0.8.0 record](../.github/qualification/releases/v0.8.0.json)
for the service revision, both image platforms, SDK v0.6.0 and the reused
PB v0.7.0 module. The [v0.8.0 release](https://github.com/anaregdesign/hitch/releases/tag/v0.8.0)
includes the [#116](https://github.com/anaregdesign/hitch/issues/116)
Direct write comparisons and qualification results. This release requires
Store format 7. Follow the [backup and restore procedure](operations.md#shared-journal-restart-and-recovery)
to migrate from format 6. A same-volume rolling upgrade across this boundary
is unsupported.

The [v0.7.2 record](../.github/qualification/releases/v0.7.2.json) pins the
source images for the migration rehearsal. The [v0.7.2 release](https://github.com/anaregdesign/hitch/releases/tag/v0.7.2)
retains the single-host recovery observations and replay instructions for
[#113](https://github.com/anaregdesign/hitch/issues/113). The rolling upgrade
from [v0.7.1](../.github/qualification/releases/v0.7.1.json) to v0.7.2
tested two format-6 releases.

The [v0.7.1 release](https://github.com/anaregdesign/hitch/releases/tag/v0.7.1)
retains the [#110](https://github.com/anaregdesign/hitch/issues/110)
[StoreWAL comparison](specification.md#storewal-decision-boundaries) against
[v0.7.0](../.github/qualification/releases/v0.7.0.json). Record syncs per
proposal, total syncs, ACK rate, tail latency and skipped offers separately.
Keep unsuccessful gate attempts with the passing evidence.

### Prepare the release record

Before tagging, match the default `HITCH_BUILD_VERSION` in
[`store/Dockerfile`](../store/Dockerfile) to the intended service tag.
Check the published Stores' reported `build_version` through
`GetClusterProtocol` before announcing the release.

Once the matching artifacts are staged, but **before** the GitHub Release
announcement, add a reviewed record under `.github/qualification/releases/<tag>.json`
named for the exact service tag (for example `v0.18.0.json`) with its tag
revision, actual Store/Gateway index and platform digests, and actual SDK/PB
versions, revisions and checksums (`sdk@v0.15.0` and `pb@v0.14.0` for `v0.18.0`).
Require fresh public cache verification of the SDK and PB archives and `go.mod`
files, and exact revision and digest matches for both Linux platforms. The
workflow binds the fixture to those verified pins. Do not add a placeholder
target record.

Service-only releases may reuse the existing SDK and PB tags when the Go
modules and wire contract are unchanged. Verify their original source
revisions and checksums in the new record. Use the service tag revision
for both images. Retain earlier qualification records for reproducibility.

### Run the gate

Before announcing qualification for a published service release, run
[Qualify published artifacts](../.github/workflows/qualify-published-artifacts.yml)
on the reviewed harness revision with its `release` input set to the service
tag (not the SDK version). For example, once the workflow and release record
are on `main`:

```sh
gh workflow run qualify-published-artifacts.yml --ref main -f release=v0.24.0
```

The workflow can also be called from another workflow in this repository
with `release: v0.24.0`. It runs only when dispatched or called; it cannot
publish images, change tags, or create a release. Use the same input and
harness revision to reproduce a result. Require a green **entire run** with
the recorded commit and digests before marking the release qualified. A
failed step identifies the gate that failed; an artifact that no longer
resolves or matches is a failure, not a reason to build or pull a substitute.

### Review the fixture evidence

The verifier hashes the raw index, manifest and config bytes from public GHCR
and checks each platform's service revision. It builds the shared client probe
with `GOWORK=off` and fresh public Go module and build caches, with no
source-module replacement.

The isolated Linux `amd64` job exercises Compose writes and restart/readback
over both ingress paths (`deploy/compose/release-smoke.sh`), online consistent
cluster backup (`hitch-cluster-backup`) + `hitch-verify-restore` + isolated
fresh-incarnation restore and Direct/Gateway readback
(`deploy/compose/online-backup-smoke.sh`), and the Store-only and two-Gateway
Kind Kubernetes profiles (`deploy/kubernetes/kind-smoke.sh`). The online backup
gate captures a live cut from the running source cluster without stopping
foreground Stores, restores into fresh directories on an isolated network under
a new incarnation, verifies all live quorum digests and a guarded write before
reopening ingress, and reads back all acknowledged records through the
published SDK and Gateway after restarting Stores without the cut mounted. The
runner needs Docker Compose with `!reset` and `!override` support, free fixture
ports, and at least 8 GiB of free space on the runner and Docker filesystems.
This is a fixture requirement, not a production PVC or availability target.
These jobs do not qualify physical-host HA or production capacity.

### Verify pins without Docker

To check the registry and Go pins without touching Docker, use installed Go,
Git, `jq`, `curl` and OpenSSL and provide a new private scratch directory.
Use a Go toolchain that satisfies the selected SDK's `go.mod`:

```sh
bash .github/qualification/test-release-record.sh
bash .github/qualification/verify-published.sh \
  .github/qualification/releases/v0.18.0.json /path/to/new-private-scratch
```

The verifier builds `hitch-smoke` for the host OS and architecture. A
prebuilt `HITCH_RELEASE_SMOKE_BINARY` for the Compose checks must run in the
Linux helper container and, for Gateway readback, on the host. On macOS,
leave that variable unset. Supply the verified image digests and module
versions as described in the [Compose guide](../deploy/compose/README.md)
so the scripts build the appropriate host and Linux probes.

### Hosted evidence

The [hosted v0.3.0 run](https://github.com/anaregdesign/hitch/actions/runs/47146359920)
passed the full gate on Linux `amd64` at harness wrapper revision
`19408f8974038c622130be7184a9f4ca45832793`. See the
[job log](https://github.com/anaregdesign/hitch/actions/runs/47146359920/job/144395340040)
for the exact pins and results.
This is evidence for that revision and release pair, not a rerun of later
harness changes. The earlier [verification-only run](https://github.com/anaregdesign/hitch/actions/runs/47066511461)
at `81cf4d1ea8143a5d5b2cb99c3cc337981be32b20` remains separate evidence.

## Verification

- `Hitch.CapacityBoundaries.sample_iff` requires a complete, nonempty catch-up observation with both gauges present.
- `Hitch.Qualification.qualificationRequiresMatchedEvidence` requires a matching report for each planned run and the expected artifacts.
- `Hitch.Qualification.reportChecksEveryAcknowledgedPart` requires every reported part of an acknowledged operation to survive validation.
- `Hitch.Qualification.validCheckHasNoPartialCommit` permits only all-present or all-absent recovered effects in a valid check.
- `Hitch.Qualification.productionSplitRequiresIndependentHosts` requires independent-host evidence for production split qualification.
- `Hitch.Documentation.Evidence.publishedRunUsesAllExpectedPins` binds a passing published run to the reviewed harness and the exact service, image and module pins.
- `Hitch.Documentation.Evidence.wrongPlatformDigestCannotQualify` rejects a run with a different Store `arm64` digest.
- `Hitch.Documentation.Evidence.failedOnlineBackupRestoreCannotQualify` rejects a published run with a failed online backup and fresh-incarnation restore gate.

The gates need real histories, exact receipts, durable state readback, public
registry and Go module verification, and the recorded Compose, Kind and
online backup/restore results. Production capacity and recovery require independent-host
runs and measured recovery times.

## Hitch v0.4.0 qualification

### Release surface and shipping defaults

- Service release **`v0.4.0`** (`ghcr.io/anaregdesign/hitch-store:v0.4.0` and `ghcr.io/anaregdesign/hitch-gateway:v0.4.0`, `linux/amd64` + `linux/arm64`) pairs with Go SDK **`github.com/anaregdesign/hitch/sdk@v0.3.0`** and Protobuf contract **`github.com/anaregdesign/hitch/pb@v0.5.0`** (`cecf4f04c7681910e2c18e652d707ca3c7ab82d7`), built on `Tarp v0.18.0` and `go.etcd.io/raft/v3 v3.7.0`.
- Qualified `v0.4.0` runtime defaults ([`docs/configuration.md`](configuration.md)):
  - `HITCH_STORE_SHARED_STORE_JOURNAL`: auto-`true` on new Stores (multi-group `raft-store-wal` group-commit; preserves legacy layout on existing directories).
  - `HITCH_STORE_CATALOG_TIMESTAMP_WINDOW=8192`: durable contiguous `Catalog` timestamp windows with proactive background refill (`<= 25%` remaining) and singleflight quorum leader confirmation, paired with Shard-Leader batch-ordered `1PC` timestamping.
  - `HITCH_STORE_CHECK_BEFORE_PROPOSE=true`: linearizable quorum `ReadIndex` pre-proposal check for `1PC` `Apply` preconditions and absent unconditional deletes (`0` TSO/Raft/WAL writes on violated checks or absent deletes).
  - `HITCH_STORE_RECLAIM_TRANSACTIONS=true`: foreground-paced terminal transaction metadata retirement below the Catalog-certified `phaseFloor` alongside MVCC version history pruning (`4` pages/tick with `5 ms` pacing under active foreground load) and `512 KiB` paced snapshot/seed streaming.
  - `HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ=true` and `HITCH_STORE_BATCH_TERMINAL_RESOLUTION=true`: inline read-triggered secondary resolution and batched recovery RPCs.
  - `HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT=8` and `HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE=true`: 2-RTT concurrent Primary + Secondary `2PC` prewrites, cached primary finish routing, and zero-re-marshal binary-Protobuf `Gateway` `GetRaw`/`BatchGetRaw`/`ScanRaw` forwarding.
  - Joint `1 / 1 / 1` `Catalog + Data Shard` min-cost max-flow leadership balancer (`GET/POST /operator/topology/balance-leaders`).
  - **`HITCH_STORE_TRAFFIC_SPLIT_MODE="off"`** (default `off`): traffic sampling (`recommend`) and candidate automatic splitting/relocation (`execute`) remain disabled by default, require explicit operator opt-in, and are not Tier 3 qualified in `v0.4.0`.

### Tier 2 safety and resilience gates (`5/5` plain and `-race`)

On `main` (`a8de3eb3c27487659429d444ba9420cfdf0560c5`, [#78](https://github.com/anaregdesign/hitch/issues/78) / [#85](https://github.com/anaregdesign/hitch/pull/85)), `deploy/compose/qualify-tier2.sh` passed all five Tier 2 gates in both normal (`410.61s`) and `-race` (`422.12s`) modes with **zero lost acknowledged writes and zero partial `2PC` commits**:

1. **`History`:** Concurrent single-key `Linearizability` and cross-shard `2PC` `Snapshot Isolation` across leader kill/isolation, online `SplitShard`, and `MoveReplica`, with exact receipt reconciliation for induced `unknown` outcomes and valid ordered `Scan` continuations.
2. **`GrayFailure`:** Client-reachable minority former leader isolation, delayed follower replication, and `200–500 ms` `StoreJournal` data-sync stalls verified bounded step-down/failover, bounded RPC errors, and zero split-brain.
3. **`Overload`:** `2–4×` hot-key `1PC`, cross-shard `2PC`, and `Scan` saturation verified bounded `busy` backpressure, continued `2PC` progress without livelock, and throughput/`p95` recovery when offered load returned to baseline.
4. **`Retention`:** Multi-cycle MVCC version and terminal metadata reclamation (`HITCH_STORE_RECLAIM_TRANSACTIONS=true`) over overwrites, deletes, `2PC`, expired intents, and post-split frozen seed state verified bounded retained bytes, safe retirement below certified `phaseFloor`, and immunity to stalled/abandoned `ReadView` tokens.
5. **`RollingRestart`:** Sequential graceful rolling restart of all three `Store`s (with `BeginShutdown` leader evacuation) and two `Gateway`s under continuous `Direct` and `Gateway` reads, `1PC`, and `2PC` verified continuous availability and complete post-convergence readback.

### Single-host Docker Compose CRUD and extended operational baselines (`174/174` windows)

The single-host Docker Compose fixture at `a8de3eb3c27487659429d444ba9420cfdf0560c5`
completed 120 CRUD windows and 54 extended operational windows across the
Direct and Gateway paths with zero timeouts or unknown outcomes. The fixture
used three Stores, two Gateways and balanced `1 / 1 / 1` leader placement.
The [v0.4.0 Release](https://github.com/anaregdesign/hitch/releases/tag/v0.4.0)
includes the [qualification asset](https://github.com/anaregdesign/hitch/releases/download/v0.4.0/hitch-v0.4.0-qualification.json),
which records the measured revision separately from the release build
revision. See [#78](https://github.com/anaregdesign/hitch/issues/78) for the
performance work and the [full baseline tables](https://github.com/anaregdesign/hitch/blob/a7a25defdb3ba64e1bb04fa00f0f2d6a543c1d94/docs/release-qualification.md#single-host-docker-compose-crud-and-extended-operational-baselines-174174-windows)
for throughput, latency and attribution. Production capacity and physical HA
require [Tier 3 qualification](#tier-3-independent-domain-production-capacity-and-execute).

### `v0.3.0 -> v0.4.0` migration procedure

Upgrading from published `v0.3.0` (`5453d2e524dcd0bd750ce8a8bffc799e6a42b8ec`) to `v0.4.0` requires a [quiesced format-1 cluster backup and isolated restore](https://github.com/anaregdesign/hitch/blob/f179a58f29749ae3bec14d6c60bd235849ab3123/docs/operations.md#move-from-v030-to-v040) into fresh `v0.4.0` Store directories under a new `HITCH_CLUSTER_INCARNATION`. Mixed-version rolling upgrades and reusing `v0.3.0` data directories in place are not supported. The [v0.4.0 qualification workflow](https://github.com/anaregdesign/hitch/blob/e269e56ccd1d9c0138f2f7e650ca92ccd5182030/.github/workflows/qualify-published-artifacts.yml) used a [migration record](https://github.com/anaregdesign/hitch/blob/e269e56ccd1d9c0138f2f7e650ca92ccd5182030/.github/qualification/releases/v0.4.0.json) for digest-pinned Compose restart and readback, both Kind profiles and the stopped-volume migration on Linux `amd64` ([#65](https://github.com/anaregdesign/hitch/issues/65)). Current service records use the [published-artifact gate](#published-artifact-gate).

## Hitch v0.1.0 qualification

### Release surface

- The Go SDK release is `github.com/anaregdesign/hitch/sdk@v0.1.0` and uses `github.com/anaregdesign/hitch/pb@v0.1.0`.
- Gateway and Store use Connect and mTLS. Ship the matching `v0.1.0` service images with those module versions. v0 releases can change the wire contract and persisted formats, including between patch releases.
- The [v0.1.0 release](https://github.com/anaregdesign/hitch/releases/tag/v0.1.0) records the source commit, tag-triggered workflow and image digests for `linux/amd64` and `linux/arm64`.
- Deploy using the [Kubernetes reference](../deploy/kubernetes/README.md) or use the same [environment-only configuration](configuration.md) on other hosts.

### Functional and fault tests

The one-Gateway Compose profile exercised `StoreKVService` on fixed ranges, maximum-size Apply, binary keys, namespace-qualified values, durability after a Store hosting a shard leader failed and restarted, and rejection of prior-incarnation and incomplete snapshots. The two-Gateway profile exercised SDK reads and failover, ordered pagination, empty values, batch ordering, stale views and Keyspace isolation. The Flashlight fixture separately covered one-time grant consumption, unique account reservation, recovery, and a guarded index lookup. The topology tests split a key range under reads, restarted a Store that missed replica bootstrap, and moved a voter and leadership to a fourth Store. The transaction tests resolved a prepared primary after its range split, exercised a concurrent reservation, and rolled back an abandoned cross-shard transaction.

The SDK fault suite ran on three Stores and two Gateways. Recovery time starts at fault injection and ends after three consecutive successful cross-shard writes and receipt readbacks. The repetitions below ran in one Compose fixture with independent keys.

| Fault | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: |
| Isolate the minority Store | 1.547 s | 4.525 s | 4.505 s |
| Rejoin the minority and catch up | 1.807 s | 5.161 s | 4.295 s |
| Stop a Store | 1.256 s | 1.510 s | 1.319 s |
| Stop a Gateway | 1.717 s | 0.747 s | 0.676 s |

All 38 acknowledged fault-period writes reconciled with their exact receipt and revision. The three unknown outcomes had absent receipts at reconciliation. Nine pre-fault acknowledgements also survived. The tests observed zero partially committed batches or lost acknowledgements. In 12 deterministic cases, 1PC and 2PC requests lost the reply before forwarding or after confirmed commit. The SDK dispatched each Apply once. Confirmed operations were found by receipt and the deliberately unforwarded operations had no receipt. Use the [SDK receipt pattern](../sdk/README.md) to handle a real unknown outcome.

The isolated kind smoke ran Kubernetes v1.37.0 with Linux arm64 images. Two Gateway Deployments served through one Service. One Gateway went offline while reads continued through the other ready endpoint. A Store Pod came back ready with its original PVC and all acknowledged data. The drill covered process and Pod faults on one node.

### Operations and restore

On the operations fixture, Store metrics recorded a pending secondary, a leader election and transaction recovery. One Store and one Gateway rotated their leaf and trust bundle without restart. The test discarded a successful reply and recovered the active generation by repeating the same request. The TLS tests verified credential changes on new handshakes and disabled session resumption.

Under foreground traffic the physical ordering worker reported deferral after 420 acknowledged point reads in 30.772 seconds. When idle it unlinked 1,200,632 bytes with zero sampled Raft apply lag. All 256 values remained visible in ascending key order. The focused test also checked repeated ordering and cancellation.

The three-Store, one-Gateway recovery drill began with an outstanding two-phase transaction and a shard split. The cluster backup cut had three shards. The last acknowledged source write was 10.520 seconds old at shutdown. The restored cluster served its first read 1.008 seconds after starting Compose and verified a conditional write and the Raft transport incarnation check after 1.178 seconds. The public scans matched the cut's ordered SHA-256 `aba5a698e7ee5d9539fea95c62277b9ef750705ef23a2722f2be7341db3e1865`. The same key bytes retained distinct values in two Keyspaces. Old revisions, read views and scan continuations were rejected. The restored Stores reopened without the artifact mount.

The drill rejected a backup without a quorum and a repeat capture into a completed destination. With separate copies it rejected a manifest declaring format 49 and a catalog image with a changed byte length. The completed source cut remained usable. The Raft storage check verifies that an unsupported format marker is preserved after startup rejects it. See the [operations guide](operations.md) and [Compose recovery drill](../deploy/compose/README.md#operations-and-recovery).

### Performance

The final single-host rerun covered eight mixes across 24 windows. The
timestamp batching experiment improved the uniform mixes. The release
excluded it after held-out throughput fell and unknown outcomes increased. The
[v0.1.0 Release](https://github.com/anaregdesign/hitch/releases/tag/v0.1.0)
and its [tagged benchmark report](https://github.com/anaregdesign/hitch/blob/v0.1.0/docs/release-qualification.md#performance)
record the decision, fixture, and results.

### Reproduce

Use the `v0.1.0` checkout with Go 1.26.11 and Docker Compose on the development host. Each test suite starts from a fresh [Compose fixture](../deploy/compose/README.md). Start the three Stores and the listed Gateways before running the corresponding command. Stop each fixture before starting another one on the same ports.

| Suite | Environment variable pointing to the fixture `.env` | Command after `go -C <module> test -count=1 -v ./integration` |
| --- | --- | --- |
| One Gateway, Store protocol | `HITCH_COMPOSE_FIXTURE_ENV` | `-run '^TestFixedRangeStore$'` in `store` |
| Two Gateways, public SDK and Flashlight | `HITCH_COMPOSE_FIXTURE_ENV` | `-run '^Test(Gateway\|Flashlight)Compose$'` in `sdk` |
| Online topology on a fresh fixture | `HITCH_COMPOSE_TOPOLOGY_ENV` | `-run '^TestOnlineTopology$'` in `store` |
| Transaction recovery on a fresh fixture | `HITCH_COMPOSE_TXN_ENV` | `-run '^TestPercolatorCompose$'` in `store` |
| Two-Gateway fault histories and receipt reconciliation | `HITCH_COMPOSE_RELEASE_ENV` | `-run '^TestRelease(FaultHistories\|ReconcilesLostApplyReceipts)$'` in `sdk` |
| Performance baseline and held-out workloads | `HITCH_COMPOSE_BENCH_ENV` | `-run '^TestComposeBaseline$'` in `sdk` |

Use `GOWORK=off GOTOOLCHAIN=go1.26.11` for module-specific tests. For Kubernetes, run `./deploy/kubernetes/kind-smoke.sh` with Docker, kind, kubectl, Go and OpenSSL. To smoke-test the published artifacts, export the Store and Gateway digest references from the release as `HITCH_RELEASE_STORE_IMAGE` and `HITCH_RELEASE_GATEWAY_IMAGE`, then run `./deploy/compose/release-smoke.sh`. It pulls the OCI images using a fresh Docker client configuration, checks both platforms, fetches the tagged SDK in a clean Go module, writes and reads over mTLS, and verifies all values after restart.

### Local phase retirement and automatic topology candidate

These are source-candidate checks, not part of the published v0.3.0 gate. Run
from the candidate checkout with Go 1.26.11 and record the commit and verbose
results. The native tests use independent temporary Store directories,
ephemeral loopback listeners and disposable fixture certificates. Leave at
least two maximum checkpoints plus the staging reserve free on each test
filesystem for the automatic move preflight. Do not use a deployed cluster
or reuse the fixture's trust root.

```sh
export GOTOOLCHAIN=go1.26.11
go -C store test -count=1 -v -run 'Test(PhaseFloorRequires|CertifiedTerminalHistory|TransactionPhaseFloor|BackupRetains)' ./internal/catalog ./internal/mvcc
fixture_env=$(GOWORK=off go run ./deploy/compose/pki.go)
HITCH_NATIVE_PKI_DIR="$(dirname "$fixture_env")" \
  go -C store test -race -count=1 -timeout 4m -v -run 'Test(TerminalHistoryWorkerWaits|TerminalHistoryPreservesPinnedRead|AutomaticSplitControllerPublishes)' ./internal/node
go -C store test -count=1 -v -run 'Test(TrafficSplitRecommendation|SplitChecksAllVoters|RecoveryTerminalStatus|TxnRouteHint)' ./internal/node
```

In the first group, check all current-generation acknowledgements, distinguish
the MVCC read floor from the transaction phase floor across storage boundaries,
and compare exact 1PC and 2PC outcomes including the pinned cross-shard read.
The native suites add real Store/Catalog RPCs, certification before retirement,
and a read pinned before secondary resolution that uses the peer to recover
the compacted primary decision. They also cover controller authentication,
stale evidence, staging pressure and conflicting manual work, a discarded
admission reply, leadership change and reopen, disable before relocation and
while a learner is disconnected, the applied child voter set, and ordered
Scan continuation and ACKs.
Demand windows are injected in the native controller test; they are not a
workload measurement.

Follow with the [disposable Compose topology and recovery suites](../deploy/compose/README.md)
and `deploy/compose/qualify-faults.sh both <new-evidence-dir>`. Use a new
fixture for each suite.
For local capacity comparisons, start both paths and each topology-treatment
arm from matching data and record topology, offered rate, terminal and
ambiguous outcomes, and receipt readback. A single Docker VM or loopback
cluster is not evidence for the independent-host, one-hour or near-limit
restore requirements documented in the
[historical capacity report](https://github.com/anaregdesign/hitch/blob/a7a25defdb3ba64e1bb04fa00f0f2d6a543c1d94/docs/capacity-regression.md#remaining-qualification).
