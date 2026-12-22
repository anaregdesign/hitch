# Hitch Specification

[Concurrent execution](design/concurrent-pipeline.md) defines bounded-time 1PC, Journal scheduling, persistence budgets and incremental transfer.

The [durable decisions contract](design/durable-decisions.md) adopted in [#119](https://github.com/anaregdesign/hitch/issues/119) governs v0.23.0. The serving contract below incorporates the new read, replay and journal rules. Performance thresholds require separate measurements. See also the [Journal](design/journal.md), [messaging](design/messaging.md) and [SubscribeMany](design/subscribe-many.md) contracts.
[Durable subscriptions](design/subscriptions.md) define the Group lifecycle
and atomic local projections. [Producer progress](design/producer-sequence.md)
defines pipelined transfers, batched FIFO proofs and fixed producer lanes.

Hitch is a distributed key-value store written in Go. It uses Tarp for local persistence and a TiKV-inspired Multi-Raft design to scale out and tolerate Store failures. Horizontal scalability and high availability are primary requirements.

See the [glossary](glossary.md) for the terms used in this specification and in the implementation. The [Lean specification](../formal/README.md) links the requirements to their models, proofs, and runtime verification procedures.

[Issue #160](https://github.com/anaregdesign/hitch/issues/160) defines the unified SDK, authenticated public RPCs and per-principal Store grants for `sdk/v0.18.0` and `pb/v0.17.0`. The [shared Raft journal](#shared-raft-journal-and-recovery) contract covers [#102](https://github.com/anaregdesign/hitch/issues/102) and [#110](https://github.com/anaregdesign/hitch/issues/110).

| Question | Read |
| --- | --- |
| How does an application connect, route keys, and commit? | [Client paths](#direct-go-sdk-and-optional-gateway), [Keyspaces](#keyspaces), and [operations](#operations) |
| What preserves ordering, ownership, and durability? | [Storage and routing](#storage-and-routing), [topology changes](#bootstrap-placement-and-scale-out), [timestamp ordering](#timestamp-ordering), and [storage engine boundary](#storage-engine-boundary) |
| What does a deployment need to serve and recover? | [Availability](#minimum-deployments-and-availability), [startup](#startup-configuration), [identity](#transport-and-identity), and [backup and restore](#cluster-backup-and-restore) |
| How are changes verified? | [Verification](#verification), [release qualification](#release-qualification), and the [fault histories](#v01-implementation-checks) |

## Optimization policy

[Issue #123](https://github.com/anaregdesign/hitch/issues/123) sets the
following policy for the Store, SDK and Gateway.

1. Prefer reducing work shared by many requests. Start with coordination
   round trips, synchronization, copies, batching and bounded background
   work. Preserve ownership, consistency, durability, replay and recovery
   guarantees through every change.
2. Keep one protocol per correctness requirement. Use 1PC for a single
   participant and ordinary 2PC across shards. Key count, mutation mix,
   cache hits and benchmark names do not select a separate commit protocol.
   Resource limits and safety checks still apply to every path.
3. A specialized path needs a repeatable, material benefit on independent
   workloads that justifies its additional code, proofs, failure handling,
   tests and operator burden. Compare with the simplest correct path on
   the same build. Remove the specialization and its controls when that
   case cannot be made. Never keep compatibility-only paths for discarded
   pre-release designs.
4. Where a real deployment tradeoff remains, prefer an explicit, stable
   choice over a workload classifier. For instance, a quorum precheck can
   avoid a proposal on a failed condition but adds work to a passing one.
   Choose it at deployment time. Local timestamp assignment requires a
   verified clock bound regardless of the workload.
5. Use [benchmarks](../benchmarks/README.md#independent-workloads) to find
   regressions and quantify tradeoffs. Report the workload, attempts,
   missed offers, outcomes, resource costs and per-operation tails.
   Document an accepted downside and its affected users. Do not add a
   branch just to make every row faster. Separate engineering targets
   from the [release criteria](release-qualification.md).
6. Identify the shared source of work or contention before tuning it.
   Reject changes that improve a particular benchmark by delaying ready
   work, moving cost to other requests or matching the test's timing,
   batch size or concurrency. A configuration flag does not justify such
   a change. Batch work already available within the protocol limits.
   If contention remains, track the underlying design problem and report
   the regression. [#134](https://github.com/anaregdesign/hitch/issues/134)
   removes a subscription delay. [#135](https://github.com/anaregdesign/hitch/issues/135)
   addresses the work shared by competing Groups.

## First integration

The first planned integration is Flashlight, the document database used by Flint. Flashlight currently runs as a single-node service backed directly by Tarp. The planned Flashlight query engine will use Hitch through its Go SDK. Flint will continue to use the Flashlight service and SDK. [Flashlight](https://github.com/anaregdesign/flashlight) · [Flint backend contract](https://github.com/anaregdesign/flint/issues/1)

```text
Flint → Flashlight with Hitch Go SDK → Hitch Store → Tarp
```

Flashlight owns documents, secondary indexes, and query execution. Hitch owns ordered byte keys, value storage, replication, and routing. The integration must support Flint's conditional updates for one-time grant consumption, account and credential uniqueness, and account recovery. Flashlight uses the KV contract to keep document and index mutations consistent. [Flint backend contract](https://github.com/anaregdesign/flint/issues/1) · [Flashlight database design](https://github.com/anaregdesign/flashlight/blob/main/docs/database-design.md)

## Direct Go SDK and optional Gateway

[Hitch #160](https://github.com/anaregdesign/hitch/issues/160) defines one public Client and Keyspace. Select the backend at construction.

```text
Direct          Application with Go SDK → Catalog and Stores
Via Gateway     Application → SDK Gateway Backend → Gateway → SDK Direct Backend → Catalog and Stores
```

For Direct, configure the SDK with the Store IDs and HTTPS origins of all three catalog voters, a dedicated coordinator credential, and the Store CA roots. Bind a Keyspace to a client that is safe for concurrent use and shares its route cache and connections across calls. Discover shard replica endpoints through the catalog, verify the hostname and Store ID on each connection, and refresh routes within the operation deadline when leadership or ownership changes.

Make the SDK responsible for KV validation, shard routing, Scan continuation and page sizing, and 1PC and Percolator 2PC coordination. The catalog Raft group provides placement and the default timestamp oracle. [Bounded time](design/concurrent-pipeline.md) also allows local 1PC allocation. Each shard Raft group enforces ownership and persists its state. Store recovery completes work from the durable transaction decision after coordinator failure.

The SDK's KV coordinator uses typed Protobuf operations and routing information without depending on Connect. The Store adapter decodes routing failures and distinguishes Store rejections from local failures. At the public SDK boundary, errors retain their Connect codes and details for applications and the Gateway.

Ship the Gateway as an optional Connect endpoint for applications that need only a Gateway URL and a client credential. Run the same SDK in process. The Gateway owns public authentication, ingress deadlines and message limits, readiness, credential administration, and the metrics endpoint. The SDK supplies operation and phase observations to its host. The SDK Gateway Backend uses the generated public Connect client internally. Every Gateway resolves verified credentials to a Direct Backend. A Gateway cannot chain to another Gateway.

Use `sdk/` for both Go client backends and `gateway/` for the optional adapter in the same repository. The Gateway depends on the SDK. Package and qualify a Store-only deployment with a direct SDK caller and a deployment with the Gateway adapter. Exercise the same KV semantics on both paths, including leader failover, Scan continuation, lost Apply replies, and recovery after coordinator exit. Compare direct and Gateway latency against the same Store layout and workload. See the [direct SDK RPC contract](rpc-contract.md#direct-sdk-and-optional-gateway).

## RPC-first design

Define the domain model and RPC contracts in Protobuf before implementing the service behavior. Specify the KV operations shared by the SDK and optional public Gateway, and the internal RPCs used by the SDK and Store. The contract must define key and range semantics, revisions and preconditions, read consistency and snapshot scope, write atomicity, errors, and retry behavior.

### Keyspaces

A Keyspace is an implicit logical namespace selected by a case-sensitive string.
Each request selects exactly one Keyspace. Clients selecting the same name share
records immediately. The Catalog requires no Keyspace registration. Accept 1–64
ASCII bytes matching `^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$` and compare the bytes
as supplied. Reject omitted or invalid names with `InvalidArgument`. Public KV
authorization requires an explicit grant to the authenticated coordinator on every Store. Gateway also checks its own client grants. The effective access is the intersection.

**Namespace isolation requirement.** Distinct names define disjoint record
namespaces even when a shard serves both. Get, BatchGet and Scan return records
only from the selected Keyspace. Apply checks, locks, writes and deletes only
within its selected Keyspace, including the primary key, receipt and secondary
intents. Equal logical keys in different Keyspaces remain independent. Scan
continuations and read views reject reuse in a different Keyspace. These
guarantees apply across splits, replica moves and retries.

For name `K` and logical key `L`, encode a physical position as
`bytes(K) || 00 || L` and recover it by splitting at the first zero byte.
Record keys have 1–16,384 logical bytes and occupy 3–16,449 physical bytes.
An empty logical suffix gives a bare Keyspace boundary of 2–65 bytes. The
full range for `K` is `[bytes(K) || 00, bytes(K) || 01)`, ordered by unsigned
byte comparison. This range is finite for every valid name. When one name is
a prefix of another, as for `app` and `app-v2`, the next name byte is above
`01`, so their ranges remain disjoint. Within a Keyspace, the encoding
preserves logical byte order.

Shard boundaries partition the physical position domain. A shard can hold
multiple Keyspaces and one Keyspace can span multiple shards. The global
minimum physical position is `30 00` (the bare `0` Keyspace). An explicit
split boundary must be a valid physical position strictly above that minimum
and inside the parent range. A Scan interval must be contained in both the
selected Keyspace and target shard. Its exclusive end may be the Keyspace's
`01` sentinel or a valid physical position within the selected Keyspace.

An SDK client binds a name with `(*Client).Keyspace(name string) (*Keyspace, error)`
and returns the bound name from `(*Keyspace).Name()`. Charge the Protobuf tag,
length and name bytes when the SDK inserts a missing selector. Reject a request
that supplies a different name. The Gateway forwards the validated name through
this SDK path for every data operation. Core KV requests and `TxnRef` carry
`string keyspace` at field 1, and internal Store Scan carries it at field 2.
A version 2 Scan continuation includes the one-byte name length and name bytes.
A version 2 read view hashes the four-byte big-endian name length followed by the name bytes.
Validate both formats and reject obsolete tokens. See the
[RPC contract](rpc-contract.md#keyspaces-keys-and-ranges) for binding details.

### Operations

| Public operation | Guarantee |
| --- | --- |
| `Get`, `BatchGet` | One linearizable read point per call. A batch preserves input order, duplicates and misses. Across shards certify all revisions and absences together. A shard-scoped view cannot span shards. |
| `Scan` | Each page reads one shard at one linearizable point. The continuation preserves the logical position across a split or client restart. Different pages can observe intervening writes. An optional read view guards follow-up reads within the same shard. |
| `Apply` | Callers submit checks and mutations on logical keys. All participating keys, including check-only keys and checks on absent keys, share one atomic outcome. A failed condition identifies its index in the original request. |

Use 1PC when one shard owns every participating key at ordered apply. The SDK retains the attempt ID during recovery. The Store leader allocates commit timestamps and assigns a block in Raft log order when it batches proposals. Each ordered 1PC apply publishes the user effects and terminal receipt atomically. The committed log can reconstruct both before local materialization finishes. The leader may return a failed condition or no-op from a quorum-confirmed snapshot when the RPC contract permits it. For [cross-shard Percolator 2PC](design/atomic-commit.md), the trusted SDK coordinator waits for durable prewrite coverage across all participants before requesting the decision at the logical primary key. The primary verifies the coordinator identity and its own pending record. Participant coverage is a coordinator obligation. A reader encountering an intent looks up the current owner of the transaction's primary key, including after a split or replica move. Primary commit makes every write visible at its commit timestamp. If a dispatched `Apply` loses its response, the SDK resolves the original transaction when possible and reports an unknown outcome otherwise. Both SDK backends can prepare and save a scoped operation before dispatch for subsequent lookup. Applications can extend the replay horizon with their own receipt. See the [RPC contract](rpc-contract.md) for wire types, limits, replay rules and examples.

## Storage and routing

- Order physical positions lexicographically. A shard owns a contiguous half-open range `[start, end)`. Support splitting those ranges on a running cluster as data volume or load changes.
- Give each shard an independent Raft group and an elected leader. A single Store can host leader replicas for some shard Raft groups and follower replicas for others. Distribute replicas and leaders across Stores. [TiKV Multi-Raft](https://tikv.org/deep-dive/scalability/multi-raft/)
- The SDK caches shard routes and leader hints in memory. It resolves target ranges and contacts the Store hosting the shard leader, refreshing stale routes after a leader election or range change.
- Persist Raft in the segmented Journal and materialized KV state in Tarp. A 1PC write is acknowledged after durable quorum commit and ordered application. For 2PC, all participants must durably prewrite and the primary decision must durably commit before acknowledgement. A single Store failure must preserve acknowledged writes.
- Use spare CPU and disk I/O for background physical key ordering in Tarp. Prioritize foreground reads and writes and Raft replication when resources are contested. Shard boundaries follow physical key order independently of Tarp's physical sort progress.

### Bootstrap, placement, and scale-out

Run the catalog Raft group on the three bootstrap Stores. Its replicated state includes the cluster incarnation, Store identities and endpoints, shard ranges and replica membership, topology operations, per-Store assignments and the timestamp allocation high-water mark. SDK clients start with the three seed Store addresses and obtain authoritative routes from the catalog. A restarted Store recovers its persisted identity and local replica state. A joining Store obtains membership from the existing cluster.

Provision the same fresh incarnation input, canonical seed Store IDs and origins, and ordered initial split boundaries on all bootstrap Stores. Derive the effective incarnation from their common layout. Each Store checks its configured Store ID and the agreed layout against its durable startup marker before opening its existing data. A Store with different bootstrap inputs cannot contribute a vote to the catalog Raft group or any shard Raft group of the agreed cluster. Discover the effective incarnation through placement.

The catalog publishes a nonoverlapping partition of the physical key domain. Before serving, a Store checks the cluster incarnation, shard ID, range epoch, membership version and key ownership against applied state. An SDK client with stale routing information refreshes through the catalog within the caller's deadline. Timestamp allocation for transactions and timestamped reads relies on a quorum of the catalog Raft group. Current point reads and individual Scan pages use a Raft read barrier in the shard Raft group. An unguarded read can use its MVCC read snapshot without allocating a timestamp when no unresolved intent overlaps the request. A request carrying a read view requires a shard-wide intent check. See the [RPC contract](rpc-contract.md#point-and-batch-reads).

The operator can submit and inspect a split or replica move through the catalog. Repeating an operation with its original identity after a timeout returns the recorded operation. The catalog persists progress across elections.

- To split `[a,z)` at `m`, commit a split fence on the parent, keep `[a,m)` there, and build the split seed for `[m,z)` from that checkpoint, including intents, primary records and read fences. Co-located child voters initialize directly from the fenced parent's local Tarp snapshot without loopback network transfer. Publish both ranges together after the child has a serving quorum. Keep the split seed recoverable through the parent, and keep serving the bootstrap assignment to any outstanding child voter after publication. A voter that missed the split can recover the split seed even when the child has lost quorum. See the [split and reconciliation contract](rpc-contract.md#placement-and-topology).
- To merge adjacent shards `[a,m)` and `[m,z)` into `[a,z)`, verify matching sets of voter Stores regardless of replica order and wait for open intents and recovery work on `[m,z)` to drain (`DEFER_MERGE_QUIESCE`), commit an irreversible `FENCE_MERGE_SOURCE` on `[m,z)`, export and absorb all retained MVCC versions, `1PC` and `2PC` terminal receipts, and monotonic watermarks (`highWater`, `readFence`, `phaseFloor`, `readFloor`) onto `[a,m)` via `ABSORB_MERGE_SOURCE`, publish `[a,z)` atomically in the Catalog, and retire the merged source replicas (`RETIRE_MERGE_SOURCE`).
- To move a replica, register the destination Store, catch up a learner and promote it through Raft. Transfer leadership to the incoming voter and advance its applied log before it retires the source through a committed membership change. Preserve distinct voters on separate Stores.
- Gate cluster protocol upgrades via `StoreCapabilities` and `Catalog`'s monotonic `active_protocol_version` (`GetClusterProtocol` / `UpgradeClusterProtocol`), requiring every registered voter and active shard to support the target protocol before activation.

### Traffic-aware shard splitting

Implement and qualify load-based automatic shard splitting for production use
in Hitch. Read-only recommendations alone do not satisfy this requirement:
Hitch must execute safe splits automatically when enabled.

Hitch v0.3.0 supported operator-initiated splits. The current implementation supports
[read-only recommendations](operations.md#traffic-based-split-recommendations)
and [opt-in execution](operations.md#automatic-split-execution-and-placement).
Both manual and automatic splits use the same ownership protocol: fence the
parent, bootstrap the child on the parent's Store set, and publish both ranges
together only after the child has a serving quorum.

Collect bounded samples at the serving shard leader so Direct SDK and Gateway
traffic are measured at the same point. Track read and write rates, bytes, and
Scan work (such as records or bytes examined) separately across the physical
key range. Account for retry work separately from new demand, and exclude
Raft peer traffic and replay from client measurements. Bound sampling
overhead and retention. Keep logical keys and Keyspace names out of metric
and structured operational log labels. Existing Store RPC metrics are aggregate signals, not enough to
choose a boundary.

Choose a valid physical boundary strictly inside the current range where both
sides carry enough separable work to justify the split. Estimate each side's
load and size, the transient cost of splitting, and how many shard-local
operations would cross the boundary. A `BatchGet` can cease to fit in one
shard, and an `Apply` can shift from 1PC to 2PC. Do not split to address a
single hot key, scans spanning the whole range, or a shared catalog or disk
bottleneck. Require an expected benefit with the existing Store placement.

Keep the policy off the KV request path and default the mode to `off`. Require
sustained work over multiple windows, separate trigger and clearing levels,
and explicit, current capacity and topology evidence. Expose recommendations
without changing topology in `recommend` mode. In `execute` mode require a
replicated operator opt-in, cooldowns for both resulting ranges, and shared
limits on active work per cluster and Store and on total shards. Account
for manual work and incomplete child bootstrap. The emergency stop serializes with Catalog admission. It blocks new automatic split and relocation operations. Already journaled operations continue reconciliation under the applicable checks.

The split controller's mTLS role can wake reconciliation, not supply
arbitrary topology changes. Only the Catalog constructs the new split or
its bound move. It admits the exact intent, the 16-byte incarnation-scoped
identity and the optional move plan atomically in its Raft-backed Tarp
journal. Check the original decision and body before policy gates on replay.
After a lost reply, election or restart, reconcile from the journal, not a
fresh operation identity for the same outstanding change.

Charge new automatic operation IDs and their retained catalog rows to a
durable cluster-wide budget, including operations that fail preflight before
fencing. Back off after a preflight failure. Preserve the exact recorded
terminal result for the original ID; do not expire idempotency records to
recover admission capacity. Keep that result independent of diagnostics that
can change as remaining voters finish bootstrapping. Reserve space for both in
the Catalog checkpoint budget.

Before submitting and again before fencing, require fresh samples for the
current leader and target, current policy, healthy quorums, acceptable apply
lag, and no conflicting backup, restore, or membership change. Verify the
encoded child seed fits and every target Store has headroom for staging and
installation. Defer or reject unsafe work before changing ownership. After a
fence, recover through the durable split protocol rather than rolling back
the fence or publishing partial state. Preserve revisions, boundary ownership,
2PC intents and decisions, acknowledged writes, and Scan continuation across
the split under the existing [RPC contract](rpc-contract.md#placement-and-topology).

Keep the parent's voters in place and support relocating one shared child
Raft voter to a less occupied, eligible registered Store when the move is
expected to help.
Retain the original bootstrap placement; do not admit relocation until
every child voter has finished bootstrapping. Recheck both groups, exact
targets and membership, distinct placement, checkpoint fit and staging space.
Use Catalog `MoveReplica` to catch up and promote a learner, transfer leadership to it,
and commit removal of the source voter. Manual relocation can retire an outstanding
assignment after publication under the placement contract.
If there is no useful eligible destination, omit the move. A deferral or an
intervening operator change does not undo the committed split. Neither split
nor relocation guarantees leader placement, host independence, or lower
shared load. Split-bound placement excludes general rebalancing, moving the
Catalog group and provisioning. Automatic merge uses the separate size
and traffic gates in [operations](operations.md#automatic-split-execution-and-placement).

Production support and deployment thresholds require
[bounded transfer](https://github.com/anaregdesign/hitch/issues/54),
[split progress under writes](https://github.com/anaregdesign/hitch/issues/61)
and safety and performance evidence on independent Linux hosts from
[matched workload and fault runs](https://github.com/anaregdesign/hitch/issues/57)
and the split-policy comparison tracked under [#57](https://github.com/anaregdesign/hitch/issues/57) after [#66](https://github.com/anaregdesign/hitch/issues/66).
Use the comparison to verify release-ready behavior and thresholds and
identify needed improvements, not to decide whether automatic splitting is
required. A dry run is not that evidence. No workload-specific defaults or
unmeasured SLOs ship with the feature.

### Capacity and placement boundaries

[Issue #113](https://github.com/anaregdesign/hitch/issues/113) collects the
[Lean proofs](../formal/Hitch/CapacityBoundaries.lean) for interpreting
[matched Tier 3 trials](release-qualification.md#tier-3-independent-domain-production-capacity-and-execute).
Use nonnegative integer units, the same amount of useful work and the same
observation horizon in both arms. These are conditional tests. The traffic policy estimates pressure per resource and can charge spanning work
to both sides. The split cost formula below evaluates a matched batch, independently
of candidate admission. Store IDs do not establish physical failure domains.

| Decision | Assumptions and exact boundary |
| --- | --- |
| Split | Left and right work `L,R` runs serially before and independently after. Shared work overlaps local work. Compare `max(H,L+R)` with `max(H',L,R)+E`, including new non-overlapping coordination cost `E`. At unchanged shared time `H`, a strict win requires and suffices that `E < min(L,R)` and `H+E < L+R`. With completions capped by demand, completions rise only when both demand and new capacity exceed old capacity. |
| Relocate | For one-time cost `K` and constant cost per batch falling from `A` to `B`, the first strict win is batch `floor(K/(A-B))+1`. There is no payback for `A <= B`. Moving one voter from Store count `x` to count `y` lowers their peak iff `x > y+1` after child publication, or `x > y` before adding the inherited child voter. This count alone cannot predict latency. |
| Catch up | With initial lag `D`, arrivals `W` and capacity `S` per interval, lag at interval `n` is `max(0,D+n*W-n*S)`. Positive lag clears iff `S > W`. If snapshot installation takes `t` intervals without replay, zero lag at observation `N >= t` requires and suffices that `D+N*W <= (N-t)*S`, where `D` is the tail at install start. |
| Compact | Use physical work units. Reserve foreground work `F` within total capacity `T`. With constant writes `W` and compaction work per write `a`, backlog stays bounded iff `F+W*a <= T`. Clearing existing positive debt requires strict inequality. The foreground compaction trigger is independent of this service budget. |
| Reverse a split or merge | For the same range, let split threshold `S >= 4*M`, merge threshold `M > 0` and minimum age `C > 0`. With age reset on transition, `k` reversals require at least `k*C` ticks and `k*(S-M)` total absolute variation in observed bytes. Variation below one gap excludes reversal. Arbitrarily many alternating transitions satisfy both gates if size repeatedly crosses both thresholds and sufficient time elapses. |
| Lose one domain | In each configuration with `n` voters, majority survives any one domain loss iff every affected voter count `d` satisfies `2*d < n`. Learner addition preserves three voters, promotion and transfer have four, removal returns to three. Four distinct domains across the two retained voters, outgoing voter and incoming voter are necessary and sufficient throughout this move. Check each correlated host or storage failure separately. This proves quorum arithmetic only. |

For variable service use `next = max(0, debt + arrivals - service)` per
interval. Terminal debt is at most `B` iff initial debt plus all arrivals
fits total service plus `B` **and** arrivals on every suffix fit that suffix's
service plus `B`. Evaluate each prefix for a bound throughout a run. Idle
capacity cannot be saved for a later burst. Measure actual arrivals and
service in matching units. Client ACKs alone do not measure replay work.

For a move, the promotion check uses the leader's replication progress
through the learner addition index. A [zero-lag recovery sample](release-qualification.md#tier-3-independent-domain-production-capacity-and-execute)
is a stronger observation with separate eligibility and coverage checks.
Neither a promotion nor one zero-lag poll proves sustained convergence.

### Timestamp ordering

The replicated oracle provides one scalar order across all groups. This allows
a reader to compare its read timestamp with an intent's commit timestamp and
lets the coordinator choose a commit timestamp above every prewrite bound.
The current leader of the primary shard measures transaction expiry using a
separate monotonic interval.

Vector clocks describe causal order and can leave concurrent events
incomparable. A hybrid logical clock combines causality with a physical time
component. A distributed HLC design for Hitch would also need a rule for clock
uncertainty and for preserving the real-time ordering required by reads after
an acknowledged write. Measure oracle request latency and saturation during
release qualification before evaluating a change to the allocation scheme.
[HLC paper](https://cse.buffalo.edu/tech-reports/2014-04.pdf) ·
[CockroachDB clock uncertainty](https://www.cockroachlabs.com/blog/consistency-model/)

### Storage engine boundary

Hitch uses Tarp through its public Go API. Tarp owns the local database files and their recovery, ordered byte-key reads, durable atomic write batches, point-in-time read snapshots, physical compaction, and local backup and restore primitives. [Tarp storage contract](https://github.com/anaregdesign/tarp#readme)

Hitch owns its KV semantics and record encoding, Raft log and state-machine semantics, shard ownership and routing, and replication across Stores. Hitch coordinates Raft snapshot transfer and installation, cluster backup and restore, and the resource budget and scheduling for background key ordering. It translates local storage outcomes into Hitch recovery behavior and RPC results.

For split seed export, Hitch pins the local Tarp snapshot under the same lock
that protects the frozen checkpoint. It releases the lock before scanning the
frozen interval and encoding the child state. Tarp pins the snapshot's index
and data segments across foreground writes and compaction. Hitch closes the
snapshot on completion or cancellation and keeps authorization and assignment
lifetime in the Raft topology state. If the local database closes during an
export, a subsequent reconciliation attempt can fetch the seed again.

Include the name in every Store record identified by a user key and keep
Raft and Catalog records in separate families. Index (`i`) and intent (`l`)
records use the family byte followed by the physical key. Version (`v`),
primary (`p`), decided (`d`), resolved (`r`), and work (`w`) records use the
family byte, the Keyspace name and zero delimiter, the logical key with each
zero byte escaped as `00 ff`, a `00 00` terminator, and a family-specific
suffix. A version record's suffix is its eight-byte big-endian timestamp.
A 16 KiB all-zero logical key with a 64-byte name gives a 32,844-byte version
key. Use the 65-byte maximum framed Keyspace prefix when checking internal key
and cursor limits. Decode the name at the first zero after the family byte.

For a seed split at a physical position, use the family byte and physical
boundary for the two address-keyed families. Use the family byte, Keyspace
prefix and zero-escaped logical boundary without its record terminator or
suffix for the ordered families. A bare Keyspace boundary uses just its framed
prefix after the family byte. These bounds put earlier records on the parent
side and every version of the boundary key on the child side.

Use one storage admission policy across replicas. Budget the canonical command, the complete encoded Raft transport envelope, Tarp's per-record limit, and the whole atomic batch including the applied marker. Keep the Raft entry size below the transport ceiling with space for its wrappers, and split outgoing Raft message batches by encoded size. Bound protocol metadata such as the incarnation, coordinator ID and token lengths. Strip unknown fields when constructing canonical commands for the state machine. A primary manifest can exceed 2 MiB including framing, so configure an explicit `MaxRecordBytes` ceiling decoupled from cache capacity (`Tarp v0.26.1`). Share clean value slices and flushed read-only B+tree pages across local databases through a single node-wide `tarp.CachePool` (`HITCH_STORE_TARP_MEMORY_BUDGET_BYTES`), keeping unflushed dirty B+tree pages strictly DB-local, and stage snapshots and split/merge generations in a single ascending pass via `tarp.CreateSorted`. Verify the largest admitted request before enabling service. [Tarp storage reference](https://github.com/anaregdesign/tarp/blob/v0.26.1/README.md)

File or reuse an Issue in the [Tarp repository](https://github.com/anaregdesign/tarp/issues) for defects, performance bottlenecks, and missing capabilities attributable to the storage engine. Link the upstream Issue from the relevant Hitch Issue. Include the affected Tarp version and the required behavior or performance target. Add a minimal reproducer or benchmark evidence, with relevant settings, when available.

### Shared Raft journal and recovery

A Store owns one ordered append stream and one ordered apply stream per
replica. The [sequential journal](design/journal.md) combines writes from
independent groups into complete checksummed frames. Preserve the group
namespace, writer assignment and journal mode across restarts. The shared
journal defaults to one writer. A fresh Store can choose 1–8 stripes.
Reopen the recorded layout during restart and offline inspection. Reject
an explicit mismatch, incomplete layout or unknown stripe metadata. For
2–8 stripes require the exact ASCII width followed by LF in `STRIPES`.
Read at most three bytes to detect trailing data. Dedicated replicas each
own a separate writer. See [Store configuration](configuration.md).

Each writer locks its directory. A checksummed `SEGMENTS` selector names
the first and last segment and a nonce that identifies the directory.
Append immutable frames to the active segment, update its checksummed
end and sync the file before releasing dependent responses. Reject
damaged boundaries and incomplete selected frames. Only the active
segment can have an unselected tail. Reclaim a sealed segment only after
relocating every surviving row from every group and durably advancing the
selector. A range operation can trim a group's covered entries or replace
an uncommitted suffix. An uncertain publication stops the writer until
verified recovery.

**Durability before response.** Persist entries, snapshot metadata, membership,
term and vote changes before releasing dependent responses. For an async
append carrying responses, make its writes and preceding deferred journal
updates durable before delivery. Only a recoverable shared journal may stage
a response-free, commit-only advance within its durable log. Fold this
watermark into the next journal write and flush it on healthy shutdown.
A response with neither entries nor a new hard state requires a write
exactly when the staged commit exceeds the persisted commit.
Reject attempts to rewrite the committed prefix or advance past the available
log. A storage error stops the affected replica. Reopen and reconcile its
durable state before serving again.

**Ordered apply.** A normal committed batch may bypass the append queue
only when its entire prefix is stable locally, a shared journal can
recover the applied position, and no older application work awaits append
handoff. Otherwise queue it behind the earlier work. An asynchronous data
shard can atomically publish the effects and their applied index in
memory after a durable quorum decision. Complete 1PC and 2PC requests at
the [specified transaction boundaries](#storage-and-routing). Strong
reads require authority and the covering applied prefix.

Publish each contiguous persistence batch's user effects, transaction
outcomes, internal metadata and new durable position together in Tarp.
The journal's application marker may lag this durable position. Never
advance it based on a RAM-only callback. Flush through the applicable
index before publishing membership, recording a local checkpoint or
closing a healthy replica. A failed persistence barrier stops the
replica. The Catalog uses synchronous application.

**Checkpoints.** A local data-shard cut records the index, term and
membership of the verified application state. Trim through the cut only
after its publication. When a peer needs a snapshot, report temporary
unavailability until an immutable transfer image is staged and selected.
A local cut can become transferable at its existing index. A higher index
requires its own matching state and configuration. Snapshot installation
drains earlier append and apply work before publishing the new generation.
The normal trigger is applied-index growth or 64 MiB of applied payload.
Limit new proposals and follower appends under retention pressure at
512 MiB or 16,384 scheduled entries. These thresholds leave separate
space requirements for queued work and segment reclamation.

**Reopen.** Let `S` be the selected checkpoint index, `J` the journal's
application marker, `H` its persisted commit and `L` the last log index.
Require `max(S,J) ≤ H ≤ L`. Let `P` be the verified position returned by
`RecoverApplied` for this replica. Use the following checks before
trusting it as evidence of a committed prefix.

| State | Required bound | Action |
| --- | --- | --- |
| Any journal | `P ≤ L` | Reject application effects beyond the log. |
| Dedicated journal | `P ≤ H` | Only a recoverable shared journal can reconstruct a deferred commit as `max(H,P)`. |
| Installation finished (`S ≤ J`) | `J ≤ P` | Reject a regression. Local cuts must always satisfy this case. |
| Installation interrupted (`J < S`) | `P ≤ S` | Finish installing the selected transfer image at `S`. A marker at `S` already covers publication. Persist snapshot membership before applying the suffix. |

After installation let `J₀ = max(J,S)`. Advance the in-memory replay cursor
through already published normal entries up to `max(J₀,P)`, stopping before
the first missing membership change. Replay that change and skip duplicate
user effects. Reapply the confirmed committed suffix in order. Obtain fresh
commit evidence before exposing any further entries. On healthy close,
flush newer progress even if there has been no new append. A stopped
backup cut requires `Applied = Commit = Last > 0` plus the replica, term,
snapshot and membership checks in `InspectCut`.

**Replica scheduling.** Drain ready FIFO work up to the group limits before
persistence. Stop at urgent work, a barrier or a non-fitting payload.
Combining separate append or apply batches respects a 32 MiB payload
budget and preserves a Ready's entries and dependent responses together.
Leader append and apply, follower entry append and asynchronous follower
apply introduce no collection timer. A synchronous follower can still
batch background application. A dedicated follower can wait briefly for
the next entry on a commit-only update. Preserve response barriers and
per-replica order at every batch size.

**Shared writer scheduling.** Drain ready requests in FIFO order, up to
128 requests and 64 MiB per frame. Carry the first non-fitting request to
the next frame. If no request fits, fail that request without appending a
partial frame. Permit at most one adaptive timer per batch (250 µs–2.5 ms).
The timer target is the lesser of the group count, 24 and the count of
recently streaming slots, with a minimum of one. Reaching the target,
encountering a carry or receiving urgent work bypasses further waiting.

Require evidence of overlapping writers on this stripe within 25 ms
before a single request can wait. An initial drain of at least two
requests or a nonempty queue at sync completion establishes overlap. A
solo timeout without new evidence clears it. Joining a timed batch never
renews the observation. Urgent writes signal through the queue exactly
once. Reserve the separate wake for a read that needs the append worker.
Return a result to every admitted writer, including on failure. The timer
bounds intentional waiting. Sync, segment rotation, reclamation, scheduling
and backlog can extend end-to-end latency. Observe queue, coalescing,
batch persistence and application costs separately using the
[operator metrics](operations.md).

#### Durable write path

The ordinary journal batch needs one file sync per participating writer.
A rotation or retirement also publishes a new segment range and syncs its
directory. A three-voter decision needs evidence from a majority. The
application still evaluates the committed command and publishes the
result before a successful reply. The asynchronous worker can then
persist a covering prefix of application state. If its queue fills,
admission waits for space. Measure this backpressure separately from the
normal path.

The [journal model](../formal/Hitch/Journal.lean) relates the local cut,
durable application, visible prefix, confirmed commit and available log.
The separate [durable write model](../formal/Hitch/DurableWrite.lean)
describes the application storage publication protocol studied in
[Tarp #226](https://github.com/anaregdesign/tarp/issues/226). Its assumptions
include a single writer, crash-atomic same-directory rename, durable
completed syncs, valid decoding and immutable committed prefixes.
Its marker and sync-count results apply to that protocol. The sequential
journal's end update, segment replacement, rotation, error handling and
host storage behavior require separate implementation tests.

For a three-voter path waiting for a local append and either follower,
let `L` be local persistence time and `F` the faster follower's time
without a timer. If both followers wait `W`, removing that delay saves
`max(0, W - max(0, L - F))` under otherwise equal costs. Queueing and
smaller batches can consume these savings. Compare matched throughput,
tails, outcome counts, replication and apply timings on persistent
volumes. Count journal file and directory syncs separately from Tarp
application persistence, including delayed work after the final reply.

**Storage transition.** Use format 13 for Store identity, bootstrap layout,
replica assignments, Raft transport and chunked snapshots. Reject incompatible
formats before opening Tarp. Advertise only format 13. Every `ReconcileStore`
request must include capabilities with the exact range [13, 13] before
recording contact or assigning work. A Store
from an earlier format cannot reopen this layout. Reject the retired Catalog barrier
and pair-allocation opcodes (1, 5), the proofless MVCC split opcode (10),
the retired combined-primary opcode (25) and every unsupported MVCC state
encoding.
Keep retired opcode numbers unassigned. Require a generation-bound proof
for a split.
Store format 13 requires a fresh cluster. Reject earlier layouts and
backup manifests. Format 7 logical backups reconstruct immutable rows,
original queue ordinals, producer progress, online Topic definitions,
operation decisions and Group positions. Require the same bootstrap
messaging policy and a new incarnation. See
[online Topic admission](design/online-topics.md) and
[retained history](design/retained-history.md).

#### StoreWAL decision boundaries

[StoreWALBoundaries.lean](../formal/Hitch/StoreWALBoundaries.lean) collects
the proofs for [#110](https://github.com/anaregdesign/hitch/issues/110).
The admission and recovery checks above are mandatory. The following cost
comparisons are conditional. They do not set a throughput or p99 target.

| Decision | Exact boundary in the model |
| --- | --- |
| Start the timer | After the initial drain, a batch with observed overlap and no urgent write or carry waits iff its count is below **each** of the sampled group count, 24 and the streaming slot count. |
| Combine two writes | From idle, two fitting requests at times `0,d` actually join and immediately start sync at `d`. If each sync costs `s > 0`, mean latency improves iff `2d < s`, ties at equality and worsens above it. Last completion improves iff `d < s`. At `s=4, d=3` the last completion moves from 8 to 7 while the latency sum rises from 9 to 11. |
| Pay for unsuccessful waits | For independent trials with `h` such pairs at `d ≤ s` and `m` solo timeouts of length `w`, mean latency improves iff `2hd + mw < hs`. At the timer deadline either event may win. |
| Bypass append | The normal batch must satisfy all ordered-apply checks. With equal apply cost, bypass helps iff the append barrier finishes after every other prerequisite, including the same Ready's enqueue and older applies. |
| Delay one voter | In a fixed three-voter group, other arrival times `a ≤ b` give a majority at `min(b,max(a,x))` for arrival `x`. Moving `x` to `y` delays it iff `a < b`, `x < y`, `x < b` and `a < y`. A later local durability requirement can hide this delay. |
| Isolate a writer | With FIFO backlog `q`, service time `s` and arrival gap `g`, the next delay is `max(0,q+s−g)`. A separate empty writer with extra service cost `e` helps iff `g+e < q+s`. A stripe collision gives no isolation. |
| Compare physical work | Sum syncs `S` and proposals `P` over matched windows. For positive denominators, B has lower syncs per proposal iff `S_B × P_A < S_A × P_B`. Report total syncs, outcomes and latency alongside the ratio. |

Use the [writer design](design/storewal-stall-mitigation.md) for estimator
bounds and [release qualification](release-qualification.md) for measured
comparisons. A lower sync count alone cannot establish a latency benefit.

## Minimum deployments and availability

| Deployment | Store instances | Gateway instances | Behavior after one instance fails |
| --- | ---: | ---: | --- |
| Direct SDK | 3 | 0 | A Store failure leaves a quorum. The SDK discovers the new leader. |
| Single Gateway | 3 | 1 | A Store failure leaves a quorum. A Gateway failure interrupts access through the Gateway. |
| Redundant Gateway | 3 | 2 | A Store failure leaves a quorum. Clients can use a healthy Gateway after a Gateway failure. |

Each shard has three voters on separate Stores by default. The quorum is two. In one fixed membership of `n` voters, the survivors can form a strict majority exactly when `2f < n` for `f` unavailable voters. This counts voters only. Reachability, a valid leader and storage progress are still required. Place voting replicas on separate hosts. Place the two high-availability Gateways on separate hosts and route requests automatically to a healthy Gateway through client failover or a redundant endpoint. Shard elections can briefly interrupt requests to the affected shards.

At three Stores, every Store hosts a replica of the catalog Raft group and of every shard Raft group. A minority partition cannot commit a new write or serve a fresh linearizable read for a group whose quorum it cannot reach. Verify recovery through the majority, then rejoin the isolated Store and compare the committed contents. At four Stores, verify redistribution with measured traffic on the new leader and replicated data on the new Store.

Kubernetes is the reference deployment. Run Gateways as a Deployment behind an endpoint that passes client TLS through to a Gateway, or configure public Connect clients with Gateway instance origins. When using a shared origin, provision it as a DNS SAN on each serving certificate while keeping separate instance identities. Run Stores as a StatefulSet with a stable peer address and persistent volume per instance. Publish Store peer DNS independently of readiness, for example through a headless Service with `publishNotReadyAddresses`. An initial voter must be reachable after local recovery while it is still waiting for quorum. Check each Store ID against its credential and persistent state. Disable ingress retries for a dispatched Apply. The same binaries support equivalent endpoints and persistent directories outside Kubernetes. [Kubernetes Pod DNS](https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/#pods)

### Private health probes

[Issue #219](https://github.com/anaregdesign/hitch/issues/219) adopts the
[shared probe contract](design/health.md) and the [role definitions](glossary.md#private-health-probes).

- **HP-01** When configured, bind a separate private HTTP listener before Store
  recovery or Gateway discovery. Serve unauthenticated GET and HEAD only on
  `/livez` and `/readyz`. Keep RPC, metrics and operator endpoints on mTLS.
- **HP-02** While the process can serve probes, `/livez` returns 204 even during
  startup, loss of quorum or drain. Store readiness requires local recovery,
  a bound RPC listener and foreground RPC admission. A Store checks no peers.
  Gateway readiness requires a bound client listener and a successful Catalog
  check. Neither process is ready during drain. Return 204 when ready or 503
  otherwise, with no body.
- **HP-03** The Gateway must discover the Catalog before binding its client
  listener. After binding, only readiness requests initiate a Catalog check.
  Concurrent probes share one check with a two-second deadline. Reuse its
  result for less than one second. Failure withdraws Gateway readiness while
  RPCs keep listening. A later success restores readiness outside drain.
- **HP-04** See the [migration steps](operations.md#gateway-readiness) and
  [differential checks](../formal/README.md#differential-checks).

## Startup configuration

Read command startup configuration from `HITCH_*` environment variables. Each command reads and validates the variables it uses before opening storage or binding listeners. Reject any command-line arguments, including flags and positional parameters. Applications supply SDK configuration when constructing a client.

Define and apply all startup defaults in Go when the corresponding optional variable is unset. Supply deployment-specific values through the environment. Report missing required variables and invalid values as startup errors.

Parse `HITCH_STORE_SPLITS` as comma-separated `<keyspace>:<even-hex-logical-key>`
positions. An empty hex suffix selects the bare Keyspace boundary. Validate name
and key length. Allow up to 32 strictly ordered positions above `30 00`. When this
setting is unset, use `default:80`. SDK Ping and Store incarnation discovery
look up the minimum physical position. Split sampling uses the same encoding.

Maintain a single configuration reference at `docs/configuration.md` covering every Hitch command. List each environment variable, the commands that use it, its purpose and accepted format, and whether it is required or has a default. Keep the reference aligned with the Go configuration.

## Transport and identity

Use Connect RPC for service-to-service RPCs and mTLS to authenticate both ends. Distribute a common cluster CA certificate or trust bundle. Issue each Gateway and Store instance its own X.509 certificate and private key. Give each trusted SDK instance a coordinator certificate, including a dedicated outbound coordinator identity for each client principal on every Gateway. A Store uses its instance credential for the replicas it hosts. Authenticate the sending Store in Raft transport by binding the certificate identity to the registered Store ID and checking the sending replica's Raft group membership.

Manage issuance policy by component. If a private key is exposed, isolate the affected instance or revoke its credential, then rotate that credential independently. [etcd transport security](https://etcd.io/docs/v3.6/op-guide/security/)

### Credential rotation

Provide an administrative Connect RPC that lets an authorized mTLS operator activate replacement credentials on a specific Gateway or Store instance without restarting it. The deployment PKI provisions the certificate, private key, and trust bundle locally at paths configured at startup. Keep private key material local to the instance and outside RPC payloads and logs.

The operator identifies the desired generation from the public certificate chains and trust bundle. A Gateway generation covers its server and all outbound principal certificates. Validate the locally staged key pairs, instance identities, intended TLS usages, trust bundle and requested generation before switching credentials atomically. If validation fails, keep the active set and report its generation to the authorized operator. New Gateway requests use the active SDK client. Retrying a successful request for the active generation is idempotent.

Existing connections retain the authentication established at their handshake. Document how to drain or reconnect them and how to stage a CA rollover with overlapping trust. Rotate instances incrementally to preserve quorum and client access. [Flashlight credential reload design](https://github.com/anaregdesign/flashlight/pull/76) · [Kubernetes Secret volumes](https://kubernetes.io/docs/concepts/configuration/secret/#using-secrets-as-files-from-a-pod)

## Observability and performance

Expose Prometheus metrics for performance tuning and failure detection. Cover RPC latency distributions, throughput, and errors, Raft elections and apply lag, Store disk I/O, and the progress and cost of physical sort and shard operations. Use bounded metric labels.

When the minimum implementation works, benchmark it under read-heavy, write-heavy, and mixed workloads with different key distributions. As the relevant features become available, include workloads representative of Flashlight and measure behavior during Store and Gateway failures, Store addition, shard splitting, and physical sort. Measure throughput, tail latency, and recovery behavior, and record the topology and workload parameters so results can be reproduced.

Compare each tuning change against its baseline under the same conditions. Use workload variants that were held out from tuning to check for improvement and regressions. Choose performance targets, split thresholds, and background resource budgets with the benefit of these measurements.

For v0.1, report healthy throughput and p50/p95/p99 latency separately for reads, 1PC and cross-shard 2PC. Count condition failures, transaction conflicts, unavailable responses and unknown outcomes separately. Correlate tails with quorum loss, commit-to-apply lag, unresolved intents, disk pressure and time spent in physical sorting. Bound labels by operation, outcome or role. Keep Keyspace names, individual keys, transaction IDs and shard IDs out of metric labels. Defer physical sorting when free space, disk I/O or Raft catch-up budget is insufficient. Cancel or yield active work under pressure and verify that repeated maintenance on already ordered data is inexpensive.

## Cluster backup and restore

Hitch captures online, snapshot-consistent cluster backups at a pinned `backup_ts`. Before returning a pin, [fence every current owner](design/snapshot.md#scope-and-ordering) at the cut and revalidate routing and pin lifetime. Foreground commits above the cut continue during export (`BackupAdminService` + `StoreBackupService`). An active `BeginOnlineBackup` ID returns its original pin without renewing it if the cut is valid for format 7. For both new cuts and retries, require `backup_ts <= MaxUint64 - 2` to reserve a usable successor after restore. A successful fresh Begin allocates `backup_ts` strictly above `Catalog`'s `TimestampHighWater` under a bounded-TTL `BackupPin` lease (`expires_unix_ms`) and propagates `min_active_backup_ts` via `ReconcileStore` so every shard holds its MVCC `readFloor <= min_active_backup_ts` while active pins exist, deterministically reclaiming expired leases if a backup coordinator crashes. Each shard exports its clipped physical range `[start, end)` at `backup_ts` after applying a non-blocking `ReadFence(backup_ts)` barrier (`t > backup_ts` `1PC` and `2PC` commits proceed unblocked), resolving only pre-existing intents with `start_ts <= backup_ts` and `lowerBound <= backup_ts`. The backup coordinator renews its lease in the background and advances a physical `[cursor, end)` cursor across `covered_end` boundaries so concurrent `SplitShard` and `MergeShard` transitions produce an exact, duplicate-free, gap-free ordered format-7 cut, releasing the pin via `ReleaseOnlineBackup` once `manifest.json` is durably published.

Publish a versioned format-7 manifest last, after all range images and directory entries are verified and durable. Include the source incarnation, catalog state, pinned `backup_ts` / timestamp high-water mark, full contiguous set of exported physical ranges, and the size and SHA-256 digest of each immutable image. A cut with its published manifest remains identifiable after an interruption. A collection of uncoordinated local Store snapshots without a Catalog-pinned `backup_ts` cannot establish this cut. [Tarp backup and restore](https://github.com/anaregdesign/tarp#backup-restore-and-maintenance)

Verify all backup images, format versions and complete range coverage before publishing a restore. Use the captured application state to seed the catalog Raft group and each shard Raft group in fresh directories under a new incarnation. Allocate fresh Raft hard state, membership and bootstrap positions. Resume timestamp allocation above all retained timestamps and fences. Fence old peer messages and routed requests, and invalidate old read views and scan continuations. Issue revisions under the new incarnation while preserving the stored version timestamps. Keep the destination isolated from ordinary SDK and Gateway traffic, including existing connections and cached Store origins, throughout verification. Compare the live incarnation, ordered shard map, and each shard’s count and digest against the backup cut (`hitch-verify-restore`), with a Catalog recheck before reporting success. In manifest shard order, digest KV, Topic and Outbox records in physical key order within each family. Frame the address and value separately with four-byte big-endian lengths. The KV address is the physical key. Private addresses prepend a zero byte and the family byte. See the [format and byte example](operations.md#online-backup-and-isolated-restore). Run an isolated revision-guarded write, then restart from the restored directories without the cut mounted and read it through both client paths before opening ingress. A failed restore leaves the source backup usable. A verified backup recovers writes through its cut. Report the age of that cut and the measured time to restore service in the release drill.

Bind the effective restore incarnation to the verified backup manifest, the operator's new incarnation input, and the new bootstrap voter origins and range layout. A Store initialized from a different cut, configuration, or ordinary bootstrap cannot participate in the restored quorum. Persist the effective incarnation so the restored Store can reopen without the backup directory.

## Repository structure and dependencies

Use Clean Architecture. Split the repository into subprojects with explicit responsibilities and clear dependency direction. Keep domain and use case code independent of transport and storage implementations. Connect RPC, Raft, and Tarp integrations belong at adapter boundaries.

| Subproject | Responsibility |
| --- | --- |
| `pb/` | Authoritative Protobuf definitions and generated Go Protobuf and Connect RPC code. |
| `gateway/` | Optional stateless public Connect adapter over the SDK. |
| `store/` | Hosts replicas of the catalog and shard Raft groups, manages local persistence, and serves internal RPCs. |
| `sdk/` | Direct Go client for Hitch, including shard routing and transaction coordination. |

`gateway/`, `store/`, and `sdk/` depend on the released `pb` module at their RPC boundaries. For the Direct API, expose KV messages under their generated Go names and prefix Cluster aliases with `Cluster`, including concrete oneof alternatives and enum constants ([#158](https://github.com/anaregdesign/hitch/issues/158)). The aliases retain the generated types, methods and descriptors without adding conversions or allocations. Wire bindings and internal Store requests stay in `pb`.

Release the Gateway against the published SDK and Protobuf modules. Keep external dependencies to a minimum and prefer the Go standard library where it meets the requirements. Official implementations of public protocols, including Protobuf, Connect RPC, and Prometheus tooling, are acceptable as needed. Select the Raft library during implementation design.

## Development and releases

- Track specification and implementation work in GitHub Issues. Use GitHub Flow and short, descriptive English branch names that include the Issue number, such as `123-add-range-scan`.
- Run the required `Lean specification` CI check on pull requests to `main`, including specification updates. Maintain the requirement-to-proof links whenever the contract changes.
- Write documentation, pull requests, and commit messages in English. Use Conventional Commits, such as `feat(store): add range scan`. [GitHub Flow](https://docs.github.com/en/get-started/using-github/github-flow) · [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/)
- Use Buf to lint the Protobuf definitions and generate Go and Connect RPC code. Release `github.com/anaregdesign/hitch/pb` as an independent Go module using `pb/vX.Y.Z` tags. Consumer `go.mod` files select a released version.
- Publish the SDK as `sdk/vX.Y.Z` with a released `pb` dependency. A repository `vX.Y.Z` tag triggers GitHub Actions to publish Gateway and Store images to GitHub Container Registry. Record the two image digests, source commit and module versions in the release evidence.
- During `v0.*`, every release, including patch releases, may break compatibility. This policy covers RPC and Protobuf contracts, SDKs, configuration, and persisted data and snapshot formats. Prefer clear, efficient implementations and remove compatibility-only code when found. Reject unsupported persisted formats explicitly before modifying existing data, and describe breaking changes in release notes.
- Number fields in each Hitch Protobuf message consecutively from 1 in declaration order, including fields in a `oneof`. During `v0.*`, close gaps when deleting or reshaping fields. Protobuf enums retain their required zero value. Renumbering can silently reinterpret old wire bytes. Ship matching clients and services for a breaking change, and bump and check the enclosing storage, log or snapshot format version before decoding affected persistent messages.

## Local integration tests

Run local integration tests with Docker Compose on the developer's workstation. Build the Gateway and Store containers from the checkout under test. Start three Stores for the direct SDK suite. Add Gateways for the public Connect suite and a fourth Store for replica relocation tests. Use mTLS on both paths. Provide test configuration through environment variables and use a dedicated data volume per Store so a container restart can verify recovery from persisted state.

## Release qualification

Use the [v0.1 release Issue](https://github.com/anaregdesign/hitch/issues/5) to record the tested commits, topology, workload parameters, pass criteria, measurements and published artifacts. The Store and Gateway milestones produce the first fixed-range cluster. The transaction and topology milestones then qualify recovery when a primary changes owner. For each injected fault, record the fate of every acknowledged write and time to sustained successful client reads and writes. Safety gates include zero lost acknowledgements and zero partial transactions in the measured histories.

Use an application-neutral reservation or queue workload and a focused Flashlight exercise that keeps a document, uniqueness reservation and index entry consistent. Record where an optimistic shard-local read view suffices and where a covering index or query restart is required. Calibrate latency, throughput, maintenance budgets and recovery-time targets on the first running cluster before tuning. Repeat baseline and held-out runs with comparable resources.

### v0.1 implementation checks

Use the following scenarios to exercise the contracts against the existing RPC shapes. Run the fault histories against the implemented services with explicit pause points at timestamp allocation, proposal, durable apply, and reply. A wire round trip exercises serialization only.

| Owner | Interleaving or boundary | Required result |
| --- | --- | --- |
| #7, #14 | Allocate a 1PC commit timestamp, apply a later read fence, then deliver the stale command twice. | Neither stale command changes user state. The Store can retry with a newer timestamp under the same attempt ID. After an ambiguous dispatch, a fresh attempt requires definitive no-effect evidence for the original attempt. |
| #14 | Prepare two shards, allocate commit timestamp 20, start a read at 21 and delay the primary decision. | The read waits or fails while the primary is pending. After commit, reads at 21 see the secondary value even before local cleanup. Repeat with a delete and an absent key in a Scan. |
| #8, #14 | Allocate read timestamp 20, apply a user mutation at 21, then take the snapshot for the read at 20. Repeat with a remote primary commit and with a quiet shard. | The first two reads cannot certify an obsolete view. On the quiet shard a guarded follow-up succeeds even though it applies another read fence. |
| #14 | Commit an eligible expiry proposal from an old leader after a new leader takes over, with a delayed commit request queued. | Both paths agree on the first terminal decision in log order. Replica clocks cannot change the outcome. |
| #8 | Drop an Apply reply after dispatch. Separately return a 307 with a different Gateway origin. | One public dispatch per invocation. The SDK surfaces an unknown outcome when the server result is unavailable. |
| #9 | Let A and B publish a child while C has missed its bootstrap assignment. Compact the parent's Raft log through the fence using a parent snapshot. Stop A, then restart C. | C obtains the assignment after publication and recovers the seed through the parent before the child has a leader. B and C can form a child quorum without A. |
| #7, #9 | Drop an InstallSnapshot reply after durable installation, then retry. Also deliver an older snapshot while appending newer state. | A repeated stream or an older snapshot cannot regress the applied index or reopen a retired peer. |
| #7 | Admit a public Apply near 4 MiB with up to 128 maximum-length keys. Include an all-zero key and reopen the Store after apply. | The canonical command fits transport, each local record and its atomic batch fit Tarp, and replay preserves the exact revision and applied index. |
| #10 | Begin an online backup during a transaction and a topology change. Restore the completed cut elsewhere. | Foreground writes may continue. The restored digest matches the pinned cut and RPCs from the previous incarnation are fenced. |
| #110 | Crash after application publication with `Applied < Commit = Last`. Reopen and close without appends in both layouts. Also interrupt snapshot installation before and after publication. | No duplicate effect. A fully applied normal prefix passes `InspectCut`. Installation can resume on either side of publication and rejects a marker beyond the pending snapshot. |
| #102 | Stall a shared WAL, crash after durable apply, restart the voter and elect a leader. | Dependent responses respect persistence. No lost acknowledged writes, partial 2PC decisions or duplicate state mutations. |

The [contract Issue](https://github.com/anaregdesign/hitch/issues/6) tracks the schema and release. For primary-side independent verification of 2PC, the primary needs participant prepare evidence or a way to query it. `FinishPrimary` currently carries the commit timestamp and transaction identity, and two executions with different remote prepare results can produce the same request. For remote cluster-wide backup orchestration, the catalog needs a maintenance barrier with persisted begin, status and release actions. The existing topology and credential services provide no such action.

## Verification

- `Hitch.Operations.store_ready_iff` requires local recovery, RPC admission and a Store outside drain.
- `Hitch.Operations.gateway_ready_iff` checks the Gateway listener, Catalog check and drain.
- `Hitch.Operations.probes_during_drain` keeps both roles live and unready during drain.

- `Hitch.Decisions.crashDuringFlush` checks atomic state and progress publication in the adopted design.

- `Hitch.DurableWrite.crash_prefix` proves that every modeled interruption selects a complete synchronized prefix covering every acknowledged batch.
- `Hitch.DurableWrite.singleton_iff` requires one validated marker.
- `Hitch.DurableWrite.no_data_barrier_counterexample` exhibits a marker ahead of DATA when DATA sync is omitted.
- `Hitch.DurableWrite.no_directory_barrier_counterexample` exhibits lost progress when directory sync is omitted.
- `Hitch.DurableWrite.sequential_cannot_join` rules out self-batching while the same client waits for a reply.
- `Hitch.DurableWrite.payback_iff` characterizes a latency win including additional queueing costs.
- `Hitch.DurableWrite.improvement_iff` permits unequal costs on the three replicas.
- `Hitch.DurableWrite.fewer_syncs_iff` bounds the extra batches that preserve a reduction in sync calls.

- `Hitch.CapacityBoundaries.fixed_shared_split_iff` identifies the two strict split benefit conditions.
- `Hitch.CapacityBoundaries.payback_horizon_iff` gives the first profitable batch for a relocation.
- `Hitch.CapacityBoundaries.backlog_bounded_iff` checks all suffixes in a variable service trace.
- `Hitch.CapacityBoundaries.catch_up_within_budget_iff` accounts for writes during snapshot installation.
- `Hitch.CapacityBoundaries.catch_up_by_deadline_iff` relates first recovery to terminal lag for a positive backlog.
- `Hitch.CapacityBoundaries.compaction_bounded_iff` characterizes bounded compaction debt after reserving foreground service.
- `Hitch.CapacityBoundaries.reversal_budget` bounds reversals by observed variation and elapsed ticks.
- `Hitch.CapacityBoundaries.move_survives_one_domain_iff` checks the changing voter set during a move.
- `Hitch.KV.failed_condition_changes_nothing` proves that a failed modeled Apply condition leaves the database unchanged.
- `Hitch.Topology.merge_voters_aligned_iff_same_stores` compares voter Store membership under unique placements.
- `Hitch.Operations.OnlineBackup.begin_online_backup_cut_is_loadable` bounds the timestamp of every successful Begin.
- `Hitch.Operations.Backup.digest_frame_examples` fixes the KV and private record frames.
- `Hitch.KV.one_phase_stale_command_has_no_effect` covers an unrecorded attempt whose proposed commit timestamp is at or below the applied read fence.
- `Hitch.KV.committed_transaction_reads_as_atomic_write_set` covers the visibility of a committed modeled 2PC write set.
- `Hitch.Namespace.splitPreservesNamespaceScan` shows that a split preserves the results of a Keyspace-scoped scan in the routing model.
- `Hitch.Topology.split_catalog_publication_preserves_partition` covers routing ownership after an accepted split.
- `Hitch.StoreWALBoundaries.marker_accepted_iff` gives the complete marker bounds for a validated journal with `RecoverApplied`.
- `Hitch.StoreWALBoundaries.install_crash_windows` admits both publication windows during installation.
- `Hitch.StoreWALBoundaries.clean_cut_iff` characterizes index equality after close with no intervening append or membership replay and successful I/O.
- `Hitch.StoreWALBoundaries.cold_sequential_bypasses_timer` excludes a cold single request even with many streaming groups.
- `Hitch.StoreWALBoundaries.timer_iff` characterizes the intentional wait after draining the queue.
- `Hitch.StoreWALBoundaries.joint_latency_trichotomy` distinguishes a faster, equal or slower two-request mean.
- `Hitch.StoreWALBoundaries.mixed_mean_improves_iff` includes solo timeouts in that comparison.
- `Hitch.StoreWALBoundaries.bypass_faster_iff` separates direct dispatch eligibility from a critical append barrier.
- `Hitch.StoreWALBoundaries.voter_delay_matters_iff` identifies decisive changes in one acknowledgement time.
- `Hitch.StoreWALBoundaries.isolation_pays_iff` compares avoided queue delay with extra service.
- `Hitch.StoreWALBoundaries.rate_lower_iff` accounts for requests, deferral, merging and extra syncs per proposal.
- `Hitch.StoreWALBoundaries.majority_available_iff` counts survivors in one fixed membership.
- `Hitch.StoreWALBoundaries.majorities_intersect` proves two strict majorities in that membership share a voter.
- `Hitch.StoreWALMitigation.responses_require_durability` and `Hitch.StoreWALMitigation.committed_prefix_cannot_be_replaced` cover response and overwrite barriers.
- `Hitch.StoreWALMitigation.dispatch_preserves_entire_fifo` and `Hitch.StoreWALMitigation.membership_replay_stops_before_missing_change` cover application order and membership replay.
- `Hitch.StoreWALMitigation.reopen_preserves_stripe_routing` covers writer assignment after restart.
- `Hitch.Storage.snapshotCannotRewind` covers monotone installation of a modeled snapshot.
- `Hitch.Storage.cachePoolStaysWithinNodeBudget` bounds the node-shared `Tarp` cache pool across co-located shard databases while keeping single-record admission decoupled.
- `Hitch.Storage.createSortedRejectsNonAscendingKeys` rejects duplicate or out-of-order keys during single-pass `CreateSorted` snapshot staging.
- `Hitch.Operations.Backup.verified_restore_recovers_exact_logical_rows_and_preserves_source` covers the logical data of a verified cut and preservation of the source.

The [requirements map](../formal/README.md#requirements) covers the other
sections, and the [fault histories](../formal/README.md#fault-histories) tie
specific interleavings to their proofs. The implementation suites check real
RPCs, Raft and Tarp persistence, and live backup verification. The release
procedure supplies evidence for measured capacity, availability, and recovery.
