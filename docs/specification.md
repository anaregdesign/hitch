# Hitch Specification

Hitch is a distributed key-value store written in Go. It uses Tarp for local persistence and a TiKV-inspired Multi-Raft design to scale out and tolerate Store failures. Horizontal scalability and high availability are primary requirements.

See the [glossary](glossary.md) for the terms used in this specification and in the implementation.

## First integration

The first planned integration is Flashlight, the document database used by Flint. Flashlight currently runs as a single-node service backed directly by Tarp. The planned Flashlight query engine will use Hitch through its Go SDK. Flint will continue to use the Flashlight service and SDK. [Flashlight](https://github.com/anaregdesign/flashlight) · [Flint backend contract](https://github.com/anaregdesign/flint/issues/1)

```text
Flint → Flashlight with Hitch Go SDK → Hitch Store → Tarp
```

Flashlight owns documents, secondary indexes, and query execution. Hitch owns ordered byte keys, value storage, replication, and routing. The integration must support Flint's conditional updates for one-time grant consumption, account and credential uniqueness, and account recovery. Flashlight uses the KV contract to keep document and index mutations consistent. [Flint backend contract](https://github.com/anaregdesign/flint/issues/1) · [Flashlight database design](https://github.com/anaregdesign/flashlight/blob/main/docs/database-design.md)

## Direct Go SDK and optional Gateway

This section specifies the architecture for the [direct SDK migration](https://github.com/anaregdesign/hitch/issues/49). The Gateway-based examples and qualification records for v0.1 describe that release.

```text
Direct          Application with Go SDK → Catalog and Stores
Via Gateway     Application → Gateway with the same Go SDK → Catalog and Stores
```

Make the direct Store path the standard Go SDK entry point. Configure the SDK with the Store IDs and HTTPS origins of all three catalog voters, a dedicated coordinator credential, and the Store CA roots. Bind a Keyspace to a client that is safe for concurrent use and shares its route cache and connections across calls. Discover shard replica endpoints through the catalog, verify the hostname and Store ID on each connection, and refresh routes within the operation deadline when leadership or ownership changes.

Make the SDK responsible for KV validation, shard routing, Scan continuation and page sizing, and 1PC and Percolator 2PC coordination. The catalog Raft group provides placement and timestamp allocation. Each shard Raft group enforces ownership and persists its state. Store recovery completes work from the durable transaction decision after coordinator failure.

The SDK's KV coordinator uses typed Protobuf operations and routing information without depending on Connect. The Store adapter decodes routing failures and distinguishes Store rejections from local failures. At the public SDK boundary, errors retain their Connect codes and details for applications and the Gateway.

Ship the Gateway as an optional Connect endpoint for applications that need only a Gateway URL and a client credential. Run the same SDK in process. The Gateway owns public authentication, ingress deadlines and message limits, readiness, credential administration, and the metrics endpoint. The SDK supplies operation and phase observations to its host. Use the generated public Connect client for Go applications that choose this path.

Use `sdk/` for the direct Go client and `gateway/` for the optional adapter in the same repository. The Gateway depends on the SDK. Package and qualify a Store-only deployment with a direct SDK caller and a deployment with the Gateway adapter. Exercise the same KV semantics on both paths, including leader failover, Scan continuation, lost Apply replies, and recovery after coordinator exit. Compare direct and Gateway latency against the same Store layout and workload. See the [direct SDK RPC contract](rpc-contract.md#direct-sdk-and-optional-gateway).

## RPC-first design

Define the domain model and RPC contracts in Protobuf before implementing the service behavior. Specify the KV operations shared by the SDK and optional public Gateway, and the internal RPCs used by the SDK and Store. The contract must define key and range semantics, revisions and preconditions, read consistency and snapshot scope, write atomicity, errors, and retry behavior.

### Keyspaces

A Keyspace is a logical namespace identified by a nonzero `uint32`. Each public request selects exactly one Keyspace. Applications choose an ID out of band and can use it immediately. Two applications that choose the same ID share the same records. Any client authorized for the public KV service over mTLS can select any ID. v0.1 has no per-Keyspace ACL.

Hitch routes a physical key consisting of the four-byte big-endian Keyspace ID followed by the caller's logical key. For example, Keyspaces 1 and 2 can both store `job/42` with independent values, intents and revisions. This prefix preserves unsigned byte order within the namespace. A full scan of Keyspace 1 starts at `00 00 00 01` and stops before `00 00 00 02`. For the maximum ID, the upper endpoint is unbounded in the physical key domain. The 16 KiB key limit applies to the logical key. [TiKV API V2 key encoding](https://github.com/tikv/rfcs/blob/master/text/0069-api-v2.md#key-encoding)

Shard boundaries partition the physical key domain. A shard can hold multiple Keyspaces, and one Keyspace can span several shards. An SDK handle can bind the selector once. Scan continuations and read views bind it on every use. Each Apply, including its receipt, primary key, checked keys and mutations, belongs to one Keyspace.

### Operations

| Public operation | v0.1 guarantee |
| --- | --- |
| `Get`, `BatchGet` | One linearizable read point per call. A batch preserves input order, duplicates and misses. A batch spanning current shards produces a typed rejection. |
| `Scan` | Each page reads one shard at one linearizable point. The continuation preserves the logical position across a split or client restart. Different pages can observe intervening writes. An optional read view guards follow-up reads within the same shard. |
| `Apply` | Callers submit checks and mutations on logical keys. All participating keys, including check-only keys and checks on absent keys, share one atomic outcome. A failed condition identifies its index in the original request. |

Use one Raft command for 1PC when the shard still owns all keys and can enforce timestamp ordering at apply time. For Percolator 2PC, persist locks and provisional writes in each participating shard's Raft group before committing the decision at the logical primary key. A reader encountering an intent looks up the current owner of the transaction's primary key, including after a split or replica move. Primary commit makes every write visible at its commit timestamp. If a dispatched `Apply` loses its response, the SDK resolves the original transaction when possible and reports an unknown outcome otherwise. Applications needing reconciliation can guard and write a unique receipt in the same transaction. See the [RPC contract](rpc-contract.md) for wire types, limits, replay rules and examples.

## Storage and routing

- Order physical positions lexicographically. A shard owns a contiguous half-open range `[start, end)`. Support splitting those ranges on a running cluster as data volume or load changes.
- Give each shard an independent Raft group and an elected leader. A single Store can host leader replicas for some shard Raft groups and follower replicas for others. Distribute replicas and leaders across Stores. [TiKV Multi-Raft](https://tikv.org/deep-dive/scalability/multi-raft/)
- The SDK caches shard routes and leader hints in memory. It resolves target ranges and contacts the Store hosting the shard leader, refreshing stale routes after a leader election or range change.
- Persist Raft state and the KV state machine using Tarp. A 1PC write is acknowledged after quorum commit and durable local apply. For 2PC, all participants must durably prewrite and the primary decision must durably commit before acknowledgement. A single Store failure must preserve acknowledged writes.
- Use spare CPU and disk I/O for background physical key ordering in Tarp. Prioritize foreground reads and writes and Raft replication when resources are contested. Shard boundaries follow physical key order independently of Tarp's physical sort progress.

### Bootstrap, placement, and scale-out

Run the catalog Raft group on the three bootstrap Stores. Its replicated state includes the cluster incarnation, Store identities and endpoints, shard ranges and replica membership, topology operations, per-Store assignments and the timestamp allocation high-water mark. SDK clients start with the three seed Store addresses and obtain authoritative routes from the catalog. A restarted Store recovers its persisted identity and local replica state. A joining Store obtains membership from the existing cluster.

Provision the same fresh incarnation input, canonical seed Store IDs and origins, and ordered initial split boundaries on all bootstrap Stores. Derive the effective incarnation from their common layout. Each Store checks its configured Store ID and the agreed layout against its durable startup marker before opening its existing data. A Store with different bootstrap inputs cannot contribute a vote to the catalog Raft group or any shard Raft group of the agreed cluster. Discover the effective incarnation through placement.

The catalog publishes a nonoverlapping partition of the physical key domain. Before serving, a Store checks the cluster incarnation, shard ID, range epoch, membership version and key ownership against applied state. An SDK client with stale routing information refreshes through the catalog within the caller's deadline. Timestamp allocation for transactions and timestamped reads relies on a quorum of the catalog Raft group. Current point reads and individual Scan pages use a Raft read barrier in the shard Raft group. An unguarded read can use its MVCC read snapshot without allocating a timestamp when no unresolved intent overlaps the request. A request carrying a read view requires a shard-wide intent check. See the [RPC contract](rpc-contract.md#point-and-batch-reads).

The operator can submit and inspect a split or replica move through the catalog. Repeating an operation with its original identity after a timeout returns the recorded operation. The catalog persists progress across elections.

- To split `[a,z)` at `m`, commit a split fence on the parent, keep `[a,m)` there, and build the split seed for `[m,z)` from that checkpoint, including intents, primary records and read fences. Initialize the child from that seed. Publish both ranges together after the child has a serving quorum. Keep the split seed recoverable through the parent, and keep serving the bootstrap assignment to any outstanding child voter after publication. A voter that missed the split can recover the split seed even when the child has lost quorum. See the [split and reconciliation contract](rpc-contract.md#placement-and-topology).
- To move a replica, register the destination Store, catch up a learner, promote it through Raft and transfer leadership when moving the leader. Retire the source through a committed membership change. Preserve distinct voters on separate Stores. The v0.1 operator chooses the boundary and destination using size and load measurements.

### Traffic-aware shard splitting

Implement and qualify load-based automatic shard splitting for production use
in Hitch. Read-only recommendations alone do not satisfy this requirement:
Hitch must execute safe splits automatically when enabled.

The published Hitch v0.3.0 supports operator-initiated splits only. Unreleased
`main` implements a candidate with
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
overhead and retention; keep keys and Keyspace IDs out of metric and log
labels. Existing Store RPC metrics are aggregate signals, not enough to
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
for manual work and incomplete child bootstrap. The emergency stop serializes
with admission: it blocks new automatic splits and placement steps without
rolling back or stopping reconciliation of already accepted operations.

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
Then use Catalog `MoveReplica`: catch up a learner, promote it, transfer
leadership when required for removal, and commit removal of the source.
If there is no useful eligible destination, omit the move. A deferral or an
intervening operator change does not undo the committed split. Neither split
nor relocation guarantees leader placement, host independence, or lower
shared load. General rebalancing, moving the Catalog group, merge and
provisioning are out of scope.

The source candidate is not qualified for production. Before claiming
production support or setting deployment thresholds, require
[bounded transfer](https://github.com/anaregdesign/hitch/issues/54),
[split progress under writes](https://github.com/anaregdesign/hitch/issues/61)
and safety and performance evidence on independent Linux hosts from
[matched workload and fault runs](https://github.com/anaregdesign/hitch/issues/57)
and the [split-policy comparison](https://github.com/anaregdesign/hitch/issues/66).
Use the comparison to verify release-ready behavior and thresholds and
identify needed improvements, not to decide whether automatic splitting is
required. A dry run is not that evidence. No workload-specific defaults or
unmeasured SLOs ship with the feature.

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

Include the namespace in every Store record identified by a user key, including locks, versions, tombstones, and primary decisions. Keep Raft and catalog records in separate record families. For versioned user data, use a record-family byte, the four-byte Keyspace prefix, the logical key with each zero byte escaped as `00 ff`, a `00 00` terminator, and an eight-byte big-endian timestamp. This keeps versions of one key contiguous and preserves the order of keys such as `61`, `61 00` and `61 ff`. A 16 KiB key consisting entirely of zero bytes expands to 32,783 bytes in this layout.

Persist the Raft log, hard state and snapshot metadata before sending dependent peer acknowledgements. Apply each committed command in index order. Publish its user records, transaction metadata and applied index in one durable Tarp batch. If Tarp reports an uncertain write, stop serving that replica, reopen storage and use the recovered applied index to decide whether to replay. A committed log entry must remain applicable on every replica. Verify that snapshot installation survives interruption with either the prior state or the fully installed new state.

Use one storage admission policy across replicas. Budget the canonical command, the complete encoded Raft transport envelope, Tarp's per-record and cache charges, and the whole atomic batch including the applied marker. Keep the Raft entry size below the transport ceiling with space for its wrappers, and split outgoing Raft message batches by encoded size. Bound protocol metadata such as the incarnation, coordinator ID and token lengths. Strip unknown fields when constructing canonical commands for the state machine. A primary manifest can exceed 2 MiB including framing. Tarp v0.18.0 defaults to 1 MiB per encoded record, so the single-record layout needs an explicit larger `MaxRecordBytes`. Set sufficient cache and segment limits for every Store and use them during snapshot validation and restore. Verify the largest admitted request before enabling service. [Tarp storage limits](https://github.com/anaregdesign/tarp/blob/v0.18.0/README.md#limits)

File or reuse an Issue in the [Tarp repository](https://github.com/anaregdesign/tarp/issues) for defects, performance bottlenecks, and missing capabilities attributable to the storage engine. Link the upstream Issue from the relevant Hitch Issue. Include the affected Tarp version and the required behavior or performance target. Add a minimal reproducer or benchmark evidence, with relevant settings, when available.

## Minimum deployments and availability

| Deployment | Store instances | Gateway instances | Behavior after one instance fails |
| --- | ---: | ---: | --- |
| Direct SDK | 3 | 0 | A Store failure leaves a quorum. The SDK discovers the new leader. |
| Single Gateway | 3 | 1 | A Store failure leaves a quorum. A Gateway failure interrupts access through the Gateway. |
| Redundant Gateway | 3 | 2 | A Store failure leaves a quorum. Clients can use a healthy Gateway after a Gateway failure. |

Each shard has three voters on separate Stores by default. The quorum is two. Place voting replicas on separate hosts. Place the two high-availability Gateways on separate hosts and route requests automatically to a healthy Gateway through client failover or a redundant endpoint. Shard elections can briefly interrupt requests to the affected shards.

At three Stores, every Store hosts a replica of the catalog Raft group and of every shard Raft group. A minority partition cannot acknowledge a write or serve a fresh linearizable read for a group whose quorum it cannot reach. Verify recovery through the majority, then rejoin the isolated Store and compare the committed contents. At four Stores, verify redistribution with measured traffic on the new leader and replicated data on the new Store.

Kubernetes is the reference deployment. Run Gateways as a Deployment behind an endpoint that passes client TLS through to a Gateway, or configure public Connect clients with Gateway instance origins. When using a shared origin, provision it as a DNS SAN on each serving certificate while keeping separate instance identities. Run Stores as a StatefulSet with a stable peer address and persistent volume per instance. Publish Store peer DNS independently of readiness, for example through a headless Service with `publishNotReadyAddresses`. An initial voter must be reachable after local recovery while it is still waiting for quorum. Check each Store ID against its credential and persistent state. Disable ingress retries for a dispatched Apply. The same binaries support equivalent endpoints and persistent directories outside Kubernetes. [Kubernetes Pod DNS](https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/#pods)

Gateways become ready after authenticated catalog discovery and after their
client listener starts accepting connections. Kubernetes uses a dedicated HTTP
readiness listener that reports the latest bounded catalog probe. Each probe
uses a fresh authenticated lookup to the catalog quorum. A failed probe
removes the Gateway from the client Service until a later probe succeeds. The
Gateway process and mTLS listener remain available during a temporary catalog
failure. [Kubernetes readiness probes](https://kubernetes.io/docs/concepts/workloads/pods/probes/#readiness-probe)

## Startup configuration

Read command startup configuration from `HITCH_*` environment variables. Each command reads and validates the variables it uses before opening storage or binding listeners. Reject any command-line arguments, including flags and positional parameters. Applications supply SDK configuration when constructing a client.

Define and apply all startup defaults in Go when the corresponding optional variable is unset. Supply deployment-specific values through the environment. Report missing required variables and invalid values as startup errors.

Maintain a single configuration reference at `docs/configuration.md` covering every Hitch command. List each environment variable, the commands that use it, its purpose and accepted format, and whether it is required or has a default. Keep the reference aligned with the Go configuration.

## Transport and identity

Use Connect RPC for service-to-service RPCs and mTLS to authenticate both ends. Distribute a common cluster CA certificate or trust bundle. Issue each Gateway and Store instance its own X.509 certificate and private key. Give each trusted SDK instance a coordinator certificate, including the outbound SDK inside each Gateway. A Store uses its instance credential for the replicas it hosts. Authenticate the sending Store in Raft transport by binding the certificate identity to the registered Store ID and checking the sending replica's Raft group membership.

Manage issuance policy by component. If a private key is exposed, isolate the affected instance or revoke its credential, then rotate that credential independently. [etcd transport security](https://etcd.io/docs/v3.6/op-guide/security/)

### Credential rotation

Provide an administrative Connect RPC that lets an authorized mTLS operator activate replacement credentials on a specific Gateway or Store instance without restarting it. The deployment PKI provisions the certificate, private key, and trust bundle locally at paths configured at startup. Keep private key material local to the instance and outside RPC payloads and logs.

The operator identifies the desired generation from the public certificate chains and trust bundle. A Gateway generation covers both its server and coordinator certificates. Validate the locally staged key pairs, instance identities, intended TLS usages, trust bundle and requested generation before switching credentials atomically. If validation fails, keep the active set and report its generation to the authorized operator. New Gateway requests use the active SDK client. Retrying a successful request for the active generation is idempotent.

Existing connections retain the authentication established at their handshake. Document how to drain or reconnect them and how to stage a CA rollover with overlapping trust. Rotate instances incrementally to preserve quorum and client access. [Flashlight credential reload design](https://github.com/anaregdesign/flashlight/pull/76) · [Kubernetes Secret volumes](https://kubernetes.io/docs/concepts/configuration/secret/#using-secrets-as-files-from-a-pod)

## Observability and performance

Expose Prometheus metrics for performance tuning and failure detection. Cover RPC latency distributions, throughput, and errors, Raft elections and apply lag, Store disk I/O, and the progress and cost of physical sort and shard operations. Use bounded metric labels.

When the minimum implementation works, benchmark it under read-heavy, write-heavy, and mixed workloads with different key distributions. As the relevant features become available, include workloads representative of Flashlight and measure behavior during Store and Gateway failures, Store addition, shard splitting, and physical sort. Measure throughput, tail latency, and recovery behavior, and record the topology and workload parameters so results can be reproduced.

Compare each tuning change against its baseline under the same conditions. Use workload variants that were held out from tuning to check for improvement and regressions. Choose performance targets, split thresholds, and background resource budgets with the benefit of these measurements.

For v0.1, report healthy throughput and p50/p95/p99 latency separately for reads, 1PC and cross-shard 2PC. Count condition failures, transaction conflicts, unavailable responses and unknown outcomes separately. Correlate tails with quorum loss, commit-to-apply lag, unresolved intents, disk pressure and time spent in physical sorting. Bound labels by operation, outcome or role. Keep Keyspace IDs, individual keys, transaction IDs and shard IDs out of metric labels. Defer physical sorting when free space, disk I/O or Raft catch-up budget is insufficient. Cancel or yield active work under pressure and verify that repeated maintenance on already ordered data is inexpensive.

## Cluster backup and restore

v0.1 uses an operator-controlled maintenance procedure for a quiesced backup. Use deployment controls to withdraw client ingress and block new client and topology admission at every Gateway and Store, including traffic on existing connections. Keep Raft and recovery available while draining. Resolve outstanding transactions and finish topology work at a stable, published shard map. Then seal the timestamp allocator and each group at its applied cut. Check the same backup identifier and the exact applied position in every captured image. Keep maintenance admission in force across process restarts until capture completes. Abandon the cut if a group or transaction cannot be accounted for. The initial procedure can use maintenance-mode configuration and local operator tools.

Publish a versioned manifest last. Include the source incarnation, catalog state, timestamp high-water mark, full set of active shard ranges and replica configurations, each group's applied index and term, and the size and digest of each immutable image. The manifest identifies the last complete backup after an interruption. A collection of independently timed live Store backups cannot establish this cut. [Tarp backup and restore](https://github.com/anaregdesign/tarp#backup-restore-and-maintenance)

Verify all backup images, format versions and complete range coverage before publishing a restore. Use the captured application state to seed the catalog Raft group and each shard Raft group in fresh directories under a new incarnation. Allocate fresh Raft hard state, membership and bootstrap positions. Treat the old terms, votes and log indexes as evidence of the source backup cut. Resume timestamp allocation above all retained timestamps and fences. Fence old peer messages and routed requests, and invalidate old read views and scan continuations. Issue revisions under the new incarnation while preserving the stored version timestamps. Compare a digest over ordered (Keyspace ID, logical key, value) tuples with length-delimited byte fields against the backup cut before admitting clients. A failed restore leaves the source backup usable. A verified backup recovers writes through its cut. Report the age of that cut and the measured time to restore service in the release drill.

Bind the effective restore incarnation to the verified backup manifest, the operator's new incarnation input, and the new bootstrap voter origins and range layout. A Store initialized from a different cut, configuration, or ordinary bootstrap cannot participate in the restored quorum. Persist the effective incarnation so the restored Store can reopen without the backup directory.

## Repository structure and dependencies

Use Clean Architecture. Split the repository into subprojects with explicit responsibilities and clear dependency direction. Keep domain and use case code independent of transport and storage implementations. Connect RPC, Raft, and Tarp integrations belong at adapter boundaries.

| Subproject | Responsibility |
| --- | --- |
| `pb/` | Authoritative Protobuf definitions and generated Go Protobuf and Connect RPC code. |
| `gateway/` | Optional stateless public Connect adapter over the SDK. |
| `store/` | Hosts replicas of the catalog and shard Raft groups, manages local persistence, and serves internal RPCs. |
| `sdk/` | Direct Go client for Hitch, including shard routing and transaction coordination. |

`gateway/`, `store/`, and `sdk/` depend on the released `pb` module at their RPC boundaries. Build the Gateway with the SDK from the same checkout. Keep external dependencies to a minimum and prefer the Go standard library where it meets the requirements. Official implementations of public protocols, including Protobuf, Connect RPC, and Prometheus tooling, are acceptable as needed. Select the Raft library during implementation design.

## Development and releases

- Track specification and implementation work in GitHub Issues. Use GitHub Flow and short, descriptive English branch names that include the Issue number, such as `123-add-range-scan`.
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
| #7, #14 | Allocate a 1PC commit timestamp, apply a later read fence, then deliver the original 1PC twice. | The earlier timestamp never changes user state. The Gateway can start a fresh attempt only after it sees a durable no-effect outcome. |
| #14 | Prepare two shards, allocate commit timestamp 20, start a read at 21 and delay the primary decision. | The read waits or fails while the primary is pending. After commit, reads at 21 see the secondary value even before local cleanup. Repeat with a delete and an absent key in a Scan. |
| #8, #14 | Allocate read timestamp 20, apply a user mutation at 21, then take the snapshot for the read at 20. Repeat with a remote primary commit and with a quiet shard. | The first two reads cannot certify an obsolete view. On the quiet shard a guarded follow-up succeeds even though it applies another read fence. |
| #14 | Commit an eligible expiry proposal from an old leader after a new leader takes over, with a delayed commit request queued. | Both paths agree on the first terminal decision in log order. Replica clocks cannot change the outcome. |
| #8 | Drop an Apply reply after dispatch. Separately return a 307 with a different Gateway origin. | One public dispatch per invocation. The SDK surfaces an unknown outcome when the server result is unavailable. |
| #9 | Let A and B publish a child while C has missed its bootstrap assignment. Compact the parent's Raft log through the fence using a parent snapshot. Stop A, then restart C. | C obtains the assignment after publication and recovers the seed through the parent before the child has a leader. B and C can form a child quorum without A. |
| #7, #9 | Drop an InstallSnapshot reply after durable installation, then retry. Also deliver an older snapshot while appending newer state. | A repeated stream or an older snapshot cannot regress the applied index or reopen a retired peer. |
| #7 | Admit a public Apply near 4 MiB with up to 128 maximum-length keys. Include an all-zero key and reopen the Store after apply. | The canonical command fits transport, each local record and its atomic batch fit Tarp, and replay preserves the exact revision and applied index. |
| #10 | Begin backup with an in-flight transaction and a topology operation. Restart one Store during maintenance and restore a completed cut elsewhere. | No new client work crosses the cut. The restored logical digest matches and RPCs from the previous incarnation are fenced. |

The [contract Issue](https://github.com/anaregdesign/hitch/issues/6) tracks the schema and release. Two capabilities need additional protocol work if they enter scope. For primary-side independent verification of 2PC, the primary needs participant prepare evidence or a way to query it. `FinishPrimary` currently carries the commit timestamp and transaction identity, and two executions with different remote prepare results can produce the same request. For remote cluster-wide backup orchestration, the catalog needs a maintenance barrier with persisted begin, status and release actions. The existing topology and credential services provide no such action.
