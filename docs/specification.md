# Hitch Specification

Hitch is a distributed key-value store written in Go. It uses Tarp for local persistence and a TiKV-inspired Multi-Raft design to scale out and tolerate Store failures. Horizontal scalability and high availability are primary requirements.

## First integration

The first planned integration is Flashlight, the document database used by Flint. Flashlight currently runs as a single-node service backed directly by Tarp. The planned Flashlight query engine will use Hitch through its Go SDK. Flint will continue to use the Flashlight service and SDK. [Flashlight](https://github.com/anaregdesign/flashlight) · [Flint backend contract](https://github.com/anaregdesign/flint/issues/1)

```text
Flint → Flashlight → Hitch Gateway → Hitch Store → Tarp
```

Flashlight owns documents, secondary indexes, and query execution. Hitch owns ordered byte keys, value storage, replication, and routing. The integration must support Flint's conditional updates for one-time grant consumption, account and credential uniqueness, and account recovery. Flashlight uses the KV contract to keep document and index mutations consistent. [Flint backend contract](https://github.com/anaregdesign/flint/issues/1) · [Flashlight database design](https://github.com/anaregdesign/flashlight/blob/main/docs/database-design.md)

## RPC-first design

Define the domain model and RPC contracts in Protobuf before implementing the service behavior. Specify the public KV API used by the SDK and the internal RPCs used by Gateway and Store. The contract must define key and range semantics, revisions and preconditions, read consistency and snapshot scope, write atomicity, errors, and retry behavior.

### Keyspaces

A Keyspace is a logical namespace identified by a nonzero `uint32`. Each public request selects exactly one Keyspace. Applications choose an ID out of band and can use it immediately. Two applications that choose the same ID share the same records. Any client authorized for the public KV service over mTLS can select any ID. v0.1 has no per-Keyspace ACL.

Hitch routes a key using its four-byte big-endian Keyspace ID followed by the caller's original key bytes. For example, Keyspaces 1 and 2 can both store `job/42` with independent values, locks and revisions. This prefix preserves unsigned byte order within the namespace. A full scan of Keyspace 1 starts at `00 00 00 01` and stops before `00 00 00 02`. For the maximum ID, the upper endpoint is unbounded in the user address space. The 16 KiB key limit applies to the caller's bytes. [TiKV API V2 key encoding](https://github.com/tikv/rfcs/blob/master/text/0069-api-v2.md#key-encoding)

Shard boundaries partition these addresses. A shard can hold multiple Keyspaces, and one Keyspace can span several shards. An SDK handle can bind the selector once. Scan continuations and read views bind it on every use. Each Apply, including its receipt, primary, checked keys and mutations, belongs to one Keyspace.

### Operations

| Public operation | v0.1 guarantee |
| --- | --- |
| `Get`, `BatchGet` | One linearizable read point per call. A batch preserves input order, duplicates and misses. A batch spanning current shards produces a typed rejection. |
| `Scan` | Each page reads one shard at one linearizable point. The continuation preserves the logical position across a split or Gateway restart. Different pages can observe intervening writes. An optional read view guards follow-up reads within the same shard. |
| `Apply` | Callers submit checks and mutations on logical keys. All participating keys, including check-only keys and checks on absent keys, share one atomic outcome. A failed condition identifies its index in the original request. |

Use one Raft command for 1PC when the shard still owns all keys and can enforce timestamp ordering at apply time. For Percolator 2PC, persist locks and provisional writes in each participant's Raft group before committing the decision at the logical primary key. A reader encountering an intent looks up the current owner of the transaction's primary key, including after a split or replica move. Primary commit makes every write visible at its commit timestamp. An SDK that loses an `Apply` response after dispatch reports an unknown outcome. Applications needing reconciliation can guard and write a unique receipt in the same transaction. See the [RPC contract](rpc-contract.md) for wire types, limits, replay rules and examples.

## Storage and routing

- Order routing addresses lexicographically. A shard owns a contiguous half-open range `[start, end)`. Support splitting those ranges on a running cluster as data volume or load changes.
- Give each shard an independent Raft group and an elected leader. Stores have equal roles. A single Store can lead some shards and host follower replicas for others. Distribute replicas and leaders across Stores. [TiKV Multi-Raft](https://tikv.org/deep-dive/scalability/multi-raft/)
- Keep Gateway stateless. It may cache shard routes and leader hints in memory and can recover routing information after a restart. The SDK calls the Gateway API. Gateway resolves the target range and routes requests to the shard leader, refreshing stale routes after a leader election or range change.
- Persist Raft state and the KV state machine using Tarp. A 1PC write is acknowledged after quorum commit and durable local apply. For 2PC, all participants must durably prewrite and the primary decision must durably commit before acknowledgement. A single Store failure must preserve acknowledged writes.
- Use spare CPU and disk I/O for background physical key ordering in Tarp. Prioritize foreground reads and writes and Raft replication when resources are contested. Shard boundaries follow logical byte-key order so that routing and split decisions work independently of physical sort progress.

### Bootstrap, placement, and scale-out

Run a dedicated metadata Raft group on the three bootstrap Stores. Its replicated state includes the cluster incarnation, Store identities and endpoints, shard ranges and replica membership, topology operations, and the timestamp allocation high-water mark. Gateways start with seed Store addresses and obtain authoritative routes from this group. A seed address is a discovery hint. A restarted Store must recover its persisted identity and group state. A joining Store must obtain membership from the existing cluster. An unreachable catalog must never trigger creation of a new cluster.

The catalog publishes a nonoverlapping partition of the key space. Before serving, a Store checks the cluster incarnation, shard ID, range epoch, membership version and key ownership against applied state. A stale Gateway refreshes through the catalog within the caller's deadline. Timestamp allocation uses the same metadata quorum. The first fixed-range deployment needs a durable monotonic allocator for linearizable reads and 1PC before it offers online topology changes.

The operator can submit and inspect a split or replica move through the catalog. Repeating an operation with its original identity after a timeout returns the recorded operation. The catalog persists progress across elections.

- To split `[a,z)` at `m`, commit a fence on the parent, keep `[a,m)` there, and initialize the child with `[m,z)` from that cut, including intents, primary records, and read fences. Publish both ranges together once ownership is established. During cutover the transferred range may temporarily reject requests. At every stage at most one shard serves a given key.
- To move a replica, register the destination Store, catch up a learner, promote it through Raft and transfer leadership when moving the leader. Retire the source through a committed membership change. Preserve distinct voters on separate Stores. The v0.1 operator chooses the boundary and destination using size and load measurements.

### Storage engine boundary

Hitch uses Tarp through its public Go API. Tarp owns the local database files and their recovery, ordered byte-key reads, durable atomic write batches, point-in-time read snapshots, physical compaction, and local backup and restore primitives. [Tarp storage contract](https://github.com/anaregdesign/tarp#readme)

Hitch owns its KV semantics and record encoding, Raft log and state-machine semantics, shard ownership and routing, and replication across Stores. Hitch coordinates shard snapshot transfer and installation, cluster backup cutoffs and restore, and the resource budget and scheduling for background key ordering. It translates local storage outcomes into Hitch recovery behavior and RPC results.

Include the namespace in every Store record identified by a user key, including locks, versions, tombstones, and primary decisions. Keep Raft and catalog records in separate record families. For versioned user data, encode the namespaced address as a self-delimiting, order-preserving component before appending the timestamp. Keys containing zero bytes, keys ending in `ff`, and keys that are prefixes of other keys must round-trip and scan in logical order.

Persist the Raft log, hard state and snapshot metadata before sending dependent peer acknowledgements. Apply each committed command in index order. Publish its user records, transaction metadata and applied index in one durable Tarp batch. If Tarp reports an uncertain write, stop serving that replica, reopen storage and use the recovered applied index to decide whether to replay. Size both the largest accepted command and its encoded state changes against the configured Tarp limits before admission. A committed log entry must remain applicable on every replica. Verify that snapshot installation survives interruption with either the prior state or the fully installed new state.

File or reuse an Issue in the [Tarp repository](https://github.com/anaregdesign/tarp/issues) for defects, performance bottlenecks, and missing capabilities attributable to the storage engine. Link the upstream Issue from the relevant Hitch Issue. Include the affected Tarp version and the required behavior or performance target. Add a minimal reproducer or benchmark evidence, with relevant settings, when available.

## Minimum deployments and availability

| Deployment | Store instances | Gateway instances | Behavior after one instance fails |
| --- | ---: | ---: | --- |
| Store fault tolerance | 3 | 1 | A Store failure leaves a quorum. A Gateway failure interrupts client access. |
| Hitch request-path high availability | 3 | 2 | A single Store or Gateway can fail while Hitch recovers automatically. |

Each shard has three voters on separate Stores by default. The quorum is two. Place voting replicas on separate hosts. Place the two high-availability Gateways on separate hosts and route requests automatically to a healthy Gateway through client failover or a redundant endpoint. Shard elections can briefly interrupt requests to the affected shards.

At three Stores, every Store holds a replica of every shard and of the catalog. A minority partition cannot acknowledge a write or serve a fresh linearizable read for a group whose quorum it cannot reach. Verify recovery through the majority, then rejoin the isolated Store and compare the committed contents. At four Stores, verify redistribution with measured traffic on the new leader and replicated data on the new Store.

Kubernetes is the reference deployment. Run Gateways as a Deployment behind a redundant endpoint and Stores as a StatefulSet with a stable peer address and persistent volume per instance. Check the configured Store ID against both its credential and the existing data directory on restart. Readiness must keep a new Gateway out of the request path until it can discover the cluster. A restarting Store must recover its local state before it can serve a shard. The same binaries support equivalent endpoints and persistent directories outside Kubernetes.

## Startup configuration

Read all startup configuration from `HITCH_*` environment variables. Each command reads and validates the variables it uses before opening storage or binding listeners. Reject any command-line arguments, including flags and positional parameters.

Define and apply all startup defaults in Go when the corresponding optional variable is unset. Supply deployment-specific values through the environment. Report missing required variables and invalid values as startup errors.

Maintain a single configuration reference at `docs/configuration.md` covering every Hitch command. List each environment variable, the commands that use it, its purpose and accepted format, and whether it is required or has a default. Keep the reference aligned with the Go configuration.

## Transport and identity

Use Connect RPC for service-to-service RPCs and mTLS to authenticate both ends. Distribute a common cluster CA certificate or trust bundle. Issue each Gateway and Store instance its own X.509 certificate and private key. A Store uses its instance credential for the shard replicas it hosts. Authenticate Store peers by binding the certificate identity to the registered Store ID and checking the corresponding shard membership.

Manage issuance policy by component. If a private key is exposed, isolate the affected instance or revoke its credential, then rotate that credential independently. [etcd transport security](https://etcd.io/docs/v3.6/op-guide/security/)

### Credential rotation

Provide an administrative Connect RPC that lets an authorized mTLS operator activate replacement credentials on a specific Gateway or Store instance without restarting it. The deployment PKI provisions the certificate, private key, and trust bundle locally at paths configured at startup. Keep private key material local to the instance and outside RPC payloads and logs.

The operator identifies the desired generation from the public certificate chain and trust bundle. Validate the locally staged key pair, instance identity, intended TLS usage, trust bundle and requested generation before switching credentials atomically. If validation fails, keep the active set and report its generation to the authorized operator. Apply the new set to fresh inbound and outbound TLS handshakes. Retrying a successful request for the active generation is idempotent.

Existing connections retain the authentication established at their handshake. Document how to drain or reconnect them and how to stage a CA rollover with overlapping trust. Rotate instances incrementally to preserve quorum and client access. [Flashlight credential reload design](https://github.com/anaregdesign/flashlight/pull/76) · [Kubernetes Secret volumes](https://kubernetes.io/docs/concepts/configuration/secret/#using-secrets-as-files-from-a-pod)

## Observability and performance

Expose Prometheus metrics for performance tuning and failure detection. Cover RPC latency distributions, throughput, and errors, Raft elections and apply lag, Store disk I/O, and the progress and cost of physical sort and shard operations. Use bounded metric labels.

When the minimum implementation works, benchmark it under read-heavy, write-heavy, and mixed workloads with different key distributions. As the relevant features become available, include workloads representative of Flashlight and measure behavior during Store and Gateway failures, Store addition, shard splitting, and physical sort. Measure throughput, tail latency, and recovery behavior, and record the topology and workload parameters so results can be reproduced.

Compare each tuning change against its baseline under the same conditions. Use workload variants that were held out from tuning to check for improvement and regressions. Choose performance targets, split thresholds, and background resource budgets with the benefit of these measurements.

For v0.1, report healthy throughput and p50/p95/p99 latency separately for reads, 1PC and cross-shard 2PC. Count condition failures, transaction conflicts, unavailable responses and unknown outcomes separately. Correlate tails with quorum loss, commit-to-apply lag, unresolved intents, disk pressure and time spent in physical sorting. Bound labels by operation, outcome or role. Keep Keyspace IDs, individual keys, transaction IDs and shard IDs out of metric labels. Defer physical sorting when free space, disk I/O or Raft catch-up budget is insufficient. Cancel or yield active work under pressure and verify that repeated maintenance on already ordered data is inexpensive.

## Cluster backup and restore

v0.1 supports a quiesced cluster backup. Fence new public reads, writes and topology changes across all admission paths. Drain in-flight work and resolve outstanding transactions while the catalog and participant quorums are available. Finish topology work at a stable, published range map and fence further timestamp allocation after the drain. Establish an applied barrier on each group before taking its image. Keep admission fenced until the complete cut has been captured. If a group or transaction cannot be accounted for, abandon the cut.

Publish a versioned manifest last. Include the source incarnation, catalog state, timestamp high-water mark, full set of active shard ranges and replica configurations, each group's applied index and term, and the size and digest of each immutable image. The manifest identifies the last complete backup after an interruption. A collection of independently timed live Store backups cannot establish this cut. [Tarp backup and restore](https://github.com/anaregdesign/tarp#backup-restore-and-maintenance)

Verify all images, format versions and complete range coverage before publishing a restore. Restore into fresh directories, form the catalog and shard quorums, assign a new incarnation, and resume timestamp allocation above all retained timestamps and fences. Fence old peer messages and routed requests. Invalidate old read views and cursors, and ensure an old revision cannot match a different state. Compare a digest over ordered (Keyspace ID, logical key, value) tuples with length-delimited byte fields against the backup cut before admitting clients. A failed restore leaves the source backup usable. A verified backup recovers writes through its cut. Report the age of that cut and the measured time to restore service in the release drill.

## Repository structure and dependencies

Use Clean Architecture. Split the repository into subprojects with explicit responsibilities and clear dependency direction. Keep domain and use case code independent of transport and storage implementations. Connect RPC, Raft, and Tarp integrations belong at adapter boundaries.

| Subproject | Responsibility |
| --- | --- |
| `pb/` | Authoritative Protobuf definitions and generated Go Protobuf and Connect RPC code. |
| `gateway/` | Stateless public KV endpoint and request routing. |
| `store/` | Raft shard execution, local persistence, and Store RPCs. |
| `sdk/` | Go client for the public Gateway API, used by Flashlight. |

`gateway/`, `store/`, and `sdk/` depend on the released `pb` module at their RPC boundaries. Keep external dependencies to a minimum and prefer the Go standard library where it meets the requirements. Official implementations of public protocols, including Protobuf, Connect RPC, and Prometheus tooling, are acceptable as needed. Select the Raft library during implementation design.

## Development and releases

- Track specification and implementation work in GitHub Issues. Use GitHub Flow and short, descriptive English branch names that include the Issue number, such as `123-add-range-scan`.
- Write documentation, pull requests, and commit messages in English. Use Conventional Commits, such as `feat(store): add range scan`. [GitHub Flow](https://docs.github.com/en/get-started/using-github/github-flow) · [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/)
- Use Buf to lint the Protobuf definitions and generate Go and Connect RPC code. Release `github.com/anaregdesign/hitch/pb` as an independent Go module using `pb/vX.Y.Z` tags. Consumer `go.mod` files select a released version.
- Publish the SDK as `sdk/vX.Y.Z` with a released `pb` dependency. A repository `vX.Y.Z` tag triggers GitHub Actions to publish Gateway and Store images to GitHub Container Registry. Record the two image digests, source commit and module versions in the release evidence.
- During `v0.*`, every release, including patch releases, may break compatibility. This policy covers RPC and Protobuf contracts, SDKs, configuration, and persisted data and snapshot formats. Prefer clear, efficient implementations and remove compatibility-only code when found. Reject unsupported persisted formats explicitly before modifying existing data, and describe breaking changes in release notes.
- Number fields in each Hitch Protobuf message consecutively from 1 in declaration order, including fields in a `oneof`. During `v0.*`, close gaps when deleting or reshaping fields. Protobuf enums retain their required zero value. Renumbering can silently reinterpret old wire bytes. Ship matching clients and services for a breaking change, and bump and check the enclosing storage, log or snapshot format version before decoding affected persistent messages.

## Release qualification

Use the [v0.1 release Issue](https://github.com/anaregdesign/hitch/issues/5) to record the tested commits, topology, workload parameters, pass criteria, measurements and published artifacts. The Store and Gateway milestones produce the first fixed-range cluster. The transaction and topology milestones then qualify recovery when a primary changes owner. For each injected fault, record the fate of every acknowledged write and time to sustained successful client reads and writes. Safety gates include zero lost acknowledgements and zero partial transactions in the measured histories.

Use an application-neutral reservation or queue workload and a focused Flashlight exercise that keeps a document, uniqueness reservation and index entry consistent. Record where an optimistic shard-local read view suffices and where a covering index or query restart is required. Calibrate latency, throughput, maintenance budgets and recovery-time targets on the first running cluster before tuning. Repeat baseline and held-out runs with comparable resources.
