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

The initial API direction is point and batch reads, ordered range reads, and a conditional `Apply` that supports puts and deletes. Linearizable reads and single-shard conditional `Apply` are starting proposals. A timeout can leave the commit result unknown. The API must distinguish an unknown outcome from a definite rejection. This lets callers reconcile an uncertain write before retrying it. Decide the exact RPC methods and request shapes in the API design Issue.

## Storage and routing

- Order byte keys lexicographically. A shard owns a contiguous half-open range `[start, end)`. Support splitting those ranges on a running cluster as data volume or load changes.
- Give each shard an independent Raft group and an elected leader. Stores have equal roles. A single Store can lead some shards and host follower replicas for others. Distribute replicas and leaders across Stores. [TiKV Multi-Raft](https://tikv.org/deep-dive/scalability/multi-raft/)
- Keep Gateway stateless. It may cache shard routes and leader hints in memory and can recover routing information after a restart. The SDK calls the Gateway API. Gateway resolves the target range and routes requests to the shard leader, refreshing stale routes after a leader election or range change.
- Persist Raft state and the KV state machine using Tarp. A successful write must be committed by the shard's Raft quorum and durably applied before acknowledgement. A single Store failure must preserve acknowledged writes.
- Use spare CPU and disk I/O for background physical key ordering in Tarp. Prioritize foreground reads and writes and Raft replication when resources are contested. Shard boundaries follow logical byte-key order so that routing and split decisions work independently of physical sort progress.

Scale-out must let operators add a Store to a running cluster and move replicas and leadership to it. A fixed shard map is suitable for bootstrap and early testing. The usable scale-out deployment requires online range splitting and replica movement. Metadata must let Gateways discover the current range ownership. Stores validate each request against their applied shard range and epoch. At most one shard may serve a key at any point in a split. The parent stops serving the transferred range before that range becomes active on the child.

### Storage engine boundary

Hitch uses Tarp through its public Go API. Tarp owns the local database files and their recovery, ordered byte-key reads, durable atomic write batches, point-in-time read snapshots, physical compaction, and local backup and restore primitives. [Tarp storage contract](https://github.com/anaregdesign/tarp#readme)

Hitch owns its KV semantics and record encoding, Raft log and state-machine semantics, shard ownership and routing, and replication across Stores. Hitch coordinates shard snapshot transfer and installation, cluster backup cutoffs and restore, and the resource budget and scheduling for background key ordering. It translates local storage outcomes into Hitch recovery behavior and RPC results.

File or reuse an Issue in the [Tarp repository](https://github.com/anaregdesign/tarp/issues) for defects, performance bottlenecks, and missing capabilities attributable to the storage engine. Link the upstream Issue from the relevant Hitch Issue. Include the affected Tarp version and the required behavior or performance target. Add a minimal reproducer or benchmark evidence, with relevant settings, when available.

## Minimum deployments and availability

| Deployment | Store instances | Gateway instances | Behavior after one instance fails |
| --- | ---: | ---: | --- |
| Store fault tolerance | 3 | 1 | A Store failure leaves a quorum. A Gateway failure interrupts client access. |
| Hitch request-path high availability | 3 | 2 | A single Store or Gateway can fail while Hitch recovers automatically. |

Each shard has three voters on separate Stores by default. The quorum is two. Place voting replicas on separate hosts. Place the two high-availability Gateways on separate hosts and route requests automatically to a healthy Gateway through client failover or a redundant endpoint. Shard elections can briefly interrupt requests to the affected shards.

At three Stores, every Store holds a replica of every shard in the default deployment. Verify capacity and load redistribution by adding a fourth Store and moving replicas and leaders while serving traffic. Include any metadata needed for routing and topology changes in the availability design. The table gives the Store and Gateway counts. If placement metadata runs as an independent service, it has its own availability requirements.

## Startup configuration

Read all startup configuration from `HITCH_*` environment variables. Each command reads and validates the variables it uses before opening storage or binding listeners. Reject any command-line arguments, including flags and positional parameters.

Define and apply all startup defaults in Go when the corresponding optional variable is unset. Supply deployment-specific values through the environment. Report missing required variables and invalid values as startup errors.

Maintain a single configuration reference at `docs/configuration.md` covering every Hitch command. List each environment variable, the commands that use it, its purpose and accepted format, and whether it is required or has a default. Keep the reference aligned with the Go configuration.

## Transport and identity

Use Connect RPC for service-to-service RPCs and mTLS to authenticate both ends. Distribute a common cluster CA certificate or trust bundle. Issue each Gateway and Store instance its own X.509 certificate and private key. A Store uses its instance credential for the shard replicas it hosts. Authenticate Store peers by binding the certificate identity to the registered Store ID and checking the corresponding shard membership.

Manage issuance policy by component. If a private key is exposed, isolate the affected instance or revoke its credential, then rotate that credential independently. [etcd transport security](https://etcd.io/docs/v3.6/op-guide/security/)

### Credential rotation

Provide an administrative Connect RPC that lets an authorized mTLS operator activate replacement credentials on a specific Gateway or Store instance without restarting it. The deployment PKI provisions the certificate, private key, and trust bundle locally at paths configured at startup. Keep private key material local to the instance and outside RPC payloads and logs.

Validate the replacement key pair, instance identity, intended TLS usage, and trust bundle before switching credentials atomically. If validation fails, keep the active credential set and report the failure. Apply the active set to new inbound and outbound TLS handshakes. Return the active credential generation so an operator can verify the change.

Existing connections retain the authentication established at their handshake. Document how to drain or reconnect them and how to stage a CA rollover with overlapping trust. Rotate instances incrementally to preserve quorum and client access. [Flashlight credential reload design](https://github.com/anaregdesign/flashlight/pull/76) · [Kubernetes Secret volumes](https://kubernetes.io/docs/concepts/configuration/secret/#using-secrets-as-files-from-a-pod)

## Observability and performance

Expose Prometheus metrics for performance tuning and failure detection. Cover RPC latency distributions, throughput, and errors, Raft elections and apply lag, Store disk I/O, and the progress and cost of physical sort and shard operations. Use bounded metric labels.

When the minimum implementation works, benchmark it under read-heavy, write-heavy, and mixed workloads with different key distributions. As the relevant features become available, include workloads representative of Flashlight and measure behavior during Store and Gateway failures, Store addition, shard splitting, and physical sort. Measure throughput, tail latency, and recovery behavior, and record the topology and workload parameters so results can be reproduced.

Compare each tuning change against its baseline under the same conditions. Use workload variants that were held out from tuning to check for improvement and regressions. Choose performance targets, split thresholds, and background resource budgets with the benefit of these measurements.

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
- Publish deployable services, including Gateway and Store, as container images on GitHub Container Registry. GitHub Actions builds and publishes the corresponding versioned image when its release tag is pushed.
- During `v0.*`, every release, including patch releases, may break compatibility. This policy covers RPC and Protobuf contracts, SDKs, configuration, and persisted data and snapshot formats. Prefer clear, efficient implementations and remove compatibility-only code when found. Reject unsupported persisted formats explicitly before modifying existing data, and describe breaking changes in release notes.

## Decisions to resolve during API and implementation design

- Determine whether the first usable Flashlight integration must distribute writes within one Flint issuer. Map the key sets used by actual Flint conditional updates before choosing a co-location rule, legal split boundaries, or cross-shard transaction support.
- Determine the read view needed for Flashlight queries. Its current engine reads index entries and documents from the same snapshot. Decide the scope of that guarantee on Hitch and how the KV API exposes it. [Flashlight database design](https://github.com/anaregdesign/flashlight/blob/main/docs/database-design.md)
- Choose how to bootstrap, replicate, and publish shard placement metadata. A dedicated metadata Raft group on the existing Stores is one option. Define split activation, stale route handling, and the initial degree of automation for splits and replica movement.
- Set measurable failover and scale-out targets. Define cluster backup and restore, including metadata, and set recovery time and data loss objectives for a cluster-wide outage.
