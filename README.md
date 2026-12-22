# Hitch

Hitch is a general-purpose ordered distributed key-value store written in Go. It combines [`Tarp`](https://github.com/anaregdesign/tarp) local MVCC storage, Multi-Raft horizontal range sharding (`Catalog` + Data `Shard` Raft groups), a unified Go [`sdk`](sdk/README.md), and an optional stateless mTLS [`gateway`](gateway/README.md). [Flashlight](https://github.com/anaregdesign/flashlight) is Hitch's first downstream integration and representative compatibility workload, using the same public byte-ordered KV contract available to any application.

Start with the [quickstart](#quickstart), then use the
[documentation guide](docs/README.md) to find the contract or runbook for your task.

## Quickstart

### 1. Use the `v0.23.0` service and matching SDK

Install the matching Go SDK (`sdk@v0.18.0`, which selects `pb@v0.17.0`) in your Go `1.26.11+` module:

```sh
go get github.com/anaregdesign/hitch/sdk@v0.18.0
```

Import only `github.com/anaregdesign/hitch/sdk` for Direct and Gateway operations.
The [SDK examples](sdk/README.md) use `sdk.GetRequest`, `sdk.ApplyRequest`
and `sdk.ClusterControlRequest` directly. The independent Protobuf module
remains available for RPC clients.

Run matching multi-arch (`linux/amd64`, `linux/arm64`) service containers from GHCR (`ghcr.io/anaregdesign/hitch-store:v0.23.0` and optional `ghcr.io/anaregdesign/hitch-gateway:v0.23.0`, pinned by digest in production; see the [GitHub Releases](https://github.com/anaregdesign/hitch/releases) page and [`deploy/kubernetes/README.md`](deploy/kubernetes/README.md)).

This release uses Store format 13 and logical backup format 7. It requires
a fresh cluster. Read the [storage transition](docs/specification.md#shared-raft-journal-and-recovery)
before moving data. [PubSub](docs/design/messaging.md) stores events
separately from Group progress, transfers confirmed prefixes and accepts
bounded concurrent delivery with contiguous completion.
[Relay](docs/design/producer-sequence.md) pipelines ready work to each
partition. One append can confirm up to 32 keys with independent retry
receipts. Sixteen reusable lanes use existing offsets for sequencing.
[Online Topics](docs/design/online-topics.md) provide revision-pinned routing,
operator cutovers and authorized assignment snapshots.
[Durable subscriptions](docs/design/subscriptions.md) add online Group
management, mixed replay and protection, worker reassignment, filtering,
quarantine and conditional KV effects on the same shard as the ACK. The [optimization policy](docs/specification.md#optimization-policy)
keeps one protocol for cross-shard transactions. Independent three-host
endurance and production capacity remain unqualified. See the
[beta scope](docs/release-qualification.md#beta-scope).

For a new deployment that must retain accepted messages for offline consumers,
configure [bounded delivery](docs/design/messaging.md) with `retain_until_ack`
before bootstrap. Every configured Group pins its unacknowledged prefix.
Provision consumers and monitor the outbox because a full Topic can
eventually apply backpressure to publishing writes.

Subscribe uses a server stream and a unary ACK. It batches events already
available within the requested limits. The Store no longer pauses after
a short delivery. This can increase ACK traffic during bursts. See the
[measurements](https://github.com/anaregdesign/hitch/issues/134)
and [stream recovery](docs/design/messaging.md)
for the retention requirements and the [SDK](sdk/README.md#subscribe-to-a-topic)
for the client lifecycle.

Use [SubscribeMany](docs/design/subscribe-many.md) to receive Messages
from multiple Topic partitions or Groups through one logical stream.
Set aggregate limits for frames, events and bytes. Return flow credit
when done with each frame. ACK processed events per assignment.
A slow member can park and resume without holding the other members'
credit. The SDK routes one physical stream per destination Store.

Use fresh volumes. Drain the old deployment and migrate application
data before cutover. Earlier backup formats cannot be imported. See the
[storage transition](docs/specification.md#durable-write-path).

### 2. Verify standalone Go modules from source

Each Go module builds and tests independently with `GOWORK=off`:

```sh
for mod in pb store gateway sdk; do
  GOWORK=off go -C "$mod" test -race ./...
done
```

### 3. Start a local 3-Store mTLS cluster with Docker Compose

Generate disposable mTLS credentials (`ca.pem`, `store-1..3`, `coordinator`, `client`, `operator`) and bring up three Stores plus optional Gateways:

```sh
fixture_env=$(GOWORK=off go run ./deploy/compose/pki.go)
sh deploy/compose/hitch-compose.sh "$fixture_env" build store-1 gateway-1
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build store-1 store-2 store-3 gateway-1
sh deploy/compose/hitch-compose.sh "$fixture_env" ps
# Tear down containers, networks, and disposable volumes when finished:
sh deploy/compose/hitch-compose.sh "$fixture_env" down --volumes
```

Start with [`docs/adopting.md`](docs/adopting.md) for application patterns and consistency guarantees, [`sdk/README.md`](sdk/README.md) for Go client usage, and [`docs/operations.md`](docs/operations.md) for topology, protocol upgrades, metrics, and online backup/restore procedures.

## Key capabilities

- **Ordered namespaces & bounded payloads:** Unsigned byte-ordered keys within `1..64`-byte ASCII string `Keyspace` namespaces (`^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$`, `16 KiB` logical key, `512 KiB` value, `4 MiB` [logical Protobuf limit](docs/rpc-contract.md#keyspaces-keys-and-ranges), explicit Keyspace grants are required).
- **Strong consistency & conditional writes:**
  - **Linearizable reads and conditional writes.** Use a quorum read barrier for point reads and Scan pages. A cross-shard `BatchGet` certifies every revision and absence at one validation point. A 1PC `Apply` uses ordered application after durable quorum commit. The pre-proposal check is opt-in.
  - **[Durable decisions](docs/design/durable-decisions.md).** Recover from the [segmented Journal](docs/design/journal.md) while Tarp materializes committed state asynchronously. Both SDK backends provide [explicit snapshots](docs/design/snapshot.md), recoverable operation IDs, guarded ranges and [transactional messaging](docs/design/messaging.md).
  - **Cross-shard Percolator `2PC` (`Snapshot Isolation`) + `ReadSet` guards:** 2-RTT concurrent Primary + Secondary `Prewrite`, coalesced `AllocateTimestamp(count, min_after_ts)` windowing (`HITCH_STORE_CATALOG_TIMESTAMP_WINDOW=8192`), `sdk.ReadSet` point and range guards eliminating cross-shard write skew without synthetic writes, sorted key latches, and Primary-pushed batched Secondary lock resolution.
  - **Ergonomic client primitives:** `ReadView` monotonic shard guards, `Scan` continuations surviving online shard splits and merges, optimistic `Keyspace.RetryCAS`, shard-partitioned `Keyspace.BatchGetKeys` and `Keyspace.ApplyMutations`, and receipt-based `ErrUnknownCommit` reconciliation.
- **Online operations & durability:** Multi-group `StoreJournal` group-commit, online `SplitShard`, bidirectional `MergeShard`, co-located split-child local storage seek, chunked multi-GiB Raft checkpoints with `QuerySnapshotProgress` resume, learner-first `MoveReplica`, quorum-gated `active_protocol_version` cluster upgrades, joint `1 / 1 / 1` `Catalog + Data Shard` Raft leadership balancing (`/operator/topology/balance-leaders`), foreground-paced MVCC version & terminal metadata GC (`HITCH_STORE_RECLAIM_TRANSACTIONS=true`), live mTLS credential rotation, and online non-blocking cluster backup/restore with live SHA-256 verification (`hitch-cluster-backup`, `hitch-verify-restore`).

## Architecture & repository layout

```mermaid
flowchart LR
  A[Application or Flashlight] --> K[Hitch SDK · Client and Keyspace]
  K --> D[Direct Backend]
  K --> G[Gateway Backend]
  G -->|mTLS| F[Stateless Gateway]
  F -->|per-principal| S[SDK · Direct Backend]
  D --> H[Store cluster · Catalog and shards]
  S --> H
  H --> T[Tarp on each Store]
```

Use Direct in a trusted coordinator process that can reach every advertised Store.
Choose Gateway to restrict applications to public mTLS ingress. Flashlight selects
the constructor with `FLASHLIGHT_HITCH_MODE=direct` or `gateway`. Gateway mode
takes `FLASHLIGHT_HITCH_ENDPOINT` and a client certificate. The application uses
the [same Keyspace methods](sdk/README.md) in either deployment.

| Directory | Module / Artifact | Description |
| --- | --- | --- |
| [`pb/`](pb/README.md) | `github.com/anaregdesign/hitch/pb` (`v0.17.0`) | Protobuf wire contracts (`hitch.kv.v1`, `hitch.messaging.v1`, `hitch.cluster.v1`, `hitch.admin.v1`) and generated Go/Connect bindings. |
| [`store/`](store/README.md) | `github.com/anaregdesign/hitch/store` (`hitch-store`) | Multi-Raft + `StoreJournal` + `Tarp` MVCC Store server, `hitch-cluster-backup`, and `hitch-verify-restore`. |
| [`gateway/`](gateway/README.md) | `github.com/anaregdesign/hitch/gateway` (`hitch-gateway`) | Stateless KV and Messaging façade with binary-Protobuf read fast-path and embedded `sdk` coordinator. |
| [`sdk/`](sdk/README.md) | `github.com/anaregdesign/hitch/sdk` (`v0.18.0`) | Go client library (`NewDirectClient`, `NewGatewayClient`, `Keyspace`, `ReadSet`, `BatchGetKeys`, `Apply`, `ApplySingleShard`, `RetryCAS`, `ApplyMutations`, `SubscribeMany`). |
| [`benchmarks/`](benchmarks/README.md) | Workload & CRUD harness | Reproducible 30-profile `crud`, `crud-mixed`, `crud-openloop`, simulated RTT/WAL latency, and `capacity` suites. See the [reporting workflow](benchmarks/README.md#recording-benchmark-results). |
| [`deploy/`](deploy/README.md) | [`compose/`](deploy/compose/README.md) · [`kubernetes/`](deploy/kubernetes/README.md) | Disposable local mTLS Docker Compose fixtures, Tier 2 qualification gates, and Kubernetes StatefulSet/Deployment manifests. |
| [`docs/`](docs/README.md) | Specifications & runbooks | [Adopter contract](docs/adopting.md), [specification](docs/specification.md), [RPC contract](docs/rpc-contract.md), [configuration](docs/configuration.md), [operations](docs/operations.md), [release qualification](docs/release-qualification.md), and [glossary](docs/glossary.md). |
| [`formal/`](formal/README.md) | Verification | Lean models, document coverage, and the checks used in CI. |

## Verification

- `Hitch.Documentation.Client.gateway_forward_binds_both_credential_roles` distinguishes the Gateway's public client authentication from its authenticated coordinator identity at the Store.
- `Hitch.KV.keyspace_preserves_unsigned_order` proves that framing a key preserves its order within a Keyspace.
- `Hitch.KV.namespace_isolation` proves that the modeled Apply leaves records in other Keyspaces unchanged.
- `Hitch.Topology.two_phase_ack_requires_every_durable_prepare_and_primary_commit` proves the modeled condition for acknowledging a cross-shard commit.
- `Hitch.Qualification.dependenciesAreAcyclic` verifies the declared component dependency direction.

The Go and integration suites check the actual SDK, Store, and Gateway. Published
images and Go modules require the [published-artifact gate](docs/release-qualification.md#published-artifact-gate).

- `Hitch.Messaging.Protected.protected_trace` bounds retention and protects the cursors of provisioned Groups under modeled transitions.
