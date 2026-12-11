# Hitch

Hitch is a general-purpose ordered distributed key-value store written in Go. It combines [`Tarp`](https://github.com/anaregdesign/tarp) local MVCC storage, Multi-Raft horizontal range sharding (`Catalog` + Data `Shard` Raft groups), a direct Go [`sdk`](sdk/README.md), and an optional stateless mTLS [`gateway`](gateway/README.md). [Flashlight](https://github.com/anaregdesign/flashlight) is Hitch's first downstream integration and representative compatibility workload, using the same public byte-ordered KV contract available to any application.

Start with the [quickstart](#quickstart), then use the
[documentation guide](docs/README.md) to find the contract or runbook for your task.

## Quickstart

### 1. Use published `v0.5.0` artifacts

Install the matching Go SDK (`sdk@v0.4.0`, which selects `pb@v0.6.0`) in your Go `1.26.11+` module:

```sh
go get github.com/anaregdesign/hitch/sdk@v0.4.0
```

Run matching multi-arch (`linux/amd64`, `linux/arm64`) service containers from GHCR (`ghcr.io/anaregdesign/hitch-store:v0.5.0` and optional `ghcr.io/anaregdesign/hitch-gateway:v0.5.0`, pinned by digest in production; see the [GitHub Releases](https://github.com/anaregdesign/hitch/releases) page and [`deploy/kubernetes/README.md`](deploy/kubernetes/README.md)).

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

Start with [`docs/adopting.md`](docs/adopting.md) for application patterns and consistency guarantees, [`sdk/README.md`](sdk/README.md) for Go client usage, and [`docs/operations.md`](docs/operations.md) for topology, metrics, backup/restore, and `v0.4.0 -> v0.5.0` migration procedures.

## Key capabilities

- **Ordered namespaces & bounded payloads:** Unsigned byte-ordered keys within `1..64`-byte ASCII string `Keyspace` namespaces (`^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$`, `16 KiB` logical key, `512 KiB` value, `4 MiB` encoded public Protobuf limit; Keyspaces are logical prefixes, not authorization boundaries).
- **Strong consistency & conditional writes:**
  - **Linearizable single-shard operations:** Quorum `ReadIndex` barriers for `Get`, `BatchGet`, and per-page `Scan`, plus Shard-Leader batch-ordered `1PC` `Apply` with linearizable `Check-Before-Propose` precondition/absent-delete filtering (`HITCH_STORE_CHECK_BEFORE_PROPOSE=true`).
  - **Cross-shard Percolator `2PC` (`Snapshot Isolation`):** 2-RTT concurrent Primary + Secondary `Prewrite`, windowed `Catalog` timestamp allocation (`HITCH_STORE_CATALOG_TIMESTAMP_WINDOW=8192`), sorted key latches, and inline/batched terminal intent resolution.
  - **Ergonomic client primitives:** `ReadView` monotonic shard guards, `Scan` continuations surviving online shard splits, optimistic `Keyspace.RetryCAS`, shard-partitioned `Keyspace.BatchGetKeys` and `Keyspace.ApplyMutations`, and receipt-based `ErrUnknownCommit` reconciliation.
- **Online operations & durability:** Multi-group `StoreJournal` group-commit, online `SplitShard` and learner-first `MoveReplica`, joint `1 / 1 / 1` `Catalog + Data Shard` Raft leadership balancing (`/operator/topology/balance-leaders`), foreground-paced MVCC version & terminal metadata GC (`HITCH_STORE_RECLAIM_TRANSACTIONS=true`), live mTLS credential rotation, quiesced format-2 cluster backup/restore with live SHA-256 verification (`hitch-cluster-backup`, `hitch-verify-restore`), and offline `v0.4.0` format-1 to `v0.5.0` format-2 backup migration (`hitch-migrate-backup`).

## Architecture & repository layout

```text
Direct Go SDK caller (hitch://coordinator/<id>) ───────────────────────┐
                                                                       ▼
Public Connect caller (hitch://client/<id>) ──► Gateway ──► Store 1..N (Catalog + Shard Raft + Tarp MVCC)
```

| Directory | Module / Artifact | Description |
| --- | --- | --- |
| [`pb/`](pb/README.md) | `github.com/anaregdesign/hitch/pb` (`v0.6.0`) | Protobuf wire contracts (`hitch.kv.v1`, `hitch.cluster.v1`, `hitch.admin.v1`) and generated Go/Connect bindings. |
| [`store/`](store/README.md) | `github.com/anaregdesign/hitch/store` (`hitch-store`) | Multi-Raft + `StoreJournal` + `Tarp` MVCC Store server, `hitch-cluster-backup`, `hitch-migrate-backup`, and `hitch-verify-restore`. |
| [`gateway/`](gateway/README.md) | `github.com/anaregdesign/hitch/gateway` (`hitch-gateway`) | Optional stateless mTLS `KVService` proxy with binary-Protobuf read fast-path and embedded `sdk` coordinator. |
| [`sdk/`](sdk/README.md) | `github.com/anaregdesign/hitch/sdk` (`v0.4.0`) | Direct Go client library (`NewClient`, `Keyspace`, `BatchGetKeys`, `Apply`, `ApplySingleShard`, `RetryCAS`, `ApplyMutations`). |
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

