# Hitch Store (`store`)

`github.com/anaregdesign/hitch/store` implements the stateful Multi-Raft storage
node and its offline backup and live restore-verification CLIs. Each Store hosts
voting or learner replicas for the cluster `Catalog` (`group_id = 1`) and
physical-key Shards (`group_id >= 2`). It persists Raft logs and ordered MVCC
state through [`Tarp`](https://github.com/anaregdesign/tarp).

- Provision a Store with the [configuration reference](../docs/configuration.md#store)
  and the [Compose](../deploy/compose/README.md) or [Kubernetes](../deploy/kubernetes/README.md)
  fixture.
- Operate a cluster with the [topology, capacity, and recovery runbooks](../docs/operations.md).
- Work on the module with [Build and test](#build-and-test) and the
  [package map](#internal-package-layout).

## Binaries

`store/Dockerfile` compiles four static binaries (`CGO_ENABLED=0`) into a non-root `scratch` image (`65532:65532`):

| Package | Container binary | Purpose |
| --- | --- | --- |
| `./cmd/store` | `/usr/local/bin/hitch-store` | Default image entrypoint. Runs the mTLS Connect/HTTP server, `Catalog` and `Shard` Raft groups, shared `StoreJournal`, MVCC state machines, recovery workers, joint leadership balancer, and background maintenance. |
| `./cmd/cluster-backup` | `/usr/local/bin/hitch-cluster-backup` | Captures an offline, quorum-verified format-2 cluster backup cut (`manifest.json` + per-group images) from stopped Store directories sealed with `HITCH_STORE_BACKUP_CUT_ID`. |
| `./cmd/migrate-backup` | `/usr/local/bin/hitch-migrate-backup` | Translates a stopped `v0.4.0` format-1 numeric-Keyspace backup cut into a verified `v0.5.0` format-2 string-Keyspace backup cut (`HITCH_MIGRATE_*`) using bounded `16 MiB`/`16 MiB` `Tarp` staging without modifying the source cut. |
| `./cmd/verify-restore` | `/usr/local/bin/hitch-verify-restore` | Verifies a restored cluster on an isolated network before opening client ingress, checking the derived cluster incarnation, complete ordered physical shard map, and live quorum SHA-256 digests against the cut. |

All four binaries take configuration exclusively through environment variables and reject command-line arguments. See [`docs/configuration.md`](../docs/configuration.md) for the complete reference.

## Internal package layout

| Package | Responsibility |
| --- | --- |
| `internal/catalog` | Replicated `Catalog` state machine (`group_id = 1`): shard route table, Store registry, contiguous timestamp-window high-water mark, idempotent `SplitShard` / `MoveReplica` workflows, certified transaction `phaseFloor`, and automatic split planning. |
| `internal/consensus` | `go.etcd.io/raft/v3` replica driver with micro-batched proposals, decoupled peer/apply loops, multi-group `StoreJournal` group-commit (`raft-wal`), quorum `ReadIndex` barriers, and bounded snapshot streaming. |
| `internal/mvcc` | `Tarp`-backed ordered MVCC engine: linearizable `ReadIndex` and fenced reads, `ReadView` generation tokens, Shard-Leader batch-ordered `1PC`, `Check-Before-Propose` + absent-delete elision, Percolator `2PC` intents/decisions, deterministic split-seed export, and foreground-paced history/terminal pruning. |
| `internal/node` | Connect/HTTP server (`StoreKVService`, `TransactionService`, `PlacementService`, `TopologyAdminService`, `RaftTransportService`, `CredentialAdminService`), sorted key latches, pipelined/batched 2PC intent recovery, min-cost max-flow joint `1 / 1 / 1` leadership balancer, maintenance scheduler, and operator endpoints. |
| `internal/checkpoint` | Streaming shard snapshot and split-seed staging, framing, SHA-256 verification, and filesystem free-space admission checks (`2 GiB` encoded cap + `256 MiB` reserve). |
| `internal/backup` | Quiesced format-2 backup manifest, cut seals, offline replica quorum hashing, format-1 to format-2 backup migration (`hitch-migrate-backup`), and live restore inspection types. |
| `internal/identity` | Hitch mTLS URI SAN parsing (`hitch://<role>/<id>`), authorization checks, and atomic live leaf/CA bundle rotation. |
| `internal/config` | Strict environment-variable parsing and validation for `hitch-store`, `hitch-cluster-backup`, `hitch-migrate-backup`, and `hitch-verify-restore`. |
| `internal/telemetry`, `internal/terminalpb` | Prometheus/`Tarp` metrics adapters and internal batched terminal-status/lock-resolution Protobuf messages. |

## mTLS identities and operator endpoints

Every inbound TLS connection requires a verified client certificate carrying exactly one Hitch URI SAN:

- `hitch://store/<store-id>` — Store-to-Store `RaftTransportService`, `ReconcileStore`, peer timestamp forwarding, and Store-driven 2PC recovery.
- `hitch://coordinator/<id>` — Direct Go `sdk.Client` and `hitch-gateway` outbound coordinator RPCs (`LookupShard`, `AllocateTimestamp`, `StoreKVService`, `TransactionService`). Rejected with `Unavailable` while `HITCH_STORE_BACKUP_CUT_ID` is set.
- `hitch://operator/<id>` — Administrative RPCs (`TopologyAdminService`, `CredentialAdminService`) and operator HTTP endpoints:
  - `GET /metrics` — Prometheus exposition for Raft, `StoreJournal`, `Tarp`, TSO, read barriers, prechecks, recovery, leadership balance, and MVCC GC.
  - `GET /operator/topology/balance-leaders` and `POST /operator/topology/balance-leaders` — Inspect or converge joint `Catalog + Data Shard` leadership (`{"dry_run": true}` or `{"timeout_ms": 8000}`).
  - `POST /operator/topology/split-recommendation` — Read-only traffic-split boundary assessment when `HITCH_STORE_TRAFFIC_SPLIT_MODE=recommend` (or `execute`).
  - `GET/POST /operator/topology/automatic-split/policy` and `GET/POST /operator/topology/automatic-split/status` — Opt-in policy and status inspection for candidate `execute` mode.
  - Restore inspection endpoints invoked by `hitch-verify-restore` during isolated post-restore verification.
- `hitch://split-controller/<store-id>` — Dedicated reconciliation-tick role used only when `HITCH_STORE_TRAFFIC_SPLIT_MODE=execute` is explicitly configured.

Note: `PlacementService.LookupShard` confirms `Catalog` route ownership and replica membership; `LeaderReplicaId` is populated only when the `Catalog` leader Store also hosts a local replica of that shard, so callers use `ShardTarget` and replica membership for authoritative placement.

## Key `HITCH_STORE_*` settings and `v0.5.0` defaults

| Variable | `v0.5.0` default | Behavior |
| --- | --- | --- |
| `HITCH_STORE_ID`, `HITCH_STORE_DATA_DIR`, `HITCH_STORE_SEEDS` | Required | Unique nonzero Store ID, dedicated persistent directory, and canonical 3-voter seed list (`1=https://...,2=https://...,3=https://...`). |
| `HITCH_TLS_CERT_FILE`, `HITCH_TLS_KEY_FILE`, `HITCH_TLS_CA_FILE` | Required | Dual server/client Store certificate (`hitch://store/<id>`) and cluster CA bundle. |
| `HITCH_STORE_BOOTSTRAP`, `HITCH_CLUSTER_INCARNATION` | `false` / bootstrap-only | Set `HITCH_STORE_BOOTSTRAP=true` with a shared 32-hex-digit incarnation on the three initial `Catalog` voters; omit incarnation on joining Stores (`store-4+`). |
| `HITCH_STORE_SPLITS` | `default:80` at bootstrap | Comma-separated `<keyspace>:<even-hex-logical-key>` initial shard boundaries in strictly ascending physical key order above `0\x00` (empty hex suffix `<keyspace>:` splits at `<keyspace>\x00`). |
| `HITCH_STORE_SHARED_STORE_JOURNAL` | Auto (`true` on new Stores) | Coalesces Raft Ready persistence across local groups into one `raft-wal` `StoreJournal`; preserves existing layout when reopening older directories. |
| `HITCH_STORE_CATALOG_TIMESTAMP_WINDOW` | `8192` | Reserves contiguous `Catalog` timestamp windows with proactive background refill (`<= 25%` remaining) and singleflight quorum leader confirmation (`0` disables windowing). |
| `HITCH_STORE_CHECK_BEFORE_PROPOSE` | `true` | Evaluates 1PC `Apply` preconditions and absent unconditional deletes at a quorum `ReadIndex` cut before TSO/Raft proposal (`0` WAL writes on violated checks or absent deletes). |
| `HITCH_STORE_RECLAIM_TRANSACTIONS` | `true` | Enables foreground-paced terminal transaction metadata retirement below the Catalog-certified `phaseFloor` alongside MVCC version history pruning. |
| `HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ` | `true` | Triggers pipelined secondary 2PC lock resolution when reads observe terminal intents. |
| `HITCH_STORE_BATCH_TERMINAL_RESOLUTION` | `true` | Batches primary status lookups and secondary lock-resolution RPCs during recovery. |
| `HITCH_STORE_TRAFFIC_SPLIT_MODE` | `off` | Keeps traffic sampling and automatic splitting disabled by default. `recommend` and `execute` require explicit operator opt-in (`execute` is not Tier 3 qualified in `v0.5.0`). |

See [`docs/operations.md`](../docs/operations.md) for leadership balancing, capacity preflight, credential rotation, and `v0.4.0 -> v0.5.0` backup migration and isolated restore procedures.

## Build and test

Run standalone unit and native multi-replica tests with `GOWORK=off`:

```sh
GOWORK=off go -C store mod tidy -diff
GOWORK=off go -C store vet ./...
GOWORK=off go -C store build ./cmd/...
GOWORK=off go -C store test -race ./...
```

Build the container image from `./store`:

```sh
docker build -t hitch-store:dev ./store
```

`store/integration` tests skip automatically unless their disposable Docker Compose fixture environment variables (`HITCH_COMPOSE_FIXTURE_ENV`, `HITCH_COMPOSE_TOPOLOGY_ENV`, `HITCH_COMPOSE_TXN_ENV`, `HITCH_COMPOSE_OPS_ENV`, `HITCH_COMPOSE_BACKUP_SOURCE_ENV`, etc.) are set. Follow [`deploy/compose/README.md`](../deploy/compose/README.md) to run them against an isolated local cluster.

## Verification

- `Hitch.Storage.replayAfterUncertainApply` makes replay after uncertain batch durability equivalent to applying the entry once.
- `Hitch.Operations.raft_transport_binds_role_store_and_membership` requires the modeled transport peer to have the Store role, the claimed Store ID, and replica membership.
- `Hitch.Operations.Backup.backup_fences_both_entrypoints_while_recovery_drains` closes client and topology admission while modeled Raft and recovery work can drain.
- `Hitch.Migration.published_cut_keeps_translated_payloads_and_repartitions_every_occurrence` preserves translated rows across a completed, published migration.
- `Hitch.Documentation.Deployment.default_split_mode_disables_the_controller` makes the unset mode unable to activate split-controller credentials.

The [module test suites](#build-and-test) exercise the Go binaries, Raft, TLS,
filesystem persistence, and recovery. Backup and migration qualification also
uses the stopped-volume rehearsal and live readback in the
[release gate](../docs/release-qualification.md#published-artifact-gate).
