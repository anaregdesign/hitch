# Hitch Store (`store`)

`github.com/anaregdesign/hitch/store` implements the stateful Multi-Raft storage
node and its online backup and live restore-verification CLIs. Each Store hosts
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

`store/Dockerfile` compiles three static binaries (`CGO_ENABLED=0`) into a non-root `scratch` image (`65532:65532`):

| Package | Container binary | Purpose |
| --- | --- | --- |
| `./cmd/store` | `/usr/local/bin/hitch-store` | Default image entrypoint. Runs the mTLS Connect/HTTP server, `Catalog` and `Shard` Raft groups, shared `StoreJournal`, MVCC state machines, recovery workers, joint leadership balancer, and background maintenance. |
| `./cmd/cluster-backup` | `/usr/local/bin/hitch-cluster-backup` | Captures an online, non-blocking, snapshot-consistent format-7 cluster backup cut (`manifest.json` + per-range images) at a pinned `backup_ts` over operator mTLS without stopping foreground traffic or topology changes. |
| `./cmd/verify-restore` | `/usr/local/bin/hitch-verify-restore` | Verifies a restored cluster on an isolated network before opening client ingress, checking the derived cluster incarnation, complete ordered physical shard map, and live quorum SHA-256 digests against the cut. |

All three binaries take configuration exclusively through environment variables and reject command-line arguments. See [`docs/configuration.md`](../docs/configuration.md) for the complete reference.

## Internal package layout

| Package | Responsibility |
| --- | --- |
| `internal/catalog` | Replicated `Catalog` state machine (`group_id = 1`): shard route table, Store registry + capability negotiation (`active_protocol_version`), contiguous timestamp-window high-water mark, online `BackupPin` leases (`min_active_backup_ts`), idempotent `SplitShard` / `MergeShard` / `MoveReplica` workflows, certified transaction `phaseFloor`, and `4x`-hysteresis automatic topology planning. |
| `internal/consensus` | `go.etcd.io/raft/v3` replica driver with micro-batched proposals, decoupled peer/apply loops, multi-group `StoreJournal` group-commit (`raft-store-wal`), quorum `ReadIndex` barriers, and chunked multi-GiB snapshot streaming with `QuerySnapshotProgress` resume. |
| `internal/messaging` | Topic and Group policy, delivery limits and messaging identities. |
| `internal/mvcc` | `Tarp`-backed ordered MVCC engine: linearizable `ReadIndex` and fenced reads, `ReadView` generation tokens, Shard-Leader batch-ordered `1PC`, `Check-Before-Propose` + absent-delete elision, Percolator `2PC` intents/decisions, co-located split-child seek, `MergeShard` absorption, non-blocking online backup export, and foreground-paced history/terminal pruning. |
| `internal/node` | Connect/HTTP server (`StoreKVService`, `StoreMergeService`, `StoreBackupService`, `TransactionService`, `PlacementService`, `TopologyAdminService`, `BackupAdminService`, `RaftTransportService`, `CredentialAdminService`), sorted key latches, Primary-pushed + pull-fallback batched 2PC lock resolution, min-cost max-flow joint `1 / 1 / 1` leadership balancer, maintenance scheduler, and operator endpoints. |
| `internal/checkpoint` | Chunked streaming shard snapshot and split/merge staging, per-chunk SHA-256 verification, resume progress tracking, and filesystem free-space admission checks (`256 MiB` reserve). |
| `internal/backup` | Online non-blocking format-7 backup coordinator (`CaptureOnline` with lease renewal and dynamic `[cursor, end)` range assembly across splits/merges), cut verification, and live restore inspection types. |
| `internal/identity` | Hitch mTLS URI SAN parsing (`hitch://<role>/<id>`), authorization checks, and atomic live leaf/CA bundle rotation. |
| `internal/config` | Strict environment-variable parsing and validation for `hitch-store`, `hitch-cluster-backup`, and `hitch-verify-restore`. |
| `internal/telemetry` | Prometheus/`Tarp` metrics adapters for Raft, storage, node-shared `tarp.CachePool`, timestamps, recovery, and maintenance. |

## mTLS identities and operator endpoints

Every inbound TLS connection requires a verified certificate with exactly one Hitch URI SAN. A Gateway connects as the coordinator matching the authenticated client's ID. The Store never uses a caller-supplied HTTP header for identity.

On **every** Store, grant explicit Keyspaces to each data coordinator and each Messaging operator. For example, the [Gateway configuration](../gateway/README.md#configuration) for Alice and the operations team requires the following grants.

```sh
export HITCH_STORE_KEYSPACE_GRANTS='coordinator/alice=users,operator/ops=users'
```

Repeat a role and ID for multiple Keyspaces. The explicit `*` Keyspace grants every namespace to that principal, including newly created ones. Prefer named grants. The Store denies missing grants before routing data RPCs. Messaging also requires matching Topic and consumer Group policy in `HITCH_STORE_MESSAGING`. A grant does not confer operator rights. Changing grants affects new work and must be coordinated across Stores. Internal recovery can still resolve a transaction after client revocation.

The Catalog records the Snapshot owner and deadline. Read operations check the lease, scope and coordinator identity. Store tracks transaction decisions, consumer offsets, leases and ACK ownership across Gateway replacements. A replacement presents the same coordinator ID through an independently verified certificate.

### Roles

- `hitch://store/<store-id>` — Store-to-Store `RaftTransportService`, `StoreMergeService.ExportMergeSource`, `ReconcileStore`, peer timestamp forwarding, and Store-driven 2PC recovery.
- `hitch://coordinator/<id>` — Direct Go `sdk.Client` and `hitch-gateway` outbound coordinator RPCs including routed KV, transactions, Snapshots, publication and subscriptions.
- `hitch://operator/<id>` — Administrative RPCs (`TopologyAdminService`, `BackupAdminService`, `StoreBackupService`, `CredentialAdminService`) and operator HTTP endpoints:
  - `GET /metrics` — Prometheus exposition for Raft, `StoreJournal`, `Tarp`, TSO, read barriers, prechecks, recovery, leadership balance, and MVCC GC.
  - `GET /operator/topology/balance-leaders` and `POST /operator/topology/balance-leaders` — Inspect or converge joint `Catalog + Data Shard` leadership (`{"dry_run": true}` or `{"timeout_ms": 8000}`).
  - `POST /operator/topology/split-recommendation` — Read-only traffic-split boundary assessment when `HITCH_STORE_TRAFFIC_SPLIT_MODE=recommend` (or `execute`).
  - `GET/POST /operator/topology/automatic-split/policy` and `GET/POST /operator/topology/automatic-split/status` — Opt-in policy and status inspection for candidate `execute` mode.
  - Restore inspection endpoints invoked by `hitch-verify-restore` during isolated post-restore verification.
- `hitch://split-controller/<store-id>` — Dedicated reconciliation-tick role used only when `HITCH_STORE_TRAFFIC_SPLIT_MODE=execute` is explicitly configured.

Note: `PlacementService.LookupShard` confirms `Catalog` route ownership and replica membership; `LeaderReplicaId` is populated only when the `Catalog` leader Store also hosts a local replica of that shard, so callers use `ShardTarget` and replica membership for authoritative placement.

## Key `HITCH_STORE_*` settings

| Variable | Default | Behavior |
| --- | --- | --- |
| `HITCH_STORE_ID`, `HITCH_STORE_DATA_DIR`, `HITCH_STORE_SEEDS` | Required | Unique nonzero Store ID, dedicated persistent directory, and canonical 3-voter seed list (`1=https://...,2=https://...,3=https://...`). |
| `HITCH_TLS_CERT_FILE`, `HITCH_TLS_KEY_FILE`, `HITCH_TLS_CA_FILE` | Required | Dual server/client Store certificate (`hitch://store/<id>`) and cluster CA bundle. |
| `HITCH_STORE_KEYSPACE_GRANTS` | Required | Comma-separated `coordinator/<id>=<name>` and `operator/<id>=<name>` grants. |
| `HITCH_STORE_HEALTH_ADDR` | Unset | [Private HTTP probes](../docs/design/health.md) for GET and HEAD on `/livez` and `/readyz`. Readiness requires local recovery and a bound RPC listener accepting work, independently of leadership or quorum. |
| `HITCH_STORE_MESSAGING` | Unset | Topic and consumer Group configuration and access policy. See the [Compose example](../deploy/compose/compose.yaml). |
| `HITCH_STORE_BOOTSTRAP`, `HITCH_CLUSTER_INCARNATION` | `false` / bootstrap-only | Set `HITCH_STORE_BOOTSTRAP=true` with a shared 32-hex-digit incarnation on the three initial `Catalog` voters; omit incarnation on joining Stores (`store-4+`). |
| `HITCH_STORE_SPLITS` | `default:80` at bootstrap | Comma-separated `<keyspace>:<even-hex-logical-key>` initial shard boundaries in strictly ascending physical key order above `0\x00` (empty hex suffix `<keyspace>:` splits at `<keyspace>\x00`). |
| `HITCH_STORE_SHARED_STORE_JOURNAL` | `true` | Share one Raft journal across local groups. Use `false` for dedicated journals. Reopening requires the original mode. |
| `HITCH_STORE_JOURNAL_STRIPES` | Auto (1 on a new Store) | Select 1–8 shared writers on a fresh Store. Omit to reopen the recorded layout. See [durability and routing](../docs/specification.md#shared-raft-journal-and-recovery). |
| `HITCH_STORE_CATALOG_TIMESTAMP_WINDOW` | `8192` | Reserves contiguous `Catalog` timestamp windows with proactive background refill (`<= 25%` remaining) and singleflight quorum leader confirmation (`0` disables windowing). |
| `HITCH_STORE_CHECK_BEFORE_PROPOSE` | `false` | When enabled, evaluates eligible 1PC `Apply` preconditions and absent unconditional deletes at a quorum `ReadIndex` cut before TSO/Raft proposal (`0` WAL writes on violated checks or absent deletes). |
| `HITCH_STORE_TARP_MEMORY_BUDGET_BYTES` | `268435456` (`256 MiB`) | Configures one node-shared `tarp.CachePool` (`64` shards) across all local `Tarp` databases while keeping dirty B+tree pages DB-local and `MaxRecordBytes` admission decoupled. |
| `HITCH_STORE_RECLAIM_TRANSACTIONS` | `true` | Enables foreground-paced terminal transaction metadata retirement below the Catalog-certified `phaseFloor` alongside MVCC version history pruning (clamped by `min_active_backup_ts`). |
| `HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ` | `true` | Triggers pipelined secondary 2PC lock resolution when reads observe terminal intents. |
| `HITCH_STORE_BATCH_TERMINAL_RESOLUTION` | `true` | Batches primary status lookups and secondary lock-resolution RPCs during recovery. |
| `HITCH_STORE_TRAFFIC_SPLIT_MODE` | `off` | Keeps traffic sampling and automatic split/merge evaluation disabled by default. `recommend` and `execute` require explicit operator opt-in (`execute` enforces `4x` size hysteresis and per-keyspace cooldowns). |

See [`docs/operations.md`](../docs/operations.md) for leadership balancing, protocol activation, capacity preflight, credential rotation, and online backup and isolated restore procedures.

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

- `Hitch.Operations.store_ready_iff` requires local foreground admission for readiness.

- `Hitch.Storage.replayAfterUncertainApply` makes replay after uncertain batch durability equivalent to applying the entry once.
- `Hitch.Operations.raft_transport_binds_role_store_and_membership` requires the modeled transport peer to have the Store role, the claimed Store ID, and replica membership.
- `Hitch.Operations.OnlineBackup.online_backup_keeps_foreground_admissions_open` keeps foreground client and topology admissions open while online backup pins are active.
- `Hitch.Operations.OnlineBackup.crashed_backup_client_cannot_stall_mvcc_gc` reclaims expired online backup pins so crashed backup coordinators cannot stall MVCC GC.
- `Hitch.Documentation.Deployment.default_split_mode_disables_the_controller` makes the unset mode unable to activate split-controller credentials.
- `Hitch.Storage.cachePoolStaysWithinNodeBudget` keeps the node-shared `Tarp` `CachePool` within `totalBudgetBytes` across co-located shard databases.

The [module test suites](#build-and-test) exercise the Go binaries, Raft, TLS,
filesystem persistence, and recovery. Online backup and isolated restore qualification also
uses live mTLS capture and fresh-incarnation readback in the
[release gate](../docs/release-qualification.md#published-artifact-gate).
