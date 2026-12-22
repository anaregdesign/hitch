# Hitch configuration

Pass startup configuration through environment variables. Gateway and Store
reject command-line arguments. The Go configuration applies the defaults below.

| Component | Settings |
| --- | --- |
| Cluster members | [Store](#store) and [Gateway](#gateway) |
| Online cluster backup | [Cluster backup](#cluster-backup-command) |
| Post-restore verification | [Live restore verifier](#live-restore-verifier) |

Use the [operations guide](operations.md) for topology changes, protocol upgrades,
online backup, credential rotation, and isolated restore sequences.

## Store

| Variable | Required or default | Format and purpose |
| --- | --- | --- |
| `HITCH_STORE_ID` | Required | Nonzero decimal Store ID. It must match the certificate's Store identity and the opened data directory. |
| `HITCH_STORE_DATA_DIR` | Required | Path to this Store's persistent directory. Each Store requires its own directory. |
| `HITCH_STORE_SEEDS` | Required | Three comma-separated `id=https://host:port` bootstrap Store origins. Use the same list on every Store. |
| `HITCH_STORE_LISTEN_ADDR` | `:8443` | TCP listen address in `host:port` form. |
| `HITCH_STORE_HEALTH_ADDR` | Unset | Optional private HTTP `host:port` for [health probes](design/health.md). The reference manifests use `:8081`. |
| `HITCH_STORE_BOOTSTRAP` | `false` | Set to `true` on each of the three seed Stores hosting voting replicas of the catalog Raft group. Keep the same bootstrap configuration when restarting that Store. Additional Stores use the default and discover the cluster incarnation through the authenticated seed origins. |
| `HITCH_CLUSTER_INCARNATION` | Required for bootstrap | Nonzero 16-byte incarnation input encoded as 32 hexadecimal digits. Use the same input across initial voters. Placement advertises the effective incarnation derived from this input and the shared layout. |
| `HITCH_STORE_KEYSPACE_GRANTS` | Required | Comma-separated exact grants such as `coordinator/orders=shop,operator/ops=shop`. An explicit `*` grants that principal all names. Deploy the same policy on every voter. |
| `HITCH_STORE_MESSAGING` | Unset | Immutable JSON array of Topics, coordinator permissions, Group membership, partition counts, retention and optional CDC ranges. Each Topic requires `retention_bytes`. Supply `retention_millis` for replay, or set `retain_until_ack` to `true` and omit the time limit to protect every Group from offset zero. Use the same policy on every Store before bootstrap and on restore. See [Store policy](design/messaging.md#store-policy) and [backpressure](design/messaging.md#protected-delivery). |
| `HITCH_STORE_SPLITS` | `default:80` at bootstrap | Comma-separated `<keyspace>:<even-hex-logical-key>` physical split boundaries in strictly ascending physical key order above `0\x00` (`0x30 0x00`), up to `32` positions (`<= 16,449` physical bytes each). An empty hex suffix (`<keyspace>:`) splits at the bare Keyspace start `<keyspace>\x00`. |
| `HITCH_STORE_TRAFFIC_SPLIT_MODE` | `off` | `recommend` collects samples and enables [read-only assessment](operations.md#traffic-based-split-recommendations). `execute`, `size` and `size-and-traffic` are aliases for [automatic execution](operations.md#automatic-split-execution-and-placement) with replicated opt-in. Optional `hysteresis` adds age and size gates to traffic splits and allows automatic merges. A size policy alone supplies no split key. No mode provides calibrated defaults or production qualification. |
| `HITCH_STORE_SPLIT_CONTROLLER_CERT_FILE`, `HITCH_STORE_SPLIT_CONTROLLER_KEY_FILE` | Unset | Optional pair, only in `execute` mode. Enables reconciliation ticks using a separate client-auth leaf with URI `hitch://split-controller/<Store ID>`. Its CA bundle is `HITCH_TLS_CA_FILE`. The role cannot perform manual topology or KV calls. |
| `HITCH_STORE_RECLAIM_TRANSACTIONS` | `true` | Enables [terminal metadata retirement](operations.md#mvcc-history-reclamation) alongside MVCC history pruning. Set to `false` across all Catalog and shard voters to pause terminal retirement; disabling maintenance does not reopen a sealed transaction start. |
| `HITCH_STORE_SHARED_STORE_JOURNAL` | `true` | Share one Raft journal across local groups. Use `false` for dedicated journals. Reopening requires the original mode. |
| `HITCH_STORE_JOURNAL_STRIPES` | Auto (1 on fresh Stores) | Canonical integer in `1..8`. One writer uses `raft-store-wal/`. Multiple writers use `raft-store-wal/stripe-0` through `stripe-(K-1)` and a durable `STRIPES` file. Set multiple writers only on a fresh shared journal. Omit the setting to reuse the recorded width. An explicit mismatch rejects startup. See [restart and recovery](operations.md#shared-journal-restart-and-recovery). |
| `HITCH_STORE_CLOCK_UNCERTAINTY_US` | unset | Only for [bounded time](design/concurrent-pipeline.md), 1..5000 µs, identical on every Store. Requires external clock fencing and IDs 1..2048. Enables local 1PC. Caps Catalog lookahead at 512 time buckets. |
| `HITCH_STORE_CATALOG_TIMESTAMP_WINDOW` | `8192` | Canonical integer in `0..65536`. Reserves durable Catalog timestamp windows with proactive background refill (`<= 25%` remaining) and singleflight quorum leader confirmation. Set `0` (or `1`) to commit every timestamp individually through Catalog Raft. |
| `HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ` | `true` | Resolves committed or rolled-back secondary 2PC intents inline on point and batch reads. Set to `false` to disable read-triggered secondary resolution. |
| `HITCH_STORE_BATCH_TERMINAL_RESOLUTION` | `true` | Enables batched secondary lock resolution and recovery-completion RPCs. Set to `false` to resolve recovery locks individually. |
| `HITCH_STORE_CHECK_BEFORE_PROPOSE` | `false` | Set to `true` to check eligible conditional requests and absent deletes on a quorum-confirmed cut. Prepared IDs, range guards and publications always go through ordered application. |
| `HITCH_STORE_TARP_MEMORY_BUDGET_BYTES` | `268435456` (`256 MiB`) | Positive canonical byte integer configuring the node-shared `tarp.CachePool` memory budget across local `Catalog`, shard `MVCC` and `assignments` Tarp databases (`64` lock-striped shards sharing immutable value slices and flushed clean B+tree pages while keeping dirty B+tree pages strictly DB-local). Single-record storage admission (`MaxRecordBytes`) is decoupled from this cache budget. |
| `HITCH_BENCHMARK_NETWORK_RTT` | `0s` (unset) | Optional benchmark-only Store-to-Store RPC and Raft transport round-trip latency floor (`0s..1s`, e.g. `2ms`). Unset or `0s` attaches the native mTLS transport with zero runtime overhead. |
| `HITCH_BENCHMARK_WAL_SYNC_DELAY` | `0s` (unset) | Benchmark-only duration floor on successful instrumented Tarp `Apply` calls, including state DB writes (`0s..1s`, e.g. `1ms`). Unset or `0s` uses the normal Tarp path. Use the Tier 2 fault harness for a journal-specific sync stall. |
| `HITCH_STORE_RESTORE_BACKUP_DIR` | Unset | Read-only directory containing a completed format-6 cut. Use the same cut and the same new `HITCH_CLUSTER_INCARNATION` input on three fresh bootstrap Stores. The restored cluster derives its effective incarnation from both and the shared bootstrap layout, and requires external network isolation before verification. Omit `HITCH_STORE_SPLITS`. See [online backup and isolated restore](operations.md#online-backup-and-isolated-restore). |
| `HITCH_TLS_CERT_FILE` | Required | Path to the leaf-first PEM certificate chain. |
| `HITCH_TLS_KEY_FILE` | Required | Path to the PEM private key for the certificate. |
| `HITCH_TLS_CA_FILE` | Required | Path to the PEM trust anchors. |

Provision a Store certificate for both server and client TLS authentication.
Give it a DNS or IP SAN matching its advertised origin and one Hitch URI SAN of
the form `hitch://store/1`, with its own Store ID.

Size each Store's data filesystem using the [versioned capacity preflight](operations.md#store-capacity-preflight).
Multi-chunk format-12 shard checkpoints and split/merge streams transfer in
bounded verified chunks rather than imposing a monolithic payload cap, and are
not a data-directory size or capacity setting.

Keep the seed IDs, origins, incarnation input, split boundaries, and local Store
ID consistent with the original bootstrap when restarting a seed Store. Seed
entry order can vary. Use placement to obtain the effective incarnation for
operator requests and peer diagnostics.

An additional Store uses an ID outside the initial seed list and starts with
an empty data directory. Omit `HITCH_CLUSTER_INCARNATION` and
`HITCH_STORE_SPLITS` in join mode. The Store persists its discovered
incarnation and its replica assignments, then reopens them on restart. An
operator must register its advertised HTTPS origin before moving a replica to
it.

## Cluster backup command

The Store image includes `/usr/local/bin/hitch-cluster-backup`. Run it over
operator mTLS against a live cluster with the following environment variables
and no arguments. Foreground client writes and topology changes continue
unblocked while the cut exports at its pinned `backup_ts`.

| Variable | Required or default | Format and purpose |
| --- | --- | --- |
| `HITCH_BACKUP_DEST_DIR` | Required | New or empty directory under an existing writable parent where verified shard images and `manifest.json` are written. |
| `HITCH_BACKUP_CUT_ID` | Required | Logical cut identifier (`1..128` ASCII letters, digits, dots, dashes, or underscores) recorded in `manifest.json`. |
| `HITCH_STORE_SEEDS` | Required | Three comma-separated `id=https://host:port` seed Store origins. |
| `HITCH_BACKUP_OPERATOR_ID` | Required | Operator name matching the certificate's `hitch://operator/<name>` URI SAN. |
| `HITCH_TLS_CERT_FILE`, `HITCH_TLS_KEY_FILE`, `HITCH_TLS_CA_FILE` | Required | Operator mTLS client credentials and Store trust roots. |
| `HITCH_CLUSTER_INCARNATION` | Unset (discovered) | Optional 32-hex-digit effective cluster incarnation guard; when set, `BeginOnlineBackup` fails if the live cluster incarnation differs. |
| `HITCH_BACKUP_ID` | Random 16 bytes | Optional 32-hex-digit caller idempotency token for `BeginOnlineBackup`. |
| `HITCH_BACKUP_LEASE_TTL` | `1m` | Optional positive Go duration for the `BackupPin` lease TTL, raised to at least `500ms` and limited to 24 hours at millisecond precision (automatically renewed in the background while shard ranges stream, and released on exit). |

## Live restore verifier

Run `/usr/local/bin/hitch-verify-restore` from the Store image with no arguments
on the [isolated restore network](operations.md#online-backup-and-isolated-restore).
It exits nonzero for an unavailable quorum, incomplete or changed placement,
unfinished recovery, or a mismatch in the effective incarnation or live data.

| Variable | Purpose |
| --- | --- |
| `HITCH_VERIFY_CUT_DIR` | Read-only path to the completed source cut. |
| `HITCH_CLUSTER_INCARNATION` | The same fresh, configured input used for the restored Stores, not the derived live incarnation. |
| `HITCH_STORE_SEEDS` | Exact canonical three-Store seed plan used for restore. The verifier must reach the advertised HTTPS origins. |
| `HITCH_VERIFY_OPERATOR_ID` | Operator name from the certificate's `hitch://operator/<name>` URI. |
| `HITCH_TLS_CERT_FILE`, `HITCH_TLS_KEY_FILE`, `HITCH_TLS_CA_FILE` | Operator mTLS credentials and Store trust roots. |

Store inspection is limited to one call per Store at a time, a 90-second
per-shard deadline and an 8 MiB complete-map reply cap. It never returns stored
keys or values. Treat a limit or deadline failure as a closed gate, not a pass.

## Gateway

| Variable | Required or default | Format and purpose |
| --- | --- | --- |
| `HITCH_GATEWAY_ID` | Required | Gateway instance name. Use 1 to 128 ASCII letters, digits, periods, underscores or hyphens, beginning with a letter or digit. It must match the Gateway certificate identity. |
| `HITCH_GATEWAY_LISTEN_ADDR` | `:8443` | TCP listen address in `host:port` form. The Gateway binds the listener after catalog discovery. |
| `HITCH_GATEWAY_HEALTH_ADDR` | Unset | Optional private HTTP `host:port` for [health probes](design/health.md). The reference manifests use `:8081`. |
| `HITCH_GATEWAY_READINESS_ADDR` | Unset | [Migration alias](operations.md#gateway-readiness) for `HITCH_GATEWAY_HEALTH_ADDR`. Conflicting nonempty values prevent startup. |
| `HITCH_GATEWAY_REQUEST_TIMEOUT` | `10s` | Positive Go duration. It bounds each accepted public operation, including routing and retries. |
| `HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT` | `8` | Canonical integer in `0..8`. Bounds concurrent shard prewrites per two-phase `Apply` (`0` or `1` retains serial prewrites). |
| `HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE` | `true` | Tries the cached primary shard route before refreshing on two-phase commit and coordinator rollback. Set to `false` to refresh first. |
| `HITCH_STORE_SEEDS` | Required | Three comma-separated `id=https://host:port` bootstrap Store origins. Use the same list as the Stores. |
| `HITCH_TLS_CERT_FILE` | Required | Path to the leaf-first PEM certificate chain. |
| `HITCH_TLS_KEY_FILE` | Required | Path to the PEM private key for the certificate. |
| `HITCH_TLS_CA_FILE` | Required | Path to the PEM trust anchors. |
| `HITCH_GATEWAY_PRINCIPALS` | Required | JSON array of exact role, ID, Keyspace list and outbound cert and key paths. See the [Gateway example](../gateway/README.md). |
| `HITCH_GATEWAY_SIGNING_KEY_FILE` | Required | Exactly 32 random bytes shared by all Gateway replicas in this cluster. Persist as a deployment secret independent of leaf rotation. |

The server certificate carries the public DNS or IP SAN and
`hitch://gateway/<HITCH_GATEWAY_ID>`. A verified `hitch://client/orders`
uses only a provisioned `hitch://coordinator/orders` certificate. An
operator uses a separately provisioned `hitch://operator/<id>` outbound
credential. Grant the same ID on every Gateway and authorize that principal
on all Stores. Missing grants fail closed. Replacing the signing key invalidates
prepared operation IDs and Snapshot tokens. Keep it stable across restarts.

The [Kubernetes reference](../deploy/kubernetes/README.md) defaults to
Store-only with an independent SDK coordinator identity. The optional
two-Gateway profile mounts the serving and coordinator key pairs and the CA in
one read-only Secret per Gateway. Both profiles require at least three eligible
node hosts for the Store voters and use one PVC and one advertised DNS name per
Store. Use matching images; the tagged v0.2.0 deployment is a separate reference.

## Verification

- `Hitch.Messaging.Protected.reclaim_iff` ties protected retention to the acknowledged prefix shared by all configured Groups.
- `Hitch.Operations.startup_rejects_all_arguments` rejects nonempty argument lists in the modeled environment-only startup.
- `Hitch.Operations.invalid_explicit_value_never_uses_default` rejects an explicit invalid value before applying a default.
- `Hitch.KeyspaceConfig.unsetBootstrapSplitsUseDefault` checks the `default:80` split when no split list is configured.
- `Hitch.KeyspaceConfig.splitListRejectsMalformedBoundaries` covers malformed and out-of-order examples in the physical split list.
- `Hitch.Documentation.Deployment.join_startup_excludes_bootstrap_inputs` requires a joining Store to omit the bootstrap incarnation, split list, and restore settings.
- `Hitch.Documentation.Deployment.restore_startup_requires_seed_bootstrap_inputs` requires bootstrap with a seed, incarnation input, and no explicit split list.
- `Hitch.Documentation.Deployment.configured_split_controller_requires_execute_and_both_paths` requires `execute` and two valid supplied paths for the optional controller credentials.
- `Hitch.Storage.singleRecordAdmissionDecoupledFromPoolBudget` decouples single-record storage admission (`MaxRecordBytes`) from the node-shared `CachePool` memory budget.
- `Hitch.StoreWALMitigation.stripe_routing_bounds_handles_and_isolates_distinct_stripes` bounds stripe indices and distinguishes queues. `Hitch.StoreWALMitigation.reopen_preserves_stripe_routing` covers layout validation.

The [Store configuration tests](../store/internal/config/config_test.go) exercise
the Go parsers. Deployment qualification checks certificates, seed connectivity,
startup defaults, and the operation of the online backup and restore-verification
binaries.
