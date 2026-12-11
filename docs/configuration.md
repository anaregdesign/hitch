# Hitch configuration

Pass startup configuration through environment variables. Gateway and Store
reject command-line arguments. The Go configuration applies the defaults below.

| Component | Settings |
| --- | --- |
| Cluster members | [Store](#store) and [Gateway](#gateway) |
| Offline backup and migration | [Cluster backup](#cluster-backup-command) and [numeric Keyspace migrator](#numeric-keyspace-backup-migrator) |
| Post-restore verification | [Live restore verifier](#live-restore-verifier) |

Use the [operations guide](operations.md) for topology changes, backup,
credential rotation, and restore sequences.

## Store

| Variable | Required or default | Format and purpose |
| --- | --- | --- |
| `HITCH_STORE_ID` | Required | Nonzero decimal Store ID. It must match the certificate's Store identity and the opened data directory. |
| `HITCH_STORE_DATA_DIR` | Required | Path to this Store's persistent directory. Each Store requires its own directory. |
| `HITCH_STORE_SEEDS` | Required | Three comma-separated `id=https://host:port` bootstrap Store origins. Use the same list on every Store. |
| `HITCH_STORE_LISTEN_ADDR` | `:8443` | TCP listen address in `host:port` form. |
| `HITCH_STORE_BOOTSTRAP` | `false` | Set to `true` on each of the three seed Stores hosting voting replicas of the catalog Raft group. Keep the same bootstrap configuration when restarting that Store. Additional Stores use the default and discover the cluster incarnation through the authenticated seed origins. |
| `HITCH_CLUSTER_INCARNATION` | Required for bootstrap | Nonzero 16-byte incarnation input encoded as 32 hexadecimal digits. Use the same input across initial voters. Placement advertises the effective incarnation derived from this input and the shared layout. |
| `HITCH_STORE_SPLITS` | `default:80` at bootstrap | Comma-separated `<keyspace>:<even-hex-logical-key>` physical split boundaries in strictly ascending physical key order above `0\x00` (`0x30 0x00`), up to `32` positions (`<= 16,449` physical bytes each). An empty hex suffix (`<keyspace>:`) splits at the bare Keyspace start `<keyspace>\x00`. |
| `HITCH_STORE_TRAFFIC_SPLIT_MODE` | `off` | `recommend` collects samples and enables [read-only assessment](operations.md#traffic-based-split-recommendations). `execute` additionally allows [candidate automatic split execution and split-bound voter placement](operations.md#automatic-split-execution-and-placement) with replicated operator opt-in. Neither mode provides calibrated defaults or production qualification. |
| `HITCH_STORE_SPLIT_CONTROLLER_CERT_FILE`, `HITCH_STORE_SPLIT_CONTROLLER_KEY_FILE` | Unset | Optional pair, only in `execute` mode. Enables reconciliation ticks using a separate client-auth leaf with URI `hitch://split-controller/<Store ID>`. Its CA bundle is `HITCH_TLS_CA_FILE`. The role cannot perform manual topology or KV calls. |
| `HITCH_STORE_RECLAIM_TRANSACTIONS` | `true` | Enables [terminal metadata retirement](operations.md#mvcc-history-reclamation) alongside MVCC history pruning. Set to `false` across all Catalog and shard voters to pause terminal retirement; disabling maintenance does not reopen a sealed transaction start. |
| `HITCH_STORE_SHARED_STORE_JOURNAL` | Auto (`true` on new Stores) | Explicit `true` or `false` override for the per-Store shared Raft journal (`raft-wal`). When unset, new Stores create a shared journal and existing Stores preserve their layout. |
| `HITCH_STORE_CATALOG_TIMESTAMP_WINDOW` | `8192` | Canonical integer in `0..65536`. Reserves durable Catalog timestamp windows with proactive background refill (`<= 25%` remaining) and singleflight quorum leader confirmation. Set `0` (or `1`) to commit every timestamp individually through Catalog Raft. |
| `HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ` | `true` | Resolves committed or rolled-back secondary 2PC intents inline on point and batch reads. Set to `false` to disable read-triggered secondary resolution. |
| `HITCH_STORE_BATCH_TERMINAL_RESOLUTION` | `true` | Enables batched secondary lock resolution and recovery-completion RPCs. Set to `false` to resolve recovery locks individually. |
| `HITCH_STORE_CHECK_BEFORE_PROPOSE` | `true` | Evaluates linearizable `Apply` preconditions and absent unconditional deletes at a quorum-confirmed `ReadIndex` cut on the data shard leader before timestamp allocation and Raft proposal (`0` TSO, Raft, and Store WAL writes when a check is already violated or all delete targets are already absent with no active key intents). Set to `false` to send every 1PC `Apply` directly through Raft. |
| `HITCH_BENCHMARK_NETWORK_RTT` | `0s` (unset) | Optional benchmark-only Store-to-Store RPC and Raft transport round-trip latency floor (`0s..1s`, e.g. `2ms`). Unset or `0s` attaches the native mTLS transport with zero runtime overhead. |
| `HITCH_BENCHMARK_WAL_SYNC_DELAY` | `0s` (unset) | Optional benchmark-only `StoreJournal` and `Tarp` commit sync duration floor (`0s..1s`, e.g. `1ms`). Unset or `0s` calls `tarp.DB.Apply` directly with zero runtime overhead. |
| `HITCH_STORE_BACKUP_CUT_ID` | Unset | Shared source backup cut identifier. Use 1 to 128 ASCII letters, digits, dots, dashes or underscores. Rejects Store coordinator KV, transaction and timestamp RPCs from Direct SDKs and ordinary Gateways, and `SubmitTopologyChange`, while allowing Raft and recovery to drain. See [quiesced backup and restore](operations.md#quiesced-backup-and-restore). |
| `HITCH_STORE_RESTORE_BACKUP_DIR` | Unset | Read-only directory containing a completed format-2 cut. Use the same cut and the same new `HITCH_CLUSTER_INCARNATION` input on three fresh bootstrap Stores. The restored cluster derives its effective incarnation from both and the shared bootstrap layout, but needs external network isolation before verification. Omit `HITCH_STORE_SPLITS` and `HITCH_STORE_BACKUP_CUT_ID`. |
| `HITCH_TLS_CERT_FILE` | Required | Path to the leaf-first PEM certificate chain. |
| `HITCH_TLS_KEY_FILE` | Required | Path to the PEM private key for the certificate. |
| `HITCH_TLS_CA_FILE` | Required | Path to the PEM trust anchors. |

Provision a Store certificate for both server and client TLS authentication.
Give it a DNS or IP SAN matching its advertised origin and one Hitch URI SAN of
the form `hitch://store/1`, with its own Store ID.

Size each Store's data filesystem using the [versioned capacity preflight](operations.md#store-capacity-preflight).
The Store's 2 GiB encoded shard checkpoint and split-seed cap (1 GiB on v0.3.0)
is not a data-directory size or a capacity setting.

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

The Store image includes `/usr/local/bin/hitch-cluster-backup`. Run it with the
following environment variables and no arguments.

| Variable | Required or default | Format and purpose |
| --- | --- | --- |
| `HITCH_BACKUP_SOURCE_DIRS` | Required | Comma-separated paths to the stopped Stores' persistent directories. |
| `HITCH_BACKUP_DEST_DIR` | Required | New directory to create under an existing writable parent. |
| `HITCH_BACKUP_CUT_ID` | Required | The identifier used to fence and stop the source Stores. |

## Numeric Keyspace backup migrator

The Store image includes `/usr/local/bin/hitch-migrate-backup`. Run it with the
following environment variables and no arguments to translate a stopped `v0.4.0`
format-1 backup cut (`uint32` `keyspace_id`) into a verified `v0.5.0` format-2
backup cut (`string` `Keyspace`, `hitch-logical-shard\x03`) without modifying
the source cut.

| Variable | Required or default | Format and purpose |
| --- | --- | --- |
| `HITCH_MIGRATE_SOURCE_DIR` | Required | Read-only path to a completed `v0.4.0` format-1 backup cut directory (`manifest.json`, `catalog.bin`, and shard images). Verified before any output is emitted. |
| `HITCH_MIGRATE_DEST_DIR` | Required | New or empty target directory under an existing writable parent where format-2 shard images are written and verified before `manifest.json` is published. |
| `HITCH_MIGRATE_KEYSPACE_MAP` | Unset | Comma-separated `<id>=<name>` entries mapping nonzero decimal `uint32` source IDs (`1..4294967295`) to valid target Keyspace names (`^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$`). Duplicate source IDs and target name collisions (including collisions with `decimal` fallback names) are rejected. |
| `HITCH_MIGRATE_UNMAPPED_KEYSPACES` | `reject` | `reject` or `decimal`. Every source `uint32` ID appearing in visible records, settled primary decisions, or source shard boundaries must resolve via `HITCH_MIGRATE_KEYSPACE_MAP` or, when set to `decimal`, map to its canonical decimal ASCII name (`"1"`, `"2"`, `"17"`). |
| `HITCH_MIGRATE_SPLITS` | Unset (derived from translated source boundaries) | Optional comma-separated `<keyspace>:<even-hex-logical-key>` target split positions using the `HITCH_STORE_SPLITS` syntax and ordering rules (up to `32` strictly ascending physical positions above `0\x00`). When unset, `hitch-migrate-backup` sorts and deduplicates translated source shard boundaries strictly above `0\x00` (rejecting if more than `32` remain). |

## Live restore verifier

Run `/usr/local/bin/hitch-verify-restore` from the Store image with no arguments
on the [isolated restore network](operations.md#quiesced-backup-and-restore).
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
| `HITCH_GATEWAY_READINESS_ADDR` | Unset | Optional `host:port` address for the dedicated HTTP `GET /readyz` listener. The Kubernetes reference uses `:8080` and keeps the port outside the client Service. |
| `HITCH_GATEWAY_REQUEST_TIMEOUT` | `10s` | Positive Go duration. It bounds each accepted public operation, including routing and retries. |
| `HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT` | `8` | Canonical integer in `0..8`. Bounds concurrent shard prewrites per two-phase `Apply` (`0` or `1` retains serial prewrites). |
| `HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE` | `true` | Tries the cached primary shard route before refreshing on two-phase commit and coordinator rollback. Set to `false` to refresh first. |
| `HITCH_STORE_SEEDS` | Required | Three comma-separated `id=https://host:port` bootstrap Store origins. Use the same list as the Stores. |
| `HITCH_TLS_CERT_FILE` | Required | Path to the leaf-first PEM certificate chain. |
| `HITCH_TLS_KEY_FILE` | Required | Path to the PEM private key for the certificate. |
| `HITCH_TLS_CA_FILE` | Required | Path to the PEM trust anchors. |
| `HITCH_COORDINATOR_TLS_CERT_FILE` | Required | Path to the Gateway SDK's outbound leaf-first PEM certificate chain. |
| `HITCH_COORDINATOR_TLS_KEY_FILE` | Required | Path to the Gateway SDK's outbound PEM private key. |

Provision a server-auth certificate for the Gateway with the DNS or IP SANs for
its public origins and one `hitch://gateway/<name>` URI SAN. Provision a separate
client-auth certificate with `hitch://coordinator/<name>` for the SDK. Both names
match `HITCH_GATEWAY_ID`. Use `hitch://client/<name>` for public API clients and
`hitch://operator/<name>` for operators.

The [Kubernetes reference](../deploy/kubernetes/README.md) defaults to
Store-only with an independent SDK coordinator identity. The optional
two-Gateway profile mounts the serving and coordinator key pairs and the CA in
one read-only Secret per Gateway. Both profiles require at least three eligible
node hosts for the Store voters and use one PVC and one advertised DNS name per
Store. Use matching images; the tagged v0.2.0 deployment is a separate reference.

## Verification

- `Hitch.Operations.startup_rejects_all_arguments` rejects nonempty argument lists in the modeled environment-only startup.
- `Hitch.Operations.invalid_explicit_value_never_uses_default` rejects an explicit invalid value before applying a default.
- `Hitch.KeyspaceConfig.unsetBootstrapSplitsUseDefault` checks the `default:80` split when no split list is configured.
- `Hitch.KeyspaceConfig.splitListRejectsMalformedBoundaries` covers malformed and out-of-order examples in the physical split list.
- `Hitch.Documentation.Deployment.join_startup_excludes_bootstrap_inputs` requires a joining Store to omit the bootstrap incarnation, split list, and restore settings.
- `Hitch.Documentation.Deployment.restore_startup_requires_seed_bootstrap_inputs` requires bootstrap with a seed, incarnation input, and no source backup cut ID or explicit split list.
- `Hitch.Documentation.Deployment.configured_split_controller_requires_execute_and_both_paths` requires `execute` and two valid supplied paths for the optional controller credentials.

The [Store configuration tests](../store/internal/config/config_test.go) exercise
the Go parsers. Deployment qualification checks certificates, seed connectivity,
startup defaults, and the operation of the backup, migration, and restore
binaries.
