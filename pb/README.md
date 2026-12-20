# Hitch Protobuf Contracts (`pb`)

`github.com/anaregdesign/hitch/pb` defines Hitch's wire-level Protocol Buffers schemas and generated Go + [Connect](https://connectrpc.com/) bindings. Both the public client surface and internal cluster protocols are versioned in this standalone Go module so `sdk`, `gateway`, and `store` share exact, checksummed message definitions without circular dependencies.

Public clients need only the KV, Messaging and shared public value schemas. Group administration additionally requires the admin Messaging schema. No Store RPC binding is needed.

## Schema packages

All `.proto` sources live under [`proto/hitch/`](proto/hitch/) and generate source-relative `.pb.go` and `*connect/*.connect.go` packages under [`hitch/`](hitch/).

| Protobuf package | Source files | Generated Go packages | Scope & services |
| --- | --- | --- | --- |
| `hitch.kv.v1` | [`proto/hitch/kv/v1/kv.proto`](proto/hitch/kv/v1/kv.proto) | `pb/hitch/kv/v1`<br>`pb/hitch/kv/v1/kvv1connect` | Public ordered key-value API (`KVService` for reads, Apply, strict 1PC, preparation, lookup, snapshots and Ping), `Record`, `KeyRange`, `Check` (`EXISTENCE_ABSENT`, `EXISTENCE_PRESENT`, `revision`), `Mutation` (`put_value`, `delete_key`), `ConditionFailed`, and typed Connect `ErrorDetail` / `ErrorReason` payloads (`4 MiB` message cap). |
| `hitch.messaging.v1` | [messaging.proto](proto/hitch/messaging/v1/messaging.proto) | `pb/hitch/messaging/v1` | Public streaming Subscribe, Ack, Nack and Inspect using shared [public values](proto/hitch/cluster/v1/messaging_public.proto). |
| `hitch.cluster.v1` | [`messaging.proto`](proto/hitch/cluster/v1/messaging.proto)<br>[`backup.proto`](proto/hitch/cluster/v1/backup.proto)<br>[`placement.proto`](proto/hitch/cluster/v1/placement.proto)<br>[`routing.proto`](proto/hitch/cluster/v1/routing.proto)<br>[`store.proto`](proto/hitch/cluster/v1/store.proto)<br>[`transaction.proto`](proto/hitch/cluster/v1/transaction.proto)<br>[`raft.proto`](proto/hitch/cluster/v1/raft.proto) | `pb/hitch/cluster/v1`<br>`pb/hitch/cluster/v1/clusterv1connect` | Internal cluster, online backup, protocol-gating, and operator topology contracts:<br>• `MessagingService` (Subscribe, Ack, Inspect, Control, Nack, Relay and VerifySource)<br>• `PlacementService` (`LookupShard` with `active_protocol_version`, contiguous `AllocateTimestamp` with `count` / `min_after_ts`, `ReconcileStore` with `StoreCapabilities`, `active_protocol_version`, and `min_active_backup_ts`)<br>• `TopologyAdminService` (`SubmitTopologyChange` and `GetTopologyChange` for `RegisterStore`, `SplitShard`, `MoveReplica`, and `MergeShard`, plus `GetClusterProtocol` and `UpgradeClusterProtocol`)<br>• `BackupAdminService` (`BeginOnlineBackup`, `RenewOnlineBackup`, `ReleaseOnlineBackup`, `GetOnlineBackup`) and `StoreBackupService` (`ExportBackupRange`)<br>• `StoreKVService` (shard-targeted `Get`, `BatchGet`, `Scan`, and `attempt_id`-keyed 1PC `Apply`) and `StoreMergeService` (`ExportMergeSource`)<br>• `TransactionService` (Percolator 2PC `Prewrite`, `FinishPrimary`, `GetPrimaryStatus`, batch `GetTerminalPrimaryStatus`, and batch `ResolveLocks` with optional `pushed_primary_status`)<br>• `RaftTransportService` (`SendMessages`, `QuerySnapshotProgress`, and chunked `InstallSnapshot`) |
| `hitch.admin.v1` | [`proto/hitch/admin/v1/credentials.proto`](proto/hitch/admin/v1/credentials.proto)<br>[messaging.proto](proto/hitch/admin/v1/messaging.proto) | `pb/hitch/admin/v1`<br>`pb/hitch/admin/v1/adminv1connect` | Operator-only MessagingAdminService for Group control. Live mTLS leaf and CA trust-bundle rotation on a target Store or Gateway (`CredentialAdminService.RotateCredentials`). |

See [`docs/rpc-contract.md`](../docs/rpc-contract.md) for behavioral invariants, authorization roles, limits, and retry semantics, and [`docs/glossary.md`](../docs/glossary.md) for canonical terminology.

## Verification and code generation

`pb` has no local `replace` directives and builds standalone with `GOWORK=off` and Go `1.26.11`.

### Verify the Go module

From the repository root:

```sh
GOWORK=off go -C pb mod tidy -diff
GOWORK=off go -C pb test -race ./...
GOWORK=off go -C pb vet ./...
GOWORK=off go -C pb build ./...
```

### Regenerate bindings

With [Buf](https://buf.build/) (`v1.72.0` in CI) installed, lint,
format-check, and regenerate bindings from `pb/`:

```sh
cd pb
buf lint
buf format --diff --exit-code
buf generate
```

`buf.gen.yaml` invokes the module-pinned `protoc-gen-go` and `protoc-gen-connect-go` plugins via `go run -mod=readonly` so generated output stays deterministic across environments. CI verifies that freshly generated bindings match checked-in `pb/hitch/` files byte-for-byte.

## Versioning and pre-`1.0` tagging rules

- Submodule tags use the `pb/v0.MINOR.PATCH` prefix (for example `pb/v0.13.0`) on `main`.
- While Hitch is pre-`1.0`, wire definitions and persisted formats can evolve across `v0` minor releases. Never move or delete an already published `pb/v0.x.y` tag; once pushed, `proxy.golang.org` and `sum.golang.org` record its immutable checksums.
- Cut and verify a new `pb/v0.x.y` tag on `main` **before** updating `store/go.mod`, `gateway/go.mod`, and `sdk/go.mod` to require it, so every module builds cleanly with `GOWORK=off` and no `replace` directives for `pb`.

## Verification

- `Hitch.Qualification.protobufFieldsAreConsecutive` Establishes the field numbering rule in the schema model.
- `Hitch.Qualification.dependenciesAreAcyclic` Establishes the modeled dependency order from the consuming modules to Protobuf.
- `Hitch.KV.oversized_apply_rejected_at_both_entry_points` Applies the same modeled public message cap to Direct and Gateway Apply.
- `Hitch.Operations.OnlineBackup.dynamic_split_merge_assembly_exact_ordered_rows` Establishes online backup range coverage across concurrent shard splits and merges.
- `Hitch.Operations.Upgrade.advance_protocol_requires_every_registered_voter` Establishes quorum-gated cluster protocol version activation across registered Stores.
- `Hitch.Storage.chunkResumeMatchesUninterruptedTransfer` Establishes chunked checkpoint resume equivalence with uninterrupted transfers.
- `Hitch.Topology.publish_merge_preserves_owner_count` Establishes single-owner range partition preservation across adjacent shard merges.
- `Hitch.KV.pushed_primary_resolution_matches_pull_and_preserves_immutability` Establishes equivalence between pushed terminal primary status and pull-based secondary lock resolution.

Buf and the Go checks verify the actual schema files and generated bindings.
Release qualification verifies the published module version and checksums.
