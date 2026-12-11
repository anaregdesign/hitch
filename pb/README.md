# Hitch Protobuf Contracts (`pb`)

`github.com/anaregdesign/hitch/pb` defines Hitch's wire-level Protocol Buffers schemas and generated Go + [Connect](https://connectrpc.com/) bindings. Both the public client surface and internal cluster protocols are versioned in this standalone Go module so `sdk`, `gateway`, and `store` share exact, checksummed message definitions without circular dependencies.

Hitch `v0.5.0` uses Protobuf module `v0.6.0`.

## Schema packages

All `.proto` sources live under [`proto/hitch/`](proto/hitch/) and generate source-relative `.pb.go` and `*connect/*.connect.go` packages under [`hitch/`](hitch/).

| Protobuf package | Source files | Generated Go packages | Scope & services |
| --- | --- | --- | --- |
| `hitch.kv.v1` | [`proto/hitch/kv/v1/kv.proto`](proto/hitch/kv/v1/kv.proto) | `pb/hitch/kv/v1`<br>`pb/hitch/kv/v1/kvv1connect` | Public ordered key-value API (`KVService`: `Get`, `BatchGet`, `Scan`, `Apply`), `Record`, `KeyRange`, `Check` (`EXISTENCE_ABSENT`, `EXISTENCE_PRESENT`, `revision`), `Mutation` (`put_value`, `delete_key`), `ConditionFailed`, and typed Connect `ErrorDetail` / `ErrorReason` payloads (`4 MiB` message cap). |
| `hitch.cluster.v1` | [`placement.proto`](proto/hitch/cluster/v1/placement.proto)<br>[`routing.proto`](proto/hitch/cluster/v1/routing.proto)<br>[`store.proto`](proto/hitch/cluster/v1/store.proto)<br>[`transaction.proto`](proto/hitch/cluster/v1/transaction.proto)<br>[`raft.proto`](proto/hitch/cluster/v1/raft.proto) | `pb/hitch/cluster/v1`<br>`pb/hitch/cluster/v1/clusterv1connect` | Internal cluster and operator topology contracts:<br>• `PlacementService` (`LookupShard`, contiguous `AllocateTimestamp` with `count` / `min_after_ts`, `ReconcileStore`)<br>• `TopologyAdminService` (`SubmitTopologyChange`, `GetTopologyChange` for `RegisterStore`, `SplitShard`, `MoveReplica`)<br>• `StoreKVService` (shard-targeted `Get`, `BatchGet`, `Scan`, and `attempt_id`-keyed 1PC `Apply`)<br>• `TransactionService` (Percolator 2PC `Prewrite`, `FinishPrimary`, `GetPrimaryStatus`, `ResolveLocks`)<br>• `RaftTransportService` (`SendMessages`, chunked `InstallSnapshot`) |
| `hitch.admin.v1` | [`proto/hitch/admin/v1/credentials.proto`](proto/hitch/admin/v1/credentials.proto) | `pb/hitch/admin/v1`<br>`pb/hitch/admin/v1/adminv1connect` | Live mTLS leaf and CA trust-bundle rotation on a target Store or Gateway (`CredentialAdminService.RotateCredentials`). |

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

- Submodule tags use the `pb/v0.MINOR.PATCH` prefix (for example `pb/v0.6.0`) on `main`.
- While Hitch is pre-`1.0`, wire definitions and persisted formats can evolve across `v0` minor releases. Never move or delete an already published `pb/v0.x.y` tag; once pushed, `proxy.golang.org` and `sum.golang.org` record its immutable checksums.
- Cut and verify a new `pb/v0.x.y` tag on `main` **before** updating `store/go.mod`, `gateway/go.mod`, and `sdk/go.mod` to require it, so every module builds cleanly with `GOWORK=off` and no `replace` directives for `pb`.

## Verification

- `Hitch.Qualification.protobufFieldsAreConsecutive` Establishes the field numbering rule in the schema model.
- `Hitch.Qualification.dependenciesAreAcyclic` Establishes the modeled dependency order from the consuming modules to Protobuf.
- `Hitch.KV.oversized_apply_rejected_at_both_entry_points` Applies the same modeled public message cap to Direct and Gateway Apply.

Buf and the Go checks verify the actual schema files and generated bindings.
Release qualification verifies the published module version and checksums.
