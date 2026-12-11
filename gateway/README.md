# Hitch Gateway (`gateway`)

`github.com/anaregdesign/hitch/gateway` builds `hitch-gateway`, Hitch's optional stateless mTLS Connect proxy for the public [`hitch.kv.v1.KVService`](../pb/README.md) API. It authenticates public client credentials at the edge and executes routed reads, single-shard `1PC` writes, and cross-shard Percolator `2PC` transactions through an embedded [`github.com/anaregdesign/hitch/sdk`](../sdk/README.md) coordinator.

## When to use `Gateway` vs `Direct` Go SDK

| Deployment path | Caller mTLS URI SAN | Network requirement | Trade-offs |
| --- | --- | --- | --- |
| **Direct Go SDK** ([`sdk/`](../sdk/README.md)) | `hitch://coordinator/<id>` | Direct HTTPS reachability to **all** Catalog-advertised Store origins | The caller holds coordinator credentials and connects directly to data shard leaders. |
| **Gateway** (`gateway/`) | `hitch://client/<id>` | Reachability only to one or more `hitch-gateway` endpoints | Isolates `hitch://coordinator/<id>` credentials inside Gateway pods, pools HTTP/2 Store connections, and supports any Connect/gRPC language client with one extra proxy hop. |

See the [adopter contract](../docs/adopting.md) for consistency guarantees and
Keyspace namespace rules. Performance comparisons are indexed with their
fixtures and revisions in the [benchmark records](https://github.com/anaregdesign/hitch/issues/95).

## Request path and coordinator architecture

### Inbound and outbound credentials

The public listener presents `hitch://gateway/<id>` from
`HITCH_TLS_CERT_FILE` and `HITCH_TLS_KEY_FILE`. It accepts the
`hitch://client/<id>` role for `KVService` and the
`hitch://operator/<id>` role for `GET /metrics` and
`CredentialAdminService.RotateCredentials`. Outbound Store calls use a
separate `hitch://coordinator/<id>` key pair from
`HITCH_COORDINATOR_TLS_CERT_FILE` and `HITCH_COORDINATOR_TLS_KEY_FILE`.
Both Gateway identities match `HITCH_GATEWAY_ID`.

### Read and write dispatch

Binary Protobuf `POST` requests to `KVService/{Get,BatchGet,Scan}` use
`GetRaw`, `BatchGetRaw` or `ScanRaw`. The handler accepts
`application/proto`, `application/connect+proto`, `application/grpc`,
`application/grpc+proto`, `application/grpc-web` and
`application/grpc-web+proto`. The raw read path validates request bounds,
enforces the `4 MiB` message cap, preserves read views and Scan continuations,
and forwards Store payload bytes without re-marshaling inner `Record`
slices. Connect JSON and other content types use the typed handler.
The Gateway uses pooled Protobuf codecs and enables compression for eligible
responses of `1 MiB` or more.

`Apply` uses the typed handler and delegates in-process to `sdk.Client`.
Single-shard operations use `attempt_id`-keyed 1PC. Multi-shard operations
use concurrent primary and secondary prewrites with the default concurrency
limit of eight and cached primary finish routing. See the
[Apply RPC contract](../docs/rpc-contract.md#conditional-apply).

### Readiness

Set `HITCH_GATEWAY_READINESS_ADDR` to enable a separate HTTP
`GET /readyz` listener. The probe returns `200` when the public mTLS
listener is bound and the latest background authenticated Catalog probe
succeeded, or `503` otherwise. The background probe runs every two seconds.
Kubelet reads the cached result without triggering a Catalog RPC.

## Configuration (`HITCH_GATEWAY_*`)

`hitch-gateway` accepts configuration only from environment variables and rejects CLI flags:

| Variable | Default | Description |
| --- | --- | --- |
| `HITCH_GATEWAY_ID` | Required | Instance identifier (`1..128` ASCII alphanumerics, `.`, `_`, `-`). Must match both `hitch://gateway/<id>` and `hitch://coordinator/<id>` URI SANs. |
| `HITCH_STORE_SEEDS` | Required | Three comma-separated `id=https://host:port` `Catalog` voter Store origins. |
| `HITCH_GATEWAY_LISTEN_ADDR` | `:8443` | Public mTLS Connect listen address (bound after initial `Catalog` discovery). |
| `HITCH_GATEWAY_READINESS_ADDR` | Unset | Optional `host:port` for the dedicated HTTP `GET /readyz` probe. Keep internal to the cluster/pod network. |
| `HITCH_GATEWAY_REQUEST_TIMEOUT` | `10s` | Per-request operation deadline passed to the embedded `sdk.Client`. |
| `HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT` | `8` | Maximum concurrent shard prewrites per cross-shard `2PC` `Apply` (`0..8`). |
| `HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE` | `true` | Uses cached primary shard route before refreshing on `2PC` commit/rollback. |
| `HITCH_TLS_CERT_FILE`, `HITCH_TLS_KEY_FILE`, `HITCH_TLS_CA_FILE` | Required | Inbound Gateway server certificate (`hitch://gateway/<id>`) and cluster CA roots. |
| `HITCH_COORDINATOR_TLS_CERT_FILE`, `HITCH_COORDINATOR_TLS_KEY_FILE` | Required | Outbound coordinator client certificate (`hitch://coordinator/<id>`). |

Full configuration details and Prometheus series (`hitch_gateway_*`) are documented in [`docs/configuration.md`](../docs/configuration.md#gateway) and [`docs/operations.md`](../docs/operations.md#gateway-readiness).

## Build and test

`gateway/go.mod` pairs with the co-located `../sdk` checkout via `replace github.com/anaregdesign/hitch/sdk => ../sdk` so every Gateway binary embeds the exact matching SDK source revision.

Run standalone checks from the repository root:

```sh
GOWORK=off go -C gateway mod tidy -diff
GOWORK=off go -C gateway vet ./...
GOWORK=off go -C gateway build ./cmd/gateway
GOWORK=off go -C gateway test -race ./...
```

Build the container image from the **repository root** (so both `gateway/` and `sdk/` are in the build context):

```sh
docker build -f gateway/Dockerfile -t hitch-gateway:dev .
```

## Verification

- `Hitch.Documentation.Client.gateway_forward_binds_both_credential_roles` Requires public client authentication and a separate coordinator role bound to the Gateway ID.
- `Hitch.Documentation.Client.gateway_cannot_reuse_the_inbound_credential_for_stores` Excludes use of an inbound client identity as the Store coordinator identity.
- `Hitch.Documentation.Client.raw_handler_requires_binary_protobuf_post_and_read` Restricts raw dispatch to a binary Protobuf POST for a read operation.
- `Hitch.Documentation.Client.gateway_apply_always_uses_typed_handler` Keeps Apply on the typed path regardless of media type.
- `Hitch.KV.sdk_gateway_share_kv_semantics` Gives authorized Gateway Apply the same modeled coordinator behavior as the Direct SDK.
- `Hitch.Operations.gateway_needs_listener_and_probe` Requires a public listener and a successful latest probe for readiness.
- `Hitch.Operations.installed_rotation_is_atomic_for_new_work` Models atomic activation of the credential set for new work.

Gateway and SDK tests exercise actual mTLS handshakes, HTTP content-type
parsing, payload forwarding and compression, concurrent prewrites, and
readiness timing.
