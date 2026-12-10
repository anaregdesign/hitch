# Hitch Gateway (`gateway`)

`github.com/anaregdesign/hitch/gateway` builds `hitch-gateway`, Hitch's optional stateless mTLS Connect proxy for the public [`hitch.kv.v1.KVService`](../pb/README.md) API. It authenticates public client credentials at the edge and executes routed reads, single-shard `1PC` writes, and cross-shard Percolator `2PC` transactions through an embedded [`github.com/anaregdesign/hitch/sdk`](../sdk/README.md) coordinator.

## When to use `Gateway` vs `Direct` Go SDK

| Deployment path | Caller mTLS URI SAN | Network requirement | Trade-offs |
| --- | --- | --- | --- |
| **Direct Go SDK** ([`sdk/`](../sdk/README.md)) | `hitch://coordinator/<id>` | Direct HTTPS reachability to **all** Catalog-advertised Store origins | Lowest latency and highest read throughput (single-hop mTLS to data shard leaders); caller holds coordinator credentials. |
| **Gateway** (`gateway/`) | `hitch://client/<id>` | Reachability only to one or more `hitch-gateway` endpoints | Isolates `hitch://coordinator/<id>` credentials inside Gateway pods, pools HTTP/2 Store connections, and supports any Connect/gRPC language client with one extra proxy hop. |

See [`docs/adopting.md`](../docs/adopting.md) for consistency guarantees, Keyspace namespace rules, and latency/throughput comparisons.

## Request path and coordinator architecture

- **Lean binary-Protobuf read fast-path (`GetRaw` / `BatchGetRaw` / `ScanRaw`):** Binary Protobuf `POST` requests (`application/proto`, `application/connect+proto`, `application/grpc`, `application/grpc+proto`, `application/grpc-web`, `application/grpc-web+proto`) to `KVService/{Get,BatchGet,Scan}` validate request bounds, preserve `ReadView` guards and multi-shard `Scan` continuations, enforce the `4 MiB` public message cap, and forward raw Store payload bytes without re-marshaling inner `Record` slices. Connect JSON and other content types transparently use the typed `KVService` handler. Responses `>= 1 MiB` enable compression automatically alongside pooled Protobuf codecs.
- **Embedded 1PC & 2-RTT `2PC` Coordinator:** `Apply` delegates in-process to `sdk.Client`, routing single-shard operations via `attempt_id`-keyed `1PC` and multi-shard operations via concurrent Primary + Secondary `Prewrite` (`HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT=8`) and cached primary finish routing (`HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE=true`).
- **Dual mTLS credential separation & live rotation:** The public listener presents `hitch://gateway/<id>` (`HITCH_TLS_CERT_FILE` / `HITCH_TLS_KEY_FILE`) and accepts `hitch://client/<id>` for `KVService` plus `hitch://operator/<id>` for `GET /metrics` and `CredentialAdminService.RotateCredentials`. Outbound Store calls use a separate `hitch://coordinator/<id>` key pair (`HITCH_COORDINATOR_TLS_CERT_FILE` / `HITCH_COORDINATOR_TLS_KEY_FILE`) matching `HITCH_GATEWAY_ID`.
- **Dedicated `/readyz` probe:** When `HITCH_GATEWAY_READINESS_ADDR` is set (for example `:8080` in Kubernetes), a separate HTTP listener serves `GET /readyz`, returning `200` once the mTLS listener is bound and the background 2-second authenticated `Catalog` probe succeeds, or `503` otherwise without generating extra `Catalog` traffic per kubelet poll.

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
