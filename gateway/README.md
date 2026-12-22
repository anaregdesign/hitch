# Hitch Gateway

`hitch-gateway` serves the public KV and Messaging APIs over mTLS. A Go application imports only [Hitch SDK](../sdk/README.md). Use Direct when trusted applications can reach every advertised Store, or Gateway when applications should only reach an HTTPS endpoint. Both constructors return `*sdk.Client`.

```go
client, err := sdk.NewGatewayClient(sdk.GatewayConfig{
    Endpoint: "https://gateway.example.com:8443",
    Credentials: sdk.Credentials{Certificate: clientCert, RootCAs: roots},
})
if err != nil { return err }
defer client.Close()
space, err := client.Keyspace("users")
if err != nil { return err }
_, err = space.Get(ctx, &sdk.GetRequest{Key: []byte("user:123")})
return err
```

Supply equivalent replicas in `AdditionalEndpoints` or put them behind a TCP load balancer that passes TLS through. Include the public DNS name in every Gateway server certificate. Direct uses a coordinator client certificate, `sdk.NewDirectClient` and `sdk.DirectConfig{SeedStores: seeds, Credentials: coordinatorCredentials}` with the same application code after construction.

## Security and routing

| RPC or endpoint | Verified inbound identity | Store identity |
| --- | --- | --- |
| `KVService`, `MessagingService`, `SubscriptionSetService`, `AssignmentService` | `hitch://client/alice` | `hitch://coordinator/alice` |
| `MessagingAdminService` | `hitch://operator/ops` | `hitch://operator/ops` |
| `GET /metrics`, `CredentialAdminService.RotateCredentials` | Authenticated operator | Handled locally |

Each client or Messaging administrator needs a configured identity and explicit Keyspace grants. Use distinct key pairs for the public and Store legs. The operator role is privileged, including local administration. Issue it only to trusted administrators. A verified URI SAN selects an embedded Direct client or Messaging administrator. HTTP headers, request IDs and message fields cannot select a different identity. Store enforces its own [Keyspace, Topic and Group policy](../store/README.md#mtls-identities-and-operator-endpoints). A coordinator ID identifies one logical principal throughout the cluster. Use the same ID for Direct and Gateway access only when both represent that principal.

The Direct backend handles routing, 1PC and 2PC. Binary Protobuf POSTs to `Get`, `BatchGet` and `Scan` use raw response bytes, avoiding a second serialization of each record. Typed operations include `Apply`, Snapshot reads and ACK with effects. Publication participates in the Store transaction. A Gateway forwards a subscription one delivery at a time, bounds active streams at 256 per subscription service, and limits each downstream write to five seconds. Store holds offsets, leases, delivery tokens and effects. A disconnected consumer can reconnect through another replica and receive unacknowledged messages again.

### Multiplexed subscriptions

For [SubscribeMany](https://github.com/anaregdesign/hitch/issues/199), allow
bidirectional gRPC over HTTP/2 on `/hitch.messaging.v1.SubscriptionSetService/SubscribeMany`.
Disable proxy buffering. Keep the transport open while idle. The Gateway
authenticates the client once per stream. The SDK checks every member's
Keyspace grant against that principal and delegates to the same Direct client.
The Gateway applies the credential lifetime and rotation rules for subscriptions
instead of the unary request timeout. Each successful data frame must return
flow credit. ACK and NACK remain separate, assignment-specific operations.

## Stateless recovery

```mermaid
sequenceDiagram
    participant A as SDK
    participant G1 as Gateway 1
    participant G2 as Gateway 2
    participant S as Store cluster
    A->>G1: PrepareApply under client/alice
    G1->>S: Prepare as coordinator/alice
    G1-->>A: Authenticated Operation ID
    A->>G1: Apply prepared request
    G1->>S: Commit under coordinator/alice
    S-->>G1: Durable result
    G1--xA: Response lost
    A->>G2: LookupApply with the same prepared request
    G2->>S: Verify token and query as coordinator/alice
    S-->>G2: Stored outcome
    G2-->>A: Return outcome
```

Prepared IDs include coordinator-selected timestamps. The Gateway authenticates these IDs and Snapshot handles with separate purpose labels and the caller's coordinator ID. Replicas share one signing secret. The Store checks durable ownership and lease expiry. Keep a prepared request until its outcome is known. After `sdk.ErrUnknownCommit`, call `LookupApply` with that request. Issuing a fresh ID can duplicate a committed write. See the [RPC contract](../docs/rpc-contract.md).

## Configuration

The binary reads environment variables and rejects CLI flags.

| Variable | Default | Purpose |
| --- | --- | --- |
| `HITCH_GATEWAY_ID` | Required | Server URI SAN suffix in `hitch://gateway/<id>`. Use a distinct ID per instance for targeted TLS rotation. |
| `HITCH_STORE_SEEDS` | Required | Three comma-separated `id=https://host:port` Catalog voters. |
| `HITCH_TLS_CERT_FILE`, `HITCH_TLS_KEY_FILE`, `HITCH_TLS_CA_FILE` | Required | Gateway server key pair and CA bundle used to validate both mTLS legs. |
| `HITCH_GATEWAY_PRINCIPALS` | Required | JSON array of grants. Include at least one client. |
| `HITCH_GATEWAY_SIGNING_KEY_FILE` | Required | File containing exactly 32 random bytes shared only among Gateway replicas for this cluster. |
| `HITCH_GATEWAY_LISTEN_ADDR` | `:8443` | Public mTLS listener. |
| `HITCH_GATEWAY_HEALTH_ADDR` | Unset | Optional private HTTP listener for `/livez` and `/readyz`. [Migration from the previous address](../docs/operations.md#gateway-readiness). |
| `HITCH_GATEWAY_REQUEST_TIMEOUT` | `10s` | Unary request deadline. Streaming subscriptions use caller cancellation and per-write deadlines. |
| `HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT` | `8` | Concurrent secondary 2PC prewrites. Values 0 and 1 serialize this work. |
| `HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE` | `true` | Attempt the cached primary route before refreshing during commit or rollback. |

Configure both replicas with the same grants. Each replica may use different leaf certificates for the same principals.

```sh
export HITCH_GATEWAY_PRINCIPALS='[
  {"role":"client","id":"alice","keyspaces":["users"],"cert_file":"/tls/alice-coordinator.crt","key_file":"/tls/alice-coordinator.key"},
  {"role":"operator","id":"ops","keyspaces":["users"],"cert_file":"/tls/ops.crt","key_file":"/tls/ops.key"}
]'
export HITCH_GATEWAY_SIGNING_KEY_FILE=/secrets/gateway-signing.key
```

Provision the secret once from a cryptographically secure random source. Keep it separate from TLS material. It is loaded at startup. Replacing it invalidates outstanding tokens, including IDs needed for recovery. Never generate a new one as part of replica replacement or TLS rotation.

For live TLS rotation, stage the server chain, every outbound chain and the CA bundle together. The generation digest covers that order, sorting outbound chains by inbound role then ID and using the canonical sorted trust anchors. New work picks up the validated generation atomically. An in-flight unary handler retains its Direct client until completion. Subscriptions drain during rotation or shutdown and reconnect under current trust. A stream cannot outlive its client certificate chain. Keep grants synchronized when deploying configuration changes. See the [rotation procedure](../docs/operations.md) and [digest encoding](../docs/rpc-contract.md).

## Readiness

The public listener binds only after authenticated Catalog discovery.
The [private listener](../docs/design/health.md) accepts unauthenticated GET
and HEAD. While the process is serving probes, `/livez` returns 204.
During startup or drain `/readyz` returns 503. Otherwise it checks the
Catalog over mTLS, returning 204 on success and 503 on failure. Concurrent
probes share one check with a two-second deadline. Results are reused for
less than a second. Configure a probe timeout above two seconds. An idle
Gateway performs no periodic readiness RPCs.

## Build and test

From the repository root, use the [Compose](../deploy/compose/README.md) or [Kubernetes](../deploy/kubernetes/README.md) fixtures to exercise multiple Gateways.

```sh
go vet ./gateway/...
go test -race ./gateway/...
go build -o /tmp/hitch-gateway ./gateway/cmd/gateway
docker build -f gateway/Dockerfile -t hitch-gateway:dev .
```

## Verification

- `Hitch.Documentation.Client.gateway_forward_binds_both_credential_roles` Requires a grant and a separate coordinator role bound to the verified client ID.
- `Hitch.Documentation.Client.gateway_cannot_reuse_the_inbound_credential_for_stores` Excludes use of an inbound client identity as the Store coordinator identity.
- `Hitch.Documentation.Client.raw_handler_requires_binary_protobuf_post_and_read` Restricts raw dispatch to a binary Protobuf POST for a read operation.
- `Hitch.Documentation.Client.gateway_apply_always_uses_typed_handler` Keeps Apply on the typed path regardless of media type.
- `Hitch.KV.sdk_gateway_share_kv_semantics` Gives authorized Gateway Apply the same modeled coordinator behavior as the Direct SDK.
- `Hitch.Operations.gateway_needs_listener_and_probe` Requires a public listener and a successful latest probe for readiness.
- `Hitch.Operations.installed_rotation_is_atomic_for_new_work` Models atomic activation of the credential set for new work.

Gateway and SDK tests exercise actual mTLS handshakes, HTTP content-type
parsing, payload forwarding and compression, concurrent prewrites, and
readiness timing.
