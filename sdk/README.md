# Hitch Go SDK

The SDK (`github.com/anaregdesign/hitch/sdk`) connects directly to a Hitch cluster over Connect and uses the tagged Protobuf Go module ([`github.com/anaregdesign/hitch/pb`](../pb/README.md)). For Hitch `v0.4.0`, install `sdk@v0.3.0` (which requires `pb@v0.5.0`):

```sh
go get github.com/anaregdesign/hitch/sdk@v0.3.0
```

Configure the three catalog voter Store IDs and HTTPS origins, a certificate with a `hitch://coordinator/<id>` URI SAN, and the cluster CA roots. The SDK discovers shard replicas through the catalog. Make the advertised Store origins reachable from the SDK process. Each connection verifies the Store hostname and its exact `hitch://store/<id>` identity.

```go
client, err := sdk.NewClient(sdk.Config{
    SeedStores: []sdk.SeedStore{
        {StoreID: 1, Origin: "https://store-1.example:8443"},
        {StoreID: 2, Origin: "https://store-2.example:8443"},
        {StoreID: 3, Origin: "https://store-3.example:8443"},
    },
    Credentials: sdk.Credentials{Certificate: coordinatorCertificate, RootCAs: clusterRoots},
})
if err != nil {
    return err
}
defer client.Close()

space, err := client.Keyspace(42)
if err != nil {
    return err
}
record, err := space.Get(ctx, &kv.GetRequest{Key: []byte("jobs/7")})
if err != nil {
    return err
}
if record.Record != nil {
    fmt.Println(string(record.Record.Value))
}
```

Import `github.com/anaregdesign/hitch/sdk` as `sdk` and `github.com/anaregdesign/hitch/pb/hitch/kv/v1` as `kv`. Load the client certificate and key with `tls.LoadX509KeyPair`. Populate the trusted root pool from the deployment's CA bundle.

The Keyspace handle supplies the ID without changing the request. A request can also carry the same ID explicitly. Reuse the original logical range and each returned scan continuation when scanning. An empty page can continue into a different shard. Use a returned read view to require the same observed state in a follow-up read within the same Keyspace and shard. See the [Hitch glossary](../docs/glossary.md#reads).

Share one client across concurrent calls. The SDK caches routes, tries eligible replicas, and refreshes routes after placement changes. The earlier of the caller's deadline and `OperationTimeout` bounds the full operation. The default operation timeout is ten seconds. Call `Ping(ctx)` to check catalog connectivity and `UpdateCredentials` to replace the certificate and roots while keeping the same coordinator identity.

Applications that use the optional [Gateway](../gateway/README.md) can connect with the generated `kvv1connect.KVServiceClient` and a `hitch://client/<id>` credential.

Read the [adopter contract](../docs/adopting.md) for credential scope, read
consistency, practical limits, and reservation and queue examples. Keyspaces
are namespaces, not authorization boundaries.

## Apply outcomes

`Apply` routes one logical operation and selects 1PC or 2PC. The SDK retries eligible phases using their original transaction identity and checks the primary when a reply is lost. A failed precondition is returned in `ApplyResponse.condition_failed`. Recognize typed RPC errors with `errors.Is` and inspect the original Connect error with `errors.As`. When `errors.Is(err, sdk.ErrUnknownCommit)` is true, the writes may already be durable.

An application can add a unique receipt to the same Apply as the business writes. Use an absence check on the receipt key and put an operation-specific value under that key in the mutation batch.

```go
receiptKey := []byte("receipts/order-123")
receiptValue := []byte("operation/order-123/v1")
request := &kv.ApplyRequest{
    Checks: []*kv.Check{{
        Key:       receiptKey,
        Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
    }},
    Mutations: []*kv.Mutation{
        {Key: []byte("orders/123"), Operation: &kv.Mutation_PutValue{PutValue: []byte("created")}},
        {Key: receiptKey, Operation: &kv.Mutation_PutValue{PutValue: receiptValue}},
    },
}
```

After an unknown outcome, read the receipt using the same Keyspace. A matching receipt proves that the operation committed. An absent receipt can mean the attempt is still in flight. Retaining both the receipt and its absence condition protects a deliberate resubmission of the original request.

## Single-shard and bulk batch helpers

When an application wants multi-key `1PC` writes without triggering cross-shard `2PC`:

- `space.ApplySingleShard(ctx, request)` executes a conditional mutation batch (`1..128` checks and mutations) atomically on one shard via `1PC`, returning `sdk.ErrCrossShard` (`FailedPrecondition`) if the keys span more than one current shard.
- `space.RetryCAS(ctx, opts, build)` runs an opt-in optimistic compare-and-swap loop with bounded attempts and jittered exponential backoff while keeping `Apply` and `ApplySingleShard` single-attempt. Returning `(nil, nil)` from `build` stops cleanly without submitting a write; exhausting `MaxAttempts` returns the last `ConditionFailed` response with `sdk.ErrCASMaxAttemptsExceeded`.
- `space.ApplyMutations(ctx, mutations)` validates unconditional mutations (`sdk.PutMutation` / `sdk.DeleteMutation`) up front, partitions them by current `ShardRoute` into bounded (`<= 128` operations and `<= 4 MiB`) single-shard `1PC` batches (re-partitioning automatically if a shard splits before commit), executes them concurrently across shards without invoking `2PC`, and returns per-batch `MutationBatchResult` entries alongside any combined error.

