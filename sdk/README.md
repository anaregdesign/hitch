# Hitch Go SDK

The SDK calls the Gateway's public `KVService` over Connect and uses the tagged Protobuf Go module. Configure one or more Gateway HTTPS origins, a client certificate with a `hitch://client/<id>` URI SAN, and the CA roots that issue Gateway certificates. The SDK verifies the Gateway's hostname and its `hitch://gateway/<id>` role. A shared Gateway DNS name needs to appear on every certificate that serves it.

```go
client, err := sdk.NewClient(sdk.Config{
    Origins:     []string{"https://gateway-a.example", "https://gateway-b.example"},
    Certificate: clientCertificate,
    RootCAs:     clusterRoots,
})
if err != nil {
    return err
}
defer client.CloseIdleConnections()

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

Reads can fail over after a transient error. The SDK tries each configured origin at most once and remembers the last origin that served a read. The caller's context bounds the full operation. `AttemptTimeout` also bounds each attempt and defaults to five seconds.

## Apply outcomes

`Apply` uses the preferred origin once. A failed precondition is returned in `ApplyResponse.condition_failed`. Recognize typed RPC errors with `errors.Is` and inspect the original Connect error with `errors.As`. When `errors.Is(err, sdk.ErrUnknownCommit)` is true, the writes may already be durable.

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
