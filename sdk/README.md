# Hitch Go SDK

## Connect directly

The SDK (`github.com/anaregdesign/hitch/sdk`) connects directly to a Hitch
cluster over Connect. Use `sdk@v0.13.0` with Hitch `v0.16.0` and the tagged
[Protobuf module](../pb/README.md) `pb@v0.13.0`.

```sh
go get github.com/anaregdesign/hitch/sdk@v0.13.0
```

The unused `Config.CachedPrimaryFinishRoute` field has been removed.
Omit it from struct literals. Cached routing is on by default. Set
`DisableCachedPrimaryFinishRoute: true` to force a fresh Catalog lookup.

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

space, err := client.Keyspace("orders") // or sdk.DefaultKeyspace ("default")
if err != nil {
    return err
}
record, err := space.Get(ctx, &sdk.GetRequest{Key: []byte("jobs/7")})
if err != nil {
    return err
}
if record.Record != nil {
    fmt.Println(string(record.Record.Value))
}
```

Import `github.com/anaregdesign/hitch/sdk`. KV messages, enums and oneof
wrappers keep their generated names. Cluster types and constants gain the
`Cluster` prefix, so `sdk.ClusterEventKind` selects a subscription filter
and `sdk.EventKind` still identifies telemetry events. Existing code using
generated types works unchanged. The aliases preserve type identity and
add no conversion, copy or allocation. After migrating imports, run
`go mod tidy` to record `pb` as indirect if nothing else imports it.

Load the client certificate and key with `tls.LoadX509KeyPair`. Populate the trusted root pool from the deployment's CA bundle.

Applications that use the optional [Gateway](../gateway/README.md) can connect with the generated `kvv1connect.KVServiceClient` and a `hitch://client/<id>` credential.

### Client lifetime and deadlines

Share one client across concurrent calls. The SDK caches routes, tries
eligible replicas, and refreshes routes after placement changes. The
earlier of the caller's deadline and `OperationTimeout` bounds the full
operation. The default operation timeout is ten seconds. Call `Ping(ctx)`
to check Catalog connectivity and `UpdateCredentials` to replace the
certificate and roots while keeping the same coordinator identity.

## Keyspace handles and reads

`sdk.ValidKeyspace(name)` validates the [Keyspace name grammar](../docs/specification.md#keyspaces).
`space.Name()` returns the handle's name, or `""` on a `nil` receiver. A
Keyspace handle supplies the selector while leaving the caller's request
struct intact. A request may supply the same selector explicitly. The
handle rejects a different selector.

Reuse the original logical range and each returned continuation when
scanning. An empty page can continue into a different shard. A returned read
view guards the observed state of a follow-up read in the same Keyspace and
shard. See the [read glossary](../docs/glossary.md#reads) and the
[adopter contract](../docs/adopting.md) for read scope, practical limits and
application authorization.

## Apply outcomes

`Apply` routes one logical operation and selects 1PC or 2PC. The SDK retries eligible phases using their original transaction identity and checks the primary when a reply is lost. A failed precondition is returned in `ApplyResponse.condition_failed`. Recognize typed RPC errors with `errors.Is` and inspect the original Connect error with `errors.As`. When `errors.Is(err, sdk.ErrUnknownCommit)` is true, the writes may already be durable.

An application can add a unique receipt to the same Apply as the business writes. Use an absence check on the receipt key and put an operation-specific value under that key in the mutation batch.

```go
receiptKey := []byte("receipts/order-123")
receiptValue := []byte("operation/order-123/v1")
request := &sdk.ApplyRequest{
    Checks: []*sdk.Check{{
        Key:       receiptKey,
        Condition: &sdk.Check_Existence{Existence: sdk.Existence_EXISTENCE_ABSENT},
    }},
    Mutations: []*sdk.Mutation{
        {Key: []byte("orders/123"), Operation: &sdk.Mutation_PutValue{PutValue: []byte("created")}},
        {Key: receiptKey, Operation: &sdk.Mutation_PutValue{PutValue: receiptValue}},
    },
}
```

After an unknown outcome, read the receipt using the same Keyspace. A matching receipt proves that the operation committed. An absent receipt can mean the attempt is still in flight. Retaining both the receipt and its absence condition protects a deliberate resubmission of the original request.

## Saving operations and reading consistent data

Before dispatch call `saved, err := space.PrepareApply(ctx, request)` and
durably save the returned Protobuf. Submit `space.Apply(ctx, saved)`. After
a lost reply a client with the same coordinator ID can call
`space.LookupApply(ctx, saved)` or repeat the saved request. New admissions
close after 60 seconds. Results remain available for at least ten minutes
after decision under the [clock assumptions](../docs/design/durable-decisions.md).
`ErrOperationExpired` does not certify rollback. Use an application receipt
for longer reconciliation.

`BatchGet` validates one consistent point across shards. For repeated reads
open `space.OpenSnapshot(ctx, ttl)` for up to one minute and release it with
`Close(ctx)`. See [snapshots](../docs/design/snapshot.md) and
[transactional messaging](../docs/design/messaging.md).

## Subscribe to a Topic

`Keyspace.Subscribe` returns a `*sdk.SubscriptionStream`. Call `Receive` from one
goroutine until canceled. The first call opens a server stream to the partition
owner. Route recovery and transport retries resume at the durable Group cursor
after the first frame. Keep the subscription context alive and close the
stream on exit. `Client.Close` also cancels open subscription contexts.
`OperationTimeout` bounds individual connection attempts and unary calls.
A silent receive is interrupted after 40 seconds.

```go
func consume(ctx context.Context, space *sdk.Keyspace, sub sdk.Subscription,
    process func(context.Context, *sdk.Delivery) error) error {
    stream, err := space.Subscribe(ctx, sub, nil, 32, 128<<10)
    if err != nil { return err }
    defer stream.Close()
    for {
        d, err := stream.Receive()
        if err != nil { return err }
        if len(d.Events) == 0 { continue }
        if err := process(ctx, d); err != nil { return err }
        if _, err := space.Ack(ctx, sub, d.AckToken); err != nil { return err }
    }
}
```

`Subscription.MaxInFlight` defaults to one outstanding delivery. Set it to
2–16 to receive more ranges while earlier work is running. The event and byte
credits passed to `Subscribe` cover the entire window. A single range can
use all available credits. Read from one goroutine and acknowledge completed
work promptly, even when the window has room. Waiting for a fixed number of
frames before acknowledging can stall an idle or full subscription.

Use `d.Events[0].Offset` for the start of a nonempty delivery. `d.NextOffset`
is the durable Group cursor and may be earlier. After durably processing
several whole ranges, submit their distinct tokens in one request with
`space.AckCompleted(ctx, sub, tokens)`, where `tokens` is a `[][]byte` of
length 1–16. The request succeeds or fails as a unit. If single-event ranges
10 and 12 finish before 11, confirming both returns 11. Calling `Ack` for
11 then returns 13. Completed ranges behind a gap still consume credits.

Durably deduplicate effects by event ID. A delivery may repeat if a connection
breaks before its ACK. Retry the most recent ACK with the same tokens in the
same order within the assignment. Reconnect with credits sufficient for the
whole outstanding window. Each range has a fixed 30-second deadline and the
earliest outstanding deadline governs expiry. Reconnecting within an assignment
replays only incomplete ranges. Reassignment can redeliver every event from
the durable cursor and invalidates old tokens.
For an uninitialized bootstrap Group, pass a pointer to zero to require
complete history. On an expired replay cursor, `Receive` returns
`sdk.ErrOffsetExpired` and a delivery with the retained lower bound. Use
`errors.Is(err, sdk.ErrOffsetExpired)` for ACK and administrative errors too.
For lossless recovery under the [stated assumptions](../docs/design/messaging.md),
provision protected retention before accepting writes.

### Administer and consume a durable Group

This example assumes a single-partition Topic named `jobs` in Keyspace
`orders`. Provision the protected Group before publishing. Run `provision`
with a `hitch://operator/<id>` certificate. Run `project` separately with
a Keyspace handle from a `hitch://coordinator/projector` client and a unique
process ID. The worker saves the latest valid JSON payload in a public KV
record. Reserve the Topic anchor bytes as that record's key so both writes
stay on the same shard. The private Topic log has its own storage namespace.

```go
package projector

import (
    "context"
    "encoding/json"
    "errors"

    "github.com/anaregdesign/hitch/sdk"
)

func provision(ctx context.Context, cfg sdk.Config) error {
    admin, err := sdk.NewMessagingAdmin(cfg)
    if err != nil { return err }
    defer admin.Close()
    topic := &sdk.ClusterTopicPartition{Keyspace: "orders", TopicId: "jobs"}
    state, err := admin.Inspect(ctx, topic, "latest")
    if err != nil { return err }
    if state.Partitions != 1 || state.Exists || state.Revision != 0 {
        return errors.New("review Topic and Group history before provisioning")
    }
    _, err = admin.Control(ctx, &sdk.ClusterControlRequest{
        Topic: topic, Group: "latest", Reason: "initialize JSON projection",
        ExpectedIncarnation: state.Incarnation, ExpectedRevision: state.Revision,
        Action: sdk.ClusterControlAction_CONTROL_ACTION_CREATE,
        Start: &sdk.ClusterControlRequest_Offset{Offset: 0},
        Policy: &sdk.ClusterSubscriptionPolicy{
            Principals: []string{"projector"}, Protected: true, MaxNacks: 3,
            Kind: sdk.ClusterEventKind_EVENT_KIND_PUBLICATION,
        },
    })
    return err
}

func project(ctx context.Context, space *sdk.Keyspace, consumer string) (*sdk.ClusterNackResponse, error) {
    sub := sdk.Subscription{TopicID: "jobs", Group: "latest", Consumer: consumer}
    state, err := space.Inspect(ctx, sub)
    if err != nil { return nil, err }
    sub.Generation, sub.ClusterIncarnation = state.Generation, state.Incarnation
    stream, err := space.Subscribe(ctx, sub, nil, 1, 1<<20)
    if err != nil { return nil, err }
    defer stream.Close()
    key := sdk.TopicAnchor(&sdk.ClusterTopicPartition{Keyspace: space.Name(), TopicId: sub.TopicID})
    for {
        d, err := stream.Receive()
        if err != nil { return nil, err }
        if len(d.Events) == 0 { continue }
        payload := d.Events[0].Publication.Payload
        if !json.Valid(payload) {
            return space.Nack(ctx, sub, d.AckToken, "invalid JSON")
        }
        effects := &sdk.ApplyRequest{Mutations: []*sdk.Mutation{sdk.PutMutation(key, payload)}}
        if _, err := space.AckWithEffects(ctx, sub, d.AckToken, effects); err != nil {
            return nil, err
        }
    }
}
```

After `Nack` the stream must close. Back off before reopening. When
`Quarantined` is true, inspect the held event, remediate it and explicitly
release its retention pin. A second terminal failure blocks while the
quarantine is occupied. For `AckWithEffects`, omit operation IDs and
publications. A failed guard or nonlocal key returns `FailedPrecondition`.
Retry an uncertain ACK only with identical effects and token. Otherwise
reconcile the Group cursor and projection together.

For discovery-driven assignment, collect `admin.Inspect` for each partition
in one incarnation. Pass `admin.Rebalance` an `sdk.RebalancePlan` with
`Keyspace`, `TopicID`, `Group`, `Reason`, `ClusterIncarnation`, a strictly
increasing roster `Revision`, the observed `ExpectedRevisions` indexed by
partition and up to 256 distinct `sdk.Worker{Principal, Consumer}` pairs.
An empty roster parks every partition. On partial failure, the result
contains the confirmed prefix. Keep the entire plan unchanged for a
transient retry. A competing change requires a fresh inspection and
reconciliation. Streams stop on fencing. Reopen only under the current
assignment. See [durable subscriptions](../docs/design/subscriptions.md)
for seek, protection release, filtering and quarantine rules.

## Single-shard and bulk batch helpers

`space.BulkGet(ctx, keys)` and `space.BulkApply(ctx, requests)` run up to
eight independent calls concurrently. Each result keeps the original input
position and its own response or error. Do not assume execution order,
a common read point or group atomicity.

- `space.BatchGetKeys(ctx, keys)` is the multi-shard read counterpart to `ApplyMutations`: it validates `1..N` keys, deduplicates and partitions unique keys by current `ShardRoute` into bounded (`<= 128` keys and `<= 4 MiB`) single-shard `BatchGet` calls with up to `8` concurrent workers (re-partitioning automatically if a shard splits concurrently), and returns `[]*sdk.BatchGetResult` in the exact order and length of `keys` (cloning records for duplicate input keys). Unlike `space.BatchGet`, distinct shards use separate per-shard linearizable read points and do not return a shard-local `ReadView`.
- `space.ApplySingleShard(ctx, request)` executes a conditional mutation batch (`1..128` checks and mutations) atomically on one shard via `1PC`, returning `sdk.ErrCrossShard` (`FailedPrecondition`) if the keys span more than one current shard.
- `space.RetryCAS(ctx, opts, build)` runs an opt-in optimistic compare-and-swap loop with bounded attempts and jittered exponential backoff while keeping `Apply` and `ApplySingleShard` single-attempt. Returning `(nil, nil)` from `build` stops cleanly without submitting a write; exhausting `MaxAttempts` returns the last `ConditionFailed` response with `sdk.ErrCASMaxAttemptsExceeded`.
- Use `rs := sdk.NewReadSet()`, call `rs.ObserveGet` or `rs.ObserveRange(ctx, space, bounds)`, then submit `space.Apply(ctx, rs.ApplyRequest(mutations...))`. Range reads include gaps and may conflict with an unrelated change in a covered shard. Treat observations as speculative until validation succeeds.
- `space.ApplyMutations(ctx, mutations)` validates unconditional mutations (`sdk.PutMutation` / `sdk.DeleteMutation`) up front, partitions them by current `ShardRoute` into bounded (`<= 128` operations and `<= 4 MiB`) single-shard `1PC` batches (re-partitioning automatically if a shard splits or merges before commit), executes them concurrently across shards without invoking `2PC`, and returns per-batch `MutationBatchResult` entries alongside any combined error.

## Verification

- `Hitch.Documentation.Client.direct_store_kv_requires_authenticated_coordinator` Models the SDK credential required for Store KV operations.
- `Hitch.KV.bound_sdk_selector_cannot_cross_namespace` Rejects a request whose selector differs from its Keyspace handle.
- `Hitch.KV.batch_read_one_applied_prefix` Models one per-shard read point for a BatchGet and preserves key order.
- `Hitch.KV.scan_token_cannot_cross_context` Binds a continuation to the exact incarnation, Keyspace and range.
- `Hitch.KV.ambiguous_apply_only_retries_after_durable_no_effect` Requires verified durable no-effect evidence before retrying an ambiguous dispatch as a fresh attempt.
- `Hitch.KV.absent_guard_prevents_replay` Models how an absence guard protects a retained receipt.
- `Hitch.KV.read_set_prevents_cross_shard_write_skew` Proves point-key `ReadSet` guards prevent cross-shard write skew without synthetic mutations.
- `Hitch.Documentation.Client.cas_never_exceeds_its_submission_budget` Bounds RetryCAS submissions, including the first attempt.
- `Hitch.Documentation.Client.cas_second_submission_requires_a_failed_condition` Requires a definite failed condition before another submission.
- `Hitch.Documentation.Client.cas_unknown_commit_stops_without_replay` Preserves uncertainty and stops submitting after an unknown commit.
- `Hitch.Documentation.Client.cas_exhaustion_preserves_the_last_failed_check` Retains the final failed check when RetryCAS exhausts its attempt budget.
- `Hitch.Messaging.Subscription.control_authority` Requires operator authority and the observed incarnation and revision or an exact retry.
- `Hitch.Messaging.Subscription.discovery_order_irrelevant` Preserves assignment across reorderings of a worker roster.
- `Hitch.Messaging.Subscription.effect_atomic` Couples a projection mutation to its acknowledged range.
- `Hitch.Messaging.Subscription.nack_lost_reply` Preserves attempt count when a negative receipt is retried.

The SDK Go and integration tests exercise TLS and host verification, Go
examples, payload encoding, batch regrouping and result reassembly, and
deadline and backoff behavior.

