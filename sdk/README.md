# Hitch Go SDK

## Choose a connection

Import only `github.com/anaregdesign/hitch/sdk` as `sdk`. Install the release
matching your cluster. Load each certificate with `tls.LoadX509KeyPair` and
supply the issuing CA bundle as an `*x509.CertPool`. A deployment chooses one
constructor. Pass the resulting `*sdk.Client` to application code.

```go
func direct(seeds []sdk.SeedStore, coordinator sdk.Credentials) (*sdk.Client, error) {
    return sdk.NewDirectClient(sdk.DirectConfig{SeedStores: seeds, Credentials: coordinator})
}

func gateway(clientCert sdk.Credentials) (*sdk.Client, error) {
    return sdk.NewGatewayClient(sdk.GatewayConfig{
        Endpoint: "https://gateway.example.com", Credentials: clientCert,
    })
}

func writeOrder(ctx context.Context, client *sdk.Client) (*sdk.ApplyResponse, error) {
    space, err := client.Keyspace("orders")
    if err != nil { return nil, err }
    key := []byte("orders/123")
    return space.Apply(ctx, &sdk.ApplyRequest{
        Checks: []*sdk.Check{sdk.CheckAbsent(key)},
        Mutations: []*sdk.Mutation{sdk.PutMutation(key, []byte("created"))},
    })
}
```

| Deployment | mTLS identity | Reachability and cost |
| --- | --- | --- |
| Direct | `hitch://coordinator/<id>` | Three Catalog seed IDs and HTTPS origins, then every advertised Store. Routes and connections are shared per client. |
| Gateway | `hitch://client/<id>` | Only the configured HTTPS origin and optional `AdditionalEndpoints`. One extra hop. No Store discovery. Use a TLS passthrough load balancer. |
| Group administration | `hitch://operator/<id>` | Use `NewDirectMessagingAdmin` or `NewGatewayMessagingAdmin` with the same configuration types and separate credentials. |

Both modes require [explicit grants](../docs/configuration.md). A Gateway authenticates its
outbound SDK separately for each principal. Its replicas must share the ID mapping and
signing key. Keep saved operation tokens on their original connection mode and cluster.
The SDK aliases wire messages and oneof variants without copying. The public Group
control request carries no routing target. The SDK fills in Store routes internally.

### Client operations

| Scope | Operations in both modes |
| --- | --- |
| Client | `Keyspace`, `Ping`, `UpdateCredentials`, `CloseIdleConnections`, `Close` |
| Reads | `Get`, `BatchGet`, `Scan`, their `Raw` forms, `BatchGetKeys`, `BulkGet` |
| Writes | `Apply`, `ApplySingleShard`, `ApplyMutations`, `BulkApply`, `RetryCAS`, `PrepareApply`, `LookupApply`, `ReadSet` |
| Snapshot | `OpenSnapshot`, `Get`, `BatchGet`, `Scan`, `Close` |
| Messaging | `PreparePublish`, `Publish`, `Subscribe`, `Receive`, `Close`, `Inspect`, `Ack`, `AckCompleted`, `AckWithEffects`, `Nack` |
| MessagingAdmin | `Inspect`, `Control`, `Rebalance`, `Close` |

`ApplySingleShard` rejects a cross-shard request before 2PC. `ApplyMutations`
returns independently committed single-shard batches. `BulkApply` submits
independent atomic requests. Use one `Apply` when all changes must commit together.
`BatchGetKeys` preserves order and duplicate keys across independent batches.
Use `BatchGet` for one read point. Call `Release` after consuming a raw response.
Use `errors.As` with `*sdk.RPCError` and `errors.Is` with SDK sentinels such as
`ErrPermissionDenied`, `ErrUnavailable`, `ErrResourceExhausted`, `ErrInvalidArgument`,
`ErrTransactionConflict`, `ErrUnknownCommit`, `ErrSnapshotExpired`, `ErrOffsetExpired`
or context cancellation and deadline errors. Check unknown outcomes first.

### Client lifetime and deadlines

Share one client across concurrent calls. Close it on shutdown. Direct caches
routes, tries eligible replicas and refreshes routes after placement changes.
Gateway connects only to the configured public origins. A transport failure
can move a replayable read to the next origin. A failed write moves only the
next call. The client never automatically resubmits an uncertain Apply. The
earlier of the caller's deadline and `OperationTimeout` bounds the full
operation. The default operation timeout is ten seconds. Call `Ping(ctx)`
to check Catalog connectivity and `UpdateCredentials` to replace the
certificate and roots while keeping the same authenticated principal.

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
a lost reply a client with the same principal and connection mode can call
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

```mermaid
sequenceDiagram
    participant P as Publisher SDK
    participant G as Gateway running Direct SDK
    participant S as Store quorum
    participant C as Subscriber SDK
    P->>G: PreparePublish, then Publish with the saved ID
    G->>S: Atomic Apply including the publication
    S-->>G: Durable decision
    G-->>P: Result
    C->>G: Subscribe with Group and credit
    G->>S: Open stream as the consumer principal
    S-->>G: Leased range and ACK token
    G-->>C: Forward within credit
    C->>G: AckWithEffects on any replica
    G->>S: Commit effects and advance the contiguous cursor together
    S-->>G: Next offset
    G-->>C: Next offset
```

Direct publishers and consumers call the same SDK operations. Their process
runs the coordinator locally. To publish atomically with business data,
put the publications in the same `ApplyRequest` as the mutations.

`Keyspace.Subscribe` returns a `*sdk.SubscriptionStream`. Call `Receive` from one
goroutine until canceled. The first call opens a server stream to the partition
owner through the selected backend. Route recovery and transport retries resume at the durable Group cursor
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

func provision(ctx context.Context, cfg sdk.DirectConfig) error {
    admin, err := sdk.NewDirectMessagingAdmin(cfg)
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

For a graceful handoff, assign distinct Consumer names. Set
`sub.WaitForAssignment = true` to wait for a competing lease when opening.
Use the generation and incarnation from Inspect and set
`sub.ExpectedAssignmentEpoch = &state.Epoch` to reject a delayed opening.
After each successful Receive, remember `d.AssignmentEpoch`, including on
empty readiness frames. On shutdown stop new opens, close the stream,
join receives and finish any ACKs. Use a live shutdown context for
`space.ReleaseAssignment(ctx, sub, epoch)` with that observed epoch.
Unacknowledged ranges can be redelivered. After an uncertain release,
Inspect before retrying the same request. See
[graceful Group handoff](../docs/design/assignment-release.md).

Call `space.TopicMetadata(ctx, topicID)` to validate the current definition.
Pin its `Revision` on publications, subscriptions and Group control.
Only an authorized `MessagingAdmin` can call `ChangeTopic`. See
[cutover and restart](../docs/design/online-topics.md). Use `Client.InspectMany`
for authorized partition usage, `CapacityBytes` and `RetainedBytes`.
`WatchAssignments` returns complete snapshots of eligible input indexes.
Close the watch to cancel and join its transports. Do not open a delivery
set for an empty snapshot. After draining handlers, conditionally release
the observed leases with `ReleaseAssignments`. Check every result.
A batch can finish partially.

For discovery-driven assignment, collect `admin.Inspect` for each partition
in one incarnation. Pass `admin.Rebalance` an `sdk.RebalancePlan` with
`Keyspace`, `TopicID`, `Group`, `Reason`, `ClusterIncarnation`, a strictly
increasing roster `Revision`, the observed `ExpectedRevisions` indexed by
partition, the observed Topic `RoutingRevision` and distinct `sdk.Worker{Principal, Consumer}` pairs.
An empty roster parks every partition. On partial failure, the result
contains the confirmed prefix. Keep the entire plan unchanged for a
transient retry. A competing change requires a fresh inspection and
reconciliation. Streams stop on fencing. Reopen only under the current
assignment. See [durable subscriptions](../docs/design/subscriptions.md)
for seek, protection release, filtering and quarantine rules.

## Receiving several assignments

Use `client.SubscribeMany(ctx, members, limits)` for assignments that
share client credentials and a cluster incarnation. Each
`sdk.SubscriptionMember` supplies its Keyspace, Subscription, MaxEvents
and MaxBytes. Carry the generation, incarnation and expected epoch from
Inspect. Set the per-member MaxInFlight to zero or one. Choose aggregate
`sdk.SubscriptionLimits` that cover each individual member window. The SDK shares
credit across destinations on demand and pages large opens automatically. Larger limits let independent deliveries run
while another member holds credit.

Read `set.Receive()` from one goroutine. Check the returned error for a
stream failure and `frame.Err` for a member failure. Use `frame.Index` to
find the matching Keyspace and Subscription. After ABORTED, Inspect that
member and use `set.Refresh(index, epoch)` if the generation and incarnation
are unchanged. Call `set.Close()` on shutdown.

For a successful frame, use the normal per-member ACK after processing
events. Call `frame.Release()` once the frame is no longer in use, including
for empty frames. To stop deliveries for a slow member, save the function
returned by `resume := frame.Park()` and call `resume()` when ready.
Copy any data needed after returning credit. Neither method advances
the durable cursor or revokes the lease. See
[SubscribeMany](../docs/design/subscribe-many.md) for limits, fencing
and replay.

## Single-shard and bulk batch helpers

`space.BulkGet(ctx, keys)` and `space.BulkApply(ctx, requests)` run up to
eight independent calls concurrently. Each result keeps the original input
position and its own response or error. Do not assume execution order,
a common read point or group atomicity.

- `space.BatchGetKeys(ctx, keys)` deduplicates and sorts keys, then returns one result per input in original order. Direct uses cached shard boundaries. The Gateway client splits batches on a shard or size rejection. With a [matching Gateway](../docs/rpc-contract.md#point-and-batch-reads) this avoids a validation transaction across shards. Older Gateways can still validate an entire batch. Independent batches can observe different read points. Use one `BatchGet` or a Snapshot when a consistent cut is required.
- `space.ApplySingleShard(ctx, request)` executes a conditional mutation batch (`1..128` checks and mutations) atomically on one shard via `1PC`, returning `sdk.ErrCrossShard` (`FailedPrecondition`) if the keys span more than one current shard.
- `space.RetryCAS(ctx, opts, build)` runs an opt-in optimistic compare-and-swap loop with bounded attempts and jittered exponential backoff while keeping `Apply` and `ApplySingleShard` single-attempt. Returning `(nil, nil)` from `build` stops cleanly without submitting a write; exhausting `MaxAttempts` returns the last `ConditionFailed` response with `sdk.ErrCASMaxAttemptsExceeded`.
- Use `rs := sdk.NewReadSet()`, call `rs.ObserveGet` or `rs.ObserveRange(ctx, space, bounds)`, then submit `space.Apply(ctx, rs.ApplyRequest(mutations...))`. An omitted lower bound starts at the smallest record key (`00`). Range guards include gaps where records could be inserted and may conflict with an unrelated change in a covered shard. Treat observations as speculative until validation succeeds.
- `space.ApplyMutations(ctx, mutations)` validates unconditional writes, then runs independent 1PC batches of up to 128 mutations with at most eight workers. Direct groups by route. Gateway splits only after a definitive cross-shard rejection. Check each batch result before retrying. An uncertain batch must be reconciled as a unit.

## Verification

- `Hitch.Documentation.Client.direct_store_kv_requires_authenticated_coordinator` Models the SDK credential required for Store KV operations.
- `Hitch.KV.bound_sdk_selector_cannot_cross_namespace` Rejects a request whose selector differs from its Keyspace handle.
- `Hitch.KV.batch_read_one_applied_prefix` Models one per-shard read point for a BatchGet and preserves key order.
- `Hitch.Batch.split_progress` bounds each retry by a strictly smaller chunk and preserves the order of the two halves.
- `Hitch.KV.scan_token_cannot_cross_context` Binds a continuation to the exact incarnation, Keyspace and range.
- `Hitch.KV.unbounded_scan_position_exact` Limits a continuation to 16 KiB of logical key bytes and permits an empty suffix only for an inclusive boundary.
- `Hitch.KV.ambiguous_apply_only_retries_after_durable_no_effect` Requires verified durable no-effect evidence before retrying an ambiguous dispatch as a fresh attempt.
- `Hitch.KV.absent_guard_prevents_replay` Models how an absence guard protects a retained receipt.
- `Hitch.KeyspaceConfig.guardedStartPreservesKeys` Preserves all valid keys when choosing the first range guard.
- `Hitch.KeyspaceConfig.guardedStartIsRoutable` Ensures the first guard lies in the requested range and can route to its shard.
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

