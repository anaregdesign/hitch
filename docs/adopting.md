# Adopting Hitch

## Choose who coordinates transactions

Use the [Go SDK](../sdk/README.md) directly for a trusted application or service.
It needs coordinator mTLS credentials and network access to **every**
Catalog-advertised Store HTTPS origin, not just the three bootstrap seeds. It
verifies both hostname and Store identity. Use the optional Gateway for
applications that should have only client mTLS credentials. Give them one
Gateway endpoint or redundant Gateway ingress; the Gateways coordinate through
the Stores. Never give untrusted apps coordinator credentials.

| Path | Best fit | Operational and runtime trade-offs |
| --- | --- | --- |
| Direct Go SDK (`hitch://coordinator/<id>`) | Latency-sensitive or high-throughput internal services inside the cluster trust boundary | Connects directly to data shard leaders. The caller manages coordinator credentials and needs reachability to every Store origin. |
| Gateway (`hitch://client/<id>`) | Edge, multi-language, short-lived, or privilege-separated clients | Keeps coordinator credentials on the Gateway and pools Store HTTP/2 connections. Adds a proxy hop and forwards binary Protobuf read results without re-marshaling inner `Record` values. |

Choose a path based on credentials and network reachability. For performance
planning, see the [recorded comparisons and their fixtures](https://github.com/anaregdesign/hitch/issues/95)
and measure the intended workload on the deployment you will operate.

A **Keyspace** (`1..64` ASCII bytes matching `^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$`, such as `sdk.DefaultKeyspace` = `"default"`) **is an implicit prefix, not an ACL or tenant security
boundary**. It separates keys with identical bytes; it does not restrict which
Keyspace an authenticated coordinator or Gateway client can request. Use a
trusted application authorization layer or separate clusters for isolation.

## Read and write at the right scope

| Operation | What the caller can rely on |
| --- | --- |
| `Get`, `BatchGet` | One linearizable read point. `BatchGet` preserves order, duplicates and misses, but all keys must resolve to one shard. A split can invalidate a previously valid batch; use `Keyspace.BatchGetKeys` in the Go SDK when distinct per-shard read points across splits or >128 keys are acceptable. |
| `Scan` | Ascending byte order and one linearizable read point **per page**; there is no global scan snapshot. Keep the logical range and Keyspace unchanged and resume with the returned token, even on an empty page. Stop only when the token is empty. Restart from a fresh scan if the contract rejects your cursor. |
| Read view | A guard on a shard-local observation, not a cursor or snapshot across shards. If the view changed, rerun the dependent query only if a fresh read point is allowed. Do not ignore a rejected guard when the result depends on the original view. |
| `Apply` | One atomic set of checked mutations in one Keyspace. Co-located keys use 1PC; a boundary between them makes the SDK use 2PC. Attach `sdk.ReadSet` via `ApplyWithOptions` to guard observed point keys across `1PC` and `2PC` and prevent cross-shard write skew without synthetic writes. A split or merge can change the protocol or cost without weakening atomicity. Neither protocol locks an entire scan predicate. |

Budget **16 KiB per logical key**, **512 KiB per value**, and **4 MiB per
encoded Protobuf request or response before framing**. `BatchGet` accepts up to
128 keys, `Apply` up to 128 checks plus mutations combined, and `Scan` up to 128
records (64 by default). A scan can return fewer than the requested entries to
fit the response. A large batch can exceed the encoded cap even below the entry
limit. See the [RPC contract](rpc-contract.md#keyspaces-keys-and-ranges).

## Reserve a resource

Choose a stable operation ID at the application boundary and keep it across
timeouts. For an unused resource `reservations/bay-7`, make one `Apply` with
these checks and mutations:

| Checks | Mutations |
| --- | --- |
| Reservation key absent; `operations/<id>` absent | Put the operation ID at the reservation key; put the exact resource key at `operations/<id>` as the receipt. |

When modifying an existing resource instead, read its value and revision and
require that revision with `Check.revision`. Two contenders cannot both satisfy
the same absence or revision check and mutate that resource. A failed
condition or typed transaction conflict is not an unknown commit; reconcile the
receipt when a condition could also indicate that this ID's previous request
already succeeded.

For optimistic read-modify-write loops where a `ConditionFailed` result simply
means another writer updated the key first, Go SDK callers can opt into bounded
retry with jittered exponential backoff via `Keyspace.RetryCAS` while keeping
`Keyspace.Apply` single-attempt:

```go
resp, err := space.RetryCAS(ctx, sdk.CASOptions{MaxAttempts: 8}, func(ctx context.Context, attempt int) (*kv.ApplyRequest, error) {
    cur, err := space.Get(ctx, &kv.GetRequest{Key: key})
    if err != nil {
        return nil, err
    }
    var check *kv.Check
    if cur.GetRecord() == nil {
        check = &kv.Check{Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}
    } else {
        check = &kv.Check{Key: key, Condition: &kv.Check_Revision{Revision: cur.Record.Revision}}
    }
    return &kv.ApplyRequest{
        Checks:    []*kv.Check{check},
        Mutations: []*kv.Mutation{sdk.PutMutation(key, nextValue(cur.GetRecord()))},
    }, nil
})
```

Returning `(nil, nil)` from the callback stops cleanly when observed state needs
no write, and exhausting `MaxAttempts` returns the last `ConditionFailed`
response alongside `sdk.ErrCASMaxAttemptsExceeded`.

When a transaction reads keys on multiple shards and writes based on their joint
state (such as checking two accounts before withdrawing from one), record the
observed point reads in an `sdk.ReadSet` and pass `sdk.WriteOptions{ReadSet: rs}`
to `ApplyWithOptions`. The SDK lowers each recorded key into a revision or
`EXISTENCE_ABSENT` `Check` so concurrent writes to any observed key conflict
cleanly under both `1PC` and Percolator `2PC` without writing dummy mutations.

After an unknown outcome, `Get` the receipt in the same Keyspace. A receipt
matching the original resource and action proves that the write committed.
If it names another request, treat that as an operation-ID conflict. **An
absent receipt is inconclusive while the original could still settle.**
Preserve the exact request and receipt guard if deliberately resubmitting;
do not blindly redispatch public `Apply` or change the resource under that ID.
Retain receipts for the full retry window your application supports.

## Claim the next ordered task

1. Encode priority or sequence in byte-sortable queue keys. `Scan` the queue
   interval with `limit=1`. Keep following tokens through empty pages until
   you see a candidate or reach the end.
2. Freeze the candidate key and revision. With a stable claim ID, `Apply`
   `Check.revision` on the candidate and an absence check on `claims/<id>`.
   Delete the candidate and put its exact key in the receipt in one operation
   (or put a claimed state on the task instead of deleting it).
3. If another worker claimed or updated the task, rescan or reread it. Do not
   use the same receipt ID for a different candidate. Reconcile an unknown
   outcome before moving on. A committed receipt identifies who claimed that
   task, not whether external work completed. Lease expiry, requeue rules and
   idempotent downstream effects are application responsibilities.

This claims an observed task, not necessarily the globally oldest task at
commit time. Other workers can enqueue keys before your cursor. The
[executable examples](../sdk/integration/adopter_examples_test.go) accompany
the [matched fault matrix](../deploy/compose/README.md#matched-fault-qualification),
which also exercises ambiguous 1PC/2PC replies. Flashlight is one
[compatibility example](../sdk/integration/flashlight_test.go), not a different
API or deployment profile.

## Operate within the tested envelope

Choose split and merge operations and replica moves explicitly. Keep disk, memory and
transfer headroom for seed and snapshot generation; check the
[topology limits](operations.md#online-shard-placement) before scheduling topology changes.
Place the three voters on independent node failure domains; multiple processes
on one host do not protect against host loss. Take an online backup and verify
the restored live state on an isolated network before reopening either client path. Start with the
[operations guide](operations.md) and [measured qualification](release-qualification.md)
for the release in use. Local drills are not a production capacity or SLO claim.

## Verification

- `Hitch.Documentation.Client.public_client_admitted_only_to_gateway_kv` Separates the public client credential from the modeled Store and administrative procedures.
- `Hitch.KV.namespace_isolation` Preserves records in other Keyspaces when applying a scoped request.
- `Hitch.KV.batch_read_cross_shard_rejected` Rejects a single BatchGet that crosses a shard boundary.
- `Hitch.KV.scan_returns_ascending_keys` Preserves ascending keys in a Scan page.
- `Hitch.KV.failed_condition_changes_nothing` Prevents publication when a modeled revision or existence check fails.
- `Hitch.KV.absent_guard_prevents_replay` Models replay protection from a retained receipt and its absence check.
- `Hitch.KV.read_set_prevents_cross_shard_write_skew` Proves point-key `ReadSet` guards prevent cross-shard write skew without synthetic writes.
- `Hitch.KV.committed_transaction_reads_as_atomic_write_set` Models a committed cross-shard transaction as one visible write set.
- `Hitch.Qualification.productionSplitRequiresIndependentHosts` Requires independent hosts in the modeled production split qualification.

The SDK integration suites exercise these patterns with real workloads and
fixtures. Deployments need separate evidence for latency, availability,
application authorization, and recovery.
