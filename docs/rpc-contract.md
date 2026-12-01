# Hitch v0.1 RPC contract

The schemas in `pb/proto/hitch/` define the wire types. This document defines the behavior behind those types. The public v0.1 contract uses Connect RPC with binary Protobuf over mTLS. A Gateway routes requests without durable local state. Store, Raft peer, placement, and administrative procedures have their own authorization boundaries.

## Keys, values, and ranges

- Keys are nonempty byte sequences ordered by unsigned bytewise comparison. Values are arbitrary bytes, including an empty value.
- Ranges are half-open. An omitted start or end is unbounded in that direction. An omitted scan range covers the full key space. A present bound is a valid key. When both bounds are present, the start precedes the end.
- The initial limits are 16 KiB per key, 512 KiB per value, 4 MiB per encoded Protobuf request or response before framing, 128 keys per batch read, and 128 checks and mutations combined per Apply. A zero scan limit selects the default of 64 records. The maximum is 128. The encoded size limit also applies when a request has fewer entries. Storage layouts must leave room for metadata and framing inside their Tarp limits.
- A record revision is an opaque, nonempty value compared for equality at a particular key. Each successful put assigns a new revision to that key, including a put of identical bytes. Split, movement, and ordinary failover preserve stored revisions. Restore must prevent an old revision from matching a different state. Clients treat revisions as opaque data and must reacquire them when the recovery procedure invalidates previous revisions.

## Point and batch reads

`Get` and `BatchGet` are linearizable. Each call reads one shard at a single state. A missing key has an absent record. Batch results correspond to the requested keys in order, including repeated or missing keys. A batch whose keys span current shards receives a typed cross-shard rejection. A batch whose results exceed the response budget fails as a whole.

## Range scans and read views

`Scan` returns records in ascending key order. Each page reads at most one active shard at a linearizable point. A scan that crosses several shards uses separate pages and therefore separate read points. An empty page can have a continuation if the scanned portion of a shard has no matching keys. A shorter page can have a continuation when the response budget is reached. Continue until the continuation is absent.

A continuation binds the original range and advances a position in ordered key space across pages. It resumes strictly after the last returned record when a page stops within a range, or inclusively at the next range boundary after exhausting a shard. A fresh Gateway resolves the position against current ownership, including after a split. A continuation gives no authority to access data. Clients keep the original range and treat the token as opaque. Writes between pages can change what a later page observes.

A read returns an opaque read view representing the shard, its range epoch, the applied KV state observed by the read, and the cluster incarnation. Invalidate views issued before a cluster restore. A caller can pass that view to a later Get, BatchGet, or Scan to require the same state. The Store establishes a fresh linearizable read point, then checks the view and reads from one local snapshot at that point. An intervening mutation, a request in a different shard, or a split can make the view unusable. The caller receives a read-view rejection and can restart the read sequence. A page continuation can advance into another shard, so continuing that far requires a new view. Hitch can implement this contract with optimistic validation and ordinary Tarp snapshots scoped to an RPC.

For example, a client can scan index keys and use the returned view to fetch the corresponding records. Both calls must fit within the same shard. If a mutation occurs between the reads, the client retries the whole query page or uses a covering index. A covering index stores the fields needed for the result in entries returned by the scan.

## Conditional Apply

`Apply` evaluates every check against the same pre-write state. Checks can require a key to be absent, present, or at an exact revision. The request can use the same key in a check and a mutation. Each list contains a key at most once. At least one check or mutation is required. A check-only request is valid. A delete of an absent key succeeds as a no-op.

All checks and mutations must belong to one current shard. The Store validates the range and epoch and evaluates the checks within the ordered Raft application path. A failed check returns a normal conflict result and publishes no mutations. A successful write returns after quorum commit and durable local application. The Store batches the changes and its applied index in Tarp so replay cannot separate them. The returned write revision covers the puts in the batch when there are puts.

A Gateway may reroute a write on a definitive routing rejection before the Store evaluates the user checks or applies mutations. This can occur before proposal or as a deterministic routing rejection during apply. A normal Apply result is returned as-is. A timeout or disconnect after dispatch can leave the result unknown even when an error detail never reaches the client. Surface that uncertainty and avoid automatic replay. A caller that needs reconciliation can include a unique receipt key in the same batch and guard that key with an absent check. A receipt matching the original operation proves it committed. The same receipt guard also protects a deliberate replay of the same operation while the unique receipt is retained. A missing receipt alone cannot settle an in-flight attempt.

## Public status

| Result | Meaning |
| --- | --- |
| Successful read with absent record | The key was absent at the read point. |
| Apply conflict | A listed precondition failed. The response identifies the first failed check by its zero-based request index. The request publishes no mutations. |
| `InvalidArgument` | A malformed request, invalid range or field. An invalid page token includes the invalid-cursor detail. |
| `ResourceExhausted` | The request or result exceeds a size or count budget. |
| `FailedPrecondition` with cross-shard detail | An operation requiring one shard spans several current shards. |
| `Aborted` with read-view detail | The requested state is no longer available for that read. |
| `Unavailable` with unknown-commit detail | The server cannot determine an Apply outcome. A lost response can leave the same uncertainty. |

The authenticated public API returns public errors. Internal routing hints help the Gateway resolve ownership and do not form part of the public contract.

## Workload and split boundaries

These examples use the same byte-key, revision, range scan, and Apply operations. Key layout is a client choice. When choosing a split boundary, keep the workload’s atomic key groups within individual shards.

| Workload | Atomic or read scope | Initial layout |
| --- | --- | --- |
| Resource reservation | Check a resource revision and reserve it with an absent reservation key. | Group resource and reservation keys in one range. Different ranges can move independently. |
| Ordered job queue | Scan ready jobs, then claim a candidate using its revision and an absent lease key. | Group jobs and leases by queue or another unit of atomic work. |
| Flint grant consumption | Check the current account and client state, consume the grant, and add the new token and any receipt together. | Co-locate those records even when Flashlight uses several collections. |
| Flint account or credential uniqueness | Check an absent reservation and write the reservation and protected record together. | Keep the uniqueness scope and protected records in one range. |
| Flint recovery and cleanup | Guard changed account or credential state by revision. For expiry cleanup, scan the expiry index and use revision-checked deletes. | Keep atomic recovery groups together. Scans may traverse several ranges using pages. |

Co-locating a Flint issuer is a workable initial Flashlight layout if it meets capacity goals. A single issuer with that layout writes through one shard leader. Moving and splitting other ranges allows the cluster to scale across atomic groups. The initial contract uses shard-local transactions. Choose narrower safe co-location groups or revisit transaction scope when a workload demonstrates that it needs to distribute writes within one indivisible group. Flashlight must also verify its encoded records and expanded index batches against the Hitch limits. [Flint backend contract](https://github.com/anaregdesign/flint/issues/1) · [Flashlight database design](https://github.com/anaregdesign/flashlight/blob/main/docs/database-design.md)

## Internal RPCs

The cluster RPCs are for authenticated Gateway, Store, and placement identities. The authenticated peer identity must agree with the requested role and the expected instance. A routing descriptor contains a key range, shard identity, versioned ownership and membership, replica endpoints, and an optional leader hint. A hint guides routing and carries no ownership authority.

A routed Store request supplies the shard identity and epoch. The Store checks its applied state before serving a read or accepting a write. A typed routing rejection is safe to retry when it certifies that the attempt applied no mutations. The Store returns this detail for a rejection before proposal or a deterministic routing rejection during apply, before evaluating the user checks. Refresh the range map on stale epochs and reroute to a verified member on leader changes. Gateway clips a Store scan to the target shard’s assigned range. Pass the exclusive `after_key` for a continuation after a delivered key. An inclusive boundary continuation uses the clipped range start. Gateway budgets the full public response, including the read view and continuation. If Gateway trims returned records, it resumes after the last record delivered to the caller. Gateway advances to the next shard boundary after delivering all records from the exhausted portion of the current shard.

Raft transport authenticates the Store identities against the sender and recipient replicas. The payload uses the Raft implementation selected for all Stores in the deployment. A Raft message batch has at most 128 messages. Store KV messages and Raft message batches have separate 8 MiB encoded limits to leave space for routing metadata and Raft framing. RPC transport success reports delivery to the local Raft input path. Raft messages and persistent state establish votes, append acknowledgements, and commits. Catch-up and membership changes use the actual Raft replica state so an out-of-date routing cache does not fence a legitimate learner.

An incoming snapshot stream starts with one header followed by nonempty chunks of at most 1 MiB. The header includes the Raft snapshot message (including the sender term and membership state) without the bulk snapshot data. Stage the transfer and verify its declared byte length and digest before installation. Before staging chunks, match the header identities and snapshot index and term to the inner message and verify authorization against the Raft state and local replica lifecycle. Revalidate lifecycle and membership at acceptance. Install the result atomically once Raft accepts it and report success after durable installation of that snapshot. A failed or interrupted stream leaves the current state available for recovery.

Placement resolves a routing key or the first shard of an unbounded scan to the current descriptor. The placement implementation must publish range changes coherently. Bootstrap, membership orchestration, and split or relocation workflows are defined with the topology implementation. [Hitch online placement issue](https://github.com/anaregdesign/hitch/issues/9)

## Administrative credential rotation

Authorize rotation through an operator mTLS identity and target one verified Gateway or Store instance. Load candidate material from the instance's configured paths. Activate the validated key pair, identity, and trust bundle together. Return the public generation of the active credentials even when a candidate is rejected. The operator can compare the returned generation with the previously observed one and verify the new certificate with a fresh handshake. A repeat request with the same staged material leaves the generation unchanged. Use the active credentials for new inbound and outbound handshakes and drain old connections as described in the [Hitch specification](specification.md#credential-rotation).

## Generate and verify the Go module

Use Go 1.26.11 or later and Buf 1.72.0 or later. Run from `pb/`.

```sh
export GOWORK=off
buf lint
buf format --diff --exit-code
buf generate
go mod tidy -diff
go test ./...
```

The Go module pins both generators. Regeneration must reproduce the committed generated files. Release the module with the `pb/v0.1.0` tag after the contract lands, then verify the tagged dependency from a separate Go module with the development workspace disabled.
