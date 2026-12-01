# Hitch v0.1 RPC contract

The schemas in `pb/proto/hitch/` define the wire types. This document defines the behavior behind those types. The public v0.1 contract uses Connect RPC with binary Protobuf over mTLS. A Gateway routes requests without durable local state. Store, Raft peer, placement, and administrative procedures have their own authorization boundaries.

## Keys, values, and ranges

- Keys are nonempty byte sequences ordered by unsigned bytewise comparison. Values are arbitrary bytes, including an empty value.
- Ranges are half-open. An omitted start or end is unbounded in that direction. An omitted scan range covers the full key space. A present bound is a valid key. When both bounds are present, the start precedes the end.
- The initial limits are 16 KiB per key, 512 KiB per value, 4 MiB per encoded Protobuf request or response before framing, 128 keys per batch read, and 128 checks and mutations combined per Apply. A zero scan limit selects the default of 64 records. The maximum is 128. The encoded size limit also applies when a request has fewer entries. Storage layouts must leave room for metadata and framing inside their Tarp limits.
- A record revision is an opaque, nonempty value compared for equality at a particular key. Each successful put assigns a new revision to that key, including a put of identical bytes. Split, movement, and ordinary failover preserve stored revisions. Restore must prevent an old revision from matching a different state. Clients treat revisions as opaque data and must reacquire them when the recovery procedure invalidates previous revisions.

## Point and batch reads

`Get` and `BatchGet` are linearizable. Each call reads one shard at a single state. A missing key has an absent record. Batch results correspond to the requested keys in order, including repeated or missing keys. A batch whose keys span current shards receives a typed cross-shard rejection. A batch whose results exceed the response budget fails as a whole. Allocate a fresh read timestamp, pass the shard Raft read barrier, and establish the read fence needed by 1PC before serving that timestamp. When a pending intent could affect that timestamp, resolve it against the current primary decision or wait within the request deadline. Read the committed version or return an error if the required state remains unresolved.

## Range scans and read views

`Scan` returns records in ascending key order. Each page uses a fresh read timestamp and the same Raft and timestamp fences as a point read. Each page reads at most one active shard at a linearizable point. A scan that crosses several shards uses separate pages and therefore separate read points. An empty page can have a continuation if the scanned portion of a shard has no matching keys. A shorter page can have a continuation when the response budget is reached. Continue until the continuation is absent.

A continuation binds the original range and advances a position in ordered key space across pages. It resumes strictly after the last returned record when a page stops within a range, or inclusively at the next range boundary after exhausting a shard. A fresh Gateway resolves the position against current ownership, including after a split. A continuation gives no authority to access data. Clients keep the original range and treat the token as opaque. Writes between pages can change what a later page observes. Scan examines locks as well as committed versions, including locks on keys with no committed value.

A read may return an opaque read view representing the shard, its range epoch, its observed committed state, and the cluster incarnation. Invalidate views issued before a cluster restore. A caller can pass that view to a later Get, BatchGet, or Scan to require the same state. The Store establishes a fresh linearizable read point, then checks the view and reads from one local snapshot at that point. An intervening mutation, a request in a different shard, or a split can make the view unusable. The caller receives a read-view rejection and can restart the read sequence. A page continuation can advance into another shard, so continuing that far requires a new view. The Store must account for pending secondaries whose primary can commit in another shard without changing the local applied index. If the Store cannot certify the observed shard state, it can omit a reusable token on an unguarded read or reject a guarded read. Tarp snapshots remain local to one RPC.

For example, a client can scan index keys and use the returned view to fetch the corresponding records. Both calls must fit within the same shard. If a mutation occurs between the reads, the client retries the whole query page or uses a covering index. A covering index stores the fields needed for the result in entries returned by the scan.

## Conditional Apply

The public `Apply` accepts checks and mutations over logical byte keys. Gateway discovers the shards that currently own those keys and coordinates one transaction. The caller can use the same request and receive the same atomic outcome across splits and moves.

Checks can require a key to be absent, present, or at an exact revision. Each check and mutation list contains a key at most once. A key may appear in both lists, at least one check or mutation is required, and a check-only request is valid. Delete of an absent key succeeds as a no-op. A failed condition identifies a failed check by its zero-based request index and leaves all user records unchanged.

All checks use a common transaction state. Each participating Store reserves the union of its checked and mutated keys, including absent keys and keys used only as read guards. The Store verifies checks and rejects conflicting locks or newer committed versions before preparing the transaction. This protects point conditions against concurrent writes between check and commit. A retry caused by a transaction conflict is a separate outcome from a failed user condition. All puts share the returned opaque revision. A batch without puts returns an empty revision.

### One-phase commit

Use 1PC when the ordered Raft command can verify that one shard still owns every key, check all conditions and pending intents, and commit the changes and terminal transaction result in one durable Tarp batch. The timestamp order must respect established read fences, including after a leader change, and a delayed proposal must not backdate a write past a read that already took effect. Choose a fresh timestamp or switch to 2PC only after establishing that the previous attempt had no effects. An ambiguous 1PC attempt is resolved using its original transaction identity. The terminal primary status includes the exact 1PC response, including the batch revision or failed check index.

### Percolator two-phase commit

1. Allocate a transaction start timestamp and choose a logical primary key from the transaction's keys. Gateway groups checks and mutations by current shard. Prewrite the primary first, recording the complete list of keys and the authenticated coordinator identity so recovery can track outstanding work.
2. Prewrite each participating group. Under Raft, persist the checked-key locks and any provisional values along with the applied index. Repeated prewrites for the same transaction and keys must preserve the original intent. On a failed check or conflict, record rollback at the primary before treating the transaction as aborted and removing secondary intents.
3. After all prewrites are durable, allocate a commit timestamp in the same cluster incarnation, above the start timestamp and at or above every participant’s minimum commit timestamp. Write the terminal commit decision at the logical primary key through its owner's Raft group. This durable primary decision is the commit point. It makes all writes logically committed, even if their secondary locks still need to be resolved. Apply can return success after that decision is durable.
4. Complete secondary writes or rollbacks by resolving the primary decision. Resolve the primary key through the current shard map for each lookup or retry after a split or move. A timeout, missing status, or unreachable primary does not establish rollback. After an abandoned primary lease expires, a recovery request can atomically record rollback at the primary. For rollback, fence delayed prewrites at all participant keys, including those that had yet to prepare. Retain terminal decisions and rollback markers until unresolved intents and delayed requests are safe. Commit and rollback cannot both win.

Use a replicated timestamp oracle for fresh read timestamps and transaction start and commit timestamps. Allocation is monotonic across leader changes. After restore, use a new cluster incarnation to fence old requests and resume allocation above all retained MVCC timestamps. [Percolator paper](https://research.google/pubs/large-scale-incremental-processing-using-distributed-transactions-and-notifications/) · [TiKV timestamp oracle](https://tikv.org/deep-dive/distributed-transaction/timestamp-oracle/) · [TiKV Percolator optimizations](https://tikv.org/deep-dive/distributed-transaction/optimized-percolator/)

A definitive internal routing rejection proves only that the rejected phase had no effects. Gateway may refresh the route and retry that phase with the same transaction identity. Return a normal Apply result as-is. A timeout or disconnect after dispatch can leave the public result unknown, including when error details are lost. The SDK must surface uncertainty and avoid blind replay. A caller can add a unique receipt key guarded by absence in the same Apply. A matching receipt proves commitment and protects a deliberate replay of the same operation while the receipt is retained. Absence alone cannot settle an in-flight transaction.

## Public status

| Result | Meaning |
| --- | --- |
| Successful read with absent record | The key was absent at the read point. |
| Apply conflict | A listed precondition failed. The response identifies a failed check by its zero-based request index. The request publishes no mutations. |
| `InvalidArgument` | A malformed request, invalid range or field. An invalid page token includes the invalid-cursor detail. |
| `ResourceExhausted` | The request or result exceeds a size or count budget. |
| `FailedPrecondition` with cross-shard detail | A BatchGet spans several current shards. |
| `Aborted` with transaction-conflict detail | The transaction aborted without publishing user mutations due to a concurrent write or lock. |
| `Aborted` with read-view detail | The requested state is no longer available for that read. |
| `Unavailable` with unknown-commit detail | The server cannot determine an Apply outcome. A lost response can leave the same uncertainty. |

The authenticated public API returns public errors. Internal routing hints help the Gateway resolve ownership and do not form part of the public contract.

## Workload and split boundaries

These examples use the same byte-key, revision, range scan, and Apply operations. Key layout is a client choice. Co-locating frequently updated keys can make 1PC available. Splitting an atomic key group across shards routes subsequent updates through 2PC. The logical key resolves to the current owner, including for primary decisions and pending locks.

| Workload | Atomic or read scope |
| --- | --- |
| Resource reservation | Check a resource revision and reserve it with an absent reservation key, including when the records occupy different shards. |
| Ordered job queue | Scan ready jobs, then claim a candidate with a revision check and an absent lease key. The scan can traverse shard pages. |
| Flint grant consumption | Check the current account and client state, consume the grant, and add the token and any receipt in one Apply. |
| Flint account or credential uniqueness | Check an absent reservation and write both the reservation and the protected record in one Apply. |
| Flint recovery and cleanup | Guard changed account or credential state by revision. For expiry cleanup, scan the expiry index and use revision-checked deletes. |

Flashlight can spread one issuer's write workload across independent key ranges and use Apply for the keys that must change together. Shard-local reads and read views still determine how it lays out query data and indexes. Verify encoded records and expanded index batches against the Hitch limits. [Flint backend contract](https://github.com/anaregdesign/flint/issues/1) · [Flashlight database design](https://github.com/anaregdesign/flashlight/blob/main/docs/database-design.md)

## Internal RPCs

The cluster RPCs are for authenticated Gateway, Store, and placement identities. The authenticated peer identity must agree with the requested role and the expected instance. A routing descriptor contains a key range, shard identity, versioned ownership and membership, replica endpoints, and an optional leader hint. A hint guides routing and carries no ownership authority.

A routed Store request supplies the shard identity and epoch. The Store checks its applied state before serving a read or accepting a write. A typed routing rejection allows the same internal phase to be rerouted when the Store proves that phase did not take effect. It carries no verdict about other phases of the public transaction. Refresh the range map on stale epochs and reroute to a verified member on leader changes. Gateway clips a Store scan to the target shard’s assigned range. Pass the exclusive `after_key` for a continuation after a delivered key. An inclusive boundary continuation uses the clipped range start. Gateway budgets the full public response, including the read view and continuation. If Gateway trims returned records, it resumes after the last record delivered to the caller. Gateway advances to the next shard boundary after delivering all records from the exhausted portion of the current shard.

Raft transport authenticates the Store identities against the sender and recipient replicas. The payload uses the Raft implementation selected for all Stores in the deployment. A Raft message batch has at most 128 messages. Store KV messages and Raft message batches have separate 8 MiB encoded limits to leave space for routing metadata and Raft framing. RPC transport success reports delivery to the local Raft input path. Raft messages and persistent state establish votes, append acknowledgements, and commits. Catch-up and membership changes use the actual Raft replica state so an out-of-date routing cache does not fence a legitimate learner.

An incoming snapshot stream starts with one header followed by nonempty chunks of at most 1 MiB. The header includes the Raft snapshot message (including the sender term and membership state) without the bulk snapshot data. Stage the transfer and verify its declared byte length and digest before installation. Before staging chunks, match the header identities and snapshot index and term to the inner message and verify authorization against the Raft state and local replica lifecycle. Revalidate lifecycle and membership at acceptance. Install the result atomically once Raft accepts it and report success after durable installation of that snapshot. A failed or interrupted stream leaves the current state available for recovery.

Store KV Apply is the 1PC path. The transaction RPCs carry the start timestamp, cluster incarnation, logical primary key, and stable Gateway identity. The primary verifies the identity of a coordinator request against mTLS. Prewrite carries the original indexes of local checks. FinishPrimary serializes terminal decisions on the primary owner. Only the authenticated coordinator recorded at primary prewrite may request commit or explicit rollback of a prepared transaction. An authenticated coordinator can record explicit rollback even before the initial primary prewrite is applied. The durable rollback fences an in-flight prewrite. A Store recovering an expired lock requests a lease-checked rollback. GetPrimaryStatus reads the authoritative status, and ResolveLocks consults that decision before updating local keys.

Placement resolves a routing key or the first shard of an unbounded scan to the current descriptor. AllocateTimestamp supplies a timestamp and its cluster incarnation to Gateways and Stores. The placement implementation must publish range changes coherently. Bootstrap, membership orchestration, and split or relocation workflows are defined with the topology implementation. [Hitch online placement issue](https://github.com/anaregdesign/hitch/issues/9)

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
