# Hitch RPC contract

The schemas in `pb/proto/hitch/` define the wire types. This document defines the behavior behind those types. The optional public Gateway uses Connect RPC with binary Protobuf over mTLS. The Go SDK implements the same KV operations directly against authenticated Stores. Store KV, Raft transport, placement, and administrative procedures have their own authorization boundaries. See the [glossary](glossary.md) for component and protocol terms.

The failure model covers process and disk loss, partitions, and retried, reordered or lost requests, with correctly implemented authenticated coordinator and Store processes. A Raft group needs a live quorum to accept fresh operations. The SDK coordinator drives 2PC and confirms that all participants prepared before it requests commit. The Store serving the primary shard verifies the coordinator identity and the shard's durable state. The commit request carries no evidence of remote participant preparation, so the primary relies on the authenticated coordinator to enforce that rule. See [implementation checks](specification.md#v01-implementation-checks) for the corresponding release cases.

For topology choices, application-level receipts and retry examples, see
[Adopting Hitch](adopting.md) and the [Go SDK quickstart](../sdk/README.md).

## Direct SDK and optional Gateway

See the [SDK architecture](specification.md#direct-go-sdk-and-optional-gateway). The SDK and the optional Gateway's `KVService` share the Keyspace, request and response limits, consistency, Scan continuation, and Apply outcome semantics in this contract. The Gateway authenticates the public client and invokes the SDK in process.

Authorize a separately provisioned coordinator identity for the SDK's placement lookup, timestamp allocations, Store KV calls, and coordinator transaction procedures. Use these credentials for trusted application runtimes and for the Gateway's outbound SDK client. Authenticate ordinary client identities at the Gateway's public endpoint. Bind the coordinator ID in each transaction reference to the authenticated coordinator identity, including when a phase is retried after a route change. Keep the coordinator identity stable across credential rotation. Store-to-Store transport, recovery, and operator procedures retain their own authorization.

Treat an Apply as one logical operation. Reroute an internal phase with its original transaction identity where the protocol permits. Start a fresh transaction after an ambiguous dispatch only after the original attempt is known to have had no effects or has a durable rollback. If the SDK cannot resolve the outcome, return `ErrUnknownCommit`. A remote Gateway client whose Apply response is lost must treat the result as potentially committed. The Store retains primary decisions and recovers unfinished participant work after coordinator failure.

Online backup pins (`BackupAdminService`) hold each shard's MVCC `readFloor` at or below `min_active_backup_ts` without fencing foreground coordinator or Gateway admissions.

## Keyspaces, keys, and ranges

A logical Get, BatchGet, Scan or Apply carries `string keyspace` at field 1. Public wrappers carry the selector in the embedded operation. The SDK validates
the [ASCII name grammar](specification.md#keyspaces) before interpreting a token
or looking up a route. Store and Gateway each check the authenticated principal against its Keyspace grants. An SDK handle fills in an omitted request selector and rejects a
different selector with `InvalidArgument`. Reject an absent wire name. When the SDK inserts a bound name
into an empty selector, add the field tag, the encoded length, and the name bytes
to the message budget. A matching selector is already in the encoded size.

Internally, prefix a logical key with its exact Keyspace name followed by
`00`. For example, key `00 ff` in `app` has physical key
`61 70 70 00 00 ff`. Placement compares physical positions by unsigned byte
order. The Store uses that prefix to scope records, revisions, intents and
primary decisions. Public records return logical keys. The same logical key in
distinct Keyspaces identifies independent records even on a shared shard.

- Keys are nonempty byte sequences ordered by unsigned bytewise comparison. Values are arbitrary bytes, including an empty value.
- Public ranges are half-open within one Keyspace. An omitted start or end selects that edge of the Keyspace, and an omitted range scans the whole selected Keyspace. A present bound is a valid logical key. When both bounds are present, the start precedes the end.
- The initial limits are 16 KiB per logical key, 512 KiB per value, 4 MiB per encoded logical Protobuf request or response before framing, 128 keys per batch read, and 128 checks and mutations combined per Apply. A zero scan limit selects the default of 64 records. The maximum is 128. The encoded size limit also applies when a request has fewer entries. A physical key can occupy 16,449 bytes including the name and delimiter. Storage layouts must also leave room for MVCC and framing inside their Tarp limits.
- The SDK checks the encoded logical Apply after binding its Keyspace. A prepared request includes its 64-byte operation ID. Gateway transport permits up to 4 MiB + 1,024 bytes for RPC envelopes. On a prepared Apply the Gateway verifies and removes a 32-byte tag from the 96-byte ID before the same logical check. Both lengths use a single Protobuf length byte. A canonical prepared Apply at the logical limit thus occupies 4,194,336 bytes on this path. The transport allowance cannot be spent on additional mutations or values. The SDK checks this limit before sending Apply or ApplySingleShard, even with an explicit Keyspace. A local size rejection is definitive. A transport error after dispatch can still leave the result unknown.
- A record revision is an opaque, nonempty value compared for equality at a particular key in its Keyspace. Each successful put assigns a new revision to that key, including a put of identical bytes. Split, movement, and ordinary failover preserve stored revisions. Restore must prevent an old revision from matching a different state. Clients treat revisions as opaque data and must reacquire them when the recovery procedure invalidates previous revisions.

## Public RPC surface

Generate the KV, Messaging and admin clients from the public service files
plus `cluster/v1/messaging_public.proto` for shared delivery and policy values.
None requires Store routing, placement, transaction or Raft services.
Connect clients use mTLS and binary Protobuf. Every replica must authenticate
the same client URI and map it to the same Store principal.

| RPC | Contract |
| --- | --- |
| `KVService.Ping` | Refresh the Catalog over the authorized Direct connection. |
| `Get`, `BatchGet`, `Scan` | Require a bound Keyspace. A raw read uses the same binary response. |
| `PrepareApply` | Send the original request without an ID. Persist the original with the returned opaque ID. Preparation can allocate a timestamp but cannot write user data. |
| `Apply`, `ApplySingleShard`, `LookupApply` | Submit one decision, require 1PC, or inspect the saved decision respectively. The latter two use a nested request and return an outcome. Never manufacture IDs. |
| `OpenSnapshot`, `ReadSnapshot`, `CloseSnapshot` | Supply Keyspace and TTL in whole milliseconds. Subtract acquisition time from the remaining budget. Return the token on each read and close. Discard partial reads on `SNAPSHOT_EXPIRED`. |
| `AssignmentService.ReleaseAssignment` | Revoke the authenticated Consumer's live assignment at the specified generation, incarnation and epoch. Leave the durable ACK prefix unchanged. |
| `MessagingService.Subscribe` | Server stream. Pin the first incarnation, drop the initial offset on reconnect and keep the generation. A frame grants no ACK. |
| `SubscriptionSetService.SubscribeMany` | Bidirectional gRPC over HTTP/2. Open one set of assignments, receive deliveries by index, return credit using the index and frame ID, and ACK each assignment independently. |
| `Ack`, `Nack`, `Inspect` | ACK one to sixteen distinct completed ranges or one head range with atomic local effects. Retry only identical inputs. Nack a protected head with a reason. Inspect reads authorized live Group state. |
| `MessagingAdminService.Inspect`, `Control` | Inspect even missing Groups. Control uses the observed incarnation and revision. Rebalance performs an independent conditional assignment per partition. |

Publication is part of `Apply`. A standalone publication uses one `publish_only`
mutation at its ordering key. Never attach internal participant publications
to a mutation. The Gateway relays only public services. It stores no decisions,
snapshots, subscriber positions or delivery leases. Any replica can resume a
request carrying its original authenticated token.

## Point and batch reads

`Get` and `BatchGet` are linearizable. A missing key has an absent record.
Batch results follow input order, including duplicates and misses. For
multiple shards collect individual observations, then atomically validate
one guard per distinct key. Validate absence for every missing key. Retry
a changed set within the deadline. The validation point certifies the entire
result. Fail the whole call if the encoded budget is exceeded. Retain a
shard-local read view only on the single-shard path.

For [independent reads (#191)](https://github.com/anaregdesign/hitch/issues/191),
the SDK deduplicates and sorts the keys before dispatch. Direct partitions by
shard route. The Gateway client sends `BatchGet` with the optional
`Hitch-Single-Shard` header set to `1`. After authorization the Direct SDK
rejects a cross-shard chunk with `FailedPrecondition` and
`ERROR_REASON_CROSS_SHARD` before guard-only validation. It returns no route.
The single-shard hint has no effect on requests carrying a read view. Every successful
`BatchGet` still certifies one read point. Older Gateways can ignore the hint
and incur the original validation cost.

The Gateway client bisects a rejected chunk on that specific rejection or
`ResourceExhausted`. It keeps both halves within the original worker and
deadline. Stop at one key and propagate any remaining error without partial
results. Both backends limit each batch to 128 keys and 4 MiB per logical
message, with up to eight workers per call. Restore input order, including
misses, and clone repeated records. `BatchGetKeys` permits different read
points across these batches.

When a failed Direct batch cancels sibling workers, preserve the error
that stopped the read. For example, if the caller is still waiting and
the Store denies a Keyspace grant, report `PermissionDenied` even if a
worker handling an earlier key observes cancellation.

For a current point read, the serving Store uses a Raft read barrier to obtain a quorum-confirmed Raft read index and wait for ordered application through that index. It verifies the local replica, validates the target and ownership of every requested key, and captures an immutable MVCC read snapshot under the state-machine lock. For an unguarded read, only unresolved intents on requested keys prevent reading from this snapshot. A read supplied with a read view requires the entire shard to be free of unresolved intents. The read linearizes at the snapshot's applied Raft prefix, which includes the confirmed read index. Return the latest materialized version of each key in that snapshot, treating a delete as absence. This path needs no catalog timestamp allocation and leaves the durable read fence unchanged. A concurrent write can still commit after the chosen prefix.

When unresolved intents require a timestamped read, use a fresh read timestamp `r` and order a read fence through Raft. The applied command checks target and ownership and raises the shard's durable read fence to at least `r`. The Store opens the MVCC read snapshot at that applied point and releases the state-machine lock before looking up primary status. A later ordered 1PC command with a proposed commit timestamp at or below `r` must leave user state unchanged. The Store can propose the same attempt with a fresh timestamp. The resulting read returns the newest committed version at or below `r`.

If a request supplies a read view, the Store can select the timestamped read
path immediately when it has already applied unresolved intents. On the read
barrier path, it checks the snapshot used for the read.

An intent with start timestamp at or above `r` can only commit after `r`. For an older intent that can affect the result, the Store checks authoritative primary status. Rollback leaves the previous version visible. A commit at or below `r` supplies the intent's value or delete even before local finalization. A commit above `r` leaves the previous version visible at `r`. For a pending, missing or unreachable primary, wait or fail within the deadline. A pending primary may already have received a commit timestamp at or below `r`. An empty scan must account for intents on absent keys before advancing its cursor.

## Range scans and read views

`Scan` returns records in ascending key order. Each page reads at most one active shard at a linearizable point. The Store can use the same Raft read barrier as a current point read. It validates the target, ownership of the entire physical interval, and the continuation position under the lock that pins the MVCC read snapshot. If an intent overlaps the remaining interval, or the shard has any unresolved intents and the request supplies a read view, the Store uses a timestamped read with an applied read fence.

A scan that crosses several shards uses separate pages and therefore separate read points. An empty page can have a continuation if the scanned portion of a shard has no matching keys. A shorter page can have a continuation when the response budget is reached. Continue until the continuation is absent.

A scan continuation binds the Keyspace name, original logical range and cluster incarnation. A response returns it as `next_page_token` and the next request supplies it as `page_token`. It resumes strictly after the last fully consumed candidate when a page stops within a shard, or inclusively at the end of the exhausted shard when that boundary falls inside the original range. This distinction preserves a record whose key equals the split boundary. Any SDK instance in that incarnation can resume the scan after a split or restart. Malformed continuations, Keyspace or range mismatches, and pre-restore continuations receive `ERROR_REASON_INVALID_CURSOR`. A continuation gives no authority to access data. Clients treat the continuation as opaque. Writes between pages can change what a later page observes. Scan examines intents as well as committed versions, including intents on keys with no committed value.

Encode the version 2 Scan continuation with the one-byte Keyspace length, name bytes, and digest of the canonical logical bounds. Reject version 1 tokens. An exclusive position must identify a record key of 1 to 16,384 logical bytes. An inclusive shard boundary in the same Keyspace may use the bare Keyspace prefix and permits up to 16,384 logical bytes. Validate the position against the original bounds before routing. Bound the decoding size of scan continuations and read views. The continuation remains usable across SDK or Gateway replacement and TLS credential rotation in the same incarnation.

A Store returning `has_more` includes the last consumed physical position.
Stop after 1,024 candidates or 4 MiB plus one lookahead. Even an empty
page can advance inside a shard. Never advance past a withheld record
when budgeting the public page. An exhausted range has no continuation.

An unguarded Get, BatchGet, or Scan can use the MVCC read snapshot from the read barrier when its requested keys or remaining physical Scan interval have no unresolved intents in that snapshot. An overlapping intent requires a timestamped read, including primary status lookup when the intent can affect the result. Scan checks for an intent even when the key has no committed value.

A version 2 read view binds the Keyspace, shard, range epoch, cluster incarnation and observed mutation generation. Hash the four-byte big-endian name length followed by the Keyspace name bytes and reject older token formats. Keep a durable, shard-wide mutation generation and greatest applied user-mutation timestamp. Advance the generation when an applied command can change visible user state, including after materializing a secondary; preserve it for read fences and other commands that leave user state unchanged. Read both counters from the same local snapshot as the records.

Issue or accept a view only if the snapshot has no unresolved intents in the shard. A timestamped read additionally requires that the greatest applied user-mutation timestamp in the snapshot be at most `r`. An unresolved secondary can become visible through a remote primary commit without advancing either local counter. A snapshot containing a mutation above `r` cannot certify the state returned at `r` with its current generation. On an unguarded read, omit the view when it cannot be certified. On a guarded read, require exact token binding and generation equality and return the read-view rejection on any mismatch. This lets a follow-up read succeed on a quiet shard while permitting conservative invalidation when another Keyspace on the same shard changes. A continuation entering another shard requires a new view. Tarp snapshots remain local to one RPC.

For example, a client can scan index keys and use the returned view to fetch the corresponding records. Both calls must fit within the same shard. If a mutation occurs between the reads, the client retries the whole query page or uses a covering index. A covering index stores the fields needed for the result in entries returned by the scan.

## Subscription RPCs

Use the data-shard MessagingService in `hitch.cluster.v1`. Apply handles
publication. Store peers alone call Relay and VerifySource. Relay
binds one source target and term to a list of distinct FIFO prefixes.
VerifySource returns one position per requested key at one cut, in
order. A positive count also requires an ordered prefix digest. Count
zero requests metadata for [collection](design/producer-sequence.md).
Only an owned zero position proves emptiness. Relay returns one
receipt per confirmed key, preserving original offsets on replay
regardless of regrouping. Omitted keys stay pending.
Coordinators
consume via server-streaming Subscribe and unary Ack or Nack. Inspect
requires operator credentials or a live Group grant. Control requires
operator credentials and compares incarnation and administrative revision.
The coordinator can also use AssignmentService.ReleaseAssignment for
its own live lease. All six calls address one Topic partition through its
anchor. See [graceful handoff](design/assignment-release.md) for the optional
opening epoch check and waiting behavior, and
[durable subscriptions](design/subscriptions.md) for request fields,
response semantics, boundaries and examples.

For [SubscribeMany](design/subscribe-many.md), open a bidirectional
SubscriptionSetService stream. The Gateway authenticates a client and
checks access to each requested Keyspace. Its Direct SDK and any other
Direct coordinator route one physical stream to each destination Store.
The Store checks the coordinator grant and Group policy for each member.
Supply the generation and cluster incarnation for every member. Use
the aggregate event, byte and frame limits for backpressure. Credit,
Resume and Refresh commands do not move any durable cursor.

| Connect code | Meaning and response |
| --- | --- |
| PermissionDenied | Missing role or Group grant. Check the current policy. |
| InvalidArgument | Malformed operation, selector change, incompatible policy or offset above tail. |
| Aborted | A stale assignment, token, revision or cursor. Read Inspect and reconcile. |
| OutOfRange | History no longer available for ACK or administration. Subscribe sends an offset_expired frame. Explicitly choose a new start. |
| ResourceExhausted | Pressure, credit limit, exhausted slots or occupied quarantine. Relieve the cause before retry. |
| FailedPrecondition | Follow a typed routing redirect. A failed effect guard, nonlocal placement or isolated restore is terminal for this attempt. |
| Unavailable | Leadership change or a conflicting proposal. Retry the identical operation within its deadline. |

## Conditional Apply

The public `Apply` accepts checks and mutations over logical keys in one selected Keyspace. Each key inherits the request’s Keyspace name. The SDK routes the corresponding physical keys to their current shards and coordinates one transaction within that Keyspace. A shard split or replica move preserves the atomicity of that transaction. A new unprepared invocation evaluates the checks again. A prepared retry uses the saved identity.

Checks can require a key to be absent, present, or at an exact nonempty revision. Each check and mutation list contains a key at most once. A key may appear in both lists, at least one check or mutation is required, and a check-only request is valid. A check needs a condition, a certified shard read view or both. Reject an empty operation and unknown existence values. A selected put with zero bytes writes an empty value. Delete of an absent key succeeds as a no-op. A failed condition identifies any one failed check by its original zero-based request index and leaves all user records unchanged.

In 1PC, evaluate the checks against the state at ordered application. A leader read precheck can short-circuit a no-effect result using a quorum-confirmed snapshot. In 2PC, evaluate checks at the transaction's start timestamp and reserve the union of the shard's checked and mutated keys, including absent keys and keys used only as read guards. Reject conflicting intents and writes committed after the start timestamp, including intervening deletes, before preparing those keys. The reservations protect point conditions against concurrent writes between prepare and commit. All puts in either commit path share one revision. The SDK and Stores construct its bytes by appending the eight-byte unsigned big-endian commit timestamp to the transaction's cluster incarnation. This also reproduces the revision after a lost commit reply. The encoding is internal and clients compare revisions only for equality. Check-only and delete-only batches return an empty revision.

### Direct operations and guarded ranges

Save a serialized `PrepareApply` request before dispatch. A replacement
coordinator with the same authenticated identity can submit the exact request
or call `LookupApply`. Lookup never submits a mutation. A missing reply
remains uncertain until there is terminal evidence. The caller must not
construct an operation ID or edit a prepared body. The digest binds the
Keyspace, subject, incarnation, nonce, issue time, fixed mode and request.
A two-phase attempt also binds its allocated start time. The SDK binds a prepared Gateway token to its coordinator identity using an HMAC-SHA256 tag. Peers share a signing key independent of TLS leaf rotation. The Direct Backend verifies the request digest and incarnation after checking the tag. Explicit publications require that exact coordinator in the Topic publisher policy. See [retention](design/durable-decisions.md#retry-and-retention)
and [messaging](design/messaging.md).

`ReadSet.ObserveRange` reads a bounded complete interval including gaps and
attaches a shard read view to one routing key per observed generation.
Route an omitted lower bound from the smallest nonempty key, `00`.
With that bound omitted, an exclusive end of `00` contains no possible record.
Still check access, but attach no guard. Keep the guard for every empty
interval that could accept an insertion.
Validate the guard at ordered apply before effects. In 2PC accept a new guard
only on an intent-free shard, then prevent competing writes and splits until
its last local intent resolves. Exact prewrite replays are idempotent.
A concurrent change anywhere on that shard can cause a conservative abort.
At most 128 pages and 4 MiB of encoded observations and guards are accepted.
Use a [Snapshot](design/snapshot.md) for a fixed read-only cut.

### One-phase commit

Use 1PC when one shard owns every key at ordered application. The logical primary must be among the checked or mutated keys. The SDK generates a 16-byte attempt ID before dispatch and retains it while resolving the attempt. The Data Shard leader allocates commit timestamps from the Catalog or its [bounded clock lane](design/concurrent-pipeline.md) above its observed read and commit fences and the request's timestamp floor. When the leader batches proposals, it allocates one contiguous block and assigns timestamps in Raft log order.

After validating serving ownership, check the durable attempt receipt before evaluating a new proposal. Bind the original mode and request to the identity and reject conflicting reuse. At applied order, require the proposed commit timestamp to exceed the current read fence, phase floor, and prior commit timestamp. Check all conditions and pending intents, then publish the changes and terminal result together. Materialize both with their applied index in one Tarp batch. Preserve a failed condition's exact check index when recorded by the ordered apply path. A verified leader read precheck may return a failed condition or an absent-delete no-op from a quorum-confirmed snapshot without a write proposal.

If an ordered command's timestamp falls behind a fence or a prior commit, the command leaves user state unchanged. The Store may obtain a newer timestamp and propose using the same attempt identity within the original operation. After a lost response, query the current primary using the original identity. A saved public result is final. A durable rollback with no public result permits a fresh attempt. An unknown status still permits a delayed dispatch to win. To start over after an ambiguous dispatch, fence the original identity with coordinator rollback and inspect the winning decision. Return an unknown outcome if the original decision cannot be established.

### Percolator two-phase commit

Every cross-shard request follows the [same commit protocol](design/atomic-commit.md).
A route cache hit may avoid a lookup. It cannot change the authority of a prewrite.

1. Allocate a transaction start timestamp and choose a logical primary key from the transaction's keys. The SDK sends one prewrite for the primary and the other participating keys in its current shard. The Store records the complete list of keys and the authenticated coordinator identity with that prewrite so recovery can track outstanding work.
2. Prewrite each remaining participating shard. The SDK may overlap these prewrites with the primary request, and may wait for the primary shard first under contention. Through its Raft group, persist the checked-key locks and any provisional values along with the applied index. A successful prewrite prepares all its submitted keys. Retry by logical key after refreshing placement. Repeating a prepared key with the same condition, original index and mutation preserves its original intent and timestamp bound. Reject conflicting reuses of the same identity. On a failed check or conflict, confirm rollback at the primary before returning a definite failure or removing secondary intents.
3. Wait for durable prewrite acknowledgements covering every distinct logical key in the manifest. The SDK keeps that coverage across regrouping. Allocate a commit timestamp in the same incarnation only after those acknowledgements, then require it to exceed the start timestamp and satisfy every returned minimum. For each new intent take the maximum of the start timestamp and the participant's applied read fence. When a Messaging policy is active, include the participant's last commit timestamp in this maximum to order private source changes even when the public key has not changed. The minimum is the successor of this maximum. If there is no successor, reject the new intent. Exact replays keep their saved minimum even at exhaustion. Return the maximum of the participating keys' minima. The SDK verifies its allocation against the returned minimum before sending the commit request. The primary admits commit only for the recorded coordinator and a matching pending 2PC record. Persist the decision and the primary's own effects in one Raft apply. That is the commit point. Apply can return success before secondary cleanup.
4. Resolve secondary intents according to the primary decision. Route the primary status lookup using the current shard map, including after a shard split or replica move. On commit, give each put the shared revision and release every guard. On rollback, fence delayed prewrites at all participant keys, including keys that had yet to prepare. The transaction recovery worker on the Store serving the primary shard enumerates the persisted manifest and retries unresolved work with bounded backoff after coordinator loss. Keep primary decisions and per-key fences in v0.1 unless a durable reclamation watermark rejects every older phase and all affected intents have been resolved.

For [#190](https://github.com/anaregdesign/hitch/issues/190), `FinishPrimary`
resolves only the primary key. If A and B prepare together and C prepares
elsewhere, the SDK must include both B and C in lock resolution, even for
guard-only validation. After a primary decision, allow one bounded wait for
resolution across all participating shards. A timeout leaves the decision
unchanged and the Store responsible for recovery. Replaying the exact saved
`Apply` can resume resolution. `LookupApply` remains read-only.

For saved 2PC operations, the first durable rollback records at most one of
the failed check index and a transaction conflict. Only the coordinator can
supply either detail. Return the recorded verdict on dispatch and lookup,
including when another dispatch observed a different conflict or condition.
Expiry carries neither detail. Never infer a conflict from a bare rollback.

The leader of the primary shard's Raft group controls expiry. For a transaction without a terminal decision, it uses its monotonic clock to wait a full transaction timeout from its first expiry observation under the current leadership. A successor or the leader of the new primary shard after a split starts a fresh wait before making its own proposal. Retries under one leader preserve the existing deadline. At application, check identity and ownership, and validate the proposing term against the expiry entry's term. An entry the old leader legitimately proposed can still apply after election. Followers never compare local clocks to an expiry deadline. After the full wait, the decision can fence a missing primary so that secondary intents from an overlapped prepare can be rolled back. An unreachable primary, missing status, or caller timeout cannot certify rollback. When expiry races commit, the first ordered terminal decision wins and both calls return it.

Advance the catalog's durable timestamp high-water mark through Raft before
serving timestamps from a reserved window
(`HITCH_STORE_CATALOG_TIMESTAMP_WINDOW`). In `AllocateTimestamp`, zero
`count` defaults to one. The response contains that many contiguous
timestamps, each strictly greater than the optional `min_after_ts` floor,
under a quorum-confirmed Catalog leader term. Two-phase transactions allocate
`start_ts` and `commit_ts` this way. After restore, use a new incarnation and
resume allocation above all retained timestamps and fences.
[Percolator paper](https://research.google/pubs/large-scale-incremental-processing-using-distributed-transactions-and-notifications/) · [TiKV timestamp oracle](https://tikv.org/deep-dive/distributed-transaction/timestamp-oracle/)

A definitive internal routing rejection proves only that the rejected dispatch had no effects. It cannot settle an earlier dispatch whose response was lost. The SDK may refresh the route and retry a phase with its original transaction identity. Return a normal Apply result as-is. An Apply timeout or disconnect after dispatch can leave the public result unknown, including when error details are lost. The SDK disables HTTP redirects and middleware replay for Apply and surfaces uncertainty. A caller can add a unique receipt key guarded by absence in the same Keyspace and Apply. A matching receipt proves commitment and protects a deliberate replay of the same operation while the receipt is retained. Absence alone cannot settle an in-flight transaction. [Go HTTP client redirect behavior](https://pkg.go.dev/net/http#Client.Do)

## Public status

| Result | Meaning |
| --- | --- |
| Successful read with absent record | The key was absent at the read point. |
| `ApplyResponse.condition_failed` | A listed precondition failed. The response identifies a failed check by its zero-based request index. The request publishes no mutations. |
| `InvalidArgument` | A malformed request, invalid range or field, including an empty Apply or an invalid Put value over 512 KiB. An invalid scan continuation includes `ERROR_REASON_INVALID_CURSOR`. |
| `ResourceExhausted` | The request or result exceeds an encoded size or count budget. For a valid Keyspace, Apply checks logical size and the combined 128-operation cap before individual keys and values. Publication payloads also have their own 512 KiB budget. |
| `FailedPrecondition` with cross-shard detail | `ApplySingleShard` spans several current shards. |
| `FailedPrecondition` with operation-expired detail | Replay admission is closed and no result remains. The original decision cannot be inferred. |
| `Aborted` with transaction-conflict detail | The transaction aborted without publishing user mutations due to a concurrent write or lock. |
| `Aborted` after a confirmed expiry rollback | The transaction published no mutations. The caller may submit a fresh Apply. |
| `Aborted` with read-view detail | The requested state is no longer available for that read. |
| `Unavailable` with unknown-commit detail | The server cannot determine an Apply outcome. A lost response can leave the same uncertainty. |

The authenticated public API returns public errors. Internal routing hints help the SDK resolve ownership and do not form part of the public contract.

## Workload and split boundaries

These examples use the same byte-key, revision, range scan, and Apply operations. Key layout is a client choice. Co-locating frequently updated keys can make 1PC available. Splitting an atomic key group across shards routes subsequent updates through 2PC. The Keyspace name and logical key resolve to the current owner, including for primary decisions and pending locks.

| Workload | Atomic or read scope |
| --- | --- |
| Resource reservation | Check a resource revision and reserve it with an absent reservation key, including when the records occupy different shards. |
| Ordered job queue | Scan ready jobs, then claim a candidate with a revision check and an absent lease key. The scan can traverse shard pages. |
| Flint grant consumption | Check the current account and client state, consume the grant, and add the token and any receipt in one Apply. |
| Flint account or credential uniqueness | Check an absent reservation and write both the reservation and the protected record in one Apply. |
| Flint recovery and cleanup | Guard changed account or credential state by revision. For expiry cleanup, scan the expiry index and use revision-checked deletes. |

Flashlight can spread one issuer's write workload across independent key ranges and use Apply for the keys that must change together. Shard-local reads and read views still determine how it lays out query data and indexes. Verify encoded records and expanded index batches against the Hitch limits. [Flint backend contract](https://github.com/anaregdesign/flint/issues/1) · [Flashlight database design](https://github.com/anaregdesign/flashlight/blob/main/docs/database-design.md)

## Internal RPCs

### Procedure authorization

| Procedure | Authenticated caller role |
| --- | --- |
| Store `AssignmentService.ReleaseAssignment` | Coordinator with the current Group grant and lease |
| Gateway `KVService`, `hitch.messaging.v1.MessagingService` and `hitch.messaging.v1.AssignmentService` | Client with matching Keyspace and applicable Topic and Group grants |
| Gateway `hitch.admin.v1.MessagingAdminService` | Operator with an explicit grant for the target Keyspace |
| `StoreKVService`, transaction `Prewrite`, and coordinator `FinishPrimary` | Coordinator |
| `LookupShard` | Coordinator, Store, Operator |
| `AllocateTimestamp`, `GetPrimaryStatus`, and `ResolveLocks` | Coordinator, Store |
| `GetTerminalPrimaryStatus`, `ReconcileStore`, `RaftTransportService`, `StoreMergeService`, and expiry `FinishPrimary` | Store |
| `TopologyAdminService`, `BackupAdminService`, `StoreBackupService`, and `CredentialAdminService` | Operator |

Credential rotation targets one instance directly. The receiving service also
validates the asserted identity, target or transaction as required by the
procedure.

### Store routing and reads

A shard route contains a key range, shard identity, versioned ownership and
membership, replica Store endpoints, and an optional leader hint. A hint
helps select a replica. The receiving Store checks applied ownership.

Reject a target for a different cluster incarnation with `FailedPrecondition`. For a transaction, its reference and target must both match the serving incarnation. On restore, discard cached routes and obtain the current incarnation for new work. Keep the original identity on any outstanding phase. A rejection from the restored cluster cannot settle the outcome of a write in its predecessor.

A routed Store request supplies the shard identity and epoch. The Store checks its applied state before serving a read or accepting a write. A typed routing rejection allows the same internal phase to be rerouted when the Store proves that phase did not take effect. It carries no verdict about other phases of the public transaction. Refresh the shard route on stale epochs and reroute to a verified member on leader changes. `StoreKVService` Get, BatchGet and 1PC Apply accept the public request with its logical keys. The Store validates each resulting physical key against its applied ownership. For 1PC, a mismatched public and transaction Keyspace name returns `InvalidArgument` before any effects.

Timestamped read fences are ordered with each shard's replicated MVCC read floor. A fence below the floor cannot read from pruned history: the Store tries one fresh Catalog allocation under the original request deadline or returns a retryable failure. Reads already pinned before the floor advance continue on their immutable view. Pruning does not change public revisions, read-view generations, or the retention contract for transaction decisions. The floor follows the shard through checkpoints, splits and moves; a logical restore starts at the cut timestamp in its new incarnation.

For a Store Scan, let `P` be the selected name followed by `00`. Translate
a present logical bound `b` to `P || b`. Use `P` for an omitted start and the
name followed by `01` for an omitted end. Look up the lower position and
intersect the interval with the current owner. Pass the intersection as
`physical_range` and set `string keyspace` at field 2. Require a valid start
in the selected Keyspace, an end in that Keyspace or its exclusive sentinel,
and `start < end` within the shard range. The Store returns logical record keys.

To continue inside a shard, pass the last fully consumed candidate in `physical_after_key` as an exclusive position. When an exhausted shard ends inside the scan interval, resume inclusively at its exact physical boundary. Re-resolve each position under the current route and stop at the Keyspace or requested upper bound. The SDK budgets the entire response page. If it trims records, it resumes after the last delivered record.

### Raft transport

Raft transport authenticates the Store identities against the sender and recipient replicas. Check the persisted cluster incarnation on every shard target, Raft batch, and snapshot header, including after restore when numeric IDs can match their former values. Within an incarnation, allocate fresh replica IDs for replacement peers and persist their retirement so a delayed message cannot resurrect one. The payload uses the Raft implementation selected for all Stores in the deployment. A Raft message batch has at most 128 messages. Store KV messages and Raft message batches have separate 8 MiB encoded limits to leave space for routing metadata and Raft framing. RPC transport success reports delivery to the local Raft input path. Raft messages and persistent state establish votes, append acknowledgements, and commits. Catch-up and membership changes use the actual Raft replica state so an out-of-date routing cache does not fence a legitimate learner.

For each destination Store, dispatch for the catalog Raft group has independent
capacity and execution. The primary shard dispatcher may batch ready messages
from multiple shard Raft groups. A group outside an active batch can use the
standby dispatcher once the primary has waited one default heartbeat interval
of 100 ms. Retain message order within each group and charge queued and
in-flight messages to the same destination budget. Snapshot transfer has its
own dispatch path.

The receiver queues work for a group in bounded turns and applies Raft Ready
state before checking membership for the next message. A membership removal
therefore takes effect during a batch.

If an RPC batching shard Raft group messages reports a typed stale-membership
rejection, retry each affected group at most once within the original RPC
deadline. Retired pending messages release queue capacity when a replacement
replica begins sending, while already-sent messages retain their charge and
order until the active RPC completes.

An incoming Raft snapshot stream (`format_version = 12`) starts with one `SnapshotHeader` (`total_chunks`, `start_chunk_index`, `total_entries`, `payload_length`, `payload_sha256`) followed by indexed `SnapshotChunk` frames (`chunk_index`, `section`, `chunk_sha256`, `data`) of at most 1 MiB. Senders may query `QuerySnapshotProgress` before streaming to resume an interrupted multi-GiB transfer from `verified_chunks` / `verified_bytes`; no application bytes or local paths appear in the inner Raft message. Reject incompatible Raft envelopes before admitting them. Authenticate the header against the Raft state and local assignment before staging chunks. Verify per-chunk and total SHA-256 digests, prepare a full new application generation outside the replica loop, and revalidate lifecycle, membership and target before accepting it. Publish and fsync the shard artifact before recording the Raft pointer and truncating its log, then select the prepared application generation before acknowledging success. After interruption, a durable pointer lets reopen complete the application publication.

If the receiver has already durably applied the same authorized snapshot, it can acknowledge an identical retry without installing it again. Identity includes index, term, effective Raft membership, length and digest. If a later state supersedes the incoming snapshot before installation, reject it and let normal Raft progress report the newer position. Never roll the state machine back to acknowledge a retry. The encoded frame limit is 1 MiB plus 64 KiB for framing and bounded metadata. [Checkpoint budgets](operations.md#checkpoint-budgets-and-format) · [etcd Raft integration](https://github.com/etcd-io/raft/blob/main/README.md)

### Split admission and retry

An accepted split may defer new parent proposals during its bounded admission
window. This does not change KV outcome, revision, or continuation semantics.
Only a durable parent decision can fail an admitted split before fencing:
the oversized-seed decision, or an expired pre-fence window for an
automatic split. An expiry and a fence use the same exact step identity in
parent Raft. A prior durable fence wins, even if its response was lost.
The Catalog operation detail can report a transient deferral, an unresolved
fence, or a voter still bootstrapping after publication; it is not proof of
ownership. Resume by the original topology operation ID.

### Transaction phases and recovery

Store KV Apply is the 1PC path. The transaction reference carries
`string keyspace` at field 1, cluster incarnation, logical primary key
and stable coordinator identity. A 1PC reference carries its attempt ID and operation binding,
and a 2PC reference carries its start timestamp. Write sets, manifests and
resolution lists carry raw logical keys in that Keyspace. Use the original
Keyspace name and logical primary key for every status lookup, including
after split or relocation.

The primary verifies coordinator operations against mTLS. Prewrite carries
the original indexes of local checks. FinishPrimary serializes decisions
on the primary owner. Only the recorded coordinator may commit a pending
transaction or request coordinator rollback. A matching authenticated
coordinator may fence a missing transaction with a durable rollback before
a delayed 1PC or primary prewrite arrives. Store recovery uses the explicit
expiry mode. Reject missing or unknown rollback modes. ResolveLocks
consults the primary decision before updating local keys.

For an authenticated Store, the primary can return a durable terminal
decision directly after matching the original transaction and current shard
target in the applied state. Pending, unknown and coordinator status requests
use the fenced read. A durable primary decision can enqueue bounded recovery
work immediately. The periodic scan recovers work following leadership
changes and restarts. Recovery groups secondary keys by their current owner
and retries incomplete groups through fresh routes. Each worker handles one
participant range per turn and returns unfinished work to the queue with its
confirmed progress.

Store recovery may first try a known replica using a locally applied catalog
route with a short deadline. The receiving Store verifies the exact current
target and ownership before using it. If the hint fails, look up the current
route on the catalog and group the remaining keys under that route.

Verify the claimed coordinator on every prewrite and coordinator decision, including at secondaries. A local lock or rollback marker is identified by incarnation, Keyspace, logical key and transaction start timestamp. Resolve the primary outside the state-machine executor, then propose the immutable terminal decision with the lock identity. Apply rechecks ownership and that the exact lock or marker still matches before changing state. Raft apply never waits for another shard or depends on the replica's local clock.

By default, `sdk.NewDirectClient` and Gateway enable cached primary finish routing
and up to eight concurrent shard prewrites per two-phase `Apply`
(`DisableCachedPrimaryFinishRoute` / `HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE=false`
and `ParallelSecondaryPrewriteLimit=1` /
`HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT=0` restore fresh-route lookup
and serial prewrites). The Store always verifies target ownership; a structured
stale-route rejection goes to a fresh Catalog lookup without spending a
fresh-route retry. An ambiguous decision still uses authoritative routing for
`GetPrimaryStatus`. Concurrent primary and secondary prewrites join completely
before `FinishPrimary` commits or rolls back, and aged orphan secondary intents
whose primary never prepared expire deterministically after the primary lease.

`TransactionService.GetTerminalPrimaryStatus` and batch-capable `TransactionService.ResolveLocks` (`repeated ResolveLocksEntry`) are part of the canonical `pb/v0.8.0` wire contract. After `FinishPrimary` commits or rolls back, the authenticated coordinator sends `pushed_primary_status` in batched `ResolveLocks` entries to each owner of secondary keys, including the primary shard when applicable. Each owner validates the incarnation and the `start_ts` and `commit_ts` bounds before materializing. When the status is omitted, as in Store recovery, the owner uses `GetTerminalPrimaryStatus`. A missing terminal record does not prove rollback. Only an exact durable outcome permits resolution. Pending reads and reads with a read view retain their usual fences. Store startup enables shared journaling on new Stores, terminal resolution on reads (`HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ=true`), batch terminal resolution (`HITCH_STORE_BATCH_TERMINAL_RESOLUTION=true`), and Catalog timestamp windows (`HITCH_STORE_CATALOG_TIMESTAMP_WINDOW=8192`) by default.

With opt-in transaction retirement, a replicated allocator seal prevents an
old start from creating new work once the shard has drained. An unknown
sealed 1PC start returns `Unavailable`; a prewrite that would create a new
intent for a sealed start conflicts. Neither result defines the outcome of an
earlier ambiguous dispatch. Exact accepted phases and terminal status stay
replayable. After certification the shard may omit a per-key rollback marker:
the seal prevents that prewrite, and an authenticated replay of primary
rollback remains a no-op on a key without the intent. Missing primary status
remains unknown, not rollback or success.

### Placement and topology

The initial Stores host the three voting replicas of the catalog Raft group. The catalog contains the shard map, timestamp high-water mark, Store registry, and topology operations. Reserve Raft group ID 1 for the catalog. Its snapshot envelope uses range epoch 1 and the applied membership version. Give user shards distinct IDs and expose only their ranges through `LookupShard`. `AllocateTimestamp` supplies both the timestamp and its incarnation. Serve catalog lookups and operation status through a linearizable read of the catalog. Configure all three seed Store endpoints. A seed unable to serve the authenticated procedure returns `Unavailable` so the caller can try another seed within its deadline.

The Catalog partitions the physical position domain across Keyspaces. A
`LookupShardRequest.physical_key` is the Keyspace name, `00`, and a logical key.
A name plus its delimiter can identify a boundary. An omitted lower bound
starts at the minimum position `30 00`; an omitted upper bound extends
through the physical domain. Explicit shard bounds and
`SplitShard.physical_split_key` require valid physical positions above that
minimum. A split at `orders || 00 || 80` assigns that exact logical key to the
child. Require the boundary strictly inside the parent range.

Bootstrap the original voters once from provisioned Store and replica identities, matching canonical seed endpoints and ordered initial ranges, and a fresh incarnation input. Derive the effective incarnation from the common layout and, on restore, the backup manifest. Persist the local Store ID and effective incarnation before opening the initialized data, and require a matching quorum to publish the initial map. A joining Store on fresh storage looks up the minimum position `30 00` through an authenticated seed to discover the effective incarnation, binds it durably, and waits for registration. Operators can use the same seed lookup to obtain the current incarnation and a lookup at the intended physical location to obtain the target of a split or move.

An operator calls `SubmitTopologyChange` with a fresh 16-byte request ID and the incarnation. Registration verifies the candidate endpoint's mTLS Store identity and binds its ID to that origin. A split or move must match the current range and membership versions. Serialize changes affecting the same shard. The catalog durably records the operation before acknowledging it. Duplicate submission of the same intent returns its recorded state, even if its original target has since changed. Reuse of the ID with different parameters returns `AlreadyExists`. After a timeout, poll `GetTopologyChange` or resubmit with the same ID. An unknown ID in the current incarnation returns `NotFound`. Requests for another incarnation return `FailedPrecondition`. Keep accepted operation IDs and their terminal status for the incarnation in v0.1.

Each registered Store polls `ReconcileStore` on the catalog endpoints. The catalog delivers one assigned step at a time and can redeliver after a disconnect. It records per-Store completion separately from operation status. A joining Store can receive its first learner assignment this way. The Store checks its own assignment, incarnation, and group state before acting. For a group state change, a leader reports its committed and applied step. For child bootstrap, each assigned voter reports only after persisting its seed and completing a quorum read barrier on the child. Persist step identity with each transition so a replacement leader can confirm it. The catalog validates each report against the recorded change, step and reporting Store. Duplicate or delayed reports update only the corresponding assignment. Record terminal failure only when the operation can safely end with a coherent serving map.

| Change | Durable progress and completion |
| --- | --- |
| Split | Keep the lower range on the parent shard. Allocate a Raft group for the child shard and fresh replica IDs on the same Stores. Size the encoded child seed from a pinned parent snapshot, then compare the proof against the preceding applied index and the exact assignment in the parent fence proposal. An oversized proof that still matches records a durable rejection without fencing; the `REJECT_SPLIT_SEED` report makes the operation terminal in the catalog. A stale proof makes no ownership change. An admitted fence preserves recoverable upper-range state, including versions, locks, decisions and fences. Co-located child voters bootstrap via local storage seek on the fenced parent snapshot (`0` loopback network transfer) before publishing both contiguous descriptors once a majority report child bootstrap. |
| Merge | Require adjacent shards `[a,m)` and `[m,z)` on matching voter Stores. Wait for the right-hand source shard to drain open intents and recovery work (`DEFER_MERGE_QUIESCE` / `EXPIRE_MERGE_QUIESCE`), then commit irreversible `FENCE_MERGE_SOURCE` on the right shard, stream its verified MVCC versions, `1PC`/`2PC` terminal receipts, and watermarks via `StoreMergeService.ExportMergeSource`, apply `ABSORB_MERGE_SOURCE` on the left shard advancing range `[a,z)` and monotonic watermarks, publish the merged route atomically in the Catalog, and retire the merged source replicas (`RETIRE_MERGE_SOURCE`). |
| Move | Allocate a fresh replica on a registered Store outside the group membership. Stage the replica and commit learner addition. A destination that missed staging can bootstrap on `PROMOTE_LEARNER` only for its exact assigned learner. Reject retired or mismatched replicas. Propose learner addition only for the current target and an ID outside both voters and learners, so a delayed `ADD_LEARNER` cannot demote a voter. Require leader progress `Match` through the nonzero learner-addition index before promotion. The latest log tail and applied index can still differ. Use Raft configuration changes to promote the learner and remove the outgoing voter. Transfer leadership to the incoming voter and have it commit and apply a no-op Raft proposal before proposing removal. A delayed transfer report establishes a past event. If leadership changes before removal, re-establish eligibility before proposing it. Publish the applied membership version at each change. Mark complete after the replacement is a voter and the outgoing replica has been removed. |

Stores report `StoreCapabilities` (`min_protocol_version`, `max_protocol_version`, `min_storage_format`, `max_storage_format`, `build_version`) on `ReconcileStore`, receiving `active_protocol_version` and `min_active_backup_ts`. `TopologyAdminService.GetClusterProtocol` inspects cluster protocol state and `UpgradeClusterProtocol` advances `active_protocol_version` monotonically only when every registered voter and active shard supports the target version. `BackupAdminService` (`BeginOnlineBackup`, `RenewOnlineBackup`, `ReleaseOnlineBackup`, `GetOnlineBackup`) manages lease-bounded `BackupPin` safe points and `StoreBackupService.ExportBackupRange` streams clipped `[shard_start, shard_end)` records and digests at `backup_ts`.

Begin with an active, format-6-compatible backup ID returns its original
cut and expiry even if the caller supplies a different valid TTL. Only
renewal can extend the lease. A fresh or expired ID needs a new cut above
the high-water mark. The Catalog rejects a new cut or a legacy pin above
`MaxUint64 - 2` with `OutOfRange` to leave a usable successor after restore.
With bounded clocks, exhaustion of the clock horizon before the Catalog
command returns `ResourceExhausted`, including on a retry.

Begin and renewal require a positive TTL of at most 24 hours. Renewal and release require the exact nonzero `expected_backup_ts` from Begin. Mismatched active cuts return `FailedPrecondition`. If the pin is gone, renewal fails and release succeeds idempotently.

The parent split fence precedes child service. Retain the split seed's frozen state through parent replay and parent Raft snapshots until all still-assigned child voters have bootstrapped. Hold parent range and membership changes that would remove access to this seed. A missed voter can replay its bootstrap assignment even after publication and recover its split seed through the parent quorum without needing a child leader. Pin the frozen state before exporting it, then scan only its interval while the active parent can apply unrelated commands. A cancelled export releases its local Tarp snapshot. A later attempt can reproduce the same bytes for the same split checkpoint. A child with a quorum can relocate a missing voter through the ordinary replica move path and retire that assignment. Raft snapshot transfer stays within one Raft group.

For moves, only peers authorized by committed membership or an assigned learner bootstrap can receive peer traffic. A process that restarts with a retired replica must verify its assignment before rejoining. Qualification injects failure after each durable transition and reuses the original operation ID. [Hitch online placement issue](https://github.com/anaregdesign/hitch/issues/9)

Automatic topology does not extend the public KV or operator Protobuf
schemas. Store peers use the matching release's `TopologyStepKind` in
`ReconcileStore`. Advisory reports do not advance or fail the operation.
For an automatic split, the parent reports
`TOPOLOGY_STEP_KIND_EXPIRE_AUTOMATIC_SPLIT` only after Raft durably records
expiry before the parent fence. If the fence was recorded first, reconcile
that decision instead.

The private mTLS control can only wake the Catalog's policy reconciler.
An admitted move is bound to the exact published child, outgoing
voter and destination in the split's plan. It uses the same membership
protocol above after all voters finish child bootstrap and has its own
operation ID. Operator status separates the fixed split decision from live
bootstrap and relocation diagnostics. An unsuccessful relocation does not
reassign ranges or reverse publication. See
[automatic split execution and placement](operations.md#automatic-split-execution-and-placement).

## Administrative credential rotation

An operator connects over mTLS to the specific Gateway or Store and sends its target identity and the desired public credential generation. Set exactly one target (a nonzero Store ID or a nonempty Gateway ID) and a 32-byte `desired_generation`. A malformed request returns `InvalidArgument`. An authenticated caller without the operator role receives `PermissionDenied`. A target mismatch returns `FailedPrecondition` before reading the files.

For a Store, hash the ASCII bytes of `hitch-credentials-v1`, a single zero byte, the certificate chain list, and the trust anchor list with SHA-256. For a Gateway, hash `hitch-gateway-credentials-v1`, a single zero byte, the server certificate chain list, each outbound certificate chain list in ascending (role, ID) order, and the trust anchor list with SHA-256. Encode each list as its certificate count followed by the byte length and DER bytes of each certificate. Encode counts and lengths as unsigned 32-bit big-endian integers. Use the served chain in leaf-first order. Deduplicate the configured trust anchors by DER and sort them in ascending unsigned byte order. An operator can compute this digest from public material, including for a trust-only change.

Serialize rotations per instance. If the requested generation is already active, return it immediately. Otherwise capture the configured key pairs and trust bundle, validate the captured set and compare its generation with the request. Publish the set atomically for fresh server handshakes and new work. Gateway requests already in flight can finish with the SDK instance they acquired before rotation. A peer attempting to resume a session from an older generation must complete a full handshake under the active generation. On a lost response, the operator can resend the same target and generation and verify the result with a fresh handshake. [Go TLS configuration](https://pkg.go.dev/crypto/tls#Config)

On candidate failure the active set remains in use. Return `CredentialRotationFailure` with the active generation observed for that attempt. Use `Unavailable` with `REPLACEMENT_UNAVAILABLE` when the configured files cannot be read, and `FailedPrecondition` with `INVALID_REPLACEMENT` for invalid credentials or `GENERATION_MISMATCH` for valid files from a different generation. See the [credential rotation procedure](specification.md#credential-rotation) for overlapping trust and draining existing connections.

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

The Go module pins both generators. Regeneration must reproduce the committed generated files. After the contract lands, release the module independently with a `pb/vX.Y.Z` tag, then verify the exact version from a separate Go module with the development workspace disabled before updating consumers.

## Verification

- `Hitch.AtomicCommit.replay_rollback_reason` preserves the winning rollback reason throughout the retention window.
- `Hitch.Batch.secondary_coverage` and `Hitch.Batch.unknown_no_push` cover the resolution targets once the primary decision is known and the absence of a push without it.
- `Hitch.KV.missing_primary_keeps_intent` and `Hitch.KV.resolved_secondary_stays_resolved` cover a missing primary and a duplicate resolution.
- `Hitch.Batch.validate_iff`, `Hitch.Batch.independent_split` and `Hitch.Batch.view_preserved` cover cross-shard dispatch with and without a read view.
- `Hitch.Decisions.consistentBatch` relates successful validation of every distinct key to one read point.
- `Hitch.CapacityBoundaries.fresh_learner_proposal_iff` checks freshness and membership before addition.
- `Hitch.CapacityBoundaries.promotion_does_not_require_tail` distinguishes the committed learner-addition index from the latest log tail.
- `Hitch.Documentation.Client.public_client_admitted_only_to_gateway_kv` Limits client credentials to the modeled public KV procedure group.
- `Hitch.Documentation.Client.timestamp_allocation_admits_only_coordinators_and_stores` Defines the modeled role check for timestamp allocation.
- `Hitch.Documentation.Client.timestamp_allocation_uses_wire_count_default` Checks the returned count for a successful reservation, with wire zero defaulting to one.
- `Hitch.KV.allocation_strictly_above_floor` Keeps every timestamp in an allocated block above the high-water mark and requested floor.
- `Hitch.KV.prepared_gateway_budget` relates verified, tagged Apply sizes to the logical coordinator check.
- `Hitch.KV.apply_count_overflow` classifies an excessive operation count as a budget error.
- `Hitch.KV.new_prewrite_bound` includes the optional Messaging source fence on new intents.
- `Hitch.KV.prewrite_preserves_existing_bound` and `Hitch.KV.prewrite_exhaustion` cover replays and exhaustion.
- `Hitch.KV.validated_scan_record_requires_key` excludes empty and oversized exclusive positions.
- `Hitch.KeyspaceConfig.guardedStartPreservesKeys` covers normalized lower bounds.
- `Hitch.Operations.OnlineBackup.active_backup_retry_preserves_cut` checks the active backup ID path.
- `Hitch.KV.admitted_apply_satisfies_contract` Checks the modeled operation and message budgets for admitted Apply.
- `Hitch.KV.batch_read_one_applied_prefix` Preserves ordered BatchGet results from one applied shard prefix.
- `Hitch.KV.v2_scan_cursor_requires_exact_scope` Requires the decoded version 2 cursor name and the token scope to match the request Keyspace.
- `Hitch.KV.scan_token_cannot_cross_context` Binds a resumed cursor to the original incarnation, Keyspace and range.
- `Hitch.KV.unresolved_intent_prevents_certification` Prevents read-view certification while the modeled shard has unresolved intents.
- `Hitch.KV.one_phase_duplicate_returns_exact_receipt` Returns the original modeled receipt for a duplicate 1PC attempt.
- `Hitch.KV.phase_commit_requires_every_participant` Requires the trusted SDK coordinator to cover all durable prepares before requesting commit.
- `Hitch.KV.ambiguous_apply_only_retries_after_durable_no_effect` Prevents fresh attempts when an earlier ambiguous dispatch may still take effect.
- `Hitch.Operations.coordinator_retry_cannot_change_identity` Requires retries to preserve the authenticated coordinator identity.
- `Hitch.Operations.raft_transport_binds_role_store_and_membership` Requires the Store role, matching identity, and current membership for modeled Raft transport.
- `Hitch.Topology.stale_or_outside_route_rejects` Rejects stale or out-of-range requests based on applied ownership.
- `Hitch.Storage.snapshotCannotRewind` Prevents modeled snapshot replay from moving application state backward.
- `Hitch.Operations.failed_rotation_keeps_and_reports_active_set` Preserves and reports the active credential set on failed rotation.
- `Hitch.Qualification.protobufFieldsAreConsecutive` Establishes the modeled Protobuf field numbering policy.

Buf and the Go suites verify actual schema numbering, encoding and generated
bindings. Integration and release checks exercise Connect status encoding,
real mTLS, Raft delivery, snapshots, persistence and credential rotation
against running components.
