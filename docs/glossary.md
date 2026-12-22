# Hitch glossary

Use these terms in Hitch code, comments, and documentation. Capitalize Gateway, Store, Keyspace, and Raft in prose. Use the exact spelling of Protobuf names, configuration keys, metric labels, and persisted fields when referring to those contracts.

For API terms in context, see the [RPC contract](rpc-contract.md). For routing,
storage, and recovery invariants, see the [specification](specification.md).

## Components and placement

| Term | Meaning |
| --- | --- |
| Gateway | The optional stateless Hitch process that serves KV, Messaging and authorized Group control through the SDK Direct Backend. |
| SDK | The Go client that connects directly to Hitch, resolves shard routes, and coordinates `Apply` transactions. An SDK client can cache routes and leader hints in memory. |
| Direct | The SDK backend that uses coordinator credentials to route requests to Stores. Both trusted applications and the Gateway can use it. See [Direct SDK and optional Gateway](rpc-contract.md#direct-sdk-and-optional-gateway). |
| Store | A Hitch process that hosts local Raft replicas, persists their state through Tarp, and serves internal RPCs. Each Store has a Store ID and an authenticated HTTPS endpoint. |
| Seed Store | A bootstrap Store whose configured endpoint gives other Stores and SDK clients access to the cluster. Each of the three seed Stores hosts a voting replica of the catalog Raft group. |
| Keyspace | The public logical namespace selected by a `1..64`-byte ASCII name (`^[0-9A-Za-z][0-9A-Za-z._/-]{0,63}$`, such as `"default"`). A Keyspace can span shards, and a shard can cover multiple Keyspaces. |
| Logical key | The caller's nonempty key bytes (`1..16384` bytes) within a Keyspace. A bare Keyspace start is an internal boundary with an empty suffix. |
| Physical key | The Keyspace ASCII bytes followed by a `0x00` delimiter byte and the logical key (`<keyspace>\x00<logical_key>`). Hitch uses this encoding for routing and ownership checks. |
| Physical position | A boundary or lookup position in physical key order. It can be a physical key (`<keyspace>\x00<logical_key>`) or a bare Keyspace start (`<keyspace>\x00`), starting at `0\x00` (`0x30 0x00`). |
| Shard | A contiguous, half-open range in physical key order, served by its own Raft group. A split keeps the parent shard ID for the lower range and assigns a new shard ID to the upper range. |
| Shard route | The catalog's description of a shard, including its range, target, replicas and an optional leader hint. A Store validates ownership against applied state. |
| Shard map | The catalog's complete set of active shard routes, ordered by physical range. |
| Shard target | The shard ID, range epoch, membership version, and cluster incarnation that fence a routed request. |
| Catalog | The replicated metadata and timestamp authority for the cluster. Its state includes shard routes, Store endpoints, topology changes, replica assignments, and the timestamp high-water mark. |
| Cluster incarnation | The identity of a cluster's current history. A restore creates a new incarnation. Routed requests, transaction references, read views, and scan continuations carry this identity. |

## Private health probes

Use the [shared glossary](design/health.md#glossary) for HP-01 through HP-03.
These terms refine [HP-02](specification.md#private-health-probes) for each role.

| ID | Term | Meaning |
| --- | --- | --- |
| HP-S | Store readiness | Local recovery has completed, the mTLS RPC listener is bound and the Store admits foreground RPCs outside drain. A follower can be ready before quorum. |
| HP-G | Gateway readiness | The Gateway has bound the client listener after authenticated Catalog discovery. Its latest on-demand Catalog check succeeds and drain has not begun. |
| HP-C | Catalog check | A Gateway lookup through the authenticated Direct SDK. A timeout or an authentication error fails the check. |

## Group handoff

See [Graceful handoff](design/assignment-release.md) for the wire contract.

| Term | Meaning |
| --- | --- |
| Topic partition | An ordered log of events and its Group positions within one Keyspace and Topic. |
| Group | A named subscription with a durable next offset for one Topic partition. |
| Group generation | The administrative fence on subscriptions to this Group. An unmodified bootstrap Group uses zero. |
| Principal | The authenticated identity checked against the Group policy. The Gateway uses matching coordinator credentials for a client. |
| Durable ACK prefix | The contiguous progress acknowledged by the Group. Its next offset excludes completed ranges still separated by a gap. |
| Consumer | A logical reader name scoped to the authenticated principal and Group. |
| Assignment lease | The time-limited right of a principal and Consumer to receive and acknowledge ranges. An operator restriction can further limit which pair is eligible. |
| Assignment epoch | A per-Group counter that fences previous leases within one cluster incarnation. It is independent of the Group generation and shard range epoch. |
| ReleaseAssignment | A conditional owner operation that revokes the current lease and outstanding tokens while preserving the durable next offset. |
| Waiter | An admitted opening Subscribe that opted to wait on a competing lease and must check again before taking ownership. |

## Subscription sets

See [SubscribeMany](design/subscribe-many.md) for the stream protocol.

| Term | Meaning |
| --- | --- |
| Subscription set | One logical stream across an ordered list of independent Subscribe requests. |
| Member | One indexed assignment in a subscription set. Its Topic partition and Group are unique within the set. |
| Frame ID | A positive, per-member sequence within a physical connection. It identifies the credit-bearing frame. |
| Credit | The flow-control command that returns a frame's event, byte and frame charges. It does not acknowledge delivery. |
| Park | Suspend a member while preserving its durable Group position. The lease can expire while parked. |
| Resume | Reopen a parked member from its durable cursor. |
| Refresh | Reopen a fenced member using an explicitly supplied assignment epoch. |

## Raft

| Term | Meaning |
| --- | --- |
| Raft group | The members that replicate one log and state machine. Use `groupID` when code handles both shard and catalog Raft groups. |
| Shard Raft group | The Raft group that replicates one shard's KV and transaction state. Its group ID is the shard ID. Use `shardID` when a value specifically identifies that shard. |
| Catalog Raft group | The dedicated Raft group that replicates catalog state. Its reserved group ID is `1`. |
| Replica | One member of a Raft group, hosted on a Store and identified by a replica ID within the group. Use *local replica* for the member and Raft state hosted by the current Store. |
| Leader, follower, voter, learner | Raft roles or membership states of a replica. A Store can host replicas with different roles at the same time. Use `leaderReplicaID` for the Raft leader's replica ID and `storeID` for a Store's identity. |
| Raft peer | A replica addressed by Raft messages or snapshot transfer. Its transport address identifies both its Store and its replica ID. |
| Store peer | The other Store process at an authenticated internal RPC endpoint. One Store peer can carry traffic for several Raft groups. |
| Applied index | The Raft log index through which a local replica has applied state-machine changes. |

In `RaftTransportService`, the Protobuf names `RaftMessage.shard_id` and `SnapshotHeader.shard` also carry the catalog Raft group ID or target. The Prometheus Raft group label `data` refers to shard Raft groups. Use the glossary terms when describing these values outside the contract.

## Services

| RPC service | Where it runs and what it does |
| --- | --- |
| `KVService` | Public KV operations on the optional Gateway, used by authenticated Connect clients. |
| `StoreKVService` | Internal KV operations on a Store that target one shard. The SDK calls this service after routing the request. |
| `StoreMergeService` | Store-to-Store streaming export of a fenced right-hand shard's MVCC history, terminal receipts, and watermarks during `MergeShard`. |
| `StoreBackupService` | Operator-authenticated streaming export of a shard's visible records at a pinned `backup_ts`. |
| `TransactionService` | Internal transaction phases on a Store, including prewrite, primary decisions, terminal status, and batched lock resolution. |
| `PlacementService` | Catalog lookup, batched timestamp allocation, and Store reconciliation on seed Store endpoints. |
| `RaftTransportService` | Store-to-Store Raft message and chunked snapshot delivery (with `QuerySnapshotProgress` resume) for shard and catalog Raft groups. Use *Raft transport* for the mechanism. |
| `TopologyAdminService` | Operator procedures on seed Store endpoints for submitting/inspecting topology changes and managing `active_protocol_version`. |
| `BackupAdminService` | Operator procedures on seed Store endpoints for acquiring, renewing, inspecting, and releasing online `BackupPin` leases. |
| `CredentialAdminService` | Operator credential rotation on the target Gateway or Store. |

Use *Gateway* for the public process, *shard routing* for the SDK's route selection, `StoreKVService` for its internal KV destination, and *Raft transport* for Store-to-Store replication traffic. These names replace ambiguous phrases such as *Shard Gateway* and *Raft Gateway*.

## Transactions

| Term | Meaning |
| --- | --- |
| Coordinator | The SDK runtime that drives a transaction attempt in a trusted application or the Gateway. Its authenticated coordinator ID is recorded with the transaction. |
| Primary key | The transaction's selected logical key that anchors its durable decision. Use *primary shard* for the shard currently owning that key and *leader of the primary shard's Raft group* when referring to its leader replica. |
| Secondary key | Any participant key other than the primary key, including a check-only key in the primary key's prewrite batch. See [#190](rpc-contract.md#percolator-two-phase-commit). |
| Participating shard | A shard that currently owns at least one key checked or mutated by the transaction. Each such key is a *participant key*. |
| One-phase commit (1PC) | The transaction path that applies checks and mutations in one Raft command on the shard owning all participant keys. |
| Two-phase commit (2PC) | The Percolator transaction path that prewrites each participating shard and then durably records the decision at the primary key. |
| Prewrite | The 2PC phase that durably records transaction locks and provisional mutations in a participating shard. |
| Transaction intent | A prewritten per-key record that holds the transaction lock and any provisional mutation. Use *lock* for the guard on that key, including a check-only key. |
| Primary status | The reported state of the primary record. A *primary decision* is its terminal outcome, commit or rollback. |
| Lock resolution | Applying the primary decision to a participant key. A committed mutation is materialized or a rollback clears its intent. |

## Reads

| Term | Meaning |
| --- | --- |
| Raft read index | The log index confirmed by a quorum. A *Raft read barrier* obtains this index and waits for the local replica to apply through it. |
| Read fence | A timestamp bound applied through Raft for a timestamped read. A later 1PC commit timestamp must exceed the bound. |
| Read view | The opaque token for the state observed in one Keyspace and shard. It binds the range epoch, cluster incarnation, and mutation generation. Supply it to guard a follow-up read. |
| Scan continuation | The opaque token for resuming a scan at a physical position within its original logical range, Keyspace, and cluster incarnation. The public fields are `page_token` and `next_page_token`. Use *cursor* for the internal representation of that position. |
| Record revision | An opaque value for an individual record, compared for equality by a check. All puts committed in one `Apply` share a revision. |
| Guard-only validation | An `Apply` with one revision or absence check per distinct logical key and no mutations. Its successful checks certify one read point for a cross-shard `BatchGet`. See [#190](rpc-contract.md#point-and-batch-reads). |
| Independent reads | The `BatchGetKeys` contract. Distinct keys may have different read points. All positions for one logical key share an observation, including absence. See [#191](rpc-contract.md#point-and-batch-reads). |
| Single-shard hint | The optional `Hitch-Single-Shard` request header set to `1` by the Gateway client for independent reads. It lets the SDK reject a cross-shard batch before validation. See [#191](rpc-contract.md#point-and-batch-reads). |

## Storage and recovery

| Term | Meaning |
| --- | --- |
| Tarp snapshot | A local, point-in-time storage view used for reads and for exporting state. |
| MVCC read snapshot | The local Tarp snapshot pinned at a shard's applied state for a single read RPC. |
| Raft snapshot | The state-machine image and Raft metadata at an applied index, used to catch up another replica in the same group. |
| Shard split | Dividing a shard's range and assigning the upper range to a new child shard Raft group. The *split seed* is the frozen state used to bootstrap the child. |
| Shard merge | Combining two adjacent shards into the left-hand shard Raft group after fencing, exporting, and absorbing the right-hand source shard's MVCC history, terminal receipts, and watermarks. |
| Replica move | Replacing one replica of a shard Raft group with a replica on a different Store. The incoming replica first joins as a learner. |
| Cluster backup cut | A consistent, snapshot-pinned recovery point (`backup_ts`) captured online across the catalog and physical key domain without blocking foreground writes. A *restore seed* initializes fresh replica state from the verified backup. |

## Online Topics and assignments

The following terms are used by [online administration](design/online-topics.md).

| ID | Term | Meaning and use |
| --- | --- | --- |
| HC01 | Routing revision | Monotone per-Topic version checked by H-CAT-01 to H-CAT-04, distinct from shard placement and Group generation. |
| HC02 | Admission fence | Replicated barrier closing an affected routing domain to new publications during H-CAT-02. |
| HC03 | Protected suffix | History required by at least one protected Group or quarantine, including unopened obligations in H-RET-02. |
| HC04 | Roster revision | Deployment-supplied version of the eligible workers for H-ASSIGN-01. |
| HC05 | Assignment snapshot | Consumer-specific set of eligible input positions in H-ASSIGN-03. It grants no lease or ACK authority. |
| HC06 | Assignment epoch | Per-position generation of a delivery lease. A change fences outstanding tokens independently of the roster version. |
| HC07 | Topic tombstone | Retired definition retaining its revision for H-CAT-03. |

## Verification

- `Hitch.Operations.store_ready_iff` identifies the local conditions for Store readiness.
- `Hitch.Operations.gateway_ready_iff` connects Gateway readiness to the Catalog check and drain.

- `Hitch.KV.split_namespace_roundtrip` proves that the modeled physical framing recovers the exact Keyspace and suffix.
- `Hitch.KV.successful_apply_has_one_revision` covers the meaning of a shared revision for puts in one Apply.
- `Hitch.Batch.secondary_coverage` identifies secondary keys across all prewrite batches.
- `Hitch.Batch.validate_iff` distinguishes guard-only validation from independent reads.
- `Hitch.Topology.split_boundary_goes_to_child` covers ownership of the split point in half-open physical order.

Use the Protobuf contract, implementation, and runtime suites to check deployed
service names, metric labels, persisted fields, and observed behavior.
