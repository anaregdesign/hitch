# Hitch operations

See [Adopting Hitch](adopting.md) for client credential scope, consistency and
capacity assumptions that operators and application owners share.

| Task | Procedure |
| --- | --- |
| Split or merge Shards, relocate a voter, upgrade protocol, or rebalance leaders | [Online shard placement](#online-shard-placement) |
| Evaluate traffic-aware split/merge policy or enable the controller | [Recommendations](#traffic-based-split-recommendations) and [automatic execution and placement](#automatic-split-execution-and-placement) |
| Diagnose readiness, transactions, or storage pressure | [Gateway readiness](#gateway-readiness), [transaction recovery](#transaction-recovery), [metrics](#metrics-and-physical-ordering), and [capacity preflight](#store-capacity-preflight) |
| Rotate certificates | [Credential rotation](#credential-rotation) |
| Take an online cut or restore a cluster | [Online backup and isolated restore](#online-backup-and-isolated-restore) |

## Online shard placement

Connect with an operator certificate to any of the three seed Store endpoints.
These Stores host the catalog Raft group. Try another configured endpoint on
`Unavailable`. Discover a current route with
`PlacementService.LookupShard`. Pass a physical position consisting of the
Keyspace ASCII bytes, a `0x00` delimiter byte, and any logical key bytes
(`<keyspace>\x00<logical_key>` or bare `<keyspace>\x00`).

Use `TopologyAdminService.SubmitTopologyChange` with a 16-byte random request ID
and the current cluster incarnation. Save both fields before submission. Use
`GetTopologyChange` with that ID until it reaches a terminal state. A retry
resubmits the same request and ID. The catalog rejects attempts to reuse an ID for
a different operation.

### Split a shard

Look up the route at the desired split position. Submit `split_shard` with the
full current `ShardTarget` and the physical split key strictly inside that range.
After success, look up both sides again. The exact boundary belongs to the
upper child. The transferred range can return a retryable rejection during
cutover. A Store that missed the split can bootstrap from the retained parent
state after the child has started serving.

Check [Store headroom](#store-capacity-preflight) on every assigned voter.
On the published v0.3.0 Store an intervening apply can invalidate the 1 GiB
seed proof under load. If that repeats, try during a quieter window.

On the v0.4.0 streamed Store, all assigned parent voters must be reachable and
current before a split can fence. The leader checks their minimum filesystem
reserve before opening a proposal window of at most 10 seconds. An applied
Raft marker drains earlier work. New parent proposals, including writes and
timestamped read fences, can return retryable unavailability during the
window. Quorum reads that do not need a new fence, Raft traffic, and other
shard groups can continue.

The leader counts the canonical child seed, including history, intents, and
transaction metadata, against the 2 GiB encoded cap. The fence validates the
exact applied index; a stale proof cannot change ownership. To admit a
fitting seed, check that every assigned Store applied the marker and still
recognizes the source target and term. Require available disk for two copies
of the encoded seed plus the 256 MiB filesystem reserve, beyond the live,
retained and staged files already allocated. Check both the data and staging
paths. Catalog disallows overlapping split installations on a Store; these
checks do not reserve disk against other activity.

`GetTopologyChange` remains `IN_PROGRESS` on a deferral. Inspect `detail` and
Store logs for capacity, parent-window, or unresolved-fence diagnostics.
Attempts pause for three seconds after a deferral. Free space or restore voter
health, then reconcile under the same ID. A permanently absent parent voter
prevents pre-fence admission; recover it before expecting that split to
advance. An oversized seed becomes durably `FAILED` without fencing either
half. For that terminal result, look up the current route and submit a new ID
with a higher boundary to transfer a smaller upper interval.

After fencing, a low-disk or unavailable voter resumes bootstrap under the
same ID; publication still requires a child quorum. A `SUCCEEDED` operation
can identify a voter still bootstrapping in `detail`. Use
`hitch_store_split_preflight_total` for admitted, oversized, stale, capacity,
unresolved-fence and other retry counts, and
`hitch_store_raft_checkpoint_duration_seconds{phase="seed"}` for seed work.
These are not availability bounds; measure from clients.

Do not run topology changes with mixed Store builds. Historical fence entries
remain replayable, but this safeguard cannot undo a split already fenced by an
older build. Preserve the parent and child data, check whether the original
child can attain quorum, and escalate recovery if it cannot. Do not clear the
fence, publish a child manually, or reuse the ID with a different boundary.

### Add a Store and relocate a voter

1. Provision a fresh data directory, unique Store ID and mTLS materials. Configure
   the existing seed Store origins and start the Store with
   `HITCH_STORE_BOOTSTRAP=false`.
2. Submit `register_store` with its Store ID and advertised HTTPS origin. Wait for
   success before requesting a move.
3. Submit `move_replica` with the current target, the outgoing replica ID from
   the route and the new Store ID. Wait for success, then confirm the new
   membership with a fresh lookup.

The catalog resumes interrupted work with the same request ID. Preserve the
data directories while restarting members during a change. The Store binds
each data directory to its original incarnation and refuses mismatched data.

### Merge adjacent shards

Look up two contiguous routes `[a,m)` (`left_target`) and `[m,z)`
(`right_target`) hosted on the same voter Store set. Replica order can differ.
If the Store sets differ, use `move_replica` first. Submit `merge_shard` via
`TopologyAdminService.SubmitTopologyChange` with a fresh 16-byte request ID and
the current cluster incarnation:

1. If the right-hand source shard still has open Percolator intents or pending
   recovery work, the leader reports `DEFER_MERGE_QUIESCE` (or
   `EXPIRE_MERGE_QUIESCE` after bounded backoff under continuous writes) while
   keeping both ranges serving normally.
2. Once quiesced, the right-hand shard commits an irreversible
   `FENCE_MERGE_SOURCE` step, permanently rejecting new writes with a retryable
   fenced-route detail so SDKs and Gateways refresh placement.
3. The left-hand shard streams the fenced source's verified MVCC versions,
   `1PC` and `2PC` terminal receipts, and watermarks via
   `StoreMergeService.ExportMergeSource`, applies `ABSORB_MERGE_SOURCE` to widen
   ownership to `[a,z)` at an epoch strictly above both pre-merge shards while
   monotonically advancing `highWater`, `readFence`, `phaseFloor`, and
   `readFloor`, publishes the merged route atomically in the Catalog, and
   retires the merged source replicas (`RETIRE_MERGE_SOURCE`).

### Upgrade cluster protocol

Stores advertise `StoreCapabilities` (`min_protocol_version`,
`max_protocol_version`, `min_storage_format`, `max_storage_format`,
`build_version`) on every `ReconcileStore` heartbeat. The Catalog rejects any
Store registration or voter rejoin whose `max_protocol_version` falls below the
cluster's durable `active_protocol_version`. Release images report their
service tag in `build_version`. Unstamped local builds report `devel`.

Inspect cluster protocol status with `TopologyAdminService.GetClusterProtocol`
(returning `active_protocol_version` and per-Store reported capabilities).
After rolling Store binaries across all voters so every registered voter and
active shard supports the target version, activate it monotonically with
`TopologyAdminService.UpgradeClusterProtocol`. Downgrades and premature
upgrades with any un-upgraded voter are rejected.

[RPC topology contract](rpc-contract.md#placement-and-topology) · [Startup settings](configuration.md)

### Balance Raft leadership

Stores continuously reconcile `Raft` leadership jointly across `Catalog`
(`group_id = 1`) and all data `Shard`s (`>= 2`) so both data-shard leadership
and total (`Catalog` + data `Shard`) leadership stay within
`floor(groups / stores)..ceil(groups / stores)` across Stores hosting voter
replicas (`1 / 1 / 1` on 3 Stores, `1 / 1 / 1 / 1` on 4 Stores, and
`1 / 1 / 1 / 1 / 1 / 1` on 6 Stores). On an unchanged topology, background
transfers run only after sustained imbalance hysteresis, cooldown, and a
15-second quiet foreground window (`requireQuiet = true`), preserving zero
spontaneous elections under steady-state load. When a topology change settles
(`SplitShard` bootstrap or `MoveReplica` voter replacement advances the Catalog's
settled placement revision) and every destination voter reaches
`StateReplicate` with zero commit lag (`Match == Commit`), unfenced, not
joining as a learner, and outside any active topology transition, the cluster
executes a one-shot non-quiet (`requireQuiet = false`) min-cost max-flow
leadership rebalance so newly split or newly populated Stores immediately take
their share of Raft leaders even while foreground traffic continues. If any
voter Store cannot be inspected during planning, the planner defers rather than
computing transfers from partial visibility.

To inspect or deterministically stabilize leadership on demand (for example
after maintenance or before a benchmark run), connect to any seed or registered
Store with an operator client certificate:

- `GET /operator/topology/balance-leaders` (or `POST` with `{"dry_run": true}`)
  returns a `200` JSON layout snapshot (`joint_leaders_balanced`,
  `data_shards_balanced`, `catalog_leader_store`, `stores`, `groups`, and
  `planned_transfers`) without transferring leadership.
- `POST /operator/topology/balance-leaders` (optional JSON body
  `{"timeout_ms": 8000}`) executes guarded `TransferLeader` steps with bounded
  retries until `joint_leaders_balanced` is `true`, returning `200` with
  `executed_transfers` when converged or `503` with the diagnostic layout if
  convergence is deferred.

Monitor leadership balance evaluations and transfers via
`hitch_store_leader_balance_total{group,outcome}`.

### Traffic-based split recommendations

`HITCH_STORE_TRAFFIC_SPLIT_MODE=off` (default) does not collect range work.
Set it to `recommend` on the catalog voters and the current range's assigned
Stores to collect samples and run read-only assessments. Run matching builds
of the SDK and Gateway. Their coordinator attaches `Hitch-Workload-Attempt`
only to internal KV and prewrite calls. Routing rejections before serving do
not count as data work; later ambiguous attempts and 1PC retries are separate
from first attempts. Unmarked clients are unattributed, not first attempts.
This is not deduplication of a new public call made by an application or
authentication of a coordinator's assertion. Peer traffic, replay and lock
recovery are not samples.

The serving leader uses the three most recent complete 30-second windows.
Samples are in memory, are scoped to one leadership and target generation, and
are discarded as candidates after a leadership change, split or move. Each
Store tracks at most 16 active sampled shards, four windows per shard (including
the incomplete one) and 256 uniformly sampled first attempts per window.
Assessment requires at least 32 samples per window and work above the measured
clearing floor in each third of every window. Physical endpoints over 512 bytes count as unattributed work, not
truncated boundaries. Retry and unattributed work has its own totals and cannot
contribute to split demand. The limits bound telemetry, not supported KV input.

Look up the current `ShardTarget` and contact the serving leader with operator
mTLS: `POST /operator/topology/split-recommendation`. The bounded JSON body has
`target` (`cluster_incarnation` as base64, `shard_id`, `range_epoch`,
`membership_version` as numbers), `policy` and `evidence`:

| Object | Fields |
| --- | --- |
| `policy` | `shard_ceiling` (positive per-second work limits), `trigger` and `clear` (`trigger > clear > 0`, in fractions of the limiting ceiling), `min_side_fraction` and `min_relief_fraction` (`0 < fraction <= 0.5`), `max_unattributed_fraction` (`0 <= fraction < 1`), `max_added_2pc_per_second`, `max_added_participants_per_second`, `max_replica_lag_entries`, `max_seed_bytes`. Zero cost limits permit no observed conversions or added participants. |
| `evidence` | `measured_at` (RFC 3339, less than 60 seconds old), `catalog_spare_2pc_per_second` (zero if saturated), and `stores` with exactly one entry per assigned Store: `store_id`, `shared_headroom` (boolean), `extra_leader_room` (nonnegative per-second rate). |
| Work rate | `read_keys_per_second`, `write_keys_per_second`, `bytes_per_second`, `scan_keys_examined_per_second`. |

Supply thresholds from matched measurements on the intended placement:
estimate the single-shard work limits at the desired tail latency; use the
worst repeat for shared Catalog or Store capacity and the extra leader load
that each voter can host. Include current Catalog timestamp/commit pressure,
Store disk/CPU pressure, replication lag, seed sizing and staging overlap in
that evidence. The [20 and 60 offers/s captures](https://github.com/anaregdesign/hitch/blob/a7a25defdb3ba64e1bb04fa00f0f2d6a543c1d94/docs/capacity-regression.md) show
why a single rate is not a default: similar rates produced very different
Catalog tails and 2PC headroom across placements. No calibrated production
thresholds ship with the feature.

The assessment charges work crossing the boundary to both sides, rejects a
sampled `BatchGet` that would cease to fit, and estimates new 2PCs and additional
participants. Scan work includes invisible index entries and page lookahead,
not just returned records; pages whose requested range crosses the candidate
are not credited as separable. Bytes are work proxies, not disk I/O. The
highest-ranked feasible-by-work candidate is sized once; if the seed or space
budget fails, the assessment defers rather than sizing successive alternatives.
It requires a current Catalog route without conflicting topology work,
healthy replication, and a live space and staging check on **every** assigned
Store. An active backup or isolated restore blocks assessment. The space
check requires twice the encoded child estimate plus the
[checkpoint reserve](#checkpoint-budgets-and-format). It is not a reservation.

The JSON result has a bounded `reason`. A `recommended` result includes the
base64 physical boundary, the sample cutoff, rates for each window, approximate
encoded sizes (not physical disk usage or reclaimed space), and one possible
child-leader Store. Actual child leadership is not promised. Metrics
`hitch_store_traffic_split_observations_total`,
`hitch_store_traffic_split_capacity_drops_total`, and
`hitch_store_traffic_split_assessments_total` have only fixed labels, never
physical keys or Keyspace names. Treat `missing_samples`, `unattributed_work`,
`missing_evidence`, or failed probes as not assessable. Recommendation mode
does not reserve, submit, or fence anything and does not change Scan or write
acknowledgments.

### Automatic split execution and placement

Automatic execution ships **off** and requires replicated operator opt-in.
`execute`, `size` and `size-and-traffic` enable the same execution path.
None has Tier 3 qualification. A traffic policy without `hysteresis` can
choose a split key from sustained observations. A policy containing only
`hysteresis` can plan merges but supplies no split key.

The optional `hysteresis` object in the policy model has the following gates.

- `mode` defaults to the Store mode. Execution requires an enabled mode,
  `0 < merge_bytes_threshold <= floor(split_bytes_threshold / 4)` and
  `min_transition_cooldown_age > 0`.
- For a split, require sufficient age and at least the split threshold in
  estimated range bytes in addition to the traffic checks. Recheck size
  in the proposal window before fencing. For a merge, require adjacent
  ranges with matching placement, both old enough, with combined size at
  or below the merge threshold and no observed increase on either side.
  Leaders estimate live MVCC and terminal receipt bytes at separate times.
- Compare attempts, reads plus writes plus examined items, and bytes in the
  last two completed windows of the same sampling epoch. Any increase counts.
  Empty windows count as zero. An unavailable comparison yields no observed
  increase and provides no assurance of stable load.
- The Catalog leader starts age at zero per shard and range epoch, advances
  it once per enabled planning pass and saturates at the unsigned 64-bit
  limit. Repeated telemetry calls do not advance it. Term changes, restart
  and new epochs restart the count. The separate Catalog cooldown in seconds
  persists. The [reversal bound](specification.md#capacity-and-placement-boundaries)
  limits frequency. Repeated growth and shrinkage can still cause cycles.

An older Catalog may defer a merge when a newer Store reports no local age.
Complete the Store rollout before relying on the revised gates. Use
matching Store builds or follow the [protocol upgrade gate](#upgrade-cluster-protocol);
never downgrade Store directories in place. Use the documented
[online cut and isolated restore](#online-backup-and-isolated-restore)
from the published format. Automatic policy, requests and Catalog cooldown deadlines survive
restart and Raft checkpoint in the same incarnation; a logical restore to a
new incarnation starts with automation off and does not replay old plans.
Keep automation off during isolated restore and verification.

Configure `HITCH_STORE_TRAFFIC_SPLIT_MODE=execute` on the Catalog voters and
all voters of ranges to be automatically split. A proposed destination must
be registered and use `recommend` or `execute` so it can answer the health
probe. On at least one registered `execute` Store, configure the separate
controller client key pair from [startup settings](configuration.md).
The controller asks a Catalog leader to reconcile; it cannot choose the
boundary, supply measurements, register Stores, or submit manual changes.
Rotate that startup-loaded client key pair by restarting its controller Store;
it is not part of the Store server credential-rotation procedure.

With operator mTLS on the Catalog leader, `GET /operator/topology/automatic-split/policy`
returns the effective incarnation and current configuration (null before the
first update). `POST` to the same path to opt in or refresh measurements.
Synchronize the clocks on the measurement sources and Stores. The JSON body
contains:

| Field | Input |
| --- | --- |
| `expected_revision`, `enabled` | Compare-and-set against the returned revision (0 when unconfigured). Set `enabled` explicitly. A stale revision must be read back before retrying. |
| `policy`, `evidence` | Use the measured `policy` above and up to 16 distinct `{ "target": ..., "evidence": ... }` entries. Refresh them before the 60-second evidence window expires, and replace entries when the route changes. Without fresh matching evidence, the controller does not start a split. |
| `limits` | Positive `max_retained_operations`, `max_operation_bytes`, `max_shards`, `max_active`, `max_active_per_store`, `cooldown_seconds` and `pre_fence_timeout_seconds`. Set them for the measured deployment, including existing manual operations and reservations. The byte limit is separate from the hard 64 MiB Catalog checkpoint ceiling. |
| `destination_stores` | Optional list of up to 16 distinct registered Store IDs eligible for split-bound placement. List only Stores in appropriate failure domains; Hitch checks identities and placement, not physical host independence. |

The Catalog retains exact request IDs and outcomes, including pre-fence
rejections, while evaluating read-only policy, cooldown, active-operation, and
capacity gates (`CheckAutomaticSplitPrecheck`) before allocating or persisting
an automatic request ID so repeated deferrals under low disk or replica lag do
not churn Catalog checkpoints or retained operation slots. It charges unfinished and manual operations to the shared
admission limits and will not reuse an oversized generation. The parent
rechecks the original boundary against fresh samples and verifies the exact
seed and all assigned voter resources inside the bounded proposal window.
If the pre-fence deadline lapses, the parent can durably reject an unfenced
operation without changing ownership; a previously applied fence always
wins. A cooldown starts after rejection or complete child bootstrap and
applies to the parent and child. Read-only recommendations still use the
separate operator endpoint and are unaffected by the execute policy.

The Catalog may plan one child voter replacement while retaining all parent
voters. `AutomaticVoterCounts` reads placements and pending reservations
from one Catalog revision. Promotion already contributes a voter at the
destination, so the reservation no longer adds one there. Before publication
the destination must be less occupied in both current and projected counts.
When proposing the move after publication, the source must have at least
two more voters than the destination. A one-voter gap would only swap counts.
These checks guide proposals and leave replicated replay unchanged. Evaluate
[payback and failure domains](specification.md#capacity-and-placement-boundaries)
separately. After both ranges
publish and **all** inherited child voters bootstrap, it checks the exact
placement, both quorums, lag, and maintenance. It checks the current encoded
child checkpoint and requires space for two maximum-sized checkpoint copies
plus the reserve on current voters and the destination. These observations
do not reserve space. The move then uses the existing learner catch-up,
promotion, leadership handoff and source removal, followed by automatic
post-settlement joint leadership balancing across all voter Stores. If there is no useful
destination at planning time, the split can still complete; a deferred move
retries its original plan, and a changed parent or child supersedes that plan.
Do not treat the movement of voters as a guarantee of workload relief; see the
[standardized single-host scale-out, soak, and RTO measurements](https://github.com/anaregdesign/hitch/issues/57)
for measured `3 -> 4 -> 6` Store curves and single-host `StoreWAL` disk-queue boundaries.

`GET /operator/topology/automatic-split/status` lists up to 16 results in
request ID order; pass the returned hexadecimal `next` value as
`?after=...`. `POST` with the original `TopologyChangeId` JSON
(`cluster_incarnation` and `request_id` in base64) reads one split.
`source_target` is the original target and `child_target` is the reserved
bootstrap target, not a routing lookup. Use `decision` for the split outcome
and `progress`, `placement_state`, `placement_note`, `move_step` and
`move_decision` for reconciliation.
The `hitch_store_automatic_topology_total{reason=...}` metric uses bounded
labels. It never includes a key, Keyspace or operation ID.

To stop new automation, `POST` only `enabled: false` and the current
`expected_revision` to the policy endpoint. Read back the applied revision.
Keep a controller and the Store topology workers running. Accepted splits
and admitted moves continue reconciling; an unadmitted placement waits.
Do not try to undo a published split. Drain accepted work before backup or
maintenance.

## Gateway readiness

Set `HITCH_STORE_HEALTH_ADDR` and `HITCH_GATEWAY_HEALTH_ADDR` on the
respective processes to enable [private HTTP probes](design/health.md).
Use a unique address per process, for example `127.0.0.1:8081` for a single
local process or `:8081` in each Pod. Keep the unauthenticated port off
client Services and Ingress. Limit access to the deployment network.

| Request | 204 | 503 |
| --- | --- | --- |
| GET or HEAD `/livez` | The process is serving probes, including during recovery and drain. | Local failure. A stopped process cannot answer. |
| GET or HEAD `/readyz` on Store | Local recovery is complete and the RPC listener accepts work. | Startup, closed admission or drain. |
| GET or HEAD `/readyz` on Gateway | The client listener is bound and the authenticated Catalog check passed. | Startup, failed check, timeout or drain. |

Check the HTTP status alone. For a local process, run
`curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8081/readyz`.
Test authenticated RPCs separately. A ready Store can be a follower and
cannot guarantee a quorum. Keep Store endpoints reachable for Raft.

The Gateway binds its client listener after authenticated Catalog discovery.
Subsequent readiness requests share a Catalog check with a two-second deadline.
Reuse the result for less than one second from completion. An idle Gateway
performs no scheduled checks. A failed check removes it from the Kubernetes
client Service until a later check succeeds. Existing connections may remain
open. Configure `GatewayConfig.AdditionalEndpoints` for read failover.

### Migrating to v0.24.0

1. Allow 200 and 204 in existing Gateway readiness monitors during the rollout.
   Keep `HITCH_GATEWAY_READINESS_ADDR` at its old address for older images.
2. Deploy the new images with the [matching Pod templates](../deploy/kubernetes/README.md).
   Set each health address and switch probes together with its image. The
   templates replace Store TCP readiness and use port 8081 on both roles.
3. Require 204 after migration and remove the old Gateway variable. For
   rollback restore the earlier image and Pod template together. The earlier
   Store has no HTTP probes and the earlier Gateway serves only GET `/readyz`.

## Transaction recovery

The leader of the primary shard's Raft group waits five seconds from its first
observation of a pending primary before proposing expiry. Election or ownership
change starts a new wait for that leader. Once the primary reaches a terminal
state, the Store's transaction recovery worker uses the manifest and current
shard map to resolve secondary intents.
A secondary Prewrite can survive without a primary Prewrite. The recovery
worker allows a one-second grace period for an orphan secondary before
scheduling its resolution. The primary leader can then need its full
observation interval before recording a rollback. Scans and elections
also take time. Progress on unrelated keys does not imply that the original
transaction has settled. Reconcile its own receipt and business records.

Save the output of `PrepareApply` before dispatch. After a lost response use
`LookupApply` as the original principal on the same cluster. A different
Gateway can verify the handle with the shared signing key. Unknown or expired
outcomes require reconciliation. For longer retention include a guarded
[application receipt](../sdk/README.md#apply-outcomes) in the original Apply.

## Metrics and physical ordering

Scrape `GET /metrics` on the regular HTTPS port of each Gateway and Store. Use
an operator client certificate and the CA that signs the instances' server
certificates. Configure targets per instance so a restart or replica move can
be correlated with a change in its series.

| Signal | Series |
| --- | --- |
| Public RPC outcomes, request latency and route refreshes | `hitch_gateway_rpc_requests_total`, `hitch_gateway_rpc_duration_seconds`, `hitch_gateway_route_refreshes_total` |
| Gateway dependency calls, logical catalog calls and route cache | `hitch_gateway_store_rpc_requests_total`, `hitch_gateway_store_rpc_duration_seconds`, `hitch_gateway_catalog_duration_seconds`, `hitch_gateway_route_cache_lookups_total` |
| Apply outcomes and latency by commit path | `hitch_gateway_apply_total`, `hitch_gateway_apply_duration_seconds` |
| Distributed Apply phases | `hitch_gateway_2pc_phase_duration_seconds` |
| Store RPCs and timestamp allocation | `hitch_store_rpc_requests_total`, `hitch_store_rpc_duration_seconds`, `hitch_store_timestamp_in_flight`, `hitch_store_timestamp_requests_total`, `hitch_store_timestamp_duration_seconds`. Use `path="local"` for allocation executed on a Store with a catalog replica, including direct calls, and `path="peer"` for forwarding from another Store. The RPC histogram with `operation="allocate_timestamp"` measures inbound requests. |
| Prewrite capacity refusals | `hitch_store_prewrite_rejected_total` splits `resource_exhausted` by `role` (primary or secondary) and `reason` (`latch`, `raft_proposal`, `backlog`, `disk` or `other`). A latch refusal occurs before Raft admission. |
| Store read barrier, pre-proposal check, timestamp, fence and snapshot processing | `hitch_store_read_barrier_duration_seconds`, `hitch_store_apply_precheck_total`, `hitch_store_read_fallbacks_total`, `hitch_store_read_timestamp_duration_seconds`, `hitch_store_read_fence_duration_seconds`, `hitch_store_read_snapshot_duration_seconds` |
| Locally submitted Raft proposals, checkpoint phases and largest observed artifact per phase | `hitch_store_raft_proposal_duration_seconds`, `hitch_store_raft_checkpoint_duration_seconds`, `hitch_store_snapshot_size_bytes` |
| Raft Ready journal persistence and write-kind accounting on every replica | `hitch_store_raft_ready_persist_duration_seconds`, `hitch_store_raft_journal_writes_total` |
| Shared `StoreJournal` (`StoreWAL`) admission, coalescing and batch sync | `hitch_store_wal_requests_total`, `hitch_store_wal_batches_total`, `hitch_store_wal_request_duration_seconds`, `hitch_store_wal_sync_duration_seconds`, `hitch_store_wal_batch_requests` |
| Raft transport | `hitch_store_raft_peer_queue_duration_seconds`, `hitch_store_raft_peer_queue_rejections_total`, `hitch_store_raft_peer_send_duration_seconds`, `hitch_store_raft_peer_messages_attempted_total`, `hitch_store_raft_peer_admission_duration_seconds`, `hitch_store_raft_peer_standby_batches_total` |
| Tarp batch commit phases | `hitch_store_tarp_commit_duration_seconds` |
| Elections, leader loss, leadership balance and Raft lag | `hitch_store_raft_elections_observed_total`, `hitch_store_raft_leader_losses_total`, `hitch_store_leader_balance_total`, `hitch_store_raft_groups_without_leader`, `hitch_store_raft_max_apply_lag_entries`, `hitch_store_raft_max_replication_lag_entries` |
| Outstanding work and recovery | `hitch_store_unresolved_intents`, `hitch_store_recovery_expiry_decisions_total`, `hitch_store_recovery_completed_total`, `hitch_store_recovery_failed_attempts_total`, `hitch_store_recovery_admissions_total`, `hitch_store_recovery_duration_seconds`, `hitch_store_recovery_primary_status_total`, `hitch_store_recovery_routes_total`, `hitch_store_topology_reports_total`, and the Store RPC series for snapshot installs |
| MVCC history and retained families | `hitch_store_mvcc_read_floor`, `hitch_store_mvcc_history_pruned_bytes_total`, `hitch_store_mvcc_checkpoint_records`, `hitch_store_mvcc_checkpoint_bytes`, `hitch_store_mvcc_checkpoint_sampled_replicas`, `hitch_store_mvcc_checkpoint_sample_max_lag_entries` |
| Pressure and maintenance | `process_cpu_seconds_total` on Store, `hitch_store_disk_available_bytes`, `hitch_store_disk_read_bytes_total`, `hitch_store_disk_written_bytes_total`, `hitch_store_maintenance_active`, `hitch_store_maintenance_deferred_total`, `hitch_store_maintenance_duration_seconds`, and `hitch_store_tarp_*` |

For Direct SDK clients, count `EventTransactionRetry` in `DirectConfig.Observe`
when an Apply starts another attempt. A Store response of `retry` only advises
the client to retry. Count `EventStoreRPCRetry` for a redispatch within one
routed call. Each redispatch also generates `EventStoreRPC`, so adding these
counts would double-count work. A Gateway client cannot see the Store calls
behind the Gateway.

Track condition failures (`condition_failed`) as definite rejections. A transaction
conflict (`transaction_conflict`) also publishes no mutations. An unknown
commit (`unknown_commit`) requires receipt reconciliation before retrying the
business operation. When `HITCH_STORE_CHECK_BEFORE_PROPOSE=true` is explicitly enabled,
data shard leaders evaluate 1PC `Apply` preconditions and absent unconditional
deletes at a quorum `ReadIndex` cut (`operation="apply_precheck"` in
`hitch_store_read_barrier_duration_seconds`) before timestamp allocation and
Raft proposal. The `outcome` label of `hitch_store_apply_precheck_total`
distinguishes early replies (`condition_failed`, `noop_delete`) from
`pass`, `fallthrough_terminal`, `fallthrough_min_after_ts` and
`fallthrough_intent`. Compare Gateway Apply paths
independently to the Store timestamp allocation histogram and Raft lag when
investigating tail latency.
A forwarded request can appear in both timestamp paths. Count allocations using
the local path.

The Gateway Store RPC histogram counts each Connect attempt. The catalog
histogram records one logical call across seed attempts and includes route
refreshes for readiness. The 2PC histogram records each logical phase. The
primary prewrite covers the primary shard's keys and manifest. The secondary
phase records one prewrite observation per remaining participating shard. These
histograms include overlapping elapsed time. Cache lookups count only requests
that can use a cached route.

For Get, BatchGet, and Scan, the read barrier histogram covers the quorum check
and MVCC read snapshot eligibility. The `ok_scoped` outcome counts unguarded reads that
used the current snapshot while unrelated intents were present. The
`overlapping_intents` fallback reason counts reads with an intent in the requested
keys or remaining Scan interval. The `applied_intents` and `snapshot_intents`
reasons count guarded reads that took the fence path due to shard-wide
intents, respectively before and after the barrier. The timestamp histogram
covers the complete allocation, including
any forwarding and retries, by read operation. The next phase includes the
read fence and MVCC read snapshot capture. The snapshot phase includes MVCC processing
and any primary status lookup needed by a visible intent. Raft proposal phases
cover queueing until admission (`phase="queue"`), quorum replication until the
committed entry is ready for local application (`phase="quorum"`), any
post-quorum wait on the ordered append path before dispatch
(`phase="post_quorum_persist"`), their combined commit duration
(`phase="commit"`, equal to `quorum + post_quorum_persist` per observation),
and the time from dispatch to completion (`phase="apply"`). The quorum
observation includes local stabilization and Ready processing. Direct
dispatch records zero additional persistence wait. The `apply_sync` sample
covers the state-machine Apply or ApplyBatch call. Asynchronous data shards
can return after publishing effects in memory. The sample includes any
time spent waiting for persistence capacity or a synchronous fallback.
Observe Tarp `data_sync` separately to measure application storage work.
A batch duration may contribute to several proposal samples.
The histogram records completed local proposals. Raft Ready journal timings
record one observation per nonempty synchronous persistence attempt, on leaders and
followers, by `group`, `kind`, and `outcome`, while `hitch_store_raft_journal_writes_total`
counts `synced` and `deferred` replica journal updates across `entries`,
`hard_state_must_sync`, `hard_state_commit_only`, `applied`, `conf_state`,
`snapshot`, and `compact`. On the shared `StoreJournal` (`StoreWAL`),
`hitch_store_wal_request_duration_seconds` separates per-request writer
admission (`phase="queue"`), group-commit waiting (`phase="coalesce"`), and
journal batch persistence (`phase="sync"`, shared by every request in the
batch). Use `hitch_store_wal_sync_duration_seconds` for a single observation
per batch. This interval includes segment rotation and reclamation when
needed. One batch can incur several file and directory syncs.
Correlate these distributions with batch flush triggers
(`hitch_store_wal_batches_total` by `immediate`, `target`, `timer`, or `urgent`)
and batch size (`hitch_store_wal_batch_requests`). A Ready with a snapshot uses
`kind="snapshot"`; otherwise one with entries uses `kind="entries"` even
when it also changes hard state. `kind="hard_state"` covers hard-state-only
writes, including commit-index, term or vote updates. The timer includes
journal encoding and writes but not separate applied-index writes,
checkpoint staging outside the journal, peer delivery, or state machine
application. A response-only append can flush a pending commit. Read-only Ready batches without journal writes produce no persistence sample.
Use these counts and durations alongside the proposal commit phase,
outbound peer queue residence by message, capacity rejections, and
the elapsed `SendMessages` RPC by batch. The RPC includes peer processing,
and receiver admission records each contiguous group of messages accepted
for processing. These samples have different denominators and can overlap;
do not subtract journal or transport percentiles from proposal percentiles.
The attempted-message counter includes successful and failed
batches. The standby counter counts original batches sent through the standby
dispatcher. Membership retries also contribute to the regular send metrics.
These peer metrics cover regular Raft messages and exclude snapshot transfer.
Checkpoint timings distinguish capture, persistence, send, installation and
split seed generation; `outcome="error"` includes staging and admission
failures after a valid snapshot assignment. Checkpoint samples are not
per-shard. Process heap (`hitch_store_go_heap_objects_bytes`) is separate from
the current shard Tarp index key count and charged value-cache bytes
(`hitch_store_tarp_index_keys`, `hitch_store_tarp_value_cache_bytes`). The
index key count is not a measurement of index heap bytes, and those Tarp
series exclude staged generations.
Tarp commit timings are reported by `group`, `database`, `phase`, `path`, and
`outcome`. They include replica work on leaders and followers. Some Tarp phases overlap, including
the rotation and its inner operations. Use per-phase counts and distributions
to compare workloads. [Compose benchmark](../benchmarks/README.md)

Both shared and dedicated Raft journals use the
[sequential journal](design/journal.md#storage-layout-and-operating-limits).
Use the shared writer series for batch behavior and Raft Ready metrics for
replica activity in either mode. Tarp commit metrics cover application and
other Tarp databases. They exclude Raft journal writes. Collect matched
post-reply samples to account for delayed application persistence and recovery
work. To count physical syncs, measure file and directory sync operations
on the relevant volumes over the same interval.

For admission pressure, compare `hitch_store_write_disk_rejected_total`
with `hitch_store_write_backlog_rejected_total`. A rejected admission
increments exactly one bucket of
`hitch_store_write_backlog_rejected_by_reason_total`. Its `reasons` label
is the ordered combination of `failed`, `frames`, `bytes`, `entries` and
`oldest` that held on that observation, joined with a plus sign.
For example, `frames+oldest` means both the frame count and the age
reached the admission limits. Sum across the 31 possible combinations
to recover the total. Never infer the cause of a past rejection from
a later gauge sample.

Recovery duration includes queue time and uses the source of the admitted
work. A `decision` sample starts when the Store observes a local durable
terminal reply. A `scan` sample starts when the Store discovers work through
the periodic scan, including work rediscovered after failover or restart.
Compare these durations with the intent gauge to measure the overall drain.
Completion has a separate bounded proposal budget after secondary resolution.
If a reply times out, a retry can account for the durable completion once the
manifest is gone and the exact terminal decision is verified under the same
leader term and shard target. The completion counter and latency record when
recovery confirms the result, not necessarily the instant Raft applied it.
Primary status metrics count Store lookups on the immutable `terminal` path
and on the `fenced` path. Recovery route metrics count validated successes
using local placement hints, failed hint attempts and authoritative catalog
fallbacks. Each successful hint avoids a catalog route lookup.

Each Store normally waits 30 seconds between maintenance rounds. Each
local data leader has its own next eligible time. Resume unfinished pages
after 25 ms. Once the cursor finishes, use 25 ms for a required second
pass at the same floor or at least 1,024 new mutations since the pass
began. For 1 through 1,023 new mutations, coalesce the next pass for
one second even if a review was requested. The fresh pass covers the
older review. A blocked shard or a pending certificate can retry after
one second. Cap every delay at the configured interval. A wakeup for
another shard cannot advance or postpone a scheduled visit. Recheck the
target and generation and discard scheduling state on observed leadership
loss. These waits exclude work in progress and scheduler stalls.

Inspection, shutdown, insufficient disk reserve, a missing leader, snapshot
transfer, replica failure and replication or apply lag above eight entries
block pruning on the affected shard. High measured CPU or disk I/O reduces
the page budget and adds pacing. Disk I/O counters depend on platform
support. A high load on one shard can slow the round, but its cursor cannot
consume another shard's slice.

Physical key-order sorting rotates across local replicas, including
followers, at most one attempt per regular maintenance interval.
Foreground RPCs cancel idle sorting. Concurrent compaction becomes eligible
when Tarp `ObsoletePutBytes + TombstoneBytes` reaches `16 MiB`. Verify that
both categories fit in selected bytes after subtracting live bytes before
summing them. Compaction still checks replication health across the Store,
suspension and sufficient free space. A successfully sorted generation
with no further writes is skipped. Reclaiming a backlog requires surplus
service over incoming work as described in the
[capacity model](specification.md#capacity-and-placement-boundaries).
Compare deferrals and the outcome of each attempt with foreground latency
and apply lag.

### MVCC history reclamation

Each eligible leader has independent history and terminal sweep cursors.
Each gets a slice of up to 128 pages when idle, 32 during foreground work
or eight under CPU or I/O pressure. If the oldest unpersisted frame
reaches 25 ms or the shard consumes half of a persistence budget, keep
the first eligible page of each sweep and defer further pages while debt
persists. The deferral reason is `persistence_debt`. Foreground and pressure slices normally
pace successive pages by 5 ms. Stop admitting additional pages once the
elapsed time and next delay reach 200 ms. An in-flight page can take
longer. Resume from the last successfully processed cursor. A generation
or shard target change resets both cursors. Snapshot and split-seed I/O
separately pace foreground transfers by 1 ms per 512 KiB.

The history worker allocates a Catalog timestamp and replicates a monotonic
read floor subject to active backup holds. Each reverse page plans at
most 128 deletions. Apply rechecks the target, owned range and version
needed at the floor. Retain all versions newer than the floor and the
newest version at or below it. A latest delete can release the scan index
row first. Drop its tombstone only after older versions and intents are
gone and a phase seal prevents their reintroduction. Revisit the same read
floor after removing predecessors or observing a later seal, even when
writes have stopped. Tarp compaction subsequently reclaims physical space.

A terminal page proposes at most 256 changes. Both page types scan at
most 1,024 candidate keys and include at most 256 KiB of encoded keys.
Each stops after reaching an 8 MiB value budget, allowing one candidate
to cross that threshold.

The read floor series reports the minimum and maximum across local shard
replicas. Pruned bytes count reclaimed encoded rows reported to the proposing
Store. Family series count encoded rows and bytes including the two field
lengths from each replica's last successful checkpoint encoding. They may
lag current live rows, particularly when only local cuts are needed.
Check sampled replica coverage and lag before comparing them. These
samples include rows needed for a frozen child seed. History pruning stays
inside the serving range. Compare these samples with selected and live Tarp
bytes, pending intents, sorter deferrals and foreground latency.

Terminal retirement is enabled by default. Set
`HITCH_STORE_RECLAIM_TRANSACTIONS=false` on all Stores to pause it.
Catalog sets an inclusive cut in allocator order. A shard installs that
cut only when its range has neither intents nor unfinished primary
recovery work. Catalog certifies the cut only after every current route
generation acknowledges it. Active backup holds defer retirement.
Snapshots and split seeds carry the installed floor. A logical restore
starts a fresh incarnation sealed through the cut's timestamp, with its
allocator above that watermark.

The worker deletes redundant rollback fences and completed-recovery
markers and records the first eligible observation of a terminal outcome.
Keep compact primary receipts, committed prewrite manifests and per-key
commit replay records through the replay window. The minimum is ten
minutes from observation plus twice the five-second clock error allowance.
Keep every Store clock within five seconds of UTC. If a planning Store
detects a wall-clock jump greater than five seconds against its process
monotonic baseline, it suspends receipt retirement. This check cannot
certify absolute UTC at startup. Pause retirement on all Stores when
time synchronization is unreliable. A primary must also be fenced against
a new admission of the same operation.
The next pass can start one minute after a pass finishes even if the
certified cut is unchanged. A newer cut can start a fresh pass sooner.
A rising cut never resets an unfinished cursor. Expiry is an eligibility
threshold. Pins, outstanding recovery, unavailable quorum and backlog can
extend actual retention.

Check the Catalog proposed and certified floors, local
`hitch_store_mvcc_phase_floor`, the `transaction_drain` deferral and
`hitch_store_mvcc_transaction_metadata_reclaimed_bytes_total`.
Disabling reclamation preserves installed seals. Checkpoint and logical
backup readers must understand compact terminal rows.

### Checkpoint budgets and format

- The current Store uses **format 13** chunked shard checkpoints (`SnapshotHeader` +
  indexed `SnapshotChunk` frames of at most `1 MiB` with per-chunk and total
  SHA-256 digests), lifting the legacy `2 GiB` monolithic single-payload cap.
  Interrupted multi-GiB transfers query `RaftTransportService.QuerySnapshotProgress`
  and resume from `verified_chunks` / `verified_bytes` without resending
  already-verified prefix chunks. Co-located split children initialize directly
  from the fenced parent's local Tarp snapshot via family-prefix seek (`0`
  loopback network transfer). The separate Catalog path encodes at most 64 MiB
  in memory.
- A local data-shard checkpoint flushes the application through its
  applied index, persists the matching term and configuration, and trims
  the covered log prefix. It reuses the durable Tarp state. A lagging
  peer or an explicit transfer request triggers a separate immutable
  capture, possibly at the same index. Keep the local state together with
  its journal. A local cut alone cannot initialize another voter.
- Transfer capture pins the exact applied index and exports ordered rows
  off-loop. A Store admits at most two captures (shared with split sizing
  and seed export), two sends and two incoming stages including restore
  preparation. The sender streams verified chunks of up to 1 MiB. The
  receiver validates each frame's index and SHA-256 digest before staging
  and builds a prepared Tarp generation in a single strictly ascending
  pass via `tarp.CreateSorted`. Protobuf and Tarp can retain extra copies.
  Clean value slices and flushed B+tree pages share the node-wide
  `tarp.CachePool` (`HITCH_STORE_TARP_MEMORY_BUDGET_BYTES`). Budget
  separately for dirty B+tree buffers, the asynchronous persistence queue,
  retained Raft entries, journal indices and frames, and simultaneous old
  and prepared generations on disk.
- For incoming shard snapshots, admission requires free bytes for twice
  the encoded image plus a 256 MiB filesystem reserve. Staging and restore
  check free space as they write. These checks are not reservations; budget
  for concurrent artifacts, old generations and Tarp's retained files.
  If disk pressure interrupts a valid fenced split or merge, restore capacity
  so its deterministic transfer can resume.
- Applied-index growth or about 64 MiB of applied log payload triggers a
  checkpoint. At 512 MiB or 16,384 scheduled entries since the last cut,
  the replica can reject proposals and further follower appends until a
  newer cut is available. The writer reclaims whole sealed segments after
  relocating live rows. Physical journal usage also includes uncommitted
  entries, other groups on the stripe, frames awaiting reclamation and
  replacement data. Measure it separately from Tarp compaction.

This development tree uses storage compatibility format 13
(`min_storage_format = 13`, `max_storage_format = 13`), cluster protocol window
`[1, 2]`, and online format-7 backup cuts (`hitch-logical-shard\x08`). MVCC
state carries the replicated `readFloor` (clamped by `min_active_backup_ts`
while backup and reader pins are active), the transaction `phaseFloor`,
receipt retirement floors and any active shard-wide range reservation.
Restore into fresh volumes and a new incarnation on isolated networking, then
verify every range and a guarded write before opening ingress; never downgrade
volumes in place or resume the old incarnation after the destination has
accepted writes.

## Operating durable subscriptions

[Producer progress](design/producer-sequence.md) survives retention and
travels with its Topic anchor. Each partition has 16 reusable slots for up to 128
prefix receipts within 48 KiB. At capacity fresh work can wait for
retirement checks on every key of one lane, possibly across Shards. Restore source quorum and resolve blocked intents.
Never clear progress independently of the queues or reset queue ordinals.
Preserve both sides at the same backup cut.

Track the per-partition cursor, retained bytes, oldest pending age and
quarantine via [Inspect](design/subscriptions.md#administration-and-observation).
Before release of a protection obligation record the exact event or cursor
and remediation evidence. Archive Control responses before the next change.
After restore refresh the incarnation and assignments. Verify the current
roster and held events before starting delivery. For bootstrap changes
use the [drained migration procedure](design/subscriptions.md#routing-and-migration).

## Shared journal restart and recovery

Keep the Store ID, incarnation, complete data directory and journal mode
together. Restart one voter at a time and verify catch-up and guarded
writes before advancing. A fresh Store uses a single writer in
`raft-store-wal/` by default. A striped Store keeps `STRIPES` and every
`stripe-N` directory together. Each writer owns a `SEGMENTS` selector and
numbered files. A dedicated replica uses its own `log/` directory.
Omitting `HITCH_STORE_JOURNAL_STRIPES` on restart selects the recorded
width. To change mode or width within format 13, quiesce writes, verify a
format 7 logical backup and restore it to fresh volumes under a new
incarnation. For all earlier Store formats, follow the
[application data migration procedure](specification.md#shared-raft-journal-and-recovery).
Keep a verified pre-upgrade backup and matching binary.
Account for writes since that backup before
reopening ingress after rollback.

A graceful shutdown drains the persistence worker and flushes pending
commit and application metadata. After an unclean stop or uncertain sync,
use a matching binary to verify the selected files and the application's
durable position. Recovery can replay acknowledged operations from the
verified log. An entry beyond the durable commit position and application
marker needs fresh Raft commit evidence before the Store can expose it.
Allow time for quorum recovery and catch-up. A verified unselected tail in
the active file is discarded automatically.

On layout, checksum or position disagreement keep the affected Store
offline. Check its identity, mount and configured width. An ambiguous end
record can affect every group on the stripe. Recover the complete original
volume or replace affected voters from healthy quorums. Manually recreating
a stripe, changing a selector or truncating a suffix can destroy committed
entries. See [journal recovery and operating limits](design/journal.md#storage-layout-and-operating-limits).

## Store capacity preflight

Use the limits and observed peaks of the exact build in use. Format-13 Raft
snapshot transfers and split/merge streams transfer in bounded verified chunks,
and history, intents, retained decisions, and metadata count toward staged
generation size on disk. The
[Kubernetes 1 GiB PVC request](../deploy/kubernetes/README.md#render-the-manifests)
is a test/reference default, not a production storage sizing budget.

Before a split, voter move, catch-up, backup, or restore:

1. Inventory each affected Store's data directory and actual mounted capacity
   (including PVCs and any shared backing filesystem). Include live data, all
   retained MVCC versions and transaction/topology records, and the Catalog
   and shard Raft journals and retained checkpoints. Measure allocated disk
   usage, not just logical bytes: Tarp index and segment overhead and obsolete
   files awaiting reclamation still occupy space.
2. Make sure usable free space covers the **additional peak**: the incoming
   staged checkpoint or seed, any new checkpoint/journal files, and the full
   new Tarp generation alongside the old one until publication and cleanup.
   Budget for split parent and child overlap, simultaneous work on other
   groups, ongoing writes and journal growth, and pending reclamation. Check
   the cut destination and any source-directory copies separately; include
   them in the same budget if they share a filesystem. Allow memory headroom
   for full encoded buffers on v0.3.0 and for Tarp indexes on all builds.
3. Use peaks from the same build, storage and representative workload to
   set a local reserve. If there is no such evidence, rehearse at the intended
   size or use a smaller workload envelope. Defer discretionary work or
   schedule it separately when the space is not available; expand storage or
   reduce growth before retrying. Do not delete journals, staging files, or
   application generations to make a fenced operation proceed.

| Watch per Store | Act when progress does not recover |
| --- | --- |
| `hitch_store_disk_available_bytes`, Tarp `hitch_store_tarp_live_bytes`, `hitch_store_tarp_selected_bytes`, `hitch_store_tarp_obsolete_bytes`, `hitch_store_tarp_cache_pool_*` (`total_budget_bytes`, `value_bytes`, `page_bytes`, `active_dbs`, hit/miss/eviction counters), and filesystem/volume statistics | When free space trends below the measured peak plus reserve, defer concurrent maintenance or add verified usable space. Tarp gauges summarize tracked databases and the node-shared `CachePool`, not filesystem usage or transient files. Sample filesystem free space and directory usage during a drill for staging, journals and overlapping generations. |
| `hitch_store_split_preflight_total{outcome="stale"}` and `outcome="retry"`, plus Catalog `GetTopologyChange` by request ID | If stale proofs or retries recur without a durable transition, check write churn, apply lag and errors. On the streamed Store, check the operation detail for capacity, proposal-window, and pending-fence deferrals. An `oversized` result is distinct; check the terminal detail and use a smaller upper interval. Do not clear a fence by hand. |
| `hitch_store_raft_max_apply_lag_entries`, `hitch_store_raft_max_replication_lag_entries`, `hitch_store_unresolved_intents`, and changes in `hitch_store_recovery_completed_total` / `hitch_store_recovery_failed_attempts_total` | If lag or intents do not drain, check leadership/quorum, disk and peer connectivity. Compare `hitch_store_recovery_admissions_total{outcome="full"}`, recovery duration by `source` / `phase`, and Store RPC outcomes with `operation="install_snapshot"` to distinguish queue pressure from catch-up failures. Keep the cut or restore gate closed until recovery is confirmed. |

Use the existing bounded labels and instance targets, not key, tenant or
shard labels. The release does not expose a per-image encoded-size or staging
high-water metric. Collect those measurements outside the scraper and record
cut age and time to verified service explicitly; the recovery histogram is
not end-to-end restore time.

The Store's [checkpoint and split budgets](#checkpoint-budgets-and-format)
require free space for twice the incoming staged image plus a 256 MiB
filesystem reserve. Logical backups and restores have
[separate working budgets](#backup-and-restore-resource-limits). The
checks are not reservations or PVC-sizing rules. The
[local trials](https://github.com/anaregdesign/hitch/blob/a7a25defdb3ba64e1bb04fa00f0f2d6a543c1d94/docs/capacity-regression.md#integrated-scale-branch-follow-up)
do not establish [#57](https://github.com/anaregdesign/hitch/issues/57)
production margins or an RPO/RTO: sustained, near-limit mixed workloads on
independently hosted Linux and size-matched fault and restore drills still
need measurement.

## Credential rotation

1. For a CA rollover, distribute an overlapping trust bundle to clients,
   operators, Gateways and Stores. Rotate each affected Hitch instance to the
   expanded trust bundle while it still serves its original certificate.
2. Stage the new key pairs and bundle at the configured file paths. For a
   Gateway, stage the server and all configured coordinator and operator key pairs. Publish them as
   one revision where the deployment supports an atomic directory switch.
   Compute the generation from the public chains and trust bundle before
   contacting the instance.
3. Call `CredentialAdminService.RotateCredentials` with the exact instance
   target and desired generation as an operator. A successful response returns
   the active generation. Retry the same request if the reply is lost. Verify
   the instance with a new connection before moving on to the next instance.
4. Reconnect clients and operators using existing connections. Hitch drains
   its outgoing idle connections when credentials change. Active connections
   finish under the authentication negotiated at handshake. When the old CA is
   ready to be withdrawn, close remaining connections before relying on that
   removal. Roll the reduced trust bundle through the cluster and its clients.

[Generation encoding and error details](rpc-contract.md#administrative-credential-rotation)

## Online backup and isolated restore

1. Check [Store headroom](#store-capacity-preflight) and destination disk
   capacity. Foreground Direct SDK and Gateway reads/writes, `1PC` and `2PC`
   transactions, and online `SplitShard` / `MergeShard` operations stay open
   throughout routine online backup. For a format transition, keep the
   source Stores online but drain and fence application writes from
   before the final cut through cutover.
2. Run [`hitch-cluster-backup`](configuration.md#cluster-backup-command) over
   operator mTLS against `HITCH_STORE_SEEDS` with a fresh `HITCH_BACKUP_DEST_DIR`
   and `HITCH_BACKUP_CUT_ID`. The coordinator calls
   `BackupAdminService.BeginOnlineBackup` to pin `backup_ts` strictly above
   `Catalog`'s high-water mark with a bounded TTL (`HITCH_BACKUP_LEASE_TTL`,
   default `1m`), renews the lease automatically while streaming, and releases
   it via `ReleaseOnlineBackup` on completion. Pass the original nonzero
   `backup_ts` as `expected_backup_ts` on every renewal and release.
   If the Begin response is lost, repeat the request with the same ID. An
   active, restorable pin returns the original cut and expiration. Only Renew
   extends a live pin. Schedule renewal using the remaining lease even if
   the requested TTL is longer. After expiry, Begin allocates a fresh cut,
   so restart the export. Format 7 requires `1 <= backup_ts <= MaxUint64 - 2`.
   The Catalog rejects a higher new cut or legacy pin with `OutOfRange`.
   The next timestamp must remain available after restore and `MaxUint64`
   signals exhaustion. The earlier bounded-clock reservation can instead
   fail with `ResourceExhausted` at the clock horizon.
   Before upgrading across the introduction of the Catalog Begin
   `require_successor` flag, finish ongoing backups and suspend new Begin
   calls until all Catalog voters are upgraded. Old voters ignore the flag
   and can disagree at the upper timestamp boundary. Previously committed
   commands without the flag retain their original replay semantics.
   The Catalog checks both the ID and cut. A stale owner receives
   `FailedPrecondition` if another cut now owns the ID. A repeated release
   with no active pin succeeds. Export checks the active incarnation,
   backup ID and timestamp at a Catalog quorum before proposing a shard
   read fence and again before sending the completion frame. Discard a
   streamed prefix without that frame. While the pin is active,
   `ReconcileStore` propagates `min_active_backup_ts` so every shard holds its
   MVCC `readFloor <= min_active_backup_ts` (and deterministically reclaims the
   hold on lease expiry if the backup process crashes). Each shard applies a
   non-blocking `ReadFence(backup_ts)` barrier, selectively resolves only
   pre-existing intents with `start_ts <= backup_ts` and
   `lowerBound <= backup_ts`, and streams its clipped `[shard_start, shard_end)`
   records and SHA-256 digest via `StoreBackupService.ExportBackupRange` while
   the coordinator advances its physical cursor seamlessly across concurrent
   splits and merges. Restore requires a 16-byte `BackupID` in the manifest.
   Capture publishes `manifest.json` last after all images
   and directory entries are durable; if capture is interrupted, retain the
   previous completed cut and retry to a new destination directory.
3. Restore to a new, isolated network using fresh Store directories. Give all
   three seeds the same read-only completed cut (`HITCH_STORE_RESTORE_BACKUP_DIR`)
   and a new `HITCH_CLUSTER_INCARNATION`, omitting `HITCH_STORE_SPLITS` and
   keeping `HITCH_STORE_TRAFFIC_SPLIT_MODE=off`.
   The restore setting and new incarnation do not replace network isolation.
   Block ordinary SDK and Gateway coordinator access to every advertised
   Store origin, including origins cached by old SDK clients and traffic on
   any existing connection. Use a private network or enforced firewall or
   NetworkPolicy rules; verify that ordinary clients cannot reach the
   destination. Do not start a client-facing Gateway or publish a client
   Service or load balancer. Permit Store peer traffic, the verifier and the
   isolated probe. DNS cutover and Gateway readiness alone cannot fence
   Direct SDKs or close established connections.
4. From that network run [`hitch-verify-restore`](configuration.md#live-restore-verifier)
   with operator mTLS, the original read-only cut and the exact restore seed and
   incarnation inputs. Startup artifact checks are not a live verdict. The
   verifier compares the effective incarnation and full ordered physical range
   map, then the live count and digest of each quorum-confirmed shard. It
   rechecks the Catalog before reporting success. Do not submit writes or
   topology changes while it checks the restored state.
5. Only after the verifier succeeds, run an isolated coordinator read and
   revision-guarded conditional write and check its result. Restart the Stores
   from their retained directories without the cut mounted, still on the
   isolated network. Read the exact probe value and revision using a new Direct
   SDK client and an isolated Gateway. Record the last acknowledged source
   write age at the cut, the reported cut age and the elapsed time to the
   verified write and the post-restart reads. If any check fails, leave ingress
   closed and retain the source cut. Only then open Store routes or Gateway
   ingress. Start new SDK clients and discard source-incarnation revisions,
   views and scan tokens.

The restored cluster derives the incarnation advertised in placement and used
in Raft transport from the configured incarnation input, the verified manifest,
and the shared bootstrap layout. This fences a seed Store that starts with a
different backup cut, seed origin, or ordinary bootstrap settings. Preserve the
configured input and seed origins when restarting these Stores.

Keep the cut itself immutable and protect it as application data. The manifest
identifies the pinned `backup_ts` and physical range images covered by the
backup. Compute the cluster SHA-256 in manifest shard order. Within each
shard, visit visible KV records, private Topic records and private Outbox
records in that order, sorting each family by physical key. For every record
append `uint32be(len(address)) || address || uint32be(len(value)) || value`
with lengths in bytes. For KV, `address` is the physical key
`keyspace || 0x00 || logical_key`. For Topic and Outbox, prefix that key
with `0x00 0x6d` and `0x00 0x6e`, respectively. For example, a KV record
with Keyspace `a`, key `b` and value `c` contributes the hexadecimal bytes
`000000036100620000000163`. Exclude the commit timestamp and separately
verified terminal decisions from the logical digest.

For a restored cluster,
`HITCH_STORE_RESTORE_BACKUP_DIR` is removed after initial bootstrap and live
verification complete.

### Backup and restore resource limits

The public cut uses format 7 (`hitch-logical-shard\x08`). Online capture streams
ranges sequentially over bounded Connect chunks and writes verified shard images
one at a time before publishing `manifest.json`. Verification reads the entire
cut in range order without retaining the images. Each Store then rechecks each
image while importing directly into a fresh application generation. It uses
a 64 KiB read buffer, a bounded record at a time (512 KiB live values or an
8 MiB encoded terminal row), and batches of at most 8 MiB or 256 rows. The
shard reader and builder each configure 16 MiB for Tarp's B-tree work and
16 MiB for its value cache. These are working budgets, not a process memory
limit; manifest, Catalog and the normal Store startup have separate costs.

Capture needs room for the whole new cut alongside any retained cut. It checks
space before writing each artifact. On restore, each Store needs room for a
complete local copy of the restored data and Tarp's index and log overhead.
There is no intermediate seed file or second full copy. At most one new
generation per Store is under construction; already completed ranges remain on
disk. Allow at least 256 MiB filesystem reserve in addition to the data and
engine overhead. Space is checked before each import batch, not reserved, so
size headroom for the sum of co-located Stores or stagger their starts.

A Store does not open Raft or listen until all its ranges are staged and
startup finishes. If space runs out or startup is interrupted, free space and
retry with the same cut, directory, seed origins and incarnation input. Startup
discards unreferenced generations and reuses completed ones. Do not remove the
original cut from an unfinished Store, and keep ingress closed until the live
checks and restart probe succeed.

To exercise end-to-end online capture and isolated restore memory bounds locally,
`TestOnlineCaptureQualification` captures a live multi-shard cut via
`backup.CaptureOnline` against three running mTLS Stores, loads the cut, and
restores and verifies all live ranges under a fresh incarnation (`HITCH_TEST_CAPTURE_MIB_PER_SHARD=8`
or `64`), checking a 96 MiB sampled heap budget on restore and at most one
staging generation per Store. `TestStreamingRestoreBudget` likewise exercises
restore staging (`HITCH_TEST_RESTORE_MIB_PER_SHARD=8` or `64`). Neither local
fixture budget prescribes production sizing.

[Startup and command settings](configuration.md) · [Local recovery drill](../deploy/compose/README.md#operations-and-recovery)

## Verification

- `Hitch.Operations.store_ready_iff` identifies the local Store admission gate.
- `Hitch.Operations.probes_during_drain` preserves liveness while withdrawing readiness.

- `Hitch.Operations.OnlineBackup.last_backup_cut_retries_but_cannot_be_replaced` checks the last cut, retry and lease expiry.
- `Hitch.Operations.Backup.restored_seed_has_usable_successor` reserves a timestamp above the restored cut and below the exhausted sentinel.
- `Hitch.Operations.Backup.digest_frame_examples` checks length framing for KV, Topic and Outbox addresses.
- `Hitch.Topology.merge_voters_aligned_iff_same_stores` accounts for reordered voters with distinct Store IDs.
- `Hitch.Operations.OnlineBackup.reused_backup_id_fences_stale_client` protects a replacement cut from delayed renewals and releases.
- `Hitch.Operations.OnlineBackup.export_requires_live_cut` excludes stale or expired pins at each export check.

- `Hitch.CapacityBoundaries.cooldown_reached_iff` checks saturated ages and leader term changes.
- `Hitch.CapacityBoundaries.projection_stable_across_promotion` covers conversion of a reservation to a voter.
- `Hitch.CapacityBoundaries.compact_trigger_iff` checks inclusive admission and disjoint byte accounting.
- `Hitch.Topology.split_never_publishes_without_quorum_and_retains_seed_for_missing_voter` gates modeled Split publication on a quorum and preserves a seed for a missing voter.
- `Hitch.Topology.merge_preserves_one_phase_and_primary_terminal_receipts` preserves `1PC` and `2PC` Primary terminal receipts across `MergeShard`.
- `Hitch.Topology.move_cannot_retire_before_caught_up_promotion_or_current_transfer` gates retirement on promotion, an eligible current leader, and an applied incoming no-op proof.
- `Hitch.Topology.recommend_mode_never_creates_topology` keeps recommendations from starting a modeled topology change.
- `Hitch.Operations.Upgrade.advance_protocol_requires_every_registered_voter` gates `active_protocol_version` activation on support from every registered voter.
- `Hitch.Operations.failed_catalog_probe_withdraws_readiness` withdraws Gateway readiness on a failed Catalog probe.
- `Hitch.Storage.maintenanceYieldsToForeground` blocks modeled physical sorting under foreground pressure.
- `Hitch.Storage.closeDBReclaimsSharedPoolEntriesAndBudget` reclaims retired `dbID` entries and preserves the node-wide `CachePool` budget when closing shard or snapshot databases.
- `Hitch.Operations.installed_rotation_is_atomic_for_new_work` installs one active credential set for new authenticated work.
- `Hitch.Operations.OnlineBackup.dynamic_split_merge_assembly_exact_ordered_rows` proves cursor-based online backup range assembly produces the exact ordered rows across concurrent splits and merges.
- `Hitch.Operations.Backup.live_verification_checks_all_shards_routes_and_quorums` checks each modeled shard's routes and quorum during restore verification.
- `Hitch.Operations.Backup.restart_must_precede_opening_ingress` requires a normal restart before opening ingress in the modeled restore.
- `Hitch.StoreWALMitigation.reopen_reconciles_deferred_commit_safely` reconciles deferred `Commit`-only `HardState` watermarks against durable state `recovered` indices on Store reopen.

Run the [Compose topology and recovery drills](../deploy/compose/README.md)
and [release qualification](release-qualification.md) for live RPCs, process
restarts, credential handshakes, filesystem and digest checks, and measured
capacity and recovery. Assess power, network, and storage failure domains on
the target deployment.
