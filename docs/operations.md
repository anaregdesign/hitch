# Hitch operations

See [Adopting Hitch](adopting.md) for client credential scope, consistency and
capacity assumptions that operators and application owners share.

| Task | Procedure |
| --- | --- |
| Split a Shard, relocate a voter, or rebalance leaders | [Online shard placement](#online-shard-placement) |
| Evaluate traffic-aware split policy or enable the controller | [Recommendations](#traffic-based-split-recommendations) and [automatic execution and placement](#automatic-split-execution-and-placement) |
| Diagnose readiness, transactions, or storage pressure | [Gateway readiness](#gateway-readiness), [transaction recovery](#transaction-recovery), [metrics](#metrics-and-physical-ordering), and [capacity preflight](#store-capacity-preflight) |
| Rotate certificates | [Credential rotation](#credential-rotation) |
| Take a cut, restore, or migrate a cluster | [Quiesced backup and restore](#quiesced-backup-and-restore) and [v0.4.0 to v0.5.0 migration](#move-from-v040-to-v050) |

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

Automatic split execution (`HITCH_STORE_TRAFFIC_SPLIT_MODE=execute`) is **not
Tier 3 qualified** in `v0.5.0` (`HITCH_STORE_TRAFFIC_SPLIT_MODE=off` ships as
the default and requires explicit operator opt-in; v0.3.0 did not include this
controller). Use matching Store builds throughout the cluster;
do not mix Raft peers or downgrade after a new command or record has been
written. Use the documented [quiesced cut and restore](#quiesced-backup-and-restore)
from the published format. Automatic policy, requests and cooldowns survive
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

When useful, the Catalog plans one actual child voter replacement on a less
occupied eligible Store, keeping parent voters unchanged and accounting for
in-flight automatic move reservations across `destination_stores` (`PendingAutomaticVoterDeltas`)
so multi-Store scale-outs (for example `destination_stores: [4, 5, 6]`) spread
child voters evenly across newly added Stores rather than piling onto a single
destination. After both ranges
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

Set `HITCH_GATEWAY_READINESS_ADDR` for a dedicated `GET /readyz` probe.
The listener returns `200` when the client listener has started and the
latest authenticated catalog probe succeeded. It returns `503` during startup
and after a failed probe. The response reports readiness only. Keep the probe
port on the deployment network and publish the regular mTLS Gateway port to
clients. The endpoint reads the stored readiness result, so additional
health checks do not generate catalog traffic. Each ready-listener instance
starts a catalog sample every two seconds with a two-second overall deadline
and up to three seed requests. The next successful sample restores readiness.

Kubernetes removes an unready Gateway from the client Service and adds it back
when catalog access recovers. Service readiness controls endpoint selection
for new connections. Public Connect clients can use separate Gateway origins for read failover. Keep Store endpoints for Raft transport reachable while the groups
form quorums.
[Kubernetes reference](../deploy/kubernetes/README.md)

## Transaction recovery

The leader of the primary shard's Raft group waits five seconds from its first
observation of a pending primary before proposing expiry. Election or ownership
change starts a new wait for that leader. Once the primary reaches a terminal
state, the Store's transaction recovery worker uses the manifest and current
shard map to resolve secondary intents.
Use an absence-guarded receipt in a public Apply when the caller needs to
reconcile a lost response. [Receipt example](../sdk/README.md)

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
| Store read barrier, pre-proposal check, timestamp, fence and snapshot processing | `hitch_store_read_barrier_duration_seconds`, `hitch_store_apply_precheck_total`, `hitch_store_read_fallbacks_total`, `hitch_store_read_timestamp_duration_seconds`, `hitch_store_read_fence_duration_seconds`, `hitch_store_read_snapshot_duration_seconds` |
| Locally submitted Raft proposals, checkpoint phases and largest observed artifact per phase | `hitch_store_raft_proposal_duration_seconds`, `hitch_store_raft_checkpoint_duration_seconds`, `hitch_store_snapshot_size_bytes` |
| Raft Ready journal persistence on every replica | `hitch_store_raft_ready_persist_duration_seconds` |
| Raft transport | `hitch_store_raft_peer_queue_duration_seconds`, `hitch_store_raft_peer_queue_rejections_total`, `hitch_store_raft_peer_send_duration_seconds`, `hitch_store_raft_peer_messages_attempted_total`, `hitch_store_raft_peer_admission_duration_seconds`, `hitch_store_raft_peer_standby_batches_total` |
| Tarp batch commit phases | `hitch_store_tarp_commit_duration_seconds` |
| Elections, leader loss, leadership balance and Raft lag | `hitch_store_raft_elections_observed_total`, `hitch_store_raft_leader_losses_total`, `hitch_store_leader_balance_total`, `hitch_store_raft_groups_without_leader`, `hitch_store_raft_max_apply_lag_entries`, `hitch_store_raft_max_replication_lag_entries` |
| Outstanding work and recovery | `hitch_store_unresolved_intents`, `hitch_store_recovery_expiry_decisions_total`, `hitch_store_recovery_completed_total`, `hitch_store_recovery_failed_attempts_total`, `hitch_store_recovery_admissions_total`, `hitch_store_recovery_duration_seconds`, `hitch_store_recovery_primary_status_total`, `hitch_store_recovery_routes_total`, `hitch_store_topology_reports_total`, and the Store RPC series for snapshot installs |
| MVCC history and retained families | `hitch_store_mvcc_read_floor`, `hitch_store_mvcc_history_pruned_bytes_total`, `hitch_store_mvcc_checkpoint_records`, `hitch_store_mvcc_checkpoint_bytes`, `hitch_store_mvcc_checkpoint_sampled_replicas`, `hitch_store_mvcc_checkpoint_sample_max_lag_entries` |
| Pressure and maintenance | `process_cpu_seconds_total` on Store, `hitch_store_disk_available_bytes`, `hitch_store_disk_read_bytes_total`, `hitch_store_disk_written_bytes_total`, `hitch_store_maintenance_active`, `hitch_store_maintenance_deferred_total`, `hitch_store_maintenance_duration_seconds`, and `hitch_store_tarp_*` |

Track condition failures (`condition_failed`) as definite rejections. A transaction
conflict (`transaction_conflict`) also publishes no mutations. An unknown
commit (`unknown_commit`) requires receipt reconciliation before retrying the
business operation. When `HITCH_STORE_CHECK_BEFORE_PROPOSE=true` (default),
data shard leaders evaluate 1PC `Apply` preconditions and absent unconditional
deletes at a quorum `ReadIndex` cut (`operation="apply_precheck"` in
`hitch_store_read_barrier_duration_seconds`) before timestamp allocation and
Raft proposal, recording `condition_failed`, `noop_delete`, `proceed`, or
`fallback` in `hitch_store_apply_precheck_total`. Compare Gateway Apply paths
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
cover queueing until admission, waiting until the committed entry is durably
recorded, and applying it to the state machine and recording applied progress.
The histogram records completed local proposals. Raft Ready journal timings
record one observation per nonempty persistence attempt, on leaders and
followers, by `group`, `kind`, and `outcome`. A Ready with a snapshot uses
`kind="snapshot"`; otherwise one with entries uses `kind="entries"` even
when it also changes hard state. `kind="hard_state"` covers hard-state-only
writes, including commit-index, term or vote updates. The timer includes
journal encoding and writes but not separate applied-index writes,
checkpoint staging outside the journal, peer delivery, or state machine
application. Message-only and read-only Ready batches do not count.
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

New v0.4.0 Stores enable the shared per-Store Raft journal (`raft-wal`,
`HITCH_STORE_SHARED_STORE_JOURNAL` auto-`true`) by default, reporting
`group="store",database="journal"`; reopened legacy per-replica journals (or
explicit `HITCH_STORE_SHARED_STORE_JOURNAL=false`) report `group="catalog"` or
`group="data"`. Compare the summed `data_sync` count
with `path="append",outcome="committed"` across the same Stores and work
population. Report rotations separately and do not treat Ready samples or
state-machine syncs as journal syncs. Use matched post-reply scrapes to
account for recovery writes.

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

Each Store checks for maintenance work every 30 seconds and visits one
eligible shard at a time. The scheduler requires healthy CPU and I/O headroom,
enough disk space, caught-up replication, and an active replica outside a
backup or inspection fence. Idle physical key-order sorting yields immediately
when an incoming foreground RPC arrives; once obsolete and tombstone bytes exceed
the foreground backlog threshold (`16 MiB`), concurrent Tarp compaction proceeds
under hard replication and free-space guards so sustained churn cannot starve
space reclamation. An unchanged Tarp generation is skipped. Disk I/O counters
depend on platform support. The maintenance worker records deferrals and the
outcome of each attempt for comparison with foreground latency and apply lag.

### MVCC history reclamation

On an eligible leader the same worker allocates a Catalog timestamp and
replicates a monotonic read floor. In each pass it plans reverse pages of at
most 1,024 version keys on an immutable Tarp snapshot and proposes at most
16 deletions and 256 KiB of encoded keys at a time. Apply rechecks the
target, owned range and a newer version at or below the floor. It keeps
all versions newer than the floor and the newest version or tombstone at
or below it. When foreground RPCs are active, history and terminal sweeps
advance in bounded page chunks (`4` pages per tick with `5ms` inter-page pacing)
and resume from their saved cursor on subsequent ticks; background snapshot and
split-seed streaming likewise pace in `512 KiB` chunks (`1ms` per chunk) while
foreground traffic is active. Physical space is reclaimed by Tarp compaction.

The read floor series reports the minimum and maximum across local shard
replicas. Pruned bytes count reclaimed encoded rows reported to the proposing
Store. The eight family series count encoded rows and bytes (including
the two field lengths) from each local replica's last successful checkpoint
encoding, not current live data or physical disk usage. Check sampled replica
coverage and lag before comparing them. These series include any rows
needed for a frozen child seed; history pruning does not touch data outside
the serving range. Compare them with selected and live Tarp bytes, pending
intents, sorter deferrals, and foreground latency.

Terminal metadata retirement (`HITCH_STORE_RECLAIM_TRANSACTIONS=true` by
default; set `false` on all Stores to pause) seals an inclusive timestamp
cut in Catalog allocator order. A shard installs that cut only when its owned
range has neither intents nor unfinished primary recovery work. The Catalog
certifies the cut only after every current route generation acknowledges it.
Raft snapshots and split seeds carry the installed floor; replica replacement
preserves the same Raft state. A logical restore starts a fresh incarnation
sealed through the cut's timestamp, with its allocator above that watermark.

The maintenance worker deletes redundant rollback fences and completed-recovery
markers and compacts eligible terminal encodings. It retains exact primary
identities and outcomes (including 1PC results), committed prewrite manifests
and per-key commit replay facts. This preserves remote status lookups by pinned
readers and exact supported replays; those compact rows still grow with distinct
transaction count. Check Catalog proposed/certified floor, local
`hitch_store_mvcc_phase_floor`, the `transaction_drain` deferral, and
`hitch_store_mvcc_transaction_metadata_reclaimed_bytes_total`.
Restarting with `HITCH_STORE_RECLAIM_TRANSACTIONS=false` pauses maintenance
but does not roll back a seal. Readers of these checkpoints and logical cuts
must understand compact terminal rows.

### Checkpoint budgets and format

- The encoded limit is **2 GiB** per shard snapshot or split seed, including
  history, intents, decisions, topology metadata and bytes retained for a
  frozen child. It is not a 2 GiB live-value capacity target. The separate
  Catalog path encodes at most 64 MiB in memory and is not shard streaming.
- Shard capture pins the exact applied index and exports ordered rows
  off-loop. A Store admits at most two captures (shared with split sizing and
  seed export), two sends and two incoming stages, including restore
  preparation. The sender reads 1 MiB at a time; the receiver validates
  one bounded frame at a time, stages through a 64 KiB writer, and decodes
  through a 64 KiB reader into at most 8 MiB / 256 rows per restore batch.
  Protobuf and Tarp may keep their own copies; these are payload and batch
  bounds, not a process heap limit. Tarp indexes, journals, caches and the
  old and prepared application generations can coexist.
- For incoming shard snapshots, admission requires free bytes for twice
  the encoded image plus a 256 MiB filesystem reserve. Staging and restore
  check free space as they write. These checks are not reservations; budget
  for concurrent artifacts, old generations and Tarp's retained files.
  A too-large split seed is rejected before the parent fences. If disk
  pressure later interrupts a valid fenced split, restore capacity so its
  deterministic seed can be retried.
- Capture is triggered by applied-index growth or about 64 MiB of applied
  log payload. At 512 MiB or 16,384 retained applied entries, proposals and
  further follower appends backpressure while a new transferable artifact
  is unavailable. The last recoverable artifact and required log are not
  discarded to relieve pressure. This bounds retained work; physical
  journal bytes depend on Tarp compaction and may be larger.

Do not roll between Store formats. The published v0.3.0 Store uses format 1
for peer snapshots, bootstrap and assignments, a v1 Raft journal, and a
1 GiB snapshot and seed cap. The v0.4.0 streamed Store uses peer, bootstrap and
assignment format 4, `StoreJournal` (`raft-wal`) on new Stores, and a 2 GiB
shard snapshot and seed cap; the streamed shard journal remains v2. The v0.5.0
string-Keyspace Store advances peer, bootstrap and assignment formats to
format 5 and cluster backup cuts to format 2 (`hitch-logical-shard\x03`). MVCC
state v2 carries the read floor; v3 also carries the transaction admission
floor once installed, including on logical restore. Use matching v0.5.0 builds
for string-Keyspace routing, compact terminal rows, automatic Catalog
operations, and their shard dispositions. Earlier Store releases cannot join
the v0.5.0 peer protocol or open a v0.5.0 directory (nor can v0.5.0 open a
v0.4.0 directory or restore an untranslated format-1 cut). The quiesced backup
cut uses format 2 on v0.5.0 (format 1 on v0.4.0 and earlier): use the matching
source tools and settle pending topology and transactions before capture, and
translate a v0.4.0 format-1 cut offline with `hitch-migrate-backup` before
restoring on v0.5.0. Restore into fresh volumes and a new incarnation on
isolated networking, then verify every range and a guarded write before opening
ingress. Keep the source cut and binaries; never downgrade volumes in place or
resume the old incarnation after the destination has accepted writes.

## Store capacity preflight

Use the limits and observed peaks of the exact build in use. On the
**published v0.3.0 Store** (`5453d2e`), the Raft
snapshot transfer and split seed each have a **1 GiB encoded payload cap**.
History, intents, retained decisions, and metadata count against that cap;
it is neither a live-value capacity target nor the space needed on disk. The
sender and receiver still materialize the snapshot even though the wire uses
chunks. The [Kubernetes 1 GiB PVC request](../deploy/kubernetes/README.md#render-the-manifests)
is a test/reference default, not enough to budget for a near-limit image.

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
| `hitch_store_disk_available_bytes`, Tarp `hitch_store_tarp_live_bytes`, `hitch_store_tarp_selected_bytes`, `hitch_store_tarp_obsolete_bytes`, and filesystem/volume statistics | When free space trends below the measured peak plus reserve, defer concurrent maintenance or add verified usable space. Tarp gauges summarize tracked databases, not filesystem usage or transient files. Sample filesystem free space and directory usage during a drill for staging, journals and overlapping generations. |
| `hitch_store_split_preflight_total{outcome="stale"}` and `outcome="retry"`, plus Catalog `GetTopologyChange` by request ID | If stale proofs or retries recur without a durable transition, check write churn, apply lag and errors. On the streamed Store, check the operation detail for capacity, proposal-window, and pending-fence deferrals. An `oversized` result is distinct; check the terminal detail and use a smaller upper interval. Do not clear a fence by hand. |
| `hitch_store_raft_max_apply_lag_entries`, `hitch_store_raft_max_replication_lag_entries`, `hitch_store_unresolved_intents`, and changes in `hitch_store_recovery_completed_total` / `hitch_store_recovery_failed_attempts_total` | If lag or intents do not drain, check leadership/quorum, disk and peer connectivity. Compare `hitch_store_recovery_admissions_total{outcome="full"}`, recovery duration by `source` / `phase`, and Store RPC outcomes with `operation="install_snapshot"` to distinguish queue pressure from catch-up failures. Keep the cut or restore gate closed until recovery is confirmed. |

Use the existing bounded labels and instance targets, not key, tenant or
shard labels. The release does not expose a per-image encoded-size or staging
high-water metric. Collect those measurements outside the scraper and record
cut age and time to verified service explicitly; the recovery histogram is
not end-to-end restore time.

The v0.4.0 Store's [checkpoint and split budgets](#checkpoint-budgets-and-format)
use a **2 GiB** shard snapshot/seed cap and require free space for twice the
encoded payload plus a 256 MiB filesystem reserve. Logical backups and restores
have [separate working budgets](#backup-and-restore-resource-limits). The
checks are not reservations or PVC-sizing rules; do not apply v0.4.0's
limits to v0.3.0 builds. The [local trials](https://github.com/anaregdesign/hitch/blob/a7a25defdb3ba64e1bb04fa00f0f2d6a543c1d94/docs/capacity-regression.md#integrated-scale-branch-follow-up)
do not establish [#57](https://github.com/anaregdesign/hitch/issues/57)
production margins or an RPO/RTO: sustained, near-limit mixed workloads on
independently hosted Linux and size-matched fault and restore drills still
need measurement.

## Credential rotation

1. For a CA rollover, distribute an overlapping trust bundle to clients,
   operators, Gateways and Stores. Rotate each affected Hitch instance to the
   expanded trust bundle while it still serves its original certificate.
2. Stage the new key pairs and bundle at the configured file paths. For a
   Gateway, stage both the server and coordinator key pairs. Publish them as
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

## Quiesced backup and restore

1. Check [Store headroom](#store-capacity-preflight). If automatic splitting
   is configured, [disable admission](#automatic-split-execution-and-placement)
   and drain accepted work. Withdraw both Direct SDK and public Gateway
   ingress, close or drain established client and coordinator connections,
   and stop submitting topology changes. Start
   every source Store with the same `HITCH_STORE_BACKUP_CUT_ID`, retaining
   its data directory and identity. The Store rejects coordinator mTLS calls
   to `Get`, `BatchGet`, `Scan`, `Apply`, `Prewrite`, `FinishPrimary`,
   `GetPrimaryStatus`, and `AllocateTimestamp`
   with `Unavailable`, and rejects operator `SubmitTopologyChange`
   (including resubmissions). The fence applies at the Store to both a
   Direct SDK and the ordinary Gateway's outbound coordinator. It checks each
   incoming RPC, not just new TLS connections, and does not undo work already
   admitted. Lookups and topology status reads remain available; a ready
   Gateway is not proof that coordinator requests are admitted.
2. Wait for active topology operations to reach a terminal state and for
   unresolved intents and replication lag to drain. Raft peer traffic,
   already-admitted topology work and Store-role transaction recovery remain
   allowed, including timestamp allocation and participant lock resolution.
   Keep the source fenced. Stop all source Stores gracefully. Shutdown seals
   the final allocator position; a successful shutdown writes the cut seal
   for that Store.
3. Run `hitch-cluster-backup` against the stopped directories. Capture requires
   a matching durable majority of the catalog and of every published shard.
   Capture will not replace an existing destination. It publishes `manifest.json`
   only after the complete images and their directory entries are durable. If
   capture fails or stops partway, retain the previous completed cut. Ignore any
   destination without a manifest and retry to a new destination. If replicas
   disagree, bring the fenced Stores up to let replication or recovery advance
   before stopping and capturing again.
4. Restore to a new, isolated network using fresh Store directories. Give all
   three seeds the same read-only completed cut and new
   `HITCH_CLUSTER_INCARNATION`, **without** the source backup cut variable.
   The restore setting and new incarnation do not replace network isolation.
   Block ordinary SDK and Gateway coordinator access to every advertised
   Store origin, including origins cached by old SDK clients and traffic on
   any existing connection. Use a private network or enforced firewall or
   NetworkPolicy rules; verify that ordinary clients cannot reach the
   destination. Do not start a client-facing Gateway or publish a client
   Service or load balancer. Permit Store peer traffic, the verifier and the
   isolated probe. DNS cutover and Gateway readiness alone cannot fence
   Direct SDKs or close established connections.
5. From that network run [`hitch-verify-restore`](configuration.md#live-restore-verifier)
   with operator mTLS, the original read-only cut and the exact restore seed and
   incarnation inputs. Startup artifact checks are not a live verdict. The
   verifier compares the effective incarnation and full ordered physical range
   map, then the live count and digest of each quorum-confirmed shard. It
   rechecks the Catalog before reporting success. Do not submit writes or
   topology changes while it checks the restored state.
6. Only after the verifier succeeds, run an isolated coordinator read and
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
identifies the timestamp and per-group positions covered by the backup. Its
cluster SHA-256 hashes the ordered visible records, encoding each Keyspace
name, logical key, and value as length-delimited byte fields in physical key
order (`<keyspace>\x00<logical_key>`). Separate image digests cover retained
terminal transaction decisions, which keep their source transaction identities.
After a successful source capture, remove the cut variable when resuming the
source cluster. For a restored cluster, the restore variable can be removed
after the initialization of all new Stores is complete.

### Backup and restore resource limits

The public cut uses format 2 (`hitch-logical-shard\x03` on `v0.5.0`; `v0.4.0`
and earlier used format 1). Capture hashes replicas serially and writes
only the matching shard image, one at a time. Verification reads the entire cut
in range order without retaining the images. Each Store then rechecks each
image while importing directly into a fresh application generation. It uses
a 64 KiB read buffer, a bounded record at a time (512 KiB live values or an
8 MiB encoded terminal row), and batches of at most 8 MiB or 256 rows. The
offline shard reader and builder each configure 16 MiB for Tarp's B-tree work
and 16 MiB for its value cache. These are working budgets, not a process memory
limit; manifest, Catalog and the normal Store startup have separate costs.
Checkpoint transport limits do not apply to logical shard images or aggregate
cut size.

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

On arm64 macOS/APFS with Go 1.27.3, a one-Store startup test restored three
ranges of 512 KiB values with `GOMEMLIMIT=96MiB` and `GOMAXPROCS=2`.
Heap and file sizes were sampled every 5 ms; RSS is the process high-water
mark. The unreferenced generation is included in the Store total.

| Cut bytes | Sampled peak heap (bytes) | Peak RSS (bytes) | Peak Store bytes | Peak unreferenced generation bytes |
|---:|---:|---:|---:|---:|
| 25,169,651 | 33,008,240 | 64,094,208 | 26,853,669 | 8,946,124 |
| 201,339,512 | 64,633,976 | 90,832,896 | 214,424,430 | 71,469,710 |

Both runs observed one pending generation. To reproduce, run
`go test -count=1 -run '^TestStreamingRestoreBudget$' -v ./store/internal/node`
with those Go settings and `HITCH_TEST_RESTORE_MIB_PER_SHARD` set to `8` or
`64`. These measurements use synthetic cuts, count logical file bytes rather
than allocated filesystem blocks and do not establish a production envelope.

For an end-to-end envelope check, `TestFormatOneCaptureQualification` runs
the capture tool's code against three sealed disposable Stores, loads the
cut, and restores and verifies all three live ranges. Set
`HITCH_TEST_CAPTURE_MIB_PER_SHARD` to `8` or `64`, use the same Go memory
settings, and supply disposable test certificates via `HITCH_NATIVE_PKI_DIR`
from `deploy/compose/pki.go`. The fixture checks a 96 MiB sampled heap budget
and at most one staging generation per Store. It logs free space and
process RSS separately; neither the fixture budgets nor those local
measurements prescribe production sizing.

A separate isolated Linux/arm64 fixture used the published v0.2.0 Store and
Gateway to take a 9,301-byte cut. All three live range digests matched (one
record each). A Direct SDK probe rejected a source revision, then applied a
write guarded by the fresh revision. After restarting without the cut, Direct
SDK and Gateway returned the exact values and revisions while no host ports
were exposed. A 32 MiB destination refused restore before creating Raft
journals or `INITIALIZED`. A capture missing the last range's quorum left no
new manifest and preserved the previous completed manifest unchanged.

[Startup and command settings](configuration.md) · [Local recovery drill](../deploy/compose/README.md#operations-and-recovery)

### Move from v0.4.0 to v0.5.0

Hitch `v0.5.0` replaces numeric `uint32` `keyspace_id` fields with `1..64`-byte
ASCII string `Keyspace` names (`pb@v0.6.0`, `sdk@v0.4.0`), advances Store
compatibility from format 4 to format 5, and advances cluster backup cuts from
format 1 (`hitch-logical-shard\x02`) to format 2 (`hitch-logical-shard\x03`).
**Neither a mixed-version rolling upgrade, reusing `v0.4.0` Store data
directories in place, nor restoring an untranslated format-1 cut onto `v0.5.0`
is supported.**

Migrate a `v0.4.0` cluster offline using `hitch-migrate-backup`:

1. Withdraw `sdk@v0.3.0` Direct SDK and `v0.4.0` Gateway ingress, restart all
   `v0.4.0` Stores on their existing directories with a shared
   `HITCH_STORE_BACKUP_CUT_ID`, wait for active topology changes, unresolved
   2PC intents and replication lag to drain to zero, then stop all `v0.4.0`
   Stores cleanly.
2. Run the `v0.4.0` Store's `/usr/local/bin/hitch-cluster-backup` against
   copies of the stopped `v0.4.0` directories (leaving the original stopped
   directories untouched) to produce a verified format-1 `manifest.json` and
   shard cut.
3. Run the `v0.5.0` Store image's `/usr/local/bin/hitch-migrate-backup` with no
   command-line arguments and environment variables configured per
   [`docs/configuration.md`](configuration.md#numeric-keyspace-backup-migrator):
   `HITCH_MIGRATE_SOURCE_DIR` (read-only format-1 cut), `HITCH_MIGRATE_DEST_DIR`
   (empty destination directory), `HITCH_MIGRATE_KEYSPACE_MAP` (comma-separated
   `<id>=<name>` entries covering every needed `uint32` Keyspace ID in visible
   records, settled primary decisions, and source shard boundaries, or
   `HITCH_MIGRATE_UNMAPPED_KEYSPACES=decimal` for canonical decimal ASCII
   names), and optional `HITCH_MIGRATE_SPLITS` (`<keyspace>:<even-hex-logical-key>`
   target boundaries; when unset, translated source boundaries above `0\x00`
   are sorted and deduplicated in bytewise physical order). The migrator
   verifies all format-1 digests first, stages translated records and rewritten
   primary decisions in bounded `16 MiB`/`16 MiB` `Tarp` storage, repartitions
   and verifies format-2 shard images and digests before publishing
   `manifest.json`, and leaves the format-1 source cut untouched.
4. On an isolated network blocking ordinary coordinator and client traffic,
   provision fresh `v0.5.0` Store directories and a new 32-hex-digit
   `HITCH_CLUSTER_INCARNATION`, mount the read-only format-2 cut via
   `HITCH_STORE_RESTORE_BACKUP_DIR` (omitting `HITCH_STORE_SPLITS` and
   `HITCH_STORE_BACKUP_CUT_ID`), and start the matching `v0.5.0` seed Stores
   (`HITCH_STORE_TRAFFIC_SPLIT_MODE=off` by default).
5. Run `v0.5.0` `/usr/local/bin/hitch-verify-restore` against the format-2 cut
   to confirm the derived incarnation, ordered physical shard map, and live
   quorum SHA-256 digests, execute an isolated coordinator read and
   revision-guarded write, and restart all `v0.5.0` Stores without
   `HITCH_STORE_RESTORE_BACKUP_DIR` mounted.
6. Reopen ingress with `v0.5.0` Gateways and `sdk@v0.4.0` (`pb@v0.6.0`)
   clients using string `Keyspace` names, discarding all `v0.4.0` revisions,
   `ReadView` tokens, and `Scan` continuations. Keep the `v0.4.0` directories
   and both cuts through verification; never revert to `v0.4.0` once `v0.5.0`
   has accepted writes.

The [published-artifact gate](release-qualification.md#published-artifact-gate)
exercises this exact `v0.4.0 -> v0.5.0` isolated migration with digest-pinned
GHCR images via `TestPublishedClusterMigrationCompose` (`"migration": {"tag": "v0.4.0"}`).

### Move from v0.3.0 to v0.4.0

Hitch `v0.4.0` advances peer, bootstrap and assignment formats to format 4,
enables shared `StoreJournal` (`raft-wal`) on new Stores, enables foreground-paced
terminal metadata retirement (`HITCH_STORE_RECLAIM_TRANSACTIONS=true`, MVCC
state v3), and updates the wire protocol to `pb@v0.5.0` (`sdk@v0.3.0`) for
windowed `TSO` and `attempt_id`-keyed `1PC`. **Neither a mixed-version rolling
upgrade nor reusing `v0.3.0` Store data directories in place is supported.**

Migrate a `v0.3.0` cluster using a quiesced format-1 backup cut:

1. Withdraw `sdk@v0.2.0` Direct SDK and `v0.3.0` Gateway ingress, restart all
   `v0.3.0` Stores on their existing directories with a shared
   `HITCH_STORE_BACKUP_CUT_ID`, wait for active topology changes, unresolved
   2PC intents and replication lag to drain to zero, then stop all `v0.3.0`
   Stores cleanly.
2. Run the `v0.3.0` Store's `/usr/local/bin/hitch-cluster-backup` against
   copies of the stopped `v0.3.0` directories (leaving the original stopped
   directories untouched) to produce a verified format-1 `manifest.json` and
   shard cut.
3. On an isolated network blocking ordinary coordinator and client traffic,
   provision fresh `v0.4.0` Store directories and a new 32-hex-digit
   `HITCH_CLUSTER_INCARNATION`, mount the read-only format-1 cut via
   `HITCH_STORE_RESTORE_BACKUP_DIR`, and start the matching `v0.4.0` seed
   Stores (`HITCH_STORE_TRAFFIC_SPLIT_MODE=off` by default).
4. Run `v0.4.0` `/usr/local/bin/hitch-verify-restore` to confirm the derived
   incarnation, ordered physical shard map, and live quorum SHA-256 digests,
   execute an isolated coordinator read and revision-guarded write, and restart
   all `v0.4.0` Stores without `HITCH_STORE_RESTORE_BACKUP_DIR` mounted.
5. Reopen ingress with `v0.4.0` Gateways and `sdk@v0.3.0` (`pb@v0.5.0`)
   clients, discarding all `v0.3.0` revisions, `ReadView` tokens, and `Scan`
   continuations. Keep the `v0.3.0` directories and format-1 cut through
   verification; never revert to `v0.3.0` once `v0.4.0` has accepted writes.

The [published-artifact gate](release-qualification.md#published-artifact-gate)
exercises this exact `v0.3.0 -> v0.4.0` isolated migration with digest-pinned
GHCR images via `TestPublishedClusterMigrationCompose` (`"migration": {"tag": "v0.3.0"}`).

### Move from v0.2.0 to the direct SDK architecture

The published v0.2.0 service images use Gateway coordination. Do not enable the
direct SDK against those Stores or mix old and new Catalog voters. Every new
Catalog voter must support timestamp-pair allocation. Start all new Stores and
Gateways at one matching revision, and give the SDK and Gateway coordinator
identities distinct from the Gateway's serving credential.

Use the v0.2.0 Store's `hitch-cluster-backup` to create the quiesced cut.
Close ingress, fence source writes, and let participant recovery and replication
settle before stopping the Stores. A rolled-back primary alone does not prove
that its participants are resolved. Keep the stopped source directories intact
and capture from copies if the backup tool needs write access to open the
journals.

Restore into fresh directories with a new incarnation input. Follow the
isolated live verification and guarded-write sequence above before reopening
ingress. Reconnect clients with matching credentials and discard source
revisions, read views and scan continuations. Keep the old source directories
and cut through verification. Do not resume the old cluster once the destination
has accepted writes not present on the source. A mixed-version rolling upgrade
is not qualified.

The [v0.3.0 release qualification](https://github.com/anaregdesign/hitch/releases/tag/v0.3.0)
verified this quiesced direction with published v0.2.0 and v0.3.0 service
images. The [published-artifact gate](release-qualification.md#published-artifact-gate)
tests the appropriate migration source with immutable release images. The
[qualification tiers](release-qualification.md#qualification-tiers) separate
that release gate from independent four-domain production capacity and
`execute` qualification. Neither a source-built rehearsal nor a v0.3.0
result qualifies a newer released artifact or a mixed-version rolling upgrade.
The v0.2.0-to-v0.3.0 result also does not qualify migration to the newer
streamed checkpoint format described above.

### Move a v0.1.0 cluster to layout-bound bootstrap

Use the original v0.1.0 Store binary to capture and verify a quiesced cut. Restore
it with the new binaries into fresh directories and choose a fresh incarnation
input. Keep the original directories available until the restored cluster has
passed read and write verification. The new Store refuses to open an initialized
bootstrap directory without its layout marker. Keep all seed binaries on the
same startup format through bootstrap and restore.

## Verification

- `Hitch.Topology.split_never_publishes_without_quorum_and_retains_seed_for_missing_voter` gates modeled Split publication on a quorum and preserves a seed for a missing voter.
- `Hitch.Topology.move_cannot_retire_before_caught_up_promotion_or_current_transfer` gates retirement on promotion, an eligible current leader, and an applied incoming no-op proof.
- `Hitch.Topology.recommend_mode_never_creates_topology` keeps recommendations from starting a modeled topology change.
- `Hitch.Operations.failed_catalog_probe_withdraws_readiness` withdraws Gateway readiness on a failed Catalog probe.
- `Hitch.Storage.maintenanceYieldsToForeground` blocks modeled physical sorting under foreground pressure.
- `Hitch.Operations.installed_rotation_is_atomic_for_new_work` installs one active credential set for new authenticated work.
- `Hitch.Operations.Backup.live_verification_checks_all_shards_routes_and_quorums` checks each modeled shard's routes and quorum during restore verification.
- `Hitch.Operations.Backup.restart_must_precede_opening_ingress` requires a normal restart before opening ingress in the modeled restore.
- `Hitch.Migration.published_cut_keeps_translated_payloads_and_repartitions_every_occurrence` preserves translated rows in the new backup cut.

Run the [Compose topology and recovery drills](../deploy/compose/README.md)
and [release qualification](release-qualification.md) for live RPCs, process
restarts, credential handshakes, filesystem and digest checks, and measured
capacity and recovery. Assess power, network, and storage failure domains on
the target deployment.
