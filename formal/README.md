# Hitch Lean specification

The models in this directory define and verify the operational contract
described in the [specification](../docs/specification.md) as well as forward
target designs under [`docs/design/`](../docs/design/v1-lifecycle-and-2pc-design.md).
The README and documentation pages link their contracts to individual theorems
in a `Verification` section.

## Verify a change

From a Git checkout, use the [pinned Lean toolchain](lean-toolchain) and run:

```sh
cd formal
lake build && lake env lean VerifyDocumentation.lean
sh verify-composition.sh
sh verify-differential.sh
```

The build checks every Hitch model and audits its axioms. The composition
command uses the Store's checksummed Go dependency to import the published
Tarp Lean model. It verifies whole-group recovery and suffix replay,
a shared execution witness and a conditional cost comparison in
[VerifyComposition.lean](VerifyComposition.lean). Use the Store Go toolchain
and a populated module cache or Go proxy access.

The second command reads
the current working copies of tracked documentation on every invocation,
including after an incremental build. It checks that each page has a reviewed
Git blob ID and checks every backticked `Hitch.` theorem reference in its
verification section, including later references on a bullet. A built-in
regression check rejects unknown names, definitions and duplicates in the
second position. All four commands run in the required **Lean specification**
GitHub Actions job.

### Differential checks

[Differential.lean](Differential.lean) evaluates the model over a deterministic
corpus. The runner sends those inputs and predictions to the local Go workspace.
The SDK checks names, empty ranges across split boundaries, continuation positions
and Apply error categories. Store checks names, bootstrap splits, retention
wakeups and backup frames. Catalog compares all distinct three-voter placements
over four Stores and replays Begin histories through retry, expiry and exhaustion.
The checks use fresh temporary files and uncached tests. A missing suite,
truncated corpus, unexpected error or disagreement fails the job.

For [private probes](../docs/design/health.md), `verify-health.sh` compares
60 Store and 120 Gateway HTTP cases. The command tests also compare eight
cases per role at the boundary between the process and its probe handler.
The Store model takes a published RPC listener as evidence of completed
local recovery. The Gateway model takes the authenticated Catalog result
as an input. Run the Compose suite to exercise actual mTLS connections.

These are bounded comparisons. The model assumes authenticated inputs and
decoded Protobuf fields. The SDK tests exercise actual prepared request sizes
and both transports. The Store tests cover durable intent replays, staggered
ACK windows and online backup recovery. Use the Compose suite for live RPCs.

### Update a document

1. Edit the page around the reader's task and update the affected Lean model
   when the documented contract changes. Use the [requirements map](#requirements)
   or the page's own `Verification` section to find the model.
2. In that section, list each relevant theorem in a bullet beginning with its
   full `Hitch.…` name in single backticks, followed by the property it proves. Keep the
   runtime checks for commands, integrations, or measured claims visible there.
3. Review the document, the theorem references, and any changes in proof
   scope. Compute its blob ID from the repository root using
   `git hash-object -- docs/specification.md`, substituting your path,
   and update [the documentation snapshot](documentation.json). Stage a new
   document before running both checks so Git includes it in the inventory.

The snapshot makes changes to prose, code examples, and links visible to
reviewers. The theorems establish the stated properties of the models.
The remaining implementation and operational checks are described below.

## Requirements

| Specification section | Model and checks |
| --- | --- |
| First integration | [KV](Hitch/KV.lean) proves the absent-key and revision guards used by Flashlight. A failed condition has no effect. One successful Apply assigns the same revision to every put in its write set. |
| Direct Go SDK and optional Gateway | [KV](Hitch/KV.lean) models public authorization and Direct coordination under each authenticated principal, with an unknown result after a lost Apply reply. [Operations](Hitch/Operations.lean) models authenticated ingress and admission across both paths. |
| RPC-first design | [KV](Hitch/KV.lean) defines the typed request, range, condition, revision, result and retry contracts. [Qualification](Hitch/Qualification.lean) specifies the Protobuf numbering rule. |
| Keyspaces | [KV](Hitch/KV.lean) proves the ASCII name grammar, the injectivity and order of the zero-delimited encoding, the minimum physical position, finite full-scan bounds, and namespace isolation for records, intents, receipts, and versioned tokens. [Storage](Hitch/Storage.lean) reuses that prefix and proves persistent record-key isolation. [Namespace](Hitch/Namespace.lean) proves that a physical split preserves namespace-scoped scans. |
| Operations | [KV](Hitch/KV.lean) checks one-prefix reads, batch order and cross-shard rejection at the individual Store. [Decisions](Hitch/Decisions.lean) covers public validation across shards, Scan continuation, read views, 1PC attempt receipts and timeout recovery, and the 2PC prewrite and visibility rules. |
| Storage and routing | [Topology](Hitch/Topology.lean) links byte order to the partition model, proves one-owner routing and stale-target rejection, and checks quorum and durability conditions for serving. [Storage](Hitch/Storage.lean) models durable application and physical sort admission. |
| Bootstrap, placement, and scale-out | [Topology](Hitch/Topology.lean) checks bootstrap identity, original-operation replay, fence and publication sequencing, delayed child bootstrap, voter promotion and removal. |
| Traffic-aware shard splitting | [Topology](Hitch/Topology.lean) checks bounded and classified leader samples, sustained separable work, Catalog admission, replay, terminal-record budgets, emergency stop, and automatic relocation guards. [Qualification](Hitch/Qualification.lean) checks the production evidence policy. |
| Timestamp ordering | [KV](Hitch/KV.lean) verifies fresh non-overflowing allocation above floors and participant bounds, read fences, and terminal decisions ordered independently of follower clocks. |
| Storage engine boundary | [Storage](Hitch/Storage.lean) verifies order-preserving record framing, seed bounds for all seven MVCC families, the 32,844-byte maximum encoded version key, budgeted admission, atomic application, replay after uncertainty, and monotone snapshot installation. |
| Minimum deployments and availability | [Deployment](Hitch/Operations/Deployment.lean) checks the deployment profiles, quorum behavior, authenticated discovery, and readiness transitions. [Topology](Hitch/Topology.lean) proves quorum intersection and that one voter failure preserves a durable copy of an acknowledged entry. |
| Startup configuration | [Deployment](Hitch/Operations/Deployment.lean) validates settings before effects and applies defaults only when unset. [KeyspaceConfig](Hitch/KeyspaceConfig.lean) checks string bootstrap split syntax and boundary validation. |
| Transport and identity | [Identity](Hitch/Operations/Identity.lean) checks role, Store ID, replica membership and the transaction coordinator binding. |
| Credential rotation | [Identity](Hitch/Operations/Identity.lean) verifies atomic validation and activation, idempotent active-generation replay, and handshake-generation stability. |
| Observability and performance | [Qualification](Hitch/Qualification.lean) bounds the modeled label space, requires matched fixtures for comparisons, and checks the shape of timing and recovery evidence. [Storage](Hitch/Storage.lean) verifies foreground priority over physical sorting. |
| Cluster backup and restore | [OnlineBackup](Hitch/Operations/OnlineBackup.lean) verifies pinned `backup_ts` leases, non-blocking `ReadFence` export, and cursor assembly across live splits and merges; [Backup](Hitch/Operations/Backup.lean) verifies manifest invariants, fresh incarnation derivation, and isolated live checks before ingress. |
| Repository structure and dependencies | [Qualification](Hitch/Qualification.lean) checks the declared component dependency direction. |
| [Producer progress](../docs/design/producer-sequence.md) (#147, #153) | [Lanes](Hitch/Lanes.lean) verifies physical receipts, delayed quorum proof and batch allocation. [Producer](Hitch/Producer.lean) verifies ordered append, fair delivery, bounded eviction, recovery and row ownership through Split and Merge. |
| Development and releases | [Qualification](Hitch/Qualification.lean) models release coordinates, consecutive Protobuf numbering and persisted-format rejection. GitHub enforces the Lean check. Repository policy covers Issue tracking, naming and publication. |
| Local integration tests | The [deployment model](Hitch/Operations/Deployment.lean) defines the profiles. The [Compose fixtures](../deploy/compose/README.md) exercise mTLS, recovery and actual container builds. |
| [Independent workload evidence](../docs/design/benchmark-verification.md) ([#122](https://github.com/anaregdesign/hitch/issues/122)) | [Benchmark](Hitch/Benchmark.lean) checks holdout retirement, transaction key selection, offered-load accounting and complete paired tail evidence. |
| Release qualification | [Qualification](Hitch/Qualification.lean) checks the required reports against the tested fixture and artifacts and verifies accounting of recorded outcomes. The [release qualification procedure](../docs/release-qualification.md) identifies the required runtime checks and links to supporting evidence. |
| v1 lifecycle, shard scale, and 2PC target design ([#99](https://github.com/anaregdesign/hitch/issues/99)) | [OnlineBackup](Hitch/Operations/OnlineBackup.lean) verifies pinned `backup_ts` leases, non-blocking `ReadFence` export, and cursor assembly across live splits and merges. [Upgrade](Hitch/Operations/Upgrade.lean) verifies local compatibility windows, unanimous-voter `active_protocol_version` activation, and mixed-quorum command/snapshot safety. [Storage](Hitch/Storage.lean), [Topology](Hitch/Topology.lean), and [Namespace](Hitch/Namespace.lean) verify `format = 12` multi-GiB chunked checkpoints with resume, `CreateSorted` ordered bulk ingest, node-shared `CachePool` budget/isolation and decoupled `MaxRecordBytes`, bidirectional `MergeShard` receipt/MVCC/scan preservation, and `4x` + cooldown hysteresis. [KV](Hitch/KV.lean) verifies `readSetGuard` cross-shard write-skew prevention, batched `AllocateTimestamp(count, min_after_ts)`, and Primary-pushed `BatchResolveLocks`. See the [target design specification](../docs/design/v1-lifecycle-and-2pc-design.md). |
| [Capacity and placement boundaries](../docs/specification.md#capacity-and-placement-boundaries) ([#113](https://github.com/anaregdesign/hitch/issues/113)) | [CapacityBoundaries](Hitch/CapacityBoundaries.lean) derives split speedup and relocation payback, recovery and compaction backlog, limits on size reversals, and quorum survival through learner promotion and retirement. |
| [Durable write path](../docs/specification.md#durable-write-path) ([#116](https://github.com/anaregdesign/hitch/issues/116)) | [DurableWrite](Hitch/DurableWrite.lean) verifies batch recovery, barrier counterexamples, three-voter critical paths and the cost of splitting batches. |
| [StoreWAL decision boundaries](../docs/specification.md#storewal-decision-boundaries) ([#110](https://github.com/anaregdesign/hitch/issues/110)) | [StoreWALBoundaries](Hitch/StoreWALBoundaries.lean) collects the scheduling, cost, quorum, durability and restart theorems. Cost models assume explicit arrivals and service times. Use matched measurements to evaluate a workload. |
| Shared `StoreWAL` stall mitigation ([#102](https://github.com/anaregdesign/hitch/issues/102)) | [StoreWALMitigation](Hitch/StoreWALMitigation.lean) models the [shared journal contract](../docs/specification.md#shared-raft-journal-and-recovery), including response barriers, deferred commit floors, ordered apply, membership replay, adaptive coalescing and stripe layout validation. See the [StoreWAL stall mitigation design](../docs/design/storewal-stall-mitigation.md). |
| v0.1 implementation checks | The fault-history mapping below links each scenario to its Lean checks and to the implementation boundary. |

## Fault histories

| Scenario | Lean checks |
| --- | --- |
| Delayed or repeated 1PC below a read fence | `KV.one_phase_stale_command_has_no_effect`, `KV.one_phase_duplicate_returns_exact_receipt`, `KV.ambiguous_apply_only_retries_after_durable_no_effect`. |
| Pending primary, then commit before secondary cleanup | `KV.pending_intent_read_does_not_skip_absent_key`, `KV.primary_commit_visible_before_secondary_cleanup`, `KV.committed_transaction_reads_as_atomic_write_set`. |
| Obsolete snapshot, remote commit, and quiet read view | `KV.stale_view_cannot_certify_timestamp`, `KV.unresolved_intent_prevents_certification`, `KV.read_fence_alone_preserves_guard`. |
| Delayed expiry across an election | `KV.expiry_uses_proposal_term_after_election`, `KV.phase_finishes_at_most_once`. |
| Lost or redirected Apply reply | `KV.remote_apply_lost_or_redirect_is_unknown`, `KV.ambiguous_apply_only_retries_after_durable_no_effect`. |
| Missed split bootstrap, parent compaction, child quorum loss | `Topology.split_never_publishes_without_quorum_and_retains_seed_for_missing_voter`, `Topology.missed_child_voter_recovers_without_child_leader`. |
| Repeated or stale InstallSnapshot | `Storage.lostSnapshotReplyIsSafe`, `Storage.snapshotCannotRewind`, `Storage.snapshotCannotReopenRetiredPeer`, `Storage.interruptedSnapshotRecovers`. |
| Large Apply, all-zero key, reopen and replay | `Storage.zeroKeyReachesVersionKeyBound`, `Storage.admittedFits`, `Storage.appliedBatchHasAllEffects`, `Storage.replayAfterUncertainApply`. Verify real encoded command, transport and Tarp charges against the running Store. |
| Isolated restore and fresh-incarnation fencing | `Operations.Backup.verified_restore_recovers_exact_logical_rows_and_preserves_source`, `Operations.Backup.restored_cluster_rejects_all_source_artifacts`, `Operations.Backup.live_verification_checks_all_shards_routes_and_quorums`, `Operations.Backup.restart_must_precede_opening_ingress`. |
| Online backup across concurrent `1PC`, `2PC`, `SplitShard`, and `MergeShard` ([#99](https://github.com/anaregdesign/hitch/issues/99)) | `Operations.OnlineBackup.crashed_backup_client_cannot_stall_mvcc_gc`, `Operations.OnlineBackup.resolved_preexisting_intents_yield_exact_cut_state`, `Operations.OnlineBackup.dynamic_split_merge_assembly_exact_ordered_rows`. |
| Rolling upgrade, `>2 GiB` chunked checkpoint resume, and `MergeShard` receipt lookup ([#99](https://github.com/anaregdesign/hitch/issues/99)) | `Operations.Upgrade.mixed_quorum_decodes_commands_and_snapshots_identically`, `Storage.chunkResumeMatchesUninterruptedTransfer`, `Topology.merge_irreversible_after_source_fence`, `Topology.merge_preserves_one_phase_and_primary_terminal_receipts`, `Topology.hysteresis_prevents_back_to_back_split_merge_oscillation`. |
| Node-shared `Tarp` `CachePool`, decoupled `MaxRecordBytes`, and `CreateSorted` bulk ingest ([#99](https://github.com/anaregdesign/hitch/issues/99)) | `Storage.singleRecordAdmissionDecoupledFromPoolBudget`, `Storage.dirtyPageNeverEntersSharedPool`, `Storage.cachePoolStaysWithinNodeBudget`, `Storage.closeDBReclaimsSharedPoolEntriesAndBudget`, `Storage.createSortedRejectsNonAscendingKeys`. |
| Cross-shard point-key write skew and Primary-pushed Secondary cleanup ([#99](https://github.com/anaregdesign/hitch/issues/99)) | `KV.read_set_prevents_cross_shard_write_skew`, `KV.single_step_commit_timestamp_satisfies_two_phase_bounds`, `KV.pushed_primary_resolution_matches_pull_and_preserves_immutability`. |

## Assumptions and runtime evidence

The models use a trusted SDK coordinator, authenticated peer identities, quorum
log and read-barrier evidence, and Tarp's durable atomic-batch contract. They
abstract the external implementations of Raft, Tarp, Protobuf, mTLS and
cryptographic digests. Topology liveness depends on reachable quorums, valid
placement, and available resources. The backup and restore models verify non-blocking online export at a pinned `backup_ts` and isolated restore into a fresh cluster incarnation. The runtime verifier screens image integrity and compares live quorum state against that cut before opening client ingress.

Keyspace names isolate records and scope every KV request and token. An authorized
client can choose any valid ID. Per-client access control is an authorization
property at the application or credential boundary. Shards, capacity and
conservative read-view invalidation can be shared across Keyspaces.

The Lean check establishes properties of these models. Run the Go and
integration suites for implementation conformance, including actual wire and
persisted sizes. Production availability, recovery time, capacity, observed fault
histories, and workload-specific thresholds require release measurements under
the deployment conditions in the specification.

## Verification

- `Hitch.Benchmark.pairedEvidence` checks that a missing repetition cannot disappear from a paired comparison.
- `Hitch.CapacityBoundaries.idle_service_cannot_be_saved` gives a counterexample to estimating final lag from totals alone.
- `Hitch.KV.one_phase_stale_command_has_no_effect` covers the read-fence interleaving used in the fault-history map.
- `Hitch.Qualification.qualificationRequiresMatchedEvidence` connects the modeled qualification decision to the required runs and artifact coordinates.
- `Hitch.Operations.Upgrade.mixed_quorum_decodes_commands_and_snapshots_identically` covers mixed-version rolling-upgrade command and snapshot gating in the target v1 design.
- `Hitch.Topology.merge_preserves_one_phase_and_primary_terminal_receipts` covers `1PC` and `2PC` Primary receipt preservation across `MergeShard`.
- `Hitch.Storage.cachePoolStaysWithinNodeBudget` covers the node-shared `Tarp` memory budget invariant across co-located shard databases.
- `Hitch.KV.read_set_prevents_cross_shard_write_skew` covers point-key cross-shard write-skew elimination via `readSetGuard`.
- `Hitch.StoreWALBoundaries.faster_finish_worse_mean` exhibits a workload where earlier completion and lower mean latency disagree.
- `Hitch.StoreWALBoundaries.flush_iff` identifies when the journal must persist observed progress.
- `Hitch.StoreWALMitigation.required_sync_never_deferred` covers `MustSync` durability preservation on the shared `StoreWAL` write path.

Run the proof and document checks above to verify this guide's references.
Use the Go and integration suites and the release qualification procedure
for the real implementation and operational evidence.
