# Hitch Lean specification

The models in this directory define and verify the operational contract of the
[Hitch Specification](../docs/specification.md) including the string Keyspace contract in Issue #88. Use the
pinned Lean toolchain in this directory and run:

```sh
cd formal
lake build
```

The build checks every model and audits its theorems for dependencies on axioms
outside Lean's standard foundations. Warnings, including unfinished proofs,
fail the build. The GitHub Actions job is named **Lean specification**.

## Requirements

| Specification section | Model and checks |
| --- | --- |
| First integration | [KV](Hitch/KV.lean) proves the absent-key and revision guards used by Flashlight. A failed condition has no effect. One successful Apply assigns the same revision to every put in its write set. |
| Direct Go SDK and optional Gateway | [KV](Hitch/KV.lean) models public authorization and a shared coordinator, with an unknown result after a lost Apply reply. [Operations](Hitch/Operations.lean) models authenticated ingress and admission across both paths. |
| RPC-first design | [KV](Hitch/KV.lean) defines the typed request, range, condition, revision, result and retry contracts. [Qualification](Hitch/Qualification.lean) specifies the Protobuf numbering rule. |
| Keyspaces | [KV](Hitch/KV.lean) proves the ASCII name grammar, the injectivity and order of the zero-delimited encoding, the minimum physical position, finite full-scan bounds, and namespace isolation for records, intents, receipts, and versioned tokens. [Storage](Hitch/Storage.lean) reuses that prefix and proves persistent record-key isolation. [Namespace](Hitch/Namespace.lean) proves that a physical split preserves namespace-scoped scans. |
| Operations | [KV](Hitch/KV.lean) checks one-prefix reads, batch order and cross-shard rejection, Scan continuation, read views, 1PC attempt receipts and timeout recovery, and the 2PC prewrite and visibility rules. |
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
| Cluster backup and restore | [Backup](Hitch/Operations/Backup.lean) verifies durable admission fences and drain, a durable majority for every group in the cut, verification before manifest publication, reconstruction and fresh incarnation, and the isolated live checks before ingress. |
| Numeric Keyspace backup migration | [Migration](Hitch/Migration.lean) checks the injective source-to-target name mapping, global byte ordering, repartition and verified publication. |
| Repository structure and dependencies | [Qualification](Hitch/Qualification.lean) checks the declared component dependency direction. |
| Development and releases | [Qualification](Hitch/Qualification.lean) models release coordinates, consecutive Protobuf numbering and persisted-format rejection. GitHub enforces the Lean check. Repository policy covers Issue tracking, naming and publication. |
| Local integration tests | The [deployment model](Hitch/Operations/Deployment.lean) defines the profiles. The [Compose fixtures](../deploy/compose/README.md) exercise mTLS, recovery and actual container builds. |
| Release qualification | [Qualification](Hitch/Qualification.lean) checks the required reports against the tested fixture and artifacts and verifies accounting of recorded outcomes. The [release qualification procedure](../docs/release-qualification.md) identifies the required runtime checks and links to supporting evidence. |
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
| Backup during a transaction and topology change, restart and restore | `Operations.Backup.maintenance_admissions_stay_closed_across_restarts_and_drain`, `Operations.Backup.seal_requires_all_pending_work_drained`, `Operations.Backup.verified_restore_recovers_exact_logical_rows_and_preserves_source`, `Operations.Backup.restored_cluster_rejects_all_source_artifacts`. |

## Assumptions and runtime evidence

The models use a trusted SDK coordinator, authenticated peer identities, quorum
log and read-barrier evidence, and Tarp's durable atomic-batch contract. They
abstract the external implementations of Raft, Tarp, Protobuf, mTLS and
cryptographic digests. Topology liveness depends on reachable quorums, valid
placement, and available resources. The backup model preserves the logical rows
of the verified immutable images. The runtime verifier screens image integrity and compares live state against that cut. The offline migration model verifies the data and boundary transformations given a verified source backup. The stopped-cluster drill supplies evidence for the actual legacy decoder, SHA-256 verification, and Tarp staging budgets.

Keyspace names isolate records and scope every KV request and token. An authorized
client can choose any valid ID. Per-client access control is an authorization
property at the application or credential boundary. Shards, capacity and
conservative read-view invalidation can be shared across Keyspaces.

The Lean check establishes properties of these models. Run the Go and
integration suites for implementation conformance, including actual wire and
persisted sizes. Production availability, recovery time, capacity, observed fault
histories, and workload-specific thresholds require release measurements under
the deployment conditions in the specification.
