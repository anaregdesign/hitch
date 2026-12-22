# Hitch Documentation (`docs`)

Choose a guide by the work you are doing. The specification and RPC contract
define the behavior shared by the SDK, Gateway, and Store.

## Core guides & specifications

| Task | Start with | Contents |
| --- | --- | --- |
| #205, #206, #210 | [Online Topics](design/online-topics.md) and [retained history](design/retained-history.md) | Catalog cutover, lease fencing, Group discovery and byte accounting |
| Use Hitch in an application | [Adopting Hitch](adopting.md) | Choose Direct or Gateway when constructing the SDK client. Read the Keyspace, consistency, `ReadSet`, receipt reconciliation, `RetryCAS`, and queue contracts. |
| Deploy Hitch | [Deployment profiles](../deploy/README.md) and [configuration](configuration.md) | Select Compose or Kubernetes, set identities and endpoints, and choose configuration for the Store and Gateway. |
| Operate a cluster | [Operations](operations.md) | Split or merge shards, relocate voters, upgrade cluster protocol versions, balance leaders, interpret metrics, rotate credentials, back up online, and restore. |
| Implement or change behavior | [Specification](specification.md) and [RPC contract](rpc-contract.md) | Find architecture and invariants, then look up wire behavior, limits, scopes, and retries. |
| Review a performance change | [Optimization policy](specification.md#optimization-policy) and [independent workloads](../benchmarks/README.md#independent-workloads) | Evaluate shared work, tradeoffs and the cost of keeping an additional execution path. |
| Qualify a release | [Release qualification](release-qualification.md) | Follow the source, safety, independent-host, and published-artifact gates. |
| Look up a term | [Glossary](glossary.md) | Find the exact names used for placement, transactions, reads, and storage. |

## Architecture designs

Core guides above describe `v0.23.0` behavior (`pb@v0.17.0`, `sdk@v0.18.0`). Design documents under `docs/design/` record the architecture and Lean 4 invariants behind multi-pillar initiatives:

| Issue | Design specification | Scope |
| --- | --- | --- |
| [#99](https://github.com/anaregdesign/hitch/issues/99) | [v1 lifecycle, shard scale, shared Tarp memory, and zero-tradeoff 2PC design](design/v1-lifecycle-and-2pc-design.md) | Online non-quiesced cluster backup at pinned `backup_ts`, rolling upgrades via `active_protocol_version`, chunked checkpoints with `MergeShard` and hysteresis, node-shared `tarp.CachePool`, and `sdk.ReadSet` / batched timestamps / Primary-pushed `ResolveLocks`. |
| [#102](https://github.com/anaregdesign/hitch/issues/102) | [Bounding shared StoreWAL sync stalls on the durable Raft write path](design/storewal-stall-mitigation.md) | Bounded `StoreWAL` and Raft phase Prometheus telemetry, direct post-quorum `applyCh` dispatch, `Commit`-only `HardState` deferral with crash/reopen reconciliation, and sync-adaptive streaming-group `StoreJournal` coalescing. |
| [#195](https://github.com/anaregdesign/hitch/issues/195) | [Graceful Group handoff](design/assignment-release.md) | Conditional release, opening epoch checks and waiting for an applied change or lease expiry. |
| [#199](https://github.com/anaregdesign/hitch/issues/199) | [SubscribeMany](design/subscribe-many.md) | One logical stream across assignments with bounded flow credit, independent ACKs and fair scheduling. |

## Benchmarks

See the [benchmark harness and reporting workflow](../benchmarks/README.md)
and the [historical results index](https://github.com/anaregdesign/hitch/issues/95).

## Verification

The [Lean guide](../formal/README.md) explains how to change a contract,
review its proof references, and run both checks. Each guide points to the
theorems and runtime checks relevant to that page.

- `Hitch.KV.namespace_isolation` covers the Keyspace contract shared by the adopter guide and RPC reference.
- `Hitch.Qualification.qualificationRequiresMatchedEvidence` covers the relationship between qualification criteria and recorded evidence.
- `Hitch.Operations.OnlineBackup.dynamic_split_merge_assembly_exact_ordered_rows` covers the proposed online backup cut assembly linked under `docs/design/`.
- `Hitch.StoreWALMitigation.direct_apply_preserves_durable_bound_and_fifo_order` covers the shared `StoreWAL` stall mitigation design linked under `docs/design/`.

Use the runtime instructions in each guide to verify the implementation,
deployment configuration, and measured outcomes.
