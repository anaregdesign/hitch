# Hitch Documentation (`docs`)

This directory contains the architecture specification, application adopter contract, wire/RPC specification, operator runbooks, release qualification gates, and performance engineering reports for Hitch.

## Core guides & specifications

| Document | Audience | Contents |
| --- | --- | --- |
| [`adopting.md`](adopting.md) | Application developers & architects | Choosing Direct Go SDK (`hitch://coordinator/<id>`) vs Gateway (`hitch://client/<id>`), Keyspace namespace model, read/write consistency scopes, request size limits, receipt-based `ErrUnknownCommit` reconciliation, `RetryCAS`, and ordered queue patterns. |
| [`specification.md`](specification.md) | Contributors & systems engineers | Multi-Raft + `Tarp` storage design, Keyspace key encoding, 1PC and Percolator 2PC architecture, bootstrap/incarnation safety, online `SplitShard` / `MoveReplica`, and traffic-aware split design. |
| [`rpc-contract.md`](rpc-contract.md) | SDK, Gateway, and Store implementers | Exact behavioral contract behind [`pb/`](../pb/README.md): linearizable `ReadIndex` vs fenced timestamped reads, `ReadView` and `Scan` continuation tokens, 1PC/2PC invariants, mTLS role authorization, credential rotation digests, and typed error reasons. |
| [`configuration.md`](configuration.md) | Operators & platform engineers | Complete environment-variable reference and `v0.5.0` defaults for `hitch-store`, `hitch-cluster-backup`, `hitch-migrate-backup`, `hitch-verify-restore`, and `hitch-gateway`. |
| [`operations.md`](operations.md) | Cluster operators & SREs | Online `SplitShard` and `MoveReplica` runbooks, joint `1 / 1 / 1` Raft leadership balancing (`/operator/topology/balance-leaders`), traffic-split recommendations, Gateway `/readyz`, Prometheus metrics & MVCC/terminal history reclamation, live mTLS rotation, quiesced format-2 backup/restore, and `v0.4.0 -> v0.5.0` migration. |
| [`release-qualification.md`](release-qualification.md) | Maintainers & release engineers | Tier 1 (`main` causal & `-race` checks), Tier 2 (`qualify-tier2.sh` 5-gate safety/resilience suite), Tier 3 (4-domain multi-host HA & `execute` criteria), the hosted Linux `qualify-published-artifacts.yml` gate, and recorded `v0.5.0` / `v0.4.0` / `v0.3.0` / `v0.1.0` qualification evidence. |
| [`glossary.md`](glossary.md) | Everyone | Canonical terms for Hitch components, Raft groups, RPC services, transaction phases, read tokens, and storage artifacts. |

## Performance & capacity reports

| Document | Scope |
| --- | --- |
| [`workload-benchmark.md`](workload-benchmark.md) | Initial multi-profile workload measurements and bottleneck analysis across Direct SDK and Gateway paths. |
| [`capacity-regression.md`](capacity-regression.md) | Paced Direct vs Gateway capacity regression captures, topology-comparison methodology, and remaining multi-host Tier 3 scope. |
| [`performance-cycle-1.md`](performance-cycle-1.md) | Point-read fast path and asynchronous 2PC transaction recovery analysis. |
| [`performance-cycle-2.md`](performance-cycle-2.md) | 1PC timestamp reservation and Catalog allocation scaling. |
| [`performance-cycle-3.md`](performance-cycle-3.md) | Ordered `Scan` pagination and snapshot traversal improvements. |
| [`performance-cycle-4.md`](performance-cycle-4.md) | Store-to-Store Raft peer batching and transport queue dispatch. |
| [`performance-cycle-5.md`](performance-cycle-5.md) | Scoping read barriers to overlapping transaction locks (`ok_scoped`). |
| [`performance-cycle-6.md`](performance-cycle-6.md) | Grouped primary-shard prewrite and single-record tail-latency reductions. |

For executable benchmark harnesses (`baseline`, `capacity`, 30-profile `crud`, `crud-mixed`, and `crud-openloop`), see [`benchmarks/README.md`](../benchmarks/README.md).
