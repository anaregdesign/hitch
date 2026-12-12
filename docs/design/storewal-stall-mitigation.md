# Bounding Shared StoreWAL Sync Stalls on the Durable Raft Write Path

> **Status: Verified prototype & Lean 4 proofs on branch (`Hitch v0.6.0` / `Tarp v0.22.0`, [Issue #102](https://github.com/anaregdesign/hitch/issues/102)).**
> Decomposes `StoreJournal` (`StoreWAL`) and Raft proposal persistence telemetry
> with strictly bounded Prometheus label cardinality, formalizes durability,
> crash/reopen reconciliation, post-quorum apply decoupling, and sync-adaptive
> streaming-group coalescing in [`formal/Hitch/StoreWALMitigation.lean`](../../formal/Hitch/StoreWALMitigation.lean)
> (`16` machine-checked theorems, `0` `sorry`, `0` custom axioms), and validates
> the resulting implementation in order-balanced (`A1 -> B -> A2`) persistent-volume
> multi-shard runs (`independent_physical_hosts = false`).

| Pillar | Scope | Audited Lean model |
| --- | --- | --- |
| [1. Bounded Prometheus telemetry](#1-bounded-prometheus-telemetry--v060-root-cause-diagnosis) | Decomposes `StoreWAL` `queue` vs `coalesce` vs `sync` wait, batch flush triggers, `Commit`-only vs `MustSync` journal writes, and Raft `quorum` vs `post_quorum_persist` vs `apply_sync` phases | [`Hitch.Qualification`](../../formal/Hitch/Qualification.lean) |
| [2. Post-quorum direct `applyCh` dispatch](#2-direct-post-quorum-applych-dispatch-under-asyncstoragewrites) | Dispatches committed entries directly to `applyCh` when `lastApplyIndex <= durableLastIndex` and `pendingAppendApplies == 0`, eliminating `8.22ms` (`44.6%`) post-quorum `appendLoop` stall | [`Hitch.StoreWALMitigation`](../../formal/Hitch/StoreWALMitigation.lean) |
| [3. `Commit`-only `HardState` deferral & crash reconciliation](#3-commit-only-hardstate-deferral-piggybacking--crash-recovery) | Stages `Commit`-only `HardState` updates (`Term`/`Vote` unchanged) in memory, folds `pendingCommit` + `observedApplied` into real writes, and reconciles `effectiveCommit = max(hard.Commit, recovered)` on reopen | [`Hitch.StoreWALMitigation`](../../formal/Hitch/StoreWALMitigation.lean) |
| [4. Streaming-group sync-adaptive `StoreJournal` coalescing](#4-streaming-group-sync-adaptive-coalescing-read-barrier-urgency-isolation--k-striping) | Replaces unreachable `target = 24` (`3ms` timer) with per-slot streaming active-group detection (`window = clamp(emaSync, 250µs, 2.5ms)`), isolates committed read barriers (`readsNeedAppend`), makes background WAL compaction `batchable`, and bounds optional `1..8` striping | [`Hitch.StoreWALMitigation`](../../formal/Hitch/StoreWALMitigation.lean) |

---

## 1. Bounded Prometheus Telemetry & `v0.6.0` Root-Cause Diagnosis

### Telemetry Gap in `v0.6.0`

In `v0.6.0` (`0a811c6`), two distinct persistence layers were conflated in Prometheus:

1. `hitch_store_tarp_commit_duration_seconds{group="store",database="journal"}` measured only inside `tarp.DB.Apply(&batch)` (`fdatasync`), whereas `hitch_store_raft_ready_persist_duration_seconds` wrapped `saveAppendBatch`/`saveReady`, summing `StoreJournal` admission queue wait + coalescing sleep + `tarp.DB.Apply` into one undifferentiated histogram.
2. `hitch_store_raft_proposal_duration_seconds{phase="commit"}` stamped `durable = time.Now()` inside `appendLoop()` *after* post-quorum `saveAppendBatch` completed because `processReadyWithRestore` bundled `apply: item` (`LocalApplyThread`) inside `appendTask{msg: appendMsg, apply: item}`.

### Bounded Prometheus Series Added

All new series use strictly bounded constant label spaces (no shard IDs, replica IDs, or Raft indices):

- `hitch_store_wal_requests_total{urgency="batchable"|"urgent"}`: `StoreJournal` request admissions.
- `hitch_store_wal_batches_total{trigger="immediate"|"target"|"timer"|"urgent"}`: `StoreJournal` batch flushes by wake reason.
- `hitch_store_wal_request_duration_seconds{phase="queue"|"coalesce"|"sync"}`: per-request residence in channel/writer admission (`queue`), group-commit coalescing wait (`coalesce`), and `tarp.DB.Apply` (`sync`).
- `hitch_store_wal_sync_duration_seconds` and `hitch_store_wal_batch_requests`: per-batch `tarp.DB.Apply` duration and batch size.
- `hitch_store_raft_journal_writes_total{group="catalog"|"data",kind="entries"|"hard_state_must_sync"|"hard_state_commit_only"|"applied"|"conf_state"|"snapshot"|"compact",mode="synced"|"deferred"}`: replica journal write accounting.
- `hitch_store_raft_proposal_duration_seconds{group="catalog"|"data",phase=...}`: preserves `queue`, `commit` (`quorum + post_quorum_persist`), and `apply` while adding `quorum` (proposal admission until `LocalApplyThread` commit ready), `post_quorum_persist` (post-quorum `appendLoop` delay before `applyCh` enqueue), and `apply_sync` (durable `MVCC`/`Catalog` state `tarp.DB` commit inside `apply`).

### Quantitative Root-Cause Breakdown on `v0.6.0`

Scraping a 3-Store, 2-Gateway persistent-volume Compose cluster (`Catalog` + `3` data shards = `4` Raft groups per Store, balanced fixed leaders via `/operator/topology/balance-leaders`, `independent_physical_hosts = false`) across `9` closed-loop and open-loop profiles exposed four quantitative bottlenecks:

| Bottleneck | `v0.6.0` Native (`0s`) | `v0.6.0` Slow-WAL (`2ms`) | Mechanism |
| --- | --- | --- | --- |
| **1. Post-quorum `applyCh` coupled to `appendLoop`** | `data:post_quorum_persist` mean **`8.220 ms`** (`p95: 22.155 ms`, sum **`346.96 s`**, **`44.6%`** of `18.446 ms` `data:commit`) | `data:post_quorum_persist` mean **`8.915 ms`** (`p95: 22.918 ms`, **`44.2%`** of `20.159 ms` `data:commit`) | Committed `LocalApplyThread` entries (`Index <= durableLastIndex`) waited behind concurrent `appendMsg` `StoreJournal` syncs before reaching `applyCh`. |
| **2. Pigeonhole coalescing defect (`target = 24 > G = 4`)** | `wal_batches{trigger="target"} = 0 / 33,499` (`0%`); `timer = 12,952`, `immediate = 11,546`, `urgent = 9,001`; `coalesce` sum **`71.94 s`** (mean `1.523 ms`, `p95: 4.736 ms`); `queue` sum **`37.09 s`** (`p95: 3.916 ms`) | `target = 0 / 30,221` (`0%`); `coalesce` sum **`67.33 s`** (mean `1.561 ms`, `p95: 4.741 ms`); `queue` sum **`36.63 s`** (`p95: 3.981 ms`) | Each `Replica.appendLoop` submits synchronously (`<= 1` request in flight per group), so `4` groups can never reach `storeJournalMaxCoalesce = 24`; every batchable cycle slept the full `3 ms` timer unless aborted by an urgent request. |
| **3. Standalone `Commit`-only `HardState` syncs** | `5,365` synced (`5,347` data + `18` catalog) = **`11.4%`** of all `47,249` `StoreWAL` requests | `4,781` synced = **`11.1%`** of all `43,119` `StoreWAL` requests | `saveAppendBatch` forced synchronous `StoreWAL` `fdatasync`s when only `HardState.Commit` advanced (`Term` and `Vote` unchanged, zero entries) and follower `appendLoop` slept `15 ms` before flushing them. |
| **4. Spurious urgent wakeups from committed reads & background compaction** | `9,001` `urgent` WAL batches (`put-1` marked single-in-flight writes non-batchable; read barriers and background `compact` called `wakeUrgent()`) | `8,172` `urgent` WAL batches | `readsNeedApply > 0` woke `appendLoop`/`StoreJournal` urgently even when committed entries had already bypassed `appendLoop`, and background `journal.compact` submitted log truncations with `batchable = false`. |

---

## 2. Direct Post-Quorum `applyCh` Dispatch under `AsyncStorageWrites`

With `AsyncStorageWrites: true` in `go.etcd.io/raft/v3`, `raftLog.maxAppliableIndex(false)` bounds `LocalApplyThread` messages by `min(committed, unstableOffset - 1)`, where `unstableOffset` advances only after `MsgStorageAppendResp` confirms local `StoreWAL` persistence (`durableLastIndex`).

In `processReadyWithRestore` (`store/internal/consensus/replica.go`):

- Each `journal` maintains an atomic `durableLastIndex` updated after every durable entry append, snapshot install, or reopen.
- `Replica` tracks `pendingAppendApplies` (the count of committed `applyItem` batches currently queued on `appendCh`).
- Whenever `pendingAppendApplies == 0 && lastApplyIndex <= j.lastDurableIndex()`, `processReadyWithRestore` stamps `durable = time.Now()` and calls `sendApply(item)` directly onto `applyCh`, while `appendMsg` (if any, such as new uncommitted entries or `HardState`) proceeds independently on `appendCh`.
- If an earlier fallback batch is still queued on `appendCh` (`pendingAppendApplies > 0`) or `lastApplyIndex > durableLastIndex`, `item` stays attached to `appendTask` until `appendCh` drains, preserving strict FIFO log order across `appendCh ++ applyCh`.

---

## 3. `Commit`-Only `HardState` Deferral, Piggybacking & Crash Recovery

### Raft `MustSync` Boundary

Raft Election Safety and Log Matching require synchronous `fdatasync` before acknowledging peers or clients whenever `Term` or `Vote` changes (`etcd/raft` `MustSync`), entries are appended, membership (`ConfState`) changes, or a snapshot is installed. Advancing `HardState.Commit` alone (`Term` and `Vote` unchanged, zero entries/snapshots/conf changes) records only quorum progress of entries already durably synced in `StoreWAL`.

### Runtime Staging & Atomic Metadata Folding

When `cfg.RecoverApplied != nil` (`MVCC` and `Catalog` state engines, which persist their own durable `applied_index` atomically inside every state `tarp.DB` batch):

1. `saveAppendBatch` checks `canDeferCommitOnly`: zero entries, `Term == state.Hard.Term`, `Vote == state.Hard.Vote`, and `state.Hard.Commit <= hard.Commit <= state.Last`. When satisfied, it stages `pendingCommit = max(pendingCommit, hard.Commit)` in memory (`mode="deferred"`), skips `StoreWAL` `fdatasync` (and skips the `15 ms` follower commit-only sleep), and immediately emits `MsgStorageAppendResp` to `etcd/raft`.
2. Every subsequent real `StoreWAL` write (`Entries`, `Term`/`Vote` `HardState`, `ConfChange`, `Compact`, `saveApplied`, or clean shutdown `flushApplied`) calls `foldMetadata`, atomically folding both `pendingCommit` and `observedApplied` into `diskState` while enforcing `snapshotIndex <= applied <= hard.Commit <= lastIndex`.

### Crash / Reopen Reconciliation

If an unclean crash (`SIGKILL` / power loss) occurs after the state `tarp.DB` durably commits `recovered` (`<= pendingCommit <= lastIndex`) before `pendingCommit` is piggybacked to `StoreWAL`, reopening sees `disk.hard.Commit < recovered <= disk.lastIndex`:

1. `openJournal` keeps its strict on-disk invariant check (`base <= hard.Commit`, `applied <= hard.Commit`, `hard.Commit <= last`).
2. `Replica.Open` calls `cfg.RecoverApplied()`:
   - If `recovered > disk.lastIndex`, reopen **fails closed** (detecting state-ahead-of-WAL corruption).
   - If `disk.snapshotIndex <= disk.applied` and `recovered < disk.applied` (or `< disk.snapshotIndex`), reopen **fails closed** (detecting state regression).
   - Otherwise, `reconcileRecoveredCommit` advances in-memory `HardState.Commit := max(disk.hard.Commit, recovered)` and `applied := max(disk.applied, recovered)` before constructing `raft.NewRawNode`, so `etcd/raft` resumes cleanly from `applied` and the state machine's `entry.Index > recovered` guard guarantees exact-once state mutation across `[1 .. k + m]`.

---

## 4. Streaming-Group Sync-Adaptive Coalescing, Read-Barrier Urgency Isolation & `K`-Striping

### Iterative Prometheus Refinement (`cand-s1` -> `cand-v2` -> `cand-v3` -> `cand-final`)

Three empirical Prometheus iterations on persistent Compose volumes refined the `StoreJournal` scheduler:

1. **Iteration 1 (`cand-s1`, static `250 µs` window / `10 ms` horizon)**: Eliminated `post_quorum_persist` (`8.22 ms -> 0.00 ms`), raising `scaleout-write-1pc` goodput `+43.9%`. However, Prometheus showed that a static `250 µs` window was shorter than multi-shard arrival spacing (`~1.1 ms`) on a `~2.8 ms` persistent `fdatasync` disk, dropping `openloop-1pc-nearknee` mean batch size from `1.98 -> 1.02` (`2.08x` `fdatasync` IOPS) while `10 ms` overlapped sequential `6.3 ms` `put-1` ops (`1,362` timer sleeps) and read barriers woke `StoreJournal` urgently (`344` urgent batches).
2. **Iteration 2 (`cand-v2`, `readsNeedAppend` + `4.5 ms` horizon + `emaSync` window)**: Isolating committed read barriers (`readsNeedAppend`: `waitingFirstReads > 0 || (readsNeedApply > 0 && pendingAppendApplies > 0)`) cut `urgent` WAL batches `-99.3%` (`9,001 -> 65`). Prometheus revealed that a `4.5 ms` horizon still missed per-shard inter-arrival spacing (`3.4–10 ms`) in `120–880 ops/s` open-loop runs.
3. **Iteration 3 & Final (`cand-v3` -> `cand-final`, per-slot streaming gap + `batchable` background compaction)**:
   - Each group slot (`1..64`) records `slotActiveAt[slot]` and inter-batch gap `slotGapNs[slot]`.
   - `StoreJournal` maintains an exponential moving average `emaSyncNs` of `tarp.DB.Apply` sync duration, computing `window = clamp(emaSync, 250µs, 2.5ms)` and `streamGap = clamp(6 * emaSync, 4ms, 15ms)`.
   - A slot counts toward `activeGroups` iff `now - lastAt <= 25ms` and `0 < slotGapNs <= streamGap`, setting `target = min(24, max(1, activeGroups))`. Sequential `put-1` (`~19 ms`/shard `> 15 ms`) sees `target = 1` (`0 µs` coalesce wait), whereas `100–3,000 ops/s` multi-shard writes (`1.1–10 ms`/shard `<= 15 ms`) see `target = 3` across the `3` active data shards while ignoring idle `Catalog` (`target = 20,221` immediate full-group flushes).
   - Background checkpoint WAL truncation (`journal.compact`) submits with `batchable = true` so checkpoint log cleanup participates in group commit rather than aborting foreground coalescing via `wakeUrgent()` (snapshot installation retains `batchable = false`).

### Empirical `K = 1` vs `K = 2` Striping Evaluation on Persistent Storage

`OpenStoreJournalStriped` (`HITCH_STORE_JOURNAL_STRIPES`, `1..8`, default `1`) deterministically routes groups via FNV-1a `hash % K` across `K` stripes (`raft-wal` for `K=1`; `raft-wal/stripe-XX` for `K>1`) sharing the node-wide `256 MiB` `tarp.CachePool`, with `InspectCut` discovering both single-DB and striped layouts.

Prometheus comparison on a single persistent filesystem (`cand-v3-s1` `K=1` vs `cand-v3-s2` `K=2`, `independent_physical_hosts = false`) demonstrated why `K = 1` must remain the default on single-filesystem deployments:

- Splitting `4` groups across `K = 2` stripes reduced per-stripe batch size (`1.575 -> 1.228`) and issued concurrent `fdatasync`s onto the same filesystem journal, causing `wal_request_duration_seconds{phase="sync"}` mean to jump **`3.16x`** (`2.973 ms -> 9.387 ms`, `p95: 7.268 ms -> 38.809 ms`), `queue` mean to jump **`7.42x`** (`0.571 ms -> 4.237 ms`), `scaleout-write-1pc` goodput to drop `2,575.8 -> 1,262.4 ops/s`, and `>1s` Gateway stalls to rise from `0 -> 10`.

---

## 5. Production Operational Trade-Off Evaluation

| Design Decision | What Is Traded Off | Operational Hazard Assessment | Decision |
| --- | --- | --- | --- |
| **Defer `Commit`-only `HardState` & `Applied` `StoreWAL` syncs** | After an unclean `SIGKILL`, `StoreWAL` `HardState.Commit` may lag behind `MVCC`/`Catalog` `recovered` (`<= lastIndex`) until reopen reconciliation runs. | **Zero production hazard.** `Term`, `Vote`, `Entries`, `ConfState`, and `Snapshot` still `fdatasync` synchronously (`0` Election/Log Matching risk). On reopen, `Replica.Open` deterministically reconciles `max(hard.Commit, recovered)` in `O(1)` metadata time and `entry.Index > recovered` prevents duplicate mutation. Eliminates `100%` (`5,365 -> 0`) of standalone `Commit`-only `fdatasync`s. | **Adopted.** |
| **Direct post-quorum `applyCh` dispatch** | Requires tracking `durableLastIndex` and `pendingAppendApplies` to guard FIFO ordering when a follower applies an entry before `MsgStorageAppendResp`. | **Zero production hazard.** Two atomic/mutex-guarded integers (`O(1)` memory, zero extra goroutines or FDs); fallback cleanly routes unpersisted entries through `appendCh`. Eliminates `8.22 ms` (`44.6%`) of leader commit latency. | **Adopted.** |
| **Sync-adaptive streaming-group coalescing (`K = 1` default)** | Multi-shard streaming batches wait up to `clamp(emaSync, 250µs, 2.5ms)` when fewer than `activeGroups` shards have arrived. | **Zero production hazard.** Bounded `<= 2.5 ms` ceiling (tighter than `v0.6.0`'s static `3.0 ms`), `0 µs` wait when `activeGroups <= 1` (`put-1`) or when all active shards arrive (`target = 20,221`), cutting `coalesce` time `-45.6%` and `syncs/proposal` `-34.0%`. | **Adopted.** |
| **`K > 1` `StoreJournal` striping on a single filesystem** | Multiplies concurrent `fdatasync` streams and reduces cross-shard batching (`3.16x` slower `sync`, `10` `>1s` stalls on single disk). | **High tail-latency hazard on single-disk deployments.** Kept opt-in (`HITCH_STORE_JOURNAL_STRIPES=1` default, capped at `8` sharing `tarp.CachePool`) for multi-NVMe/dedicated-device layouts only. | **Default `1` (opt-in `1..8`).** |
| **Skipping/delaying `Entries` or `Term`/`Vote` `fdatasync`, `tmpfs` WAL, or unbounded queues** | Violates Raft durability/safety or risks OOM/data loss on power failure. | **Unacceptable data-loss / split-brain / OOM hazard.** | **Rejected.** |

---

## 6. Order-Balanced Empirical Validation (`A1 -> B -> A2`)

All runs used persistent Docker volumes (`3` Stores, `2` Gateways, `Catalog` + `3` data shards, fixed balanced leaders `1/1/1` data shard leaders via `HITCH_WORKLOAD_BALANCE_LEADERS=true`, `leaders_unchanged_during_run = true`, `promtool` validated, `independent_physical_hosts = false`). `A1` is `v0.6.0` with bounded telemetry, `B` is the verified candidate (`stripes=1`), and `A2` is unmodified `v0.6.0` (`0a811c6`) executed immediately after `B` (`B -> A` counterbalance).

### Whole-Run Prometheus Persistence & Cross-Group HoL Summary

| Metric | Native `A1` (`v0.6.0`) | Native `B` (Candidate) | Native `A2` (`v0.6.0`) | `2ms` `A1` (`v0.6.0`) | `2ms` `B` (Candidate) | `2ms` `A2` (`v0.6.0`) |
| --- | --- | --- | --- | --- | --- | --- |
| Data Raft proposals completed | `42,212` | **`56,828` (`+34.6%` vs `A1`)** | `37,786` | `40,080` | **`54,308` (`+35.5%` vs `A1`)** | `40,529` |
| Total `StoreWAL` `fdatasync` batches | `33,499` | **`29,757` (`-11.2%`)** | `30,796` | `30,221` | **`26,878` (`-11.1%`)** | `30,226` |
| `StoreWAL` syncs per proposal | `0.794` | **`0.524` (`-34.0%`)** | `0.815` | `0.754` | **`0.495` (`-34.4%`)** | `0.746` |
| `StoreWAL` `target` / `urgent` batches | `0` / `9,001` | **`20,221` / `70`** | — | `0` / `8,172` | **`18,941` / `73`** | — |
| `StoreWAL` `queue` mean / `p95` (`ms`) | `0.785` / `3.916` | **`0.447` / `2.822`** | — | `0.850` / `3.981` | **`0.485` / `2.958`** | — |
| `StoreWAL` `coalesce` mean / `p95` (`ms`) | `1.523` / `4.736` | **`0.838` / `2.923`** | — | `1.561` / `4.741` | **`0.867` / `3.271`** | — |
| `StoreWAL` `sync` mean / `p95` (`ms`) | `2.790` / `4.957` | **`2.793` / `6.095`** | — | `3.231` / `5.135` | **`3.229` / `6.616`** | — |
| `Commit`-only `HardState` synced / deferred | `5,365` / `0` | **`0` / `18,452`** | — | `4,781` / `0` | **`0` / `17,841`** | — |
| `data:quorum` mean / `p95` (`ms`) | `10.226` / `23.620` | **`9.961` / `23.573`** | — | `11.245` / `24.193` | **`10.790` / `23.863`** | — |
| `data:post_quorum_persist` mean (`ms`) | `8.220` | **`0.000`** | — | `8.915` | **`0.000`** | — |
| `data:commit` mean / `p95` (`ms`) | `18.446` / `34.149` | **`9.961` / `23.573`** | `21.280` / `46.250` | `20.159` / `41.660` | **`10.790` / `23.863`** | `20.250` / `41.420` |
| `catalog:commit` mean / `p95` (`ms`) (HoL) | `7.117` / `20.500` | **`4.700` / `9.500`** | `7.580` / `9.650` | `9.180` / `22.750` | **`6.380` / `9.560`** | `9.320` / `20.500` |
| Gateway RPCs **`> 1s` stalls** | `4` / `45,509` | **`0` / `72,220`** | `10` / `40,864` | `2` / `44,668` | **`0` / `68,664`** | `5` / `44,430` |

### Client Goodput & Tail Latency (`A = mean(A1, A2)` vs `B`, `independent_physical_hosts = false`)

| Profile (Mode) | Native `A1`/`A2` -> `B` Goodput (`ops/s`) | Native `p50` `A -> B` (`ms`) | Native `p95` `A -> B` (`ms`) | Native `p99` `A -> B` (`ms`) | `2ms` `A1`/`A2` -> `B` Goodput (`ops/s`) | `2ms` `p50` `A -> B` (`ms`) | `2ms` `p95` `A -> B` (`ms`) | `2ms` `p99` `A -> B` (`ms`) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `put-1` (closed, 1w) | `136.2`/`138.4` -> **`155.9` (`+13.5%`)** | `7.2 -> 6.1` | `10.2 -> 9.2` | `13.1 -> 10.8` | `85.2`/`94.1` -> **`117.0` (`+30.5%`)** | `11.2 -> 8.3` | `18.2 -> 12.0` | `25.5 -> 13.9` |
| `scaleout-write-1pc` (closed, 64w) | `1901.3`/`1285.8` -> **`2812.2` (`+76.5%`)** | `37.5 -> 21.5` | `70.5 -> 33.1` | `126.2 -> 53.5` | `1708.6`/`1747.6` -> **`2660.3` (`+53.9%`)** | `32.6 -> 22.5` | `57.9 -> 35.8` | `139.7 -> 63.6` |
| `scaleout-mixed-80r-20w` (closed, 64w) | `3159.4`/`2932.4` -> **`6404.2` (`+110.3%`)** | `16.3 -> 5.8` | `53.7 -> 34.8` | `66.0 -> 51.7` | `3143.9`/`3186.5` -> **`6217.6` (`+96.4%`)** | `15.4 -> 6.2` | `52.4 -> 36.5` | `67.2 -> 50.8` |
| `mixed-index-overlap` (closed, 16w) | `389.6`/`387.6` -> **`477.0` (`+22.7%`)** | `23.6 -> 15.4` | `118.9 -> 107.4` | `317.5 -> 272.5` | `378.9`/`356.6` -> **`481.6` (`+31.0%`)** | `24.5 -> 16.9` | `132.9 -> 114.7` | `300.9 -> 231.6` |
| `write-heavy-skew` (closed, 16w) | `294.4`/`267.6` -> **`424.1` (`+50.9%`)** | `26.4 -> 15.7` | `187.1 -> 137.7` | `454.3 -> 328.4` | `275.8`/`264.5` -> **`374.0` (`+38.4%`)** | `27.6 -> 18.2` | `210.9 -> 154.0` | `449.9 -> 369.0` |
| `openloop-1pc-subknee` (`300/s`) | `298.9`/`298.3` -> **`293.6`** | `26.9 -> 14.9` | `67.1 -> 22.9` | `131.4 -> 68.5` | `298.6`/`298.9` -> **`299.4`** | `28.6 -> 18.1` | `37.3 -> 33.1` | `68.9 -> 59.0` |
| `openloop-1pc-nearknee` (`950/s`) | `876.8`/`861.7` -> **`888.0` (`+2.2%`)** | `29.5 -> 15.9` | `39.1 -> 27.1` | `87.7 -> 65.7` | `848.3`/`868.0` -> **`879.0` (`+2.4%`)** | `29.9 -> 16.7` | `39.6 -> 25.0` | `164.3 -> 59.2` |
| `openloop-2pc-subknee` (`120/s`) | `119.2`/`119.2` -> **`119.4`** | `55.8 -> 33.5` | `80.7 -> 42.4` | `113.7 -> 52.2` | `119.0`/`118.8` -> **`119.4`** | `58.3 -> 38.9` | `89.5 -> 52.0` | `124.0 -> 76.1` |
| `openloop-2pc-nearknee` (`380/s`) | `376.6`/`376.8` -> **`377.7`** | `60.3 -> 32.7` | `96.0 -> 48.1` | `142.3 -> 88.9` | `376.9`/`375.0` -> **`377.1`** | `63.6 -> 36.8` | `98.1 -> 65.2` | `133.8 -> 98.4` |

---

## 7. Implementation & Verification Procedure

1. **Formal specification (`formal/Hitch/StoreWALMitigation.lean`, `formal/Verify.lean`)**:
   - Define `AppendBatch`, `JournalDiskState`, `JournalRuntime`, `canDeferCommitOnly`, `foldJournalWrite`, `canDirectApply`, `reopenReconcile`, `coalesceTarget`, `adaptiveCoalesceWindow`, `isStreamingSlot`, `readsNeedAppend`, and `stripeIndex`, and verify `cd formal && lake build && lake env lean VerifyDocumentation.lean` (`0` `sorry`, `0` custom axioms).
2. **Bounded Prometheus telemetry (`store/internal/consensus/metrics.go`, `store/internal/node/storage_metrics.go`, `store/internal/node/node.go`, `store/internal/node/metrics.go`)**:
   - Wire `StoreWALObserver`, `JournalWriteObserver`, and decomposed `ProposalTiming` (`quorum`, `post_quorum_persist`, `apply_sync`), keeping `commit = quorum + post_quorum_persist` for dashboard compatibility.
3. **Replica & Journal decoupling (`store/internal/consensus/journal.go`, `store/internal/consensus/replica.go`)**:
   - Track `durableLastIndex`, `pendingCommit`, and `observedApplied` in `journal`, enable `deferCommitOnly = cfg.RecoverApplied != nil`, fold metadata on every real write, reconcile `max(hard.Commit, recovered)` in `Replica.Open`, dispatch post-quorum `applyItem` directly to `applyCh` when `pendingAppendApplies == 0 && lastApplyIndex <= durableLastIndex`, isolate committed read barriers via `readsNeedAppend()`, and submit background `journal.compact` with `batchable = true`.
4. **Adaptive `StoreJournal` scheduler & optional striping (`store/internal/consensus/store_journal.go`, `store/internal/consensus/offline.go`, `store/internal/config/config.go`)**:
   - Track per-slot `slotActiveAt` and `slotGapNs` plus `emaSyncNs`, set `target = min(24, max(1, activeGroups))` and `window = clamp(emaSync, 250µs, 2.5ms)`, and expose `HITCH_STORE_JOURNAL_STRIPES` (`1..8`, default `1`) with `InspectCut` stripe discovery.
5. **Automated tests & persistent-volume qualification**:
   - Run `GOWORK=off go test ./...` and `GOWORK=off go test -race ./...` across `store`, `gateway`, `sdk`, and `pb` (including crash/reopen reconciliation, state-ahead-of-WAL corruption rejection, compaction, active-group target, and striped `InspectCut` tests), then run order-balanced (`A -> B` / `B -> A`) persistent-volume Compose benchmarks with `HITCH_WORKLOAD_BALANCE_LEADERS=true` and `promtool check metrics`.

## Verification

- `Hitch.StoreWALMitigation.required_sync_never_deferred` proves `Entries`, `Snapshot`, `ConfChange`, and `Term`/`Vote` `HardState` updates are never deferred.
- `Hitch.StoreWALMitigation.defer_commit_only_preserves_election_and_disk_invariants` proves in-memory `Commit`-only staging preserves durable `Term`, `Vote`, and `DiskWellFormed`.
- `Hitch.StoreWALMitigation.piggyback_write_preserves_disk_well_formed` proves atomic metadata folding on real journal writes advances `HardState.Commit` and preserves `DiskWellFormed`.
- `Hitch.StoreWALMitigation.async_storage_writes_appliable_already_durable` proves `AsyncStorageWrites` `LocalApplyThread` entries never exceed `durableLastIndex`.
- `Hitch.StoreWALMitigation.direct_apply_preserves_durable_bound_and_fifo_order` proves direct `applyCh` dispatch preserves FIFO log order across `appendCh ++ applyCh` and durable entry bounds.
- `Hitch.StoreWALMitigation.reopen_rejects_state_ahead_of_wal` proves `Replica.Open` fails closed if state `recovered` exceeds durable `StoreWAL` `lastIndex`.
- `Hitch.StoreWALMitigation.reopen_rejects_state_regression` proves `Replica.Open` fails closed if state `recovered` regresses behind persisted `applied`.
- `Hitch.StoreWALMitigation.reopen_reconciles_deferred_commit_safely` proves crash/reopen reconciliation restores `DiskWellFormed` with `commit = max(hard.Commit, recovered) <= clusterCommitted`.
- `Hitch.StoreWALMitigation.crash_recovery_preserves_exact_once_state_mutation` proves `entry.Index > recovered` yields exact-once contiguous state-machine mutations `[1 .. k + m]` across crashes.
- `Hitch.StoreWALMitigation.legacy_target_unreachable_by_pigeonhole` proves `v0.6.0`'s static `target = 24` is unreachable whenever `openGroups < 24` with one synchronous request per group.
- `Hitch.StoreWALMitigation.active_group_target_fires_immediately_on_full_participation` proves `coalesceTarget` flushes immediately without timer sleep once all active groups arrive.
- `Hitch.StoreWALMitigation.single_active_group_pays_zero_coalesce_wait` proves single-group or sequential workloads (`activeGroups <= 1`) incur zero coalescing sleep.
- `Hitch.StoreWALMitigation.adaptive_coalesce_window_bounded` proves sync-duration-adaptive coalescing windows stay strictly inside `[minWindow, maxWindow]`.
- `Hitch.StoreWALMitigation.streaming_slot_separates_sequential_from_concurrent` proves per-slot inter-arrival gap filtering excludes idle and sequential groups while counting concurrent streaming shards.
- `Hitch.StoreWALMitigation.committed_reads_preserve_wal_coalescing` proves committed linearizable read barriers do not trigger urgent `StoreWAL` wakeups once committed entries bypass `appendLoop`.
- `Hitch.StoreWALMitigation.stripe_routing_bounds_handles_and_isolates_distinct_stripes` proves deterministic `K`-striping bounds open `Tarp` journal handles to `K` and isolates distinct stripes.
