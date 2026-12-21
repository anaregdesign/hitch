# v1 Lifecycle, Shard Scale, Shared Tarp Memory, and Zero-Tradeoff 2PC Design

> This historical design describes format 6. The [current storage contract](../specification.md#durable-write-path) requires format 12 and a fresh restore across that boundary.
>
> **Status: Implemented in `Hitch v0.6.0` ([Issue #99](https://github.com/anaregdesign/hitch/issues/99)).**
> All five pillars (`pb@v0.7.0`, `sdk@v0.5.0`, `tarp@v0.22.0` — online non-blocking
> cluster backup at pinned `backup_ts`, `StoreCapabilities` + `active_protocol_version`
> quorum gate, format-6 chunked checkpoints with `QuerySnapshotProgress` resume and
> single-pass `tarp.CreateSorted` bulk ingest, co-located split-child local storage seek,
> bidirectional `MergeShard` with `4x` hysteresis, node-shared `tarp.CachePool` with
> decoupled `MaxRecordBytes`, and `sdk.ReadSet` + batched `AllocateTimestamp` +
> Primary-pushed batched `ResolveLocks`) are implemented across `pb/`, `store/`,
> `gateway/`, and `sdk/` alongside their Lean 4 proofs (`formal/Hitch/`).
> See the [Specification](../specification.md), [Operations guide](../operations.md),
> [RPC contract](../rpc-contract.md), [Adopting Hitch](../adopting.md),
> [Configuration](../configuration.md), and [Release qualification](../release-qualification.md)
> for operational and API references.

| Pillar | Scope | Audited Lean models |
| --- | --- | --- |
| [1. Online non-quiesced cluster backup](#pillar-1--online-non-quiesced-cluster-backup-at-pinned-backup_ts) | Pinned `backup_ts` cut, bounded-TTL MVCC GC hold, non-blocking per-shard `ReadFence(backup_ts)` export, and cursor-based range assembly across live `SplitShard` and `MergeShard` transitions | [`Hitch.Operations.OnlineBackup`](../../formal/Hitch/Operations/OnlineBackup.lean) |
| [2. Rolling upgrades via `active_protocol_version`](#pillar-2--quorum-gated-rolling-upgrades-via-active_protocol_version) | Two-layer local storage compatibility (`[min_compat, max_compat]`) and Catalog-persisted cluster protocol gate (`[min_protocol_version, max_protocol_version]`) for mixed-quorum safety from `1.0` onward | [`Hitch.Operations.Upgrade`](../../formal/Hitch/Operations/Upgrade.lean) |
| [3. `>2 GiB` chunked checkpoints & `MergeShard`](#pillar-3--chunked-2-gib-checkpoints-mergeshard-and-splitmerge-hysteresis) | `format = 6` chunked checkpoint manifests with resume and streaming Tarp bulk ingest, co-located split-child local seek, bidirectional `MergeShard` with receipt preservation, and `4x` + cooldown auto-topology hysteresis | [`Hitch.Storage`](../../formal/Hitch/Storage.lean), [`Hitch.Topology`](../../formal/Hitch/Topology.lean), [`Hitch.Namespace`](../../formal/Hitch/Namespace.lean) |
| [4. Node-shared `Tarp` memory pool](#pillar-4--node-shared-tarp-memory-pool-boundary) | Sharded node-wide `tarp.CachePool` (`HITCH_STORE_TARP_MEMORY_BUDGET_BYTES`) sharing immutable value cache entries and flushed clean B+tree pages while keeping dirty B+tree pages strictly DB-local and `MaxRecordBytes` admission decoupled | [`Hitch.Storage`](../../formal/Hitch/Storage.lean) |
| [5. Zero-tradeoff `2PC` & point-key strict serializability](#pillar-5--zero-tradeoff-cross-shard-2pc-and-point-key-strict-serializability) | `sdk.ReadSet` point-key write-skew prevention, batched `AllocateTimestamp(count, min_after_ts)`, and authoritative Primary `PrimaryStatus` push in async `BatchResolveLocks` | [`Hitch.KV`](../../formal/Hitch/KV.lean) |

---

## Pillar 1 — Online Non-Quiesced Cluster Backup at Pinned `backup_ts`

### Motivation

In `v0.5.0`, `BeginBackup` transitions every group through `draining` to
`sealed`, fencing foreground client mutations and topology transitions until the
cut completes. Production clusters serving continuous traffic require a
cluster-wide point-in-time consistent backup cut while `1PC`, `2PC`,
`SplitShard`, and `MergeShard` continue without write downtime.

### Catalog `BackupPin` and Bounded-TTL MVCC Safe-Point Hold

`Catalog` manages active online backup pins in its replicated state machine:

1. **`BeginOnlineBackup(id, ttl)`** accepts a 16-byte ID in the current incarnation,
   a positive lease of at most 24 hours, and a positive Catalog time whose sum
   with the lease fits in `uint64`. Reclaim expired pins before looking up the
   ID. Reject a legacy pin above `MaxUint64 - 2`. For a still-active valid
   ID, return the existing cut and expiration, even if
   the caller supplied a different valid TTL. For a new or expired ID, require
   fewer than 64 active pins and `highWater + 1 <= MaxUint64 - 2`. Allocate
   `backup_ts = highWater + 1`, advance `highWater` to that cut and persist
   `BackupPin { id, backup_ts, expires_at = now + ttl }`. This leaves at least
   one allocatable timestamp after restore, below the exhausted sentinel.
2. **MVCC compaction hold (`min_active_backup_ts`)**: Let
   `min_active_backup_ts` be the minimum `backup_ts` across all pins satisfying
   `now < expires_at`. Every shard clamps its MVCC history compaction watermark
   (`readFloor`) to `clampReadFloor(proposedFloor, activePins)` so
   `readFloor <= min_active_backup_ts` holds whenever at least one pin is
   active. No shard may compact historical versions required to evaluate
   `visibleVersion(..., backup_ts)`.
3. **Lease renewal and deterministic crash reclamation**: The backup coordinator
   renews `RenewOnlineBackup(id, ttl, expected_backup_ts)` periodically while exporting shards and
   calls `ReleaseOnlineBackup(id, expected_backup_ts)` once the backup manifest is verified. If a
   backup client crashes or loses connectivity, `Catalog` deterministically
   reclaims every pin with `expires_at <= now` (`reclaimExpiredBackupPins`),
   guaranteeing that an abandoned backup session cannot stall MVCC garbage
   collection indefinitely.

### Non-Blocking Per-Shard `ReadFence(backup_ts)` Export

Foreground `1PC` (`Apply`), `2PC` (`Prewrite`, `FinishPrimary`), and topology
changes remain continuously open (`onlineAdmissionsOpen = true`). To export
key range `[subStart, subStop)` from its current shard Leader at `backup_ts`:

1. **Apply `ReadFence(backup_ts)`**: The shard Leader commits a Raft read-fence
   barrier raising `readFence' = max(readFence, backup_ts)`.
2. **Take an immutable local Tarp snapshot**: Immediately after `readFence >= backup_ts`
   is applied, the Leader opens an immutable local Tarp read view:
   - Every subsequent `1PC` mutation proposes `commit_ts > readFence >= backup_ts`
     and is therefore strictly above `backup_ts` and invisible to
     `newestVersionAt(..., backup_ts)`.
   - For new `2PC` intents, use `effectiveFence = readFence` or, with a
     Messaging policy, `max(readFence, lastCommit)`. A successful `Prewrite`
     assigns `lowerBound = max(start_ts, effectiveFence) + 1 > backup_ts`.
     Any resulting commit satisfies `commit_ts >= lowerBound > backup_ts` and cannot alter the
     cut at `backup_ts`.
3. **Selective pre-existing intent resolution**: While scanning the local Tarp
   snapshot over `[subStart, subStop)`:
   - Any open Percolator intent with `backup_ts < start_ts` or
     `backup_ts < lowerBound` (`needsBackupResolution = false`) is provably
     incapable of committing at or below `backup_ts` and is bypassed immediately
     without waiting on its coordinator.
   - Only pre-existing intents satisfying **both** `start_ts <= backup_ts` and
     `lowerBound <= backup_ts` (`needsBackupResolution = true`) can affect the
     cut; the exporter resolves those intents via `BatchGetTerminalPrimaryStatus`
     (driving standard expiry/recovery if stalled) and evaluates `visibleIntent`
     at `backup_ts` to emit the exact point-in-time record state.

```mermaid
sequenceDiagram
    participant B as Backup Coordinator
    participant C as Catalog Raft Group
    participant S as Shard Leader (Owning [cursor, stop))
    participant P as Primary Shard (if pre-existing intent)

    B->>C: BeginOnlineBackup(id, ttl)
    C-->>B: New or existing BackupPin { backup_ts, expires_at }
    loop While cursor != ∞
        B->>C: LocateOwner(cursor)
        C-->>B: Shard S [start, stop), epoch
        B->>S: ExportRangeAtCut([cursor, stop), backup_ts, epoch)
        S->>S: Apply ReadFence(backup_ts) & open Tarp read view
        opt Pre-existing intent with start_ts <= backup_ts && lowerBound <= backup_ts
            S->>P: BatchGetTerminalPrimaryStatus
            P-->>S: Terminal decision (committed(ts) / rolledBack)
        end
        S-->>B: Ordered logical rows in [cursor, stop) @ backup_ts
        B->>B: Advance cursor := stop (renew lease as needed)
    end
    B->>C: ReleaseOnlineBackup(id, expected_backup_ts)
```

### Dynamic Mid-Backup `SplitShard` and `MergeShard` Cursor Assembly

Because `SplitShard` and `MergeShard` remain active during an online backup, the
shard layout at the end of an export may differ from the layout at
`BeginOnlineBackup`. The backup coordinator therefore sweeps physical key order
monotonically from `cursor = 0x00` across `[0x00, ∞)`:

- At each step, the coordinator resolves the current shard owner `owner` of
  `cursor` from `Catalog` (`locateOwner`), requests only the uncovered suffix
  `uncoveredSubrange(cursor, owner) = [cursor, owner.stop)` at the fixed
  `backup_ts`, and advances `cursor := owner.stop` (terminating when
  `owner.stop = none`).
- If a concurrent `SplitShard` or `MergeShard` changes `owner`'s epoch before
  or during the subrange export, the Store rejects with `STALE_SHARD_TARGET`;
  the coordinator refreshes routes from `Catalog` at the **same** `cursor` and
  `backup_ts` without restarting earlier ranges.
- Because `backup_ts` never changes, `readFloor <= backup_ts` holds across all
  splits and merges, and every published `Catalog` layout partitions `[0x00, ∞)`
  with `cursor < owner.stop`, concatenating the exported subranges produces the
  exact, strictly ordered, duplicate-free, gap-free cluster logical row stream
  at `backup_ts` with an identical cryptographic frame digest. Restoring the
  verified manifest continues to mint a fresh cluster incarnation that fences
  all source-cluster tokens and artifacts.

---

## Pillar 2 — Quorum-Gated Rolling Upgrades via `active_protocol_version`

### Motivation

Starting at `1.0`, operators must roll out Store and Gateway binary upgrades one
node at a time without cluster downtime while preventing two mixed-version
hazards:
1. An upgraded Leader emitting a new Raft command tag or `format = 6` snapshot
   before every voting replica in the cluster can decode it.
2. A rolled-back binary reopening an upgraded Tarp directory or rejoining a
   cluster after a newer protocol version has already been activated.

Rather than baking speculative pre-`1.0` Protobuf wire tables into the design,
Hitch standardizes a **generic two-layer version envelope and Catalog quorum
activation state machine**.

### Layer 1: Local Storage Compatibility Window (`[min_compat, max_compat]`)

Each Store binary declares a supported on-disk storage compatibility window
`CompatWindow { minCompat, maxCompat }` (`minCompat <= maxCompat`):

- On startup, before mutating any persisted file, the Store checks
  `minCompat <= onDiskCompat <= maxCompat`.
- Shipped `v0.5.0`'s exact-match rule corresponds to the singleton window
  `[c, c]` (`v050_storage_compatibility_is_singleton_window`).
- A rolling `1.x -> 1.(x+1)` binary declares `[c, c + 1]`, allowing clean reopen
  of existing `c` directories while keeping on-disk formats at `c` until cluster
  protocol activation permits `c + 1`. Reopening an already-upgraded `c + 1`
  directory with an older `[c, c]` binary (`maxCompat < onDiskCompat`) fails
  closed before touching Tarp state.

### Layer 2: Catalog `active_protocol_version` Quorum Gate

Every voting Store advertises its `VoterCapabilities` to `Catalog` on
registration, rejoin, and Store heartbeat:
- `protocol : ProtocolWindow { minVer, maxVer }` (`minVer <= maxVer`),
- `storage : CompatWindow { minCompat, maxCompat }`.

`Catalog` persists `active_protocol_version : uint32` under three invariants:

1. **Admission and downgrade rejection (`registerOrRejoinVoter`)**: A voting
   Store may register or rejoin only if its windows are well-formed and
   `minVer <= active_protocol_version <= maxVer`. Any downgraded binary with
   `maxVer < active_protocol_version` is deterministically rejected before
   entering Raft quorums.
2. **Rolling binary replacement without premature activation**: Upgrading
   individual Stores one at a time from `[V, V]` to `[V, V + 1]` widens each
   voter's supported window while preserving `active_protocol_version = V`.
3. **Unanimous-voter monotone activation (`advanceProtocolVersion`)**:
   `Catalog` advances `active_protocol_version` from `V` to `V'` (`V <= V'`)
   **if and only if** the registered voter set is non-empty and **every**
   registered voting Store satisfies `minVer <= V' <= maxVer`. A single
   un-upgraded voter (`maxVer < V + 1`) blocks activation.

### Mixed-Version Raft Log and Snapshot Safety

While `active_protocol_version = V`, even if all three Leaders of a shard or
`Catalog` run binary `V + 1`, every Leader gates wire/log emission on
`Catalog`'s durable `active_protocol_version`:

- **Raft command gating**: A Leader proposes a Raft command with tag `cmdVer`
  only when `cmdVer <= active_protocol_version`.
- **Snapshot format gating (`selectSnapshotFormat`)**: A Leader emits
  `format = 6` chunked checkpoints only when
  `v6MinProtocol <= active_protocol_version`; while `active_protocol_version < v6MinProtocol`,
  upgraded `V + 1` Leaders continue emitting `format = 5` checkpoints.
- Because every registered voter supports `active_protocol_version` and
  higher-versioned codecs preserve exact decoding semantics on `<= V` payloads,
  every voter in a mixed `V`/`V + 1` quorum decodes every committed Raft entry
  and snapshot identically.

---

## Pillar 3 — Chunked `>2 GiB` Checkpoints, `MergeShard`, and Split/Merge Hysteresis

### Chunked Checkpoints (`format = 6`) and Streaming `Tarp` Bulk Ingest

`v0.5.0` caps monolithic `format = 5` Raft snapshots below `2 GiB`
(`2,147,483,647` bytes). To support multi-GiB shards and bounded-memory replica
catch-up:

1. **Manifest and chunk framing (`format = 6`)**:
   - `ChunkedCheckpointManifest` binds Raft `(index, term, rangeEpoch)`,
     `format = 6`, `totalBytes : uint64` (unbounded above `2 GiB`), ordered
     `ChunkDescriptor { index, offset, byteLength, chunkDigest }` metadata
     (`byteLength > 0`, contiguous offsets ending at `totalBytes`, e.g., `8 MiB`
     wire chunks), and a SHA-256 `manifestDigest`.
2. **Validation and chunk-level stream resume**:
   - Each incoming `ChunkFrame` must match the manifest's expected sequential
     `index = nextChunkIndex`, `offset`, `data.length == byteLength`, and
     `SHA-256(data) == chunkDigest`. Any corrupted, truncated, out-of-order, or
     extra chunk is deterministically rejected without mutating live replica
     state (`chunkedRejectsInvalidFrame`).
   - If a gRPC/Connect stream drops after `k` verified chunks, the follower
     retains its staging state keyed by `manifestDigest` and resumes from chunk
     `k`, yielding the exact byte-identical payload of an uninterrupted stream
     (`chunkResumeMatchesUninterruptedTransfer`).
   - Incomplete streams (`verifiedCount != chunks.length`) never install
     (`incompleteChunkStreamNeverInstalls`), and completed streams pass through
     the existing monotone `installSnapshot` check so stale snapshots can
     neither rewind applied state nor reopen a retired replica
     (`chunkedInstallPreservesMonotoneAndRetiredSafety`).
3. **Streaming `Tarp` sorted bulk ingest & co-located split seek**:
   - Verified ordered chunks stream directly into a fresh `Tarp` sorted B+tree
     bulk writer in a sibling staging directory—eliminating the `>2x` disk peak
     of materializing both a monolithic snapshot file and a separate database—before
     `fsync` and atomic directory swap.
   - During `SplitShard`, when a child voter co-locates on the same Store as the
     fenced parent (`FENCE_SPLIT_SOURCE`), the Store seeds the child's upper
     range `[boundary, stop)` directly from the parent's local pinned Tarp
     snapshot via per-family key-prefix seek (`localSplitChildSeekRange`) across
     all seven MVCC/metadata families, avoiding network snapshot loopback.

### Bidirectional `MergeShard` State Machine

`MergeShard` is the deterministic inverse of `SplitShard` over adjacent shards
$L = [\text{start}, \text{mid})$ and $R = [\text{mid}, \text{end})$ (`left.stop = some right.start`):

```mermaid
stateDiagram-v2
    [*] --> preparing : CoordinateMerge(L, R)\nadjacent(L, R) & sameVoters & !conflict
    preparing --> aborted : AbortBeforeSourceFence\n(L and R remain serving)
    preparing --> sourceFenced : FENCE_MERGE_SOURCE on R\nrequires R.intents == 0 && R.workFamily == 0\nepoch_R' = epoch_R + 1 [IRREVERSIBLE]
    sourceFenced --> targetAbsorbed : ABSORB_MERGE_SOURCE on L\nL' = [start, end), epoch_L' = max(epoch_L, epoch_R') + 1\nunion MVCC + onePhase + primaryFamily receipts
    targetAbsorbed --> published : PUBLISH_MERGE in Catalog\nreplace [L, R] -> [L'] atomically
    published --> retired : RETIRE_MERGED_SOURCE(R)\nclose & reclaim R dbID
```

1. **Admission guards**: `Catalog` admits `MergeShard(L, R)` only when
   `L.stop = some R.start`, the two shards have the same set of voter Store
   IDs in any order, and neither shard has an active topology transition.
   Relocate voters first if the Store sets differ.
2. **Drain prerequisite & irreversible commit boundary (`FENCE_MERGE_SOURCE`)**:
   - During `preparing`, $R$ drains in-flight client transactions and async
     Secondary lock-resolution tasks. Before `FENCE_MERGE_SOURCE` commits, a
     coordinator failure or operator cancellation transitions cleanly to
     `aborted` with zero ownership change.
   - $R$ commits `FENCE_MERGE_SOURCE` at `epoch_R' = epoch_R + 1` **only when**
     `R.openIntents == 0` **and** `R.pendingRecoveryWork == 0` (`workFamily == empty`).
   - **`FENCE_MERGE_SOURCE` is the irreversible commit boundary**: once $R$
     enters `sourceFenced`, no event can return the merge to `preparing` or
     `aborted` (`merge_irreversible_after_source_fence`), and $R$ permanently
     rejects KV/2PC writes and reads with `STALE_SHARD_TARGET`
     (`fenced_merge_source_permanently_rejects_writes`). At no point do $L$ and
     $R$ simultaneously accept writes for keys in $[\text{mid}, \text{end})$
     (`merge_no_simultaneous_write_ownership`).
3. **Target absorption (`ABSORB_MERGE_SOURCE`) and receipt preservation**:
   - $L$ ingests $R$'s sealed state at `FENCE_MERGE_SOURCE` (locally via pinned
     Tarp seek on co-located voters, or via `format = 6` chunked transfer) and
     commits `ABSORB_MERGE_SOURCE` expanding $L$ to $L' = [\text{start}, \text{end})$ with:
     - `epoch_{L'} = max(epoch_L, epoch_R') + 1` (strictly above both pre-merge
       epochs so stale requests for either old shard fail with `STALE_SHARD_TARGET`),
     - `phaseFloor' = max(L.phaseFloor, R.phaseFloor)`,
     - `readFence' = max(L.readFence, R.readFence)`,
     - `lastCommit' = max(L.lastCommit, R.lastCommit)`,
     - `readFloor' = max(L.readFloor, R.readFloor)`.
   - **MVCC and receipt union**:
     - Disjoint physical key ranges preserve every committed MVCC version chain
       down to `readFloor'` across all Keyspaces (`merge_preserves_mvcc_versions_down_to_read_floor`)
       and preserve namespace-scoped scans (`mergePreservesNamespaceScan`).
     - All `onePhase` (`1PC` attempt receipts) and `primaryFamily` (`2PC`
       terminal Primary decisions) from $L$ and $R$ are preserved verbatim in
       $L'$ (`merge_preserves_one_phase_and_primary_terminal_receipts`). A
       duplicate `1PC` client retry or a late remote Secondary shard calling
       `BatchGetTerminalPrimaryStatus` by Primary key after routing to $L'$
       receives the exact settled terminal outcome (`0` lost acknowledged
       writes, `0` duplicate effects, `0` partial `2PC` commits).
4. **Atomic Catalog publication and retirement**: `Catalog` atomically replaces
   `[L, R]` with `[L']` (`PUBLISH_MERGE`), preserving exact single-owner
   partition coverage across `[0x00, ∞)` (`merge_catalog_publication_preserves_partition`),
   and then retires $R$'s Raft group (`RETIRE_MERGED_SOURCE`).

### Auto-Split and Auto-Merge Hysteresis

Automatic execution defaults to `off`. With an enabled
[optional size policy](../operations.md#automatic-split-execution-and-placement),
a traffic split requires age at least `C` and measured size at least `S`.
A merge requires both ages at least `C`, combined size at most `M` and no
observed rising traffic. For example, `S = 512 MiB` and `M = 128 MiB`
imply a gap of `384 MiB`. A newly observed pair starts at age zero.

For the same range, every reversal consumes at least `C > 0` planning ticks
and `S - M` of cumulative observed size variation. Even with `S = 4*M`,
alternating sizes at the two thresholds after each cooldown can repeat
indefinitely in this model. See the [conditions and limits](../specification.md#capacity-and-placement-boundaries).

---

## Pillar 4 — Node-Shared `Tarp` Memory Pool Boundary

### Motivation

In `v0.5.0`, every `Catalog` and shard replica opens an independent `tarp.DB`
with a private `ValueCacheBudgetBytes`, and single-record cache admission is
coupled to that per-DB cache size (`tarp/internal/engine/options.go`). As shard
count grows on a Store node, fixed per-shard budgets either multiply resident
memory linearly with shard count or starve hot shards while cold shards hold
idle cache reservations.

### `anaregdesign/tarp` and `hitch/store` Architectural Boundary

Hitch introduces a single node-wide `HITCH_STORE_TARP_MEMORY_BUDGET_BYTES`
governed by a strict **immutable-shared / dirty-local** engine boundary:

```text
┌───────────────────────────────────────────────────────────────────────────┐
│ Hitch Store Process (HITCH_STORE_TARP_MEMORY_BUDGET_BYTES)                │
│                                                                           │
│  ┌─────────────────────────────────────────────────────────────────────┐  │
│  │ Node-Shared Sharded tarp.CachePool (64-way lock-striped Clock/LFU)  │  │
│  │  • Immutable Value Cache:   keyed by (dbID : uint64, encodedKey)    │  │
│  │  • Flushed Clean B+tree Pages: keyed by (dbID : uint64, pageID)     │  │
│  │  • Pure RAM eviction (zero disk I/O, zero pager.mu locks on miss)   │  │
│  │  • Instant dbID generation invalidation on DB.Close() / retire      │  │
│  └───────────────▲───────────────────────────────────▲─────────────────┘  │
│                  │ read / populate clean             │ read / populate    │
│  ┌───────────────┴───────────────┐   ┌───────────────┴───────────────┐    │
│  │ Shard A tarp.DB (dbID = 11)   │   │ Shard B tarp.DB (dbID = 12)   │    │
│  │  • DB-local Dirty B+tree cap  │   │  • DB-local Dirty B+tree cap  │    │
│  │  • DB-local pinned root page  │   │  • DB-local pinned root page  │    │
│  │  • DB-local s.file spill I/O  │   │  • DB-local s.file spill I/O  │    │
│  └───────────────────────────────┘   └───────────────────────────────┘    │
└───────────────────────────────────────────────────────────────────────────┘
```

1. **Decouple single-record admission from cache pool size (`tarp/internal/engine/options.go`)**:
   - Separate `MaxRecordBytes` (the maximum logical KV record size permitted by
     Hitch's 4 MiB logical request limit and 32,844-byte version key bound) and
     `MaxSingleCacheEntryBytes` (the largest individual entry eligible for cache
     insertion) from total cache capacity. Oversized reads bypass cache
     insertion cleanly without failing storage admission.
2. **Share immutable Value Cache entries and flushed Clean B+tree Pages (`tarp.CachePool`)**:
   - Each Store creates one node-wide `tarp.CachePool` budgeted by
     `HITCH_STORE_TARP_MEMORY_BUDGET_BYTES` and assigns a monotonically
     increasing Store-local `dbID : uint64` to every opened `tarp.DB`
     (including new `dbID`s on snapshot install or shard bootstrap).
   - Both **immutable committed value slices** `(dbID, encodedKey)` and
     **already-flushed, read-only B+tree node pages** `(dbID, pageID)` reside in
     the shared, lock-striped pool so hot shards dynamically borrow read cache
     headroom from idle shards.
   - Calling `DB.Close()` on replica retirement (`MergeShard` source retirement,
     replica removal, or snapshot swap) invalidates `dbID` and reclaims its
     shared budget without scanning every key on disk.
3. **Keep un-flushed Dirty B+tree Pages strictly DB-local (`tarp/internal/index/btree/pager.go`)**:
   - Dirty B+tree pages mutated within an uncommitted/unflushed write batch,
     pinned `root` page invariants, and temporary scratch spilling to per-DB
     `s.file` remain strictly inside each `tarp.DB`'s local `pager` under a
     small fixed per-DB dirty write-buffer cap (for example `4–8 MiB`).
   - **Isolation invariant**: A `CachePool` miss on Shard A evicts only clean,
     immutable memory entries—never flushing Shard B's dirty pages to Shard B's
     `s.file` and never acquiring `ShardB.pager.mu`. This eliminates cross-shard
     disk-spill tail-latency amplification and cross-DB lock-order inversions.

---

## Pillar 5 — Zero-Tradeoff Cross-Shard `2PC` and Point-Key `Strict Serializability`

### Design Principle: Zero Regressions on `1PC` and `ReadIndex`

Hitch's single-shard `1PC` fast path (`Apply` in 1 Raft commit) and lock-free
linearizable `ReadIndex` reads remain untouched. Cross-shard `2PC` gains three
targeted enhancements that strengthen isolation for read-modify-write workloads
and cut coordinator/Catalog/Secondary latency without adding global read locks.

### 1. `sdk.ReadSet` Point-Key Write-Skew Elimination

Standard Percolator `2PC` provides Snapshot Isolation when an application reads
keys $k_A$ and $k_B$ on different shards and writes only disjoint keys ($T_1$
reads $k_A$ and writes $k_B$; $T_2$ reads $k_B$ and writes $k_A$), permitting
classic cross-shard **Write Skew** unless read keys are guarded.

Hitch's `ApplyRequest.Checks` and `Prewrite` model already support check-only
participant intents (`mutation = none`). `sdk.ReadSet` exposes this capability
ergonomically in the Go SDK:

- **Recording point-key observations**: As an application performs `Get` or
  `BatchGet`, `rs.Observe(key, recordOrAbsent)` records each observed point key
  and compiles `readSetGuard(key, observed)` into `ApplyRequest.Checks`:
  - Present record at `(incarnation, ts)` $\rightarrow$
    `Check { key, expected = (incarnation, ts), mustBeAbsent = false }` (`Check_Revision`).
  - Absent key $\rightarrow$
    `Check { key, expected = none, mustBeAbsent = true }` (`EXISTENCE_ABSENT`).
- **Single-shard execution (`1PC`)**: When all `Checks` and `Writes` fall on a
  single shard, `Apply` executes via the existing `1PC` fast path in a single
  Raft round-trip with zero extra RPCs.
- **Cross-shard execution (`2PC`)**: Every `Check` key is included in
  `request.keys`. During `Prewrite`, shards owning read-only guarded keys acquire
  check-only Percolator intents (`phase_prewrite_reserves_check_only_key`),
  verifying `latestKeyVersion <= start_ts` and `checksKey(db, check) == true`
  and contributing `lowerBound = max(start_ts, effectiveFence) + 1` to
  `minCommitTimestamp`. On commit, check-only intents release cleanly without
  writing synthetic MVCC versions.
- **Point-Key Strict Serializability guarantee**:
  - `read_set_guard_rejects_changed_observation_on_prewrite` proves that any
    intervening mutation changing presence or revision causes `Prewrite` to
    reject.
  - `read_set_prevents_cross_shard_write_skew` proves that across two shards, if
    $T_1$ guards $k_A$ via `readSetGuard` and writes $k_B$ while $T_2$ guards
    $k_B$ via `readSetGuard` and writes $k_A$, both transactions cannot commit
    from snapshots prior to each other's commits (`s1.start < commit2` and
    `s2.start < commit1`).
  - *Explicit scope*: `sdk.ReadSet` guarantees **Point-Key Strict
    Serializability** for read-modify-write transactions over explicitly
    observed keys; arbitrary range/predicate phantom prevention without a
    covering index key remains outside point-key `Checks`.

### 2. Batched `AllocateTimestamp(count, min_after_ts)`

To remove `Catalog` timestamp RPC bottlenecks during cross-shard `2PC`:

- `AllocateTimestampRequest` accepts `count >= 1` and `min_after_ts : uint64`
  (default `0`).
- `Catalog` computes `first = max(highWater, min_after_ts) + 1`, verifies
  `first + count - 1 < 2^64`, advances `highWater := first + count - 1` in one
  Raft proposal, and returns `TimestampBlock { first, count }`.
- **Amortized `start_ts` batching**: A busy Gateway or multi-goroutine SDK
  coordinator coalesces concurrent `start_ts` requests into a single
  `AllocateTimestamp(count = N, min_after_ts = 0)` call, handing out strictly
  increasing, provably disjoint timestamps across callers and across sequential
  batches (`sequential_timestamp_batches_never_overlap`).
- **Single-step `commit_ts` above `minCommitTimestamp`**: After `Prewrite`
  gathers `minCommitTimestamp = max_i lowerBound_i` across participant shards
  (whose `readFence`s may exceed `Catalog`'s `highWater`), the coordinator calls
  `AllocateTimestamp(count = 1, min_after_ts = max(start_ts, minCommitTimestamp - 1))`,
  obtaining `commit_ts > start_ts` and `commit_ts >= minCommitTimestamp` in
  **one** `Catalog` round-trip (`single_step_commit_timestamp_satisfies_two_phase_bounds`).

### 3. Authoritative Primary `PrimaryStatus` Push in Async `BatchResolveLocks`

In `v0.5.0`, after `FinishPrimary` commits on the Primary shard, asynchronous
Secondary lock cleanup triggers Secondary shards to pull terminal status back
from the Primary shard via `BatchGetTerminalPrimaryStatus`—adding extra
cross-shard RPCs on every cross-shard transaction.

- **Authenticated coordinator push**: Immediately after `FinishPrimary` returns
  a settled terminal outcome (`committed(commit_ts)` or `rolledBack`), the
  authenticated coordinator (`Role.coordinator` / `Role.store` mTLS) sends
  async `BatchResolveLocks` carrying
  `PushedPrimaryProof { attempt, start_ts, decision }` directly to all Secondary
  participant shards.
- **Deterministic Secondary validation (`validPushedPrimaryProof`)**: Each
  Secondary shard verifies that `proof.attempt == intent.attempt`,
  `proof.attempt.incarnation == shardIncarnation`, `proof.start_ts == intent.start_ts`,
  and—when `decision = committed(commit_ts)`—that `intent.start_ts < commit_ts`
  and `intent.lowerBound <= commit_ts`. Any forged, stale-incarnation, or
  out-of-bounds proof is rejected with zero state change
  (`invalid_pushed_primary_status_rejected`).
- **Pull fallback & state equivalence**: When `pushed = none` (for example,
  background Store recovery after coordinator failure), the Secondary shard
  falls back to `BatchGetTerminalPrimaryStatus`. Because Primary terminal
  decisions are immutable once recorded (`phase_finishes_at_most_once`),
  push-driven resolution produces the **exact same** Secondary key state and
  point-in-time MVCC visibility at every read timestamp as pull-driven
  resolution while eliminating Secondary-to-Primary pull RPCs on the normal path.

---

## Rollout Plan for Follow-Up Implementation PRs

Because each pillar has clean module boundaries and audited Lean invariants,
runtime implementation under [#99](https://github.com/anaregdesign/hitch/issues/99)
should proceed in small, independently testable increments:

1. **`anaregdesign/tarp` engine PR (Pillar 4 + Pillar 3 bulk loader)**: Decouple
   `MaxRecordBytes`/`MaxSingleCacheEntryBytes`, add sharded `tarp.CachePool`
   with `dbID` invalidation while keeping dirty `pager` buffers DB-local, and
   expose streaming sorted B+tree bulk ingest.
2. **Protocol envelope & batched timestamps PR (Pillar 2 + Pillar 5b)**: Add
   `CompatWindow`, `Catalog` `active_protocol_version` registration/advance
   gates, and `AllocateTimestamp(count, min_after_ts)`.
3. **Zero-tradeoff `2PC` PR (Pillar 5a + 5c)**: Ship `sdk.ReadSet` helpers over
   `ApplyRequest.Checks` and Primary-pushed `PushedPrimaryProof` in
   `BatchResolveLocks` with pull fallback.
4. **Chunked checkpoints & `MergeShard` PR (Pillar 3)**: Implement `format = 6`
   chunked `InstallSnapshot` with resume and co-located split-parent seek,
   followed by `MergeShard` (`FENCE_MERGE_SOURCE` -> `ABSORB_MERGE_SOURCE` ->
   `PUBLISH_MERGE` -> `RETIRE_MERGED_SOURCE`) and `4x` + cooldown hysteresis.
5. **Online backup PR (Pillar 1)**: Implement `Catalog` `BackupPin` leases,
   `readFloor` clamping, non-blocking per-shard `ReadFence(backup_ts)` export,
   and dynamic cursor-based `SplitShard`/`MergeShard` backup assembly, then
   update `docs/specification.md`, `docs/operations.md`, `docs/rpc-contract.md`,
   `docs/adopting.md`, and `docs/configuration.md` as each capability ships.

## Verification

- `Hitch.Operations.OnlineBackup.reused_backup_id_fences_stale_client` excludes renewal or release of a new cut by a stale owner.

- `Hitch.CapacityBoundaries.cycles_possible` constructs arbitrarily many reversals under the minimum valid hysteresis ratio.
- `Hitch.Operations.OnlineBackup.begin_online_backup_allocates_above_high_water` proves a fresh pin advances the high-water mark and retains all live pins.
- `Hitch.Operations.OnlineBackup.active_backup_retry_preserves_cut` proves the replicated Begin step returns the original valid pin and preserves its input high-water mark on retry. Bounded-clock reservation before this step can advance the high-water mark independently.
- `Hitch.Operations.OnlineBackup.renewal_requires_valid_lease` checks the positive time, TTL and overflow bounds on successful renewal.
- `Hitch.Operations.OnlineBackup.begin_online_backup_cut_is_loadable` checks the format-6 timestamp rule for every successful Begin.
- `Hitch.Topology.merge_voters_aligned_iff_same_stores` matches distinct voters by Store ID regardless of replica order.
- `Hitch.Operations.OnlineBackup.active_backup_pin_holds_mvcc_read_floor` proves that clamping a shard's MVCC `readFloor` against active `BackupPin` leases prevents history compaction above any active `backup_ts`.
- `Hitch.Operations.OnlineBackup.crashed_backup_client_cannot_stall_mvcc_gc` proves deterministic expiry reclamation once a crashed backup client's lease expires.
- `Hitch.Operations.OnlineBackup.online_backup_keeps_foreground_admissions_open` confirms foreground client and topology admissions stay open while backup pins are active.
- `Hitch.Operations.OnlineBackup.subsequent_one_phase_commits_strictly_above_backup_ts` proves that after `ReadFence(backup_ts)`, every subsequent `1PC` write commits strictly above `backup_ts`.
- `Hitch.Operations.OnlineBackup.subsequent_two_phase_prewrite_commits_strictly_above_backup_ts` proves that after `ReadFence(backup_ts)`, every subsequent `2PC` prewrite enforces `lowerBound > backup_ts` and commits strictly above `backup_ts`.
- `Hitch.Operations.OnlineBackup.non_blocking_intent_cannot_affect_backup_cut` proves that open intents with `start_ts > backup_ts` or `lowerBound > backup_ts` cannot alter `visibleIntent` at `backup_ts`.
- `Hitch.Operations.OnlineBackup.resolved_preexisting_intents_yield_exact_cut_state` proves that resolving only pre-existing intents with `start_ts <= backup_ts` and `lowerBound <= backup_ts` yields the exact point-in-time cut record.
- `Hitch.Operations.OnlineBackup.dynamic_split_merge_assembly_exact_ordered_rows` proves that advancing a physical cursor across `Catalog` subranges at a fixed `backup_ts` produces the exact, duplicate-free, gap-free ordered row set and digest across concurrent splits and merges.
- `Hitch.Operations.OnlineBackup.merge_preserves_shard_layout_unique_coverage` proves that replacing adjacent shards with their merged shard preserves `shardLayoutFrom` and unique single-owner coverage.
- `Hitch.Operations.Upgrade.storage_envelope_reopens_supported_and_rejects_downgrade` proves local storage compatibility window admission and deterministic downgrade rejection.
- `Hitch.Operations.Upgrade.downgraded_voter_rejected` proves `Catalog` rejects registration or rejoin of any voter with `max_protocol_version < active_protocol_version`.
- `Hitch.Operations.Upgrade.rolling_restart_widens_voter_without_advancing_active` proves rolling binary restarts widen per-voter protocol support while holding `active_protocol_version` steady.
- `Hitch.Operations.Upgrade.active_protocol_version_monotone` proves `Catalog`'s `active_protocol_version` never decreases across cluster transitions.
- `Hitch.Operations.Upgrade.advance_protocol_requires_every_registered_voter` proves `active_protocol_version` advances only when every registered voting Store supports the target version.
- `Hitch.Operations.Upgrade.unupgraded_voter_blocks_premature_activation` proves a single un-upgraded voter prevents advancing `active_protocol_version`.
- `Hitch.Operations.Upgrade.upgraded_leader_gates_new_snapshot_until_activation` rules out snapshots requiring the next protocol before protocol activation.
- `Hitch.Operations.Upgrade.mixed_quorum_decodes_commands_and_snapshots_identically` proves identical command and snapshot decoding across all voters in a mixed-version quorum.
- `Hitch.Storage.chunkedManifestAdmitsMultiGiB` proves `format = 12` chunked checkpoint manifests admit multi-GiB payloads above `v0.5.0`'s `2 GiB` monolithic bound.
- `Hitch.Storage.chunkResumeMatchesUninterruptedTransfer` proves chunk-level `InstallSnapshot` resume after disconnect reconstructs the exact verified payload of an uninterrupted stream.
- `Hitch.Storage.chunkedRejectsInvalidFrame` proves corrupted, mis-indexed, offset-gapped, or length-mismatched chunk frames are deterministically rejected.
- `Hitch.Storage.incompleteChunkStreamNeverInstalls` proves incomplete chunk streams never install partial replica state.
- `Hitch.Storage.chunkedInstallPreservesMonotoneAndRetiredSafety` proves completed `format = 12` snapshot installation cannot rewind applied state or reopen a retired replica.
- `Hitch.Storage.localSplitChildSeekSelectsExactUpperHalf` proves co-located split-child family-prefix seek selects the exact upper half `[boundary, stop)` from the fenced parent's local snapshot.
- `Hitch.Storage.singleRecordAdmissionDecoupledFromPoolBudget` proves single-record `MaxRecordBytes` admission succeeds independently of the node-shared `CachePool` memory budget.
- `Hitch.Storage.dirtyPageNeverEntersSharedPool` proves unflushed dirty B+tree pages stay strictly DB-local and never enter or evict the shared `CachePool`.
- `Hitch.Storage.cachePoolStaysWithinNodeBudget` proves clean value and page insertions preserve `usedBytes <= totalBudgetBytes` across arbitrarily many co-located shard databases.
- `Hitch.Storage.closeDBReclaimsSharedPoolEntriesAndBudget` proves `DB.Close()` invalidates `dbID` in `activeDBs` and purges its clean shared-pool entries within budget.
- `Hitch.Storage.createSortedPreservesExactStreamOnStrictlyAscendingKeys` proves single-pass `CreateSorted` bulk ingest accepts strictly ascending key streams and preserves exact KV order.
- `Hitch.Storage.createSortedRejectsNonAscendingKeys` proves single-pass `CreateSorted` bulk ingest rejects duplicate or out-of-order adjacent keys before publication.
- `Hitch.Topology.merge_is_exact_inverse_of_split` proves `Range.merged` is the exact geometric inverse of `Range.lower` and `Range.upper`.
- `Hitch.Topology.merge_source_fence_requires_drained_intents_and_work_family` proves `FENCE_MERGE_SOURCE` requires both zero open intents and zero pending async recovery work on the right source shard.
- `Hitch.Topology.merge_irreversible_after_source_fence` proves `FENCE_MERGE_SOURCE` is an irreversible commit boundary that never un-fences back to `preparing` or `aborted`.
- `Hitch.Topology.fenced_merge_source_permanently_rejects_writes` proves a fenced merge source permanently rejects KV/2PC writes across all subsequent transitions.
- `Hitch.Topology.merge_no_simultaneous_write_ownership` proves left and right shards never simultaneously admit writes to the same physical key during a merge.
- `Hitch.Topology.absorb_merge_source_monotone_watermarks_and_epoch` proves `ABSORB_MERGE_SOURCE` advances epoch strictly above both pre-merge shards and monotonically raises `phaseFloor`, `readFence`, `lastCommit`, and `readFloor`.
- `Hitch.Topology.merge_catalog_publication_preserves_partition` proves atomic `Catalog` merge publication preserves unique single-owner partition coverage across `[0x00, ∞)`.
- `Hitch.Topology.merge_preserves_mvcc_versions_down_to_read_floor` proves `MergeShard` preserves visible and retained MVCC versions down to `max(L.readFloor, R.readFloor)`.
- `Hitch.Topology.merge_preserves_one_phase_and_primary_terminal_receipts` proves `MergeShard` preserves every `1PC` (`onePhase`) and `2PC` Primary (`primaryFamily`) terminal receipt across the merged range.
- `Hitch.Namespace.mergePreservesNamespaceScan` proves `MergeShard` preserves Keyspace-isolated logical range scans.
- `Hitch.Topology.default_auto_topology_mode_is_off` proves automatic split/merge evaluation is disabled when `HITCH_STORE_TRAFFIC_SPLIT_MODE="off"`.
- `Hitch.Topology.rising_traffic_suppresses_auto_merge` proves rising traffic suppresses automatic shard merges.
- `Hitch.Topology.hysteresis_prevents_back_to_back_split_merge_oscillation` proves the `4x` byte hysteresis gap and post-transition age cooldown prevent immediate split/merge oscillation.
- `Hitch.KV.read_set_guard_holds_on_observed_snapshot` proves `readSetGuard` succeeds on an unchanged point-key observation (present revision or absent key).
- `Hitch.KV.read_set_guard_rejects_changed_observation_on_prewrite` proves `Prewrite` rejects any key whose presence or revision changed since `readSetGuard` observed it.
- `Hitch.KV.read_set_prevents_cross_shard_write_skew` proves two cross-shard `2PC` transactions guarding each other's written keys via `readSetGuard` cannot both commit from snapshots prior to each other's commits.
- `Hitch.KV.batched_timestamp_allocation_monotone_and_within_u64` proves `AllocateTimestamp(count, min_after_ts)` allocates strictly ordered `uint64` timestamps above `max(highWater, min_after_ts)` and advances `highWater` monotonically.
- `Hitch.KV.sequential_timestamp_batches_never_overlap` proves sequential timestamp batches never overlap.
- `Hitch.KV.single_step_commit_timestamp_satisfies_two_phase_bounds` proves allocating with `min_after_ts = max(start_ts, minCommitTimestamp - 1)` satisfies `start_ts < commit_ts` and `minCommitTimestamp <= commit_ts` in a single `Catalog` step.
- `Hitch.KV.invalid_pushed_primary_status_rejected` proves Secondary lock resolution rejects pushed Primary proofs with mismatched attempt, incarnation, `start_ts`, or invalid `commit_ts` bounds.
- `Hitch.KV.pushed_primary_resolution_matches_pull_and_preserves_immutability` proves Primary-pushed `BatchResolveLocks` is state-equivalent to pull-based `BatchGetTerminalPrimaryStatus` and preserves Primary terminal immutability.
- `Hitch.KV.pushed_resolution_preserves_point_in_time_visibility` proves Secondary lock cleanup preserves point-in-time MVCC visibility at every read timestamp.
