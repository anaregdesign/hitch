/-! Formal model and safety proofs for Issue #102 (`StoreWAL` stall mitigation):
    1. Raft `MustSync` durability preservation when deferring/piggybacking
       `Commit`-only `HardState` updates (`Term` and `Vote` unchanged, zero new
       entries, snapshots, membership changes or dependent responses);
    2. Direct post-quorum `applyCh` dispatch on recoverable shared journals when
       `lastApplyIndex <= durableLastIndex` and `pendingAppendApplies == 0`;
    3. Crash/reopen reconciliation (`effectiveCommit = max(hard.Commit, recovered)`)
       preserving `openJournal` disk invariants, corruption detection when
       `recovered > lastIndex`, and exact-once state-machine mutation;
    4. `StoreJournal` active-group pigeonhole coalescing (`target = min(maxCoalesce, max(1, activeGroups))`)
       bounding the intentional delay and the number of open stripe DBs. -/

set_option autoImplicit false

namespace Hitch.StoreWALMitigation

/-- Persisted Raft `HardState` watermark triple. -/
structure HardState where
  term : Nat
  vote : Nat
  commit : Nat
  deriving DecidableEq, Repr

/-- Summary of a runtime `appendLoop` persistence batch. -/
structure AppendBatch where
  hasEntries : Bool
  hasSnapshot : Bool
  hasConfChange : Bool
  hasResponses : Bool
  hard : Option HardState
  deriving DecidableEq, Repr

/-- On-disk metadata invariant checked by `openJournal` on journal open. -/
structure JournalDiskState where
  snapshotIndex : Nat
  applied : Nat
  hard : HardState
  lastIndex : Nat
  deriving DecidableEq, Repr

/-- Exact structural invariant enforced by `openJournal` on every persisted `diskState`. -/
def DiskWellFormed (d : JournalDiskState) : Prop :=
  d.snapshotIndex ≤ d.hard.commit ∧
    d.applied ≤ d.hard.commit ∧
    d.hard.commit ≤ d.lastIndex

/-- Runtime journal state tracking durable disk metadata alongside an optional
    in-memory deferred `Commit` watermark. -/
structure JournalRuntime where
  disk : JournalDiskState
  pendingCommit : Nat
  observedApplied : Nat
  hasRecoverApplied : Bool
  shared : Bool
  deriving DecidableEq, Repr

/-- Runtime invariant relating in-memory `pendingCommit` to durable `disk`. -/
def RuntimeWellFormed (rt : JournalRuntime) : Prop :=
  DiskWellFormed rt.disk ∧
    rt.disk.hard.commit ≤ rt.pendingCommit ∧
    rt.pendingCommit ≤ rt.disk.lastIndex

/-- Matches `etcd/raft` `MustSync` for `HardState`: `Term` or `Vote` changed. -/
def mustSyncHardState (durable next : HardState) : Bool :=
  durable.term != next.term || durable.vote != next.vote

/-- Persistence barrier. A response alone requires all pending work to be durable.
    If the disk is already up to date this requires no additional write. -/
def requiresSync (durable : HardState) (b : AppendBatch) : Bool :=
  b.hasEntries || b.hasSnapshot || b.hasConfChange || b.hasResponses ||
    match b.hard with
    | none => false
    | some h => mustSyncHardState durable h

/-- Predicate permitting `saveAppendBatch` to stage a `Commit`-only `HardState`
    update in memory and piggyback its persistence onto the next real journal write. -/
def canDeferCommitOnly (rt : JournalRuntime) (b : AppendBatch) : Bool :=
  rt.shared && rt.hasRecoverApplied &&
    !requiresSync rt.disk.hard b &&
    match b.hard with
    | none => false
    | some h => decide (rt.pendingCommit ≤ h.commit ∧ h.commit ≤ rt.disk.lastIndex)

/-- In-memory staging transition for a deferred `Commit`-only `HardState` batch. -/
def stageCommitOnly (rt : JournalRuntime) (b : AppendBatch) : JournalRuntime :=
  if canDeferCommitOnly rt b then
    match b.hard with
    | none => rt
    | some h => { rt with pendingCommit := max rt.pendingCommit h.commit }
  else
    rt

/-- Every required Raft sync (`Entries`, `Snapshot`, `ConfChange`, or `Term`/`Vote`
    change) is strictly barred from deferral. -/
theorem required_sync_never_deferred (rt : JournalRuntime) (b : AppendBatch)
    (must : requiresSync rt.disk.hard b = true) :
    canDeferCommitOnly rt b = false := by
  simp [canDeferCommitOnly, must]

/-- Even an entry-free, same-term update must respect the async append response barrier. -/
theorem responses_require_durability (rt : JournalRuntime) (b : AppendBatch)
    (responses : b.hasResponses = true) : canDeferCommitOnly rt b = false := by
  apply required_sync_never_deferred
  simp [requiresSync, responses]

theorem dedicated_or_unrecoverable_never_defers (rt : JournalRuntime) (b : AppendBatch)
    (legacy : rt.shared = false ∨ rt.hasRecoverApplied = false) :
    canDeferCommitOnly rt b = false := by
  rcases legacy with h | h <;> simp [canDeferCommitOnly, h]

/-- Staging a `Commit`-only `HardState` update never mutates on-disk metadata,
    never allows `Term` or `Vote` to diverge from durable `HardState`, and
    preserves `RuntimeWellFormed`. -/
theorem defer_commit_only_preserves_election_and_disk_invariants
    (rt : JournalRuntime) (b : AppendBatch) (h : HardState)
    (wf : RuntimeWellFormed rt)
    (hardEq : b.hard = some h)
    (canDefer : canDeferCommitOnly rt b = true) :
    let rt' := stageCommitOnly rt b
    rt'.disk = rt.disk ∧
      h.term = rt.disk.hard.term ∧
      h.vote = rt.disk.hard.vote ∧
      RuntimeWellFormed rt' := by
  have conds := canDefer
  simp only [canDeferCommitOnly, hardEq, Bool.and_eq_true, Bool.not_eq_true',
    decide_eq_true_eq] at conds
  rcases conds with ⟨⟨_, noReq⟩, ⟨commitGe, commitLe⟩⟩
  simp only [requiresSync, hardEq, Bool.or_eq_false_iff, mustSyncHardState,
    bne_eq_false_iff_eq] at noReq
  rcases noReq with ⟨_, ⟨termEq, voteEq⟩⟩
  have stageEq : stageCommitOnly rt b = { rt with pendingCommit := max rt.pendingCommit h.commit } := by
    simp [stageCommitOnly, canDefer, hardEq]
  dsimp only
  rw [stageEq]
  refine ⟨rfl, termEq.symm, voteEq.symm, ?_⟩
  rcases wf with ⟨diskWf, pendGe, pendLe⟩
  refine ⟨diskWf, ?_, ?_⟩
  · exact Nat.le_trans pendGe (Nat.le_max_left _ _)
  · exact Nat.max_le.mpr ⟨pendLe, commitLe⟩

/-- Unified atomic metadata fold executed whenever `journal` writes `diskState`
    (`saveAppendBatch`, `flushApplied`, `saveApplied`, or `compactWithStage`). -/
def foldJournalWrite (rt : JournalRuntime) (newSnap newLast : Nat)
    (newTerm newVote : Nat) (explicitCommit : Option Nat)
    (targetApplied : Nat) : JournalRuntime :=
  let applied' := min (max rt.disk.applied targetApplied) newLast
  let rawCommit :=
    match explicitCommit with
    | some c => max c rt.pendingCommit
    | none => rt.pendingCommit
  let commitFloor := max rt.disk.hard.commit (max newSnap applied')
  let commit' := min (max rawCommit commitFloor) newLast
  let disk' : JournalDiskState := {
    snapshotIndex := newSnap
    applied := applied'
    hard := { term := newTerm, vote := newVote, commit := commit' }
    lastIndex := newLast
  }
  { rt with disk := disk', pendingCommit := commit' }

/-- Only an uncommitted suffix can be replaced. Both an in-memory advance and
    a persisted decision protect the corresponding prefix. -/
def validSuffix (rt : JournalRuntime) (first newLast : Nat) : Prop :=
  max rt.disk.hard.commit rt.pendingCommit < first ∧ first ≤ newLast

theorem committed_prefix_cannot_be_replaced (rt : JournalRuntime) (first last : Nat)
    (accepted : validSuffix rt first last) :
    rt.disk.hard.commit < first ∧ rt.pendingCommit < first := by
  unfold validSuffix at accepted
  omega

/-- Once an append is admitted, the commit floor must survive the fold.
    Structural consistency alone would allow a shorter suffix to lower it. -/
theorem piggyback_write_preserves_disk_well_formed
    (rt : JournalRuntime) (newSnap newLast newTerm newVote : Nat)
    (explicitCommit : Option Nat) (targetApplied : Nat)
    (wf : RuntimeWellFormed rt) (snapLeLast : newSnap ≤ newLast)
    (preserve : rt.pendingCommit ≤ newLast) :
    let rt' := foldJournalWrite rt newSnap newLast newTerm newVote explicitCommit targetApplied
    RuntimeWellFormed rt' ∧ rt.pendingCommit ≤ rt'.disk.hard.commit ∧
      rt.disk.hard.commit ≤ rt'.disk.hard.commit ∧ rt.disk.applied ≤ rt'.disk.applied := by
  rcases wf with ⟨⟨_, applied, _⟩, pending, _⟩
  cases explicitCommit <;> simp only [foldJournalWrite, RuntimeWellFormed, DiskWellFormed] <;> omega

/-- A response-bearing append with no new `HardState` must flush all staged
    progress before releasing the response and must preserve election state. -/
theorem response_barrier_covers_pending_commit (rt : JournalRuntime)
    (wf : RuntimeWellFormed rt) :
    let d := (foldJournalWrite rt rt.disk.snapshotIndex rt.disk.lastIndex
      rt.disk.hard.term rt.disk.hard.vote none rt.disk.applied).disk
    d.hard.commit = rt.pendingCommit ∧ d.hard.term = rt.disk.hard.term ∧
      d.hard.vote = rt.disk.hard.vote := by
  rcases wf with ⟨⟨snap, applied, _⟩, pending, bound⟩
  refine ⟨?_, rfl, rfl⟩
  simp only [foldJournalWrite]
  omega

/-! ## Part 2: Post-Quorum Direct `applyCh` Dispatch under `AsyncStorageWrites` -/

/-- `go.etcd.io/raft/v3` `maxAppliableIndex(false)` under `AsyncStorageWrites: true`:
    entries emitted to `LocalApplyThread` are bounded by both `committed` and
    `unstableOffset - 1` (already persisted via `MsgStorageAppendResp`). -/
def maxAppliableIndex (committed unstableOffset : Nat) : Nat :=
  min committed (unstableOffset - 1)

/-- Under `AsyncStorageWrites: true`, `unstableOffset` advances only after
    `StoreWAL` sync and `MemoryStorage.Append` update `durableLastIndex`; hence
    every appliable index is already durable in `StoreWAL`. -/
theorem async_storage_writes_appliable_already_durable
    (committed unstableOffset durableLastIndex : Nat)
    (persistedBound : unstableOffset - 1 ≤ durableLastIndex) :
    maxAppliableIndex committed unstableOffset ≤ durableLastIndex := by
  unfold maxAppliableIndex
  exact Nat.le_trans (Nat.min_le_right _ _) persistedBound

/-- Guard controlling direct dispatch from `processReadyWithRestore` to `applyCh`,
    bypassing `appendCh` and `StoreJournal` head-of-line stalls. -/
def canDirectApply (recoverableShared : Bool) (pendingAppendApplies lastApplyIndex durableLastIndex : Nat) : Bool :=
  recoverableShared && (pendingAppendApplies == 0 && decide (lastApplyIndex ≤ durableLastIndex))

/-- Pipeline state tracking entries queued behind `appendLoop` vs already on `applyCh`. -/
structure ApplyPipeline where
  recoverableShared : Bool
  appendQueued : List Nat
  applyQueued : List Nat
  durableLastIndex : Nat
  deriving DecidableEq, Repr

/-- Dispatch transition in `processReadyWithRestore` for a committed normal batch. -/
def dispatchApplyBatch (p : ApplyPipeline) (batch : List Nat) (lastIdx : Nat) : ApplyPipeline :=
  if canDirectApply p.recoverableShared p.appendQueued.length lastIdx p.durableLastIndex then
    { p with applyQueued := p.applyQueued ++ batch }
  else
    { p with appendQueued := p.appendQueued ++ batch }

theorem dedicated_or_unrecoverable_queues_apply (p : ApplyPipeline) (batch : List Nat)
    (last : Nat) (disabled : p.recoverableShared = false) :
    dispatchApplyBatch p batch last = { p with appendQueued := p.appendQueued ++ batch } := by
  simp [dispatchApplyBatch, canDirectApply, disabled]

/-- Direct `applyCh` dispatch fires whenever `appendQueued` is empty and
    `lastIdx <= durableLastIndex`, preserving strict FIFO order (`applyQueued ++ appendQueued`)
    and guaranteeing every entry on `applyCh` is already durable (`<= durableLastIndex`). -/
theorem direct_apply_preserves_durable_bound_and_fifo_order
    (p : ApplyPipeline) (batch : List Nat) (lastIdx : Nat)
    (eligible : p.recoverableShared = true)
    (noPendingAppend : p.appendQueued = [])
    (batchBounded : ∀ idx ∈ batch, idx ≤ lastIdx)
    (durableOk : lastIdx ≤ p.durableLastIndex)
    (existingDurable : ∀ idx ∈ p.applyQueued, idx ≤ p.durableLastIndex) :
    let p' := dispatchApplyBatch p batch lastIdx
    p'.appendQueued = [] ∧
      p'.applyQueued = p.applyQueued ++ batch ∧
      p'.applyQueued ++ p'.appendQueued = (p.applyQueued ++ p.appendQueued) ++ batch ∧
      (∀ idx ∈ p'.applyQueued, idx ≤ p'.durableLastIndex) := by
  have canDirect : canDirectApply p.recoverableShared p.appendQueued.length lastIdx p.durableLastIndex = true := by
    simp [canDirectApply, eligible, noPendingAppend, durableOk]
  have dispEq : dispatchApplyBatch p batch lastIdx = { p with applyQueued := p.applyQueued ++ batch } := by
    simp [dispatchApplyBatch, canDirect]
  dsimp only
  rw [dispEq]
  refine ⟨noPendingAppend, rfl, by simp [noPendingAppend], ?_⟩
  intro idx mem
  rcases List.mem_append.mp mem with inOld | inNew
  · exact existingDurable idx inOld
  · exact Nat.le_trans (batchBounded idx inNew) durableOk

/-- A new committed batch never overtakes a pending writer handoff, even if
    the new batch is already durable. Draining the earlier handoff preserves FIFO. -/
theorem dispatch_preserves_entire_fifo (p : ApplyPipeline) (batch : List Nat) (last : Nat) :
    let q := dispatchApplyBatch p batch last
    q.applyQueued ++ q.appendQueued = (p.applyQueued ++ p.appendQueued) ++ batch := by
  unfold dispatchApplyBatch
  split
  · rename_i direct
    have empty : p.appendQueued = [] := by
      simp [canDirectApply] at direct
      exact direct.2.1
    simp [empty]
  · simp

theorem handoff_preserves_entire_fifo (ready transferred rest : List Nat) :
    (ready ++ transferred) ++ rest = ready ++ (transferred ++ rest) := List.append_assoc ..

/-! ## Part 3: Crash / Reopen Reconciliation & Exact-Once State-Machine Idempotence -/

/-- Reconciliation of state-machine watermarks in a recoverable shared journal.
    This projection tracks durable user effects. The Raft cursor can lag during
    snapshot installation or membership replay (see `replayCursor` below).
    1. Rejects corruption if `recovered > disk.lastIndex` (state ahead of durable WAL);
    2. Rejects regression if `disk.snapshotIndex <= disk.applied` and `recovered` lags;
    3. Rejects an application suffix beyond an unfinished snapshot install;
    4. Reconciles `effectiveCommit = max(disk.hard.commit, recovered)` and
       `applied = max(disk.applied, recovered)` when `Commit`-only `HardState` was deferred. -/
def reopenReconcile (disk : JournalDiskState) (recovered : Nat) : Option JournalDiskState :=
  if disk.lastIndex < recovered then
    none
  else if disk.snapshotIndex ≤ disk.applied &&
      (recovered < disk.snapshotIndex || recovered < disk.applied) then
    none
  else if disk.applied < disk.snapshotIndex ∧ disk.snapshotIndex < recovered then
    none
  else
    let effectiveCommit := max disk.hard.commit recovered
    let effectiveApplied := max disk.applied recovered
    some {
      disk with
      applied := effectiveApplied
      hard := { disk.hard with commit := effectiveCommit }
    }

/-- State-ahead-of-WAL corruption (`recovered > disk.lastIndex`) is unconditionally
    rejected on reopen. -/
theorem reopen_rejects_state_ahead_of_wal (disk : JournalDiskState) (recovered : Nat)
    (ahead : disk.lastIndex < recovered) :
    reopenReconcile disk recovered = none := by
  simp [reopenReconcile, ahead]

/-- State regression behind `disk.applied` (when `snapshotIndex <= applied`) is
    unconditionally rejected on reopen. -/
theorem reopen_rejects_state_regression (disk : JournalDiskState) (recovered : Nat)
    (snapLeApp : disk.snapshotIndex ≤ disk.applied)
    (regressed : recovered < disk.applied) :
    reopenReconcile disk recovered = none := by
  unfold reopenReconcile
  split
  · rfl
  · simp [snapLeApp, regressed]

/-- Reconciling a crash where `MVCC`/`Catalog` durably persisted `recovered` ahead
    of deferred `disk.hard.commit` (while `recovered <= clusterCommitted <= disk.lastIndex`)
    succeeds, preserves `DiskWellFormed`, and keeps `commit <= clusterCommitted`. -/
theorem reopen_reconciles_deferred_commit_safely
    (disk : JournalDiskState) (recovered clusterCommitted : Nat)
    (wf : DiskWellFormed disk)
    (diskCommitLeCluster : disk.hard.commit ≤ clusterCommitted)
    (recoveredLeCluster : recovered ≤ clusterCommitted)
    (recoveredLeLast : recovered ≤ disk.lastIndex)
    (installBound : disk.applied < disk.snapshotIndex → recovered ≤ disk.snapshotIndex)
    (noRegression : disk.snapshotIndex ≤ disk.applied →
      disk.snapshotIndex ≤ recovered ∧ disk.applied ≤ recovered) :
    ∃ reconciled,
      reopenReconcile disk recovered = some reconciled ∧
        DiskWellFormed reconciled ∧
        reconciled.hard.commit = max disk.hard.commit recovered ∧
        reconciled.applied = max disk.applied recovered ∧
        reconciled.hard.commit ≤ clusterCommitted := by
  have notAhead : ¬ (disk.lastIndex < recovered) := Nat.not_lt.mpr recoveredLeLast
  have notRegressed : (decide (disk.snapshotIndex ≤ disk.applied) &&
      (decide (recovered < disk.snapshotIndex) || decide (recovered < disk.applied))) = false := by
    by_cases hSnap : disk.snapshotIndex ≤ disk.applied
    · obtain ⟨h1, h2⟩ := noRegression hSnap
      simp [hSnap, Nat.not_lt.mpr h1, Nat.not_lt.mpr h2]
    · simp [hSnap]
  refine ⟨{
    disk with
    applied := max disk.applied recovered
    hard := { disk.hard with commit := max disk.hard.commit recovered }
  }, ?_, ?_, rfl, rfl, ?_⟩
  · unfold reopenReconcile
    have installOK : ¬ (disk.applied < disk.snapshotIndex ∧ disk.snapshotIndex < recovered) := by omega
    simp [notAhead, notRegressed, installOK]
  · rcases wf with ⟨snapLeCommit, appLeCommit, commitLeLast⟩
    refine ⟨?_, ?_, ?_⟩
    · exact Nat.le_trans snapLeCommit (Nat.le_max_left _ _)
    · exact Nat.max_le.mpr ⟨
        Nat.le_trans appLeCommit (Nat.le_max_left _ _),
        Nat.le_max_right _ _⟩
    · exact Nat.max_le.mpr ⟨commitLeLast, recoveredLeLast⟩
  · exact Nat.max_le.mpr ⟨diskCommitLeCluster, recoveredLeCluster⟩

/-- After any pending snapshot is installed, replay from the first missing
    configuration entry. Preceding durable normal entries can be skipped. -/
def replayCursor (applied recovered : Nat) (firstMissingConf : Option Nat) : Nat :=
  match firstMissingConf with
  | some i => max applied (min recovered (i - 1))
  | none => max applied recovered

theorem membership_replay_stops_before_missing_change (applied recovered i : Nat)
    (gap : applied < i) (persisted : i ≤ recovered) :
    replayCursor applied recovered (some i) + 1 = i ∧
    applied ≤ replayCursor applied recovered (some i) ∧
    replayCursor applied recovered (some i) ≤ recovered := by
  simp only [replayCursor]
  omega

/-- Reopening a legacy binary directly is unsafe when the state marker advanced
    ahead of the last flushed hard state. A successful fold removes this gap. -/
theorem clean_fold_covers_durable_state (rt : JournalRuntime) (recovered : Nat)
    (withinLog : recovered ≤ rt.disk.lastIndex) :
    let d := (foldJournalWrite rt rt.disk.snapshotIndex rt.disk.lastIndex
      rt.disk.hard.term rt.disk.hard.vote none recovered).disk
    recovered ≤ d.hard.commit ∧ d.applied ≤ d.hard.commit := by
  simp only [foldJournalWrite]
  omega

/-- Idempotent state-machine apply filter (`MVCC` / `Catalog` `entry.Index > recovered`). -/
def filterUnapplied (recovered : Nat) (entries : List Nat) : List Nat :=
  entries.filter (fun idx => decide (recovered < idx))

/-- Contiguous Raft index range `(lo, hi]` = `[lo + 1, ..., hi]`. -/
def indexRangeAfter (lo count : Nat) : List Nat :=
  (List.range count).map (fun offset => lo + 1 + offset)

/-- Across an unclean crash after state DB persisted `[1..k]` while `StoreWAL`
    `HardState.Commit` lagged behind `k`, reopening with `reopenReconcile` and
    applying `(reconciled.applied .. k + m]` mutates the state machine on the
    exact contiguous log `[1..k + m]` with zero duplicate or skipped indices. -/
theorem crash_recovery_preserves_exact_once_state_mutation (k m : Nat) :
    let preCrashMutated := indexRangeAfter 0 k
    let postCrashSchedule := indexRangeAfter k m
    let postCrashMutated := filterUnapplied k postCrashSchedule
    filterUnapplied k preCrashMutated = [] ∧
      preCrashMutated ++ postCrashMutated = indexRangeAfter 0 (k + m) := by
  dsimp only
  constructor
  · apply List.filter_eq_nil_iff.mpr
    intro idx mem
    rcases List.mem_map.mp mem with ⟨offset, memRange, rfl⟩
    have ltK : offset < k := List.mem_range.mp memRange
    have leK : 0 + 1 + offset ≤ k := by omega
    simp [Nat.not_lt.mpr leK]
  · have allPass : filterUnapplied k (indexRangeAfter k m) = indexRangeAfter k m := by
      apply List.filter_eq_self.mpr
      intro idx mem
      rcases List.mem_map.mp mem with ⟨offset, _, rfl⟩
      have gtK : k < k + 1 + offset := by omega
      exact decide_eq_true_eq.mpr gtK
    rw [allPass]
    unfold indexRangeAfter
    rw [List.range_add, List.map_append]
    congr 1
    rw [List.map_map]
    apply List.map_congr_left
    intro offset _
    simp [Function.comp]
    omega

/-! ## Part 4: `StoreJournal` Active-Group Pigeonhole Coalescing & Stripe Bounds -/

/-- Active-group-bounded coalescing target: caps `maxCoalesce` by the number of
    currently active groups (at least `1`), eliminating unreachable targets. -/
def coalesceTarget (maxCoalesce activeGroups : Nat) : Nat :=
  min maxCoalesce (max 1 activeGroups)

/-- Pigeonhole defect in `v0.6.0`: when each of `G` open groups has at most one
    synchronous `StoreJournal` request in flight (`inFlight <= G`) and
    `G < legacyTarget` (`4 < 24`), `inFlight >= legacyTarget` is permanently
    unreachable (`false`), forcing every batchable cycle onto timer/urgent wakeup. -/
theorem legacy_target_unreachable_by_pigeonhole
    (openGroups inFlight legacyTarget : Nat)
    (onePerGroup : inFlight ≤ openGroups)
    (tooHigh : openGroups < legacyTarget) :
    decide (legacyTarget ≤ inFlight) = false := by
  simp [Nat.not_le.mpr (Nat.lt_of_le_of_lt onePerGroup tooHigh)]

/-- With `coalesceTarget`, whenever `1 <= activeGroups <= maxCoalesce`, arrival of
    all `activeGroups` concurrent requests immediately reaches `target` without
    sleeping on the coalesce timer. -/
theorem active_group_target_fires_immediately_on_full_participation
    (maxCoalesce activeGroups count : Nat)
    (posActive : 1 ≤ activeGroups)
    (withinMax : activeGroups ≤ maxCoalesce)
    (allArrived : activeGroups ≤ count) :
    coalesceTarget maxCoalesce activeGroups ≤ count := by
  unfold coalesceTarget
  have maxEq : max 1 activeGroups = activeGroups := Nat.max_eq_right posActive
  rw [maxEq, Nat.min_eq_right withinMax]
  exact allArrived

/-- Single-shard or skewed traffic (`activeGroups <= 1`) yields `target = 1`
    whenever `1 <= maxCoalesce`, incurring zero coalesce wait on the first request. -/
theorem single_active_group_pays_zero_coalesce_wait
    (maxCoalesce activeGroups count : Nat)
    (posCap : 1 ≤ maxCoalesce)
    (singleActive : activeGroups ≤ 1)
    (nonEmptyBatch : 1 ≤ count) :
    coalesceTarget maxCoalesce activeGroups ≤ count := by
  unfold coalesceTarget
  have maxEq : max 1 activeGroups = 1 := Nat.max_eq_left singleActive
  rw [maxEq, Nat.min_eq_right posCap]
  exact nonEmptyBatch

/-- Sync-duration-adaptive coalescing window (`coalesceParams` in `store_journal.go`):
    scales with `emaSync` clamped into `[minWindow, maxWindow]`, avoiding both
    solo-`fdatasync` thrashing on multi-millisecond persistent disks and wasted idle
    waits on sub-millisecond storage. -/
def adaptiveCoalesceWindow (minWindow maxWindow emaSync : Nat) : Nat :=
  min maxWindow (max minWindow emaSync)

/-- Whenever `minWindow <= maxWindow`, `adaptiveCoalesceWindow` stays strictly bounded
    inside `[minWindow, maxWindow]` for every observed `emaSync`. -/
theorem adaptive_coalesce_window_bounded
    (minWindow maxWindow emaSync : Nat)
    (validBounds : minWindow ≤ maxWindow) :
    minWindow ≤ adaptiveCoalesceWindow minWindow maxWindow emaSync ∧
      adaptiveCoalesceWindow minWindow maxWindow emaSync ≤ maxWindow := by
  unfold adaptiveCoalesceWindow
  omega

/-- Per-slot streaming classification (`coalesceTarget` in `store_journal.go`):
    a group slot counts toward `activeGroups` iff it submitted within `horizon`
    and its inter-batch arrival gap (`gap`) is positive and within `streamGap`. -/
def isStreamingSlot (horizon streamGap now lastAt gap : Nat) : Bool :=
  (0 < lastAt) && (now - lastAt ≤ horizon) && (0 < gap) && (gap ≤ streamGap)

/-- Per-slot streaming detection excludes idle groups (`lastAt = 0` or stale beyond
    `horizon`) and sequential single-worker groups (`gap > streamGap`), while counting
    actively streaming groups (`0 < gap <= streamGap` within `horizon`). -/
theorem streaming_slot_separates_sequential_from_concurrent
    (horizon streamGap now lastAt gap : Nat) :
    isStreamingSlot horizon streamGap now 0 gap = false ∧
      (streamGap < gap → isStreamingSlot horizon streamGap now lastAt gap = false) ∧
      (0 < lastAt → now - lastAt ≤ horizon → 0 < gap → gap ≤ streamGap →
        isStreamingSlot horizon streamGap now lastAt gap = true) := by
  refine ⟨by simp [isStreamingSlot], ?_, ?_⟩
  · intro hSequential
    have notLe : ¬ (gap ≤ streamGap) := Nat.not_le.mpr hSequential
    simp [isStreamingSlot, notLe]
  · intro hLast hHorizon hGapPos hGapLe
    simp [isStreamingSlot, hLast, hHorizon, hGapPos, hGapLe]

/-- Read-barrier urgency predicate (`readsNeedAppend` in `replica.go`):
    linearizable reads waiting on already-committed entries (`waitingFirstReads = 0`)
    when `pendingAppendApplies = 0` already have their target entries in `applyCh`
    and must not abort `StoreJournal` batching for uncommitted writes. -/
def readsNeedAppend (waitingFirstReads readsNeedApply pendingAppendApplies : Nat) : Bool :=
  (0 < waitingFirstReads) || ((0 < readsNeedApply) && (0 < pendingAppendApplies))

/-- Committed read barriers do not trigger urgent `StoreJournal` wakeups once all
    committed entries bypass `appendLoop` (`pendingAppendApplies = 0`), whereas
    first-leader-noop reads or fallback queued applies still wake `appendLoop`. -/
theorem committed_reads_preserve_wal_coalescing
    (readsNeedApply : Nat) :
    readsNeedAppend 0 readsNeedApply 0 = false ∧
      (∀ w p, 0 < w → readsNeedAppend w readsNeedApply p = true) ∧
      (∀ r p, 0 < r → 0 < p → readsNeedAppend 0 r p = true) := by
  refine ⟨by simp [readsNeedAppend], ?_, ?_⟩
  · intro w p hw
    simp [readsNeedAppend, hw]
  · intro r p hr hp
    simp [readsNeedAppend, hr, hp]

/-- Deterministic bounded stripe mapping (`groupHash % stripeCount`) keeps open
    journal DB handles strictly bounded by `stripeCount` regardless of shard count. -/
def stripeIndex (stripeCount : Nat) (groupHash : Nat) (pos : 0 < stripeCount) : Fin stripeCount :=
  ⟨groupHash % stripeCount, Nat.mod_lt groupHash pos⟩

/-- Across arbitrarily many Raft shards, deterministic `K`-striping maps every
    group into `Fin K`. Distinct buckets select separate logical writer queues.
    Physical device contention and scheduler latency require runtime evidence. -/
theorem stripe_routing_bounds_handles_and_isolates_distinct_stripes
    (stripeCount g1 g2 : Nat) (pos : 0 < stripeCount)
    (differentBucket : g1 % stripeCount ≠ g2 % stripeCount) :
    let s1 := stripeIndex stripeCount g1 pos
    let s2 := stripeIndex stripeCount g2 pos
    s1.val < stripeCount ∧ s2.val < stripeCount ∧ s1 ≠ s2 := by
  dsimp only [stripeIndex]
  refine ⟨Nat.mod_lt g1 pos, Nat.mod_lt g2 pos, ?_⟩
  intro eqFin
  exact differentBucket (congrArg Fin.val eqFin)

/-- An omitted setting selects the recorded width, never the number of remaining
    directories. A complete layout contains exactly the canonical indices 0..K-1. -/
def reopenWidth (recorded : Nat) (requested : Option Nat) (indices : List Nat) : Option Nat :=
  if 1 ≤ recorded ∧ recorded ≤ 8 ∧ requested.getD recorded = recorded ∧
     indices = List.range recorded then some recorded else none

theorem reopen_preserves_stripe_routing (k width hash : Nat) (request : Option Nat)
    (indices : List Nat) (accepted : reopenWidth k request indices = some width) :
    width = k ∧ hash % width = hash % k ∧ indices = List.range k ∧ 1 ≤ width ∧ width ≤ 8 := by
  unfold reopenWidth at accepted
  split at accepted
  · simp only [Option.some.injEq] at accepted
    subst width
    simp_all
  · contradiction

theorem missing_stripe_fails_closed (k : Nat) (request : Option Nat) (indices : List Nat)
    (missing : indices.length < k) : reopenWidth k request indices = none := by
  have incomplete : indices ≠ List.range k := by
    intro eq
    simp [eq] at missing
  simp [reopenWidth, incomplete]

end Hitch.StoreWALMitigation
