import Hitch.KV
import Hitch.Topology
import Hitch.Operations.Backup

/-! Online non-quiesced cluster backup at a pinned `backup_ts` cut, bounded-TTL
    MVCC GC safe-point pins, non-blocking `ReadFence(backup_ts)` shard export, and
    cursor-based range assembly across concurrent `SplitShard` and `MergeShard`
    transitions. -/

set_option autoImplicit false

namespace Hitch.Operations.OnlineBackup

open Hitch.KV
open Hitch.Topology (Position physicalPosition belowStop)
open Hitch.Operations.Backup (Group KeyRange Row shardLayoutFrom
  shard_layout_covers_each_physical_key_exactly_once digestFrames)

structure BackupPin where
  id : String
  backupTs : Nat
  expiresAt : Nat
  deriving DecidableEq, Repr

structure BackupCatalog where
  highWater : Nat
  pins : List BackupPin
  deriving DecidableEq, Repr

def exportAllowed (pin : BackupPin) (id : String) (cut now : Nat) : Bool :=
  pin.id == id && pin.backupTs == cut && now < pin.expiresAt

theorem export_requires_live_cut (pin : BackupPin) (id : String) (cut now : Nat)
    (authorized : exportAllowed pin id cut now = true) :
    pin.id = id ∧ pin.backupTs = cut ∧ now < pin.expiresAt := by
  simpa [exportAllowed, and_assoc] using authorized

def reclaimExpiredPins (catalog : BackupCatalog) (now : Nat) : BackupCatalog :=
  { catalog with pins := catalog.pins.filter fun pin => decide (now < pin.expiresAt) }

/-- IDs are opaque equality tokens after wire length and incarnation checks.
    Pin order is immaterial. A new TTL only takes effect on allocation or Renew. -/
def liveBackupPin (catalog : BackupCatalog) (id : String) (now : Nat) : Option BackupPin :=
  (reclaimExpiredPins catalog now).pins.find? (fun pin => pin.id == id)

def validBackupLease (now ttl : Nat) : Prop :=
  0 < now ∧ 0 < ttl ∧ ttl ≤ 86400000 ∧ now + ttl < 18446744073709551616

instance (now ttl : Nat) : Decidable (validBackupLease now ttl) := by
  unfold validBackupLease
  infer_instance

def beginOnlineBackup (catalog : BackupCatalog) (id : String) (now ttl : Nat) :
    Option (BackupCatalog × BackupPin) :=
  if validBackupLease now ttl then
    let active := reclaimExpiredPins catalog now
    match liveBackupPin catalog id now with
    | some pin =>
      if Backup.validBackupTimestamp pin.backupTs then some (active, pin) else none
    | none =>
      let cut := catalog.highWater + 1
      if active.pins.length < 64 ∧ Backup.validBackupTimestamp cut then
        let pin : BackupPin := ⟨id, cut, now + ttl⟩
        some (⟨cut, pin :: active.pins⟩, pin)
      else none
  else none

theorem active_backup_retry_preserves_cut (catalog : BackupCatalog)
    (id : String) (now ttl : Nat) (pin : BackupPin)
    (valid : validBackupLease now ttl)
    (found : liveBackupPin catalog id now = some pin)
    (loadable : Backup.validBackupTimestamp pin.backupTs = true) :
    beginOnlineBackup catalog id now ttl = some (reclaimExpiredPins catalog now, pin) ∧
      (reclaimExpiredPins catalog now).highWater = catalog.highWater := by
  simp [beginOnlineBackup, valid, found, loadable, reclaimExpiredPins]

theorem begin_online_backup_cut_is_loadable (catalog next : BackupCatalog)
    (id : String) (now ttl : Nat) (pin : BackupPin)
    (started : beginOnlineBackup catalog id now ttl = some (next, pin)) :
    Backup.validBackupTimestamp pin.backupTs = true := by
  unfold beginOnlineBackup at started
  split at started <;> try contradiction
  cases lookup : liveBackupPin catalog id now <;> simp [lookup] at started
  · obtain ⟨⟨_, valid⟩, _, rfl⟩ := started
    exact valid
  · obtain ⟨valid, _, rfl⟩ := started
    exact valid

theorem begin_online_backup_allocates_above_high_water (catalog next : BackupCatalog)
    (id : String) (now ttl : Nat) (pin : BackupPin)
    (fresh : liveBackupPin catalog id now = none)
    (started : beginOnlineBackup catalog id now ttl = some (next, pin)) :
    catalog.highWater < pin.backupTs ∧
      next.highWater = pin.backupTs ∧
      now < pin.expiresAt ∧
      next.pins = pin :: (reclaimExpiredPins catalog now).pins ∧
      pin = ⟨id, catalog.highWater + 1, now + ttl⟩ ∧
      reserveTimestamps catalog.highWater 0 1 = some ⟨pin.backupTs, 1⟩ := by
  simp [beginOnlineBackup, fresh, validBackupLease, Backup.validBackupTimestamp] at started
  obtain ⟨⟨_, ttlPos, _⟩, ⟨_, bound⟩, rfl, rfl⟩ := started
  simp [reserveTimestamps, ttlPos, show catalog.highWater + 1 < 18446744073709551616 by omega]

theorem last_backup_cut_retries_but_cannot_be_replaced :
    let catalog : BackupCatalog := ⟨18446744073709551612, []⟩
    let id := "0123456789abcdef"
    let pin : BackupPin := ⟨id, 18446744073709551613, 6000⟩
    let next : BackupCatalog := ⟨pin.backupTs, [pin]⟩
    beginOnlineBackup catalog id 1000 5000 = some (next, pin) ∧
      beginOnlineBackup next id 1002 7000 = some (next, pin) ∧
      beginOnlineBackup next id 6000 5000 = none := by decide

def minActiveBackupTs : List BackupPin → Option Nat
  | [] => none
  | [pin] => some pin.backupTs
  | pin :: next :: rest =>
    (minActiveBackupTs (next :: rest)).map (fun tailMin => min pin.backupTs tailMin)

theorem active_backup_pin_bounds_min_active_ts (pins : List BackupPin) (pin : BackupPin)
    (active : pin ∈ pins) :
    ∃ floor, minActiveBackupTs pins = some floor ∧ floor ≤ pin.backupTs := by
  induction pins generalizing pin with
  | nil => simp at active
  | cons head tail ih =>
    cases tail with
    | nil =>
      simp only [List.mem_singleton] at active
      subst active
      exact ⟨pin.backupTs, rfl, Nat.le_refl _⟩
    | cons second rest =>
      obtain ⟨tailFloor, eqTail, _⟩ := ih second (List.mem_cons_self ..)
      refine ⟨min head.backupTs tailFloor, by simp [minActiveBackupTs, eqTail], ?_⟩
      rcases List.mem_cons.mp active with rfl | inTail
      · exact Nat.min_le_left _ _
      · obtain ⟨otherFloor, eqOther, boundOther⟩ := ih pin inTail
        rw [eqTail] at eqOther
        cases Option.some.inj eqOther
        exact Nat.le_trans (Nat.min_le_right _ _) boundOther

def readFloorPermitted (readFloor : Nat) (pins : List BackupPin) : Bool :=
  match minActiveBackupTs pins with
  | none => true
  | some minPin => decide (readFloor ≤ minPin)

def clampReadFloor (proposedFloor : Nat) (pins : List BackupPin) : Nat :=
  match minActiveBackupTs pins with
  | none => proposedFloor
  | some minPin => min proposedFloor minPin

theorem clamped_read_floor_is_permitted (proposedFloor : Nat) (pins : List BackupPin) :
    readFloorPermitted (clampReadFloor proposedFloor pins) pins = true := by
  unfold readFloorPermitted clampReadFloor
  cases minActiveBackupTs pins with
  | none => rfl
  | some minPin => simp [Nat.min_le_right]

theorem active_backup_pin_holds_mvcc_read_floor (pins : List BackupPin) (pin : BackupPin)
    (readFloor : Nat) (active : pin ∈ pins)
    (permitted : readFloorPermitted readFloor pins = true) :
    readFloor ≤ pin.backupTs := by
  obtain ⟨minPin, eqMin, minLePin⟩ := active_backup_pin_bounds_min_active_ts pins pin active
  simp [readFloorPermitted, eqMin] at permitted
  exact Nat.le_trans permitted minLePin

/-- The catalog represents a single incarnation. Compare the cut only after
    reclaiming expired pins. A failed comparison rejects the command. -/
def renewOnlineBackup (catalog : BackupCatalog) (id : String) (expected now ttl : Nat) :
    Option BackupCatalog :=
  let active := reclaimExpiredPins catalog now
  match active.pins.find? (fun pin => pin.id == id) with
  | none => none
  | some pin =>
    if pin.backupTs = expected ∧ 0 < expected ∧ validBackupLease now ttl then
      some { active with pins := active.pins.map fun p =>
        if p = pin then { p with expiresAt := max p.expiresAt (now + ttl) } else p }
    else none

def completeOnlineBackup (catalog : BackupCatalog) (id : String) (expected now : Nat) :
    Option BackupCatalog :=
  let active := reclaimExpiredPins catalog now
  match active.pins.find? (fun pin => pin.id == id) with
  | none => if 0 < expected ∧ 0 < now then some active else none
  | some pin =>
    if pin.backupTs = expected ∧ 0 < expected ∧ 0 < now then
      some { active with pins := active.pins.filter fun p => p != pin }
    else none

theorem renewal_requires_valid_lease (catalog next : BackupCatalog)
    (id : String) (expected now ttl : Nat)
    (renewed : renewOnlineBackup catalog id expected now ttl = some next) :
    validBackupLease now ttl := by
  simp only [renewOnlineBackup] at renewed
  split at renewed
  · contradiction
  · split at renewed
    · rename_i valid
      exact valid.2.2
    · contradiction

/-- Once an ID has been allocated a fresh cut, a delayed request from
    any earlier cut cannot renew or release the replacement, even after
    other pins have expired. -/
theorem reused_backup_id_fences_stale_client (catalog next : BackupCatalog)
    (id : String) (issued ttl stale now extension : Nat) (pin : BackupPin)
    (fresh : liveBackupPin catalog id issued = none)
    (started : beginOnlineBackup catalog id issued ttl = some (next, pin))
    (oldCut : stale ≤ catalog.highWater) (active : now < pin.expiresAt) :
    renewOnlineBackup next id stale now extension = none ∧
      completeOnlineBackup next id stale now = none := by
  obtain ⟨above, _, _, pins, rfl, _⟩ :=
    begin_online_backup_allocates_above_high_water catalog next id issued ttl pin fresh started
  have different : catalog.highWater + 1 ≠ stale := by omega
  simp only at active
  simp [renewOnlineBackup, completeOnlineBackup, reclaimExpiredPins, pins, active, different]

theorem expired_backup_pin_is_reclaimed (catalog : BackupCatalog) (pin : BackupPin) (now : Nat)
    (expired : pin.expiresAt ≤ now) :
    pin ∉ (reclaimExpiredPins catalog now).pins := by
  simp [reclaimExpiredPins, Nat.not_lt.mpr expired]

theorem crashed_backup_client_cannot_stall_mvcc_gc (catalog : BackupCatalog)
    (now proposedFloor : Nat)
    (allExpired : ∀ pin ∈ catalog.pins, pin.expiresAt ≤ now) :
    let reclaimed := reclaimExpiredPins catalog now
    reclaimed.pins = [] ∧
      minActiveBackupTs reclaimed.pins = none ∧
      clampReadFloor proposedFloor reclaimed.pins = proposedFloor ∧
      readFloorPermitted proposedFloor reclaimed.pins = true := by
  have emptyPins : (reclaimExpiredPins catalog now).pins = [] := by
    apply List.filter_eq_nil_iff.mpr
    intro pin member
    simp [Nat.not_lt.mpr (allExpired pin member)]
  refine ⟨emptyPins, ?_, ?_, ?_⟩ <;> simp [emptyPins, minActiveBackupTs, clampReadFloor, readFloorPermitted]

/-- Online backup never enters maintenance draining/sealing: client `1PC`, `2PC`,
    `ReadIndex`, and topology operations remain open throughout capture. -/
def onlineBackupAdmits (_ : BackupCatalog) (_ : Backup.Incoming) : Bool := true

theorem online_backup_keeps_foreground_admissions_open (catalog : BackupCatalog)
    (request : Backup.Incoming) :
    onlineBackupAdmits catalog request = true := rfl

theorem raise_fence_establishes_backup_bound (state : OnePhaseState) (backupTs : Nat) :
    backupTs ≤ (state.raiseFence backupTs).readFence := by
  simp [OnePhaseState.raiseFence, Nat.le_max_right]

theorem subsequent_one_phase_commits_strictly_above_backup_ts (state : OnePhaseState)
    (owner : PhysicalKey → Nat) (shard : Nat) (attempt : Attempt) (request : Request)
    (minimum timestamp backupTs : Nat)
    (fenced : backupTs ≤ state.readFence) :
    let result := onePhase state owner shard attempt request minimum timestamp
    result.2.records = state.records ∨
      (backupTs < timestamp ∧
        result.2.records = applyAll state.records request ⟨attempt.incarnation, timestamp⟩) := by
  dsimp only
  unfold onePhase
  split
  · exact Or.inl rfl
  · split
    · exact Or.inl rfl
    · cases receipt : state.receipts attempt with
      | some existing =>
        cases existing with
        | finished saved floor res =>
          by_cases same : saved = request ∧ floor = minimum <;> simp [same]
        | conflict saved floor =>
          by_cases same : saved = request ∧ floor = minimum <;> simp [same]
        | cancelled => simp
      | none =>
        simp only
        split
        · exact Or.inl rfl
        · rename_i aboveFloor
          split
          · exact Or.inl rfl
          · have fenceLt : state.readFence < timestamp := by
              have notLe : ¬ (timestamp ≤ max (max state.readFence state.lastCommit)
                  (max state.phaseFloor minimum)) := aboveFloor
              have fenceInMax : state.readFence ≤
                  max (max state.readFence state.lastCommit) (max state.phaseFloor minimum) :=
                Nat.le_trans (Nat.le_max_left _ _) (Nat.le_max_left _ _)
              omega
            have strictlyAbove : backupTs < timestamp := Nat.lt_of_le_of_lt fenced fenceLt
            cases applied : applyChecked state.records request ⟨attempt.incarnation, timestamp⟩ with
            | mk reply data =>
              cases reply with
              | failed _ => exact Or.inl rfl
              | applied _ =>
                have eqData : data = applyAll state.records request ⟨attempt.incarnation, timestamp⟩ := by
                  unfold applyChecked at applied
                  cases hCheck : firstFailure request.checks (checksKey request state.records) with
                  | some idx =>
                    simp [hCheck] at applied
                  | none =>
                    simp only [hCheck, Prod.mk.injEq] at applied
                    exact applied.2.symm
                exact Or.inr ⟨strictlyAbove, eqData⟩

theorem version_above_backup_ts_invisible_at_cut (newer : Version) (versions : List Version)
    (backupTs : Nat) (strictlyAbove : backupTs < newer.timestamp) :
    newestVersionAt (newer :: versions) backupTs = newestVersionAt versions backupTs := by
  simp [newestVersionAt, List.find?, Nat.not_le.mpr strictlyAbove]

theorem subsequent_two_phase_prewrite_commits_strictly_above_backup_ts
    (initial afterCommit : TwoPhaseState) (db : Database) (key : Key)
    (latest readFence backupTs coordinator commitTs : Nat)
    (occupiedByOther onPrimaryShard : Bool) (sourceFence : Option Nat)
    (fenced : backupTs ≤ readFence)
    (freshOnKey : (initial.prepared.any fun item => item.key == key) = false)
    (item : PreparedKey)
    (added : item ∈ (initial.prewrite db key latest readFence occupiedByOther onPrimaryShard sourceFence).prepared)
    (forKey : item.key = key)
    (kept : item ∈ afterCommit.prepared)
    (pending : afterCommit.decision = none)
    (committed : (afterCommit.coordinatorCommit coordinator commitTs).decision =
      some (.committed commitTs)) :
    backupTs < item.lowerBound ∧ backupTs < commitTs ∧
      ∀ prev provisional,
        visibleIntent prev afterCommit.attempt.incarnation afterCommit.start backupTs
          provisional (.terminal (.committed commitTs)) = .ok prev := by
  have notInInitial : item ∉ initial.prepared := by
    intro member
    have found : (initial.prepared.any fun x => x.key == key) = true :=
      List.any_eq_true.mpr ⟨item, member, beq_iff_eq.mpr forKey⟩
    simp [freshOnKey] at found
  obtain ⟨_, _, _, aboveRead, _⟩ :=
    new_prewrite_bound initial db key latest readFence occupiedByOther onPrimaryShard
      sourceFence item notInInitial added
  have lowerGt := Nat.lt_of_le_of_lt fenced aboveRead
  obtain ⟨_, _, _, allBounds⟩ :=
    phase_commit_requires_every_participant afterCommit coordinator commitTs pending committed
  have boundLeCommit : item.lowerBound ≤ commitTs := allBounds item kept
  have commitGt : backupTs < commitTs := Nat.lt_of_lt_of_le lowerGt boundLeCommit
  refine ⟨lowerGt, commitGt, ?_⟩
  intro prev provisional
  unfold visibleIntent
  split
  · rfl
  · simp [Nat.not_le.mpr commitGt]

structure ShardIntent where
  incarnation : Nat
  startTs : Nat
  lowerBound : Nat
  mutation : Option Mutation
  status : PrimaryStatus
  deriving DecidableEq

def ShardIntent.validDecision (intent : ShardIntent) (decision : Terminal) : Prop :=
  match decision with
  | .rolledBack _ => True
  | .committed commitTs => intent.startTs < commitTs ∧ intent.lowerBound ≤ commitTs

def needsBackupResolution (backupTs : Nat) (intent : ShardIntent) : Bool :=
  decide (intent.startTs ≤ backupTs ∧ intent.lowerBound ≤ backupTs)

theorem non_blocking_intent_cannot_affect_backup_cut (backupTs : Nat) (intent : ShardIntent)
    (prev : Option Record) (decision : Terminal)
    (valid : intent.validDecision decision)
    (skippable : needsBackupResolution backupTs intent = false) :
    visibleIntent prev intent.incarnation intent.startTs backupTs
      intent.mutation (.terminal decision) = .ok prev := by
  have notBoth : ¬ (intent.startTs ≤ backupTs ∧ intent.lowerBound ≤ backupTs) := by
    simpa [needsBackupResolution] using skippable
  by_cases afterStart : backupTs ≤ intent.startTs
  · simp [visibleIntent, afterStart]
  · have boundGt : backupTs < intent.lowerBound := by omega
    cases decision with
    | rolledBack => simp [visibleIntent, afterStart]
    | committed commitTs =>
      have commitGt : backupTs < commitTs := Nat.lt_of_lt_of_le boundGt valid.2
      simp [visibleIntent, afterStart, Nat.not_le.mpr commitGt]

structure ShardKeySnapshot where
  committedAtOrBeforeCut : Option Record
  intent : Option ShardIntent
  deriving DecidableEq

def exportKeyAtCut (backupTs : Nat) (snap : ShardKeySnapshot) : Except Unit (Option Record) :=
  match snap.intent with
  | none => .ok snap.committedAtOrBeforeCut
  | some intent =>
    if needsBackupResolution backupTs intent then
      visibleIntent snap.committedAtOrBeforeCut intent.incarnation intent.startTs
        backupTs intent.mutation intent.status
    else
      .ok snap.committedAtOrBeforeCut

def groundTruthAtCut (backupTs : Nat) (snap : ShardKeySnapshot)
    (oracle : ShardIntent → Terminal) : Except Unit (Option Record) :=
  match snap.intent with
  | none => .ok snap.committedAtOrBeforeCut
  | some intent =>
    visibleIntent snap.committedAtOrBeforeCut intent.incarnation intent.startTs
      backupTs intent.mutation (.terminal (oracle intent))

private theorem terminal_visible_intent_ok (prev : Option Record)
    (inc start readTime : Nat) (mutOpt : Option Mutation) (dec : Terminal) :
    ∃ recOpt, visibleIntent prev inc start readTime mutOpt (.terminal dec) = .ok recOpt := by
  unfold visibleIntent
  by_cases hRead : readTime ≤ start
  · simp [hRead]
  · cases dec with
    | rolledBack => simp [hRead]
    | committed commitTs =>
      by_cases hCommit : commitTs ≤ readTime
      · cases mutOpt <;> simp [hRead, hCommit]
      · simp [hRead, hCommit]

theorem resolved_preexisting_intents_yield_exact_cut_state (backupTs : Nat)
    (snap : ShardKeySnapshot) (oracle : ShardIntent → Terminal)
    (validOracle : ∀ i, snap.intent = some i → i.validDecision (oracle i))
    (settledRelevant : ∀ i, snap.intent = some i →
      needsBackupResolution backupTs i = true → i.status = .terminal (oracle i)) :
    (∃ recOpt, exportKeyAtCut backupTs snap = .ok recOpt) ∧
      exportKeyAtCut backupTs snap = groundTruthAtCut backupTs snap oracle := by
  cases hIntent : snap.intent with
  | none =>
    exact ⟨⟨snap.committedAtOrBeforeCut, by simp [exportKeyAtCut, hIntent]⟩,
      by simp [exportKeyAtCut, groundTruthAtCut, hIntent]⟩
  | some intent =>
    by_cases needed : needsBackupResolution backupTs intent = true
    · have statusEq := settledRelevant intent hIntent needed
      have eqTruth : exportKeyAtCut backupTs snap = groundTruthAtCut backupTs snap oracle := by
        simp [exportKeyAtCut, groundTruthAtCut, hIntent, needed, statusEq]
      refine ⟨?_, eqTruth⟩
      rw [eqTruth]
      simp only [groundTruthAtCut, hIntent]
      exact terminal_visible_intent_ok snap.committedAtOrBeforeCut intent.incarnation
        intent.startTs backupTs intent.mutation (oracle intent)
    · have neededFalse : needsBackupResolution backupTs intent = false :=
        Bool.eq_false_iff.mpr needed
      have untouched := non_blocking_intent_cannot_affect_backup_cut backupTs intent
        snap.committedAtOrBeforeCut (oracle intent) (validOracle intent hIntent) neededFalse
      refine ⟨⟨snap.committedAtOrBeforeCut, by simp [exportKeyAtCut, hIntent, neededFalse]⟩, ?_⟩
      simp [exportKeyAtCut, groundTruthAtCut, hIntent, neededFalse, untouched]

def rowPosition (row : Row) : Position :=
  physicalPosition 16449 (physical row.keyspace row.key)

def locateOwner (groups : List Group) (cursor : Position) : Option KeyRange :=
  (groups.find? fun group => group.owns cursor).bind fun group =>
    match group with
    | .catalog => none
    | .shard _ range => some range

theorem valid_layout_locates_owner (groups : List Group) (startPos cursor : Position)
    (valid : shardLayoutFrom startPos groups = true) (inDomain : startPos ≤ cursor) :
    ∃ range, locateOwner groups cursor = some range ∧ range.owns cursor := by
  have countOne := shard_layout_covers_each_physical_key_exactly_once groups startPos cursor valid
  simp only [inDomain, ↓reduceIte] at countOne
  have existsOwner : ∃ group ∈ groups, group.owns cursor = true := by
    apply Classical.byContradiction
    intro noneOwn
    have zeroCount : groups.countP (fun group => group.owns cursor) = 0 := by
      apply List.countP_eq_zero.mpr
      intro group member
      exact fun owns => noneOwn ⟨group, member, owns⟩
    omega
  have findSome : (groups.find? fun group => group.owns cursor).isSome = true :=
    List.find?_isSome.mpr existsOwner
  obtain ⟨found, eqFound⟩ := Option.isSome_iff_exists.mp findSome
  have ownsCursor : found.owns cursor = true :=
    List.find?_some (p := fun (group : Group) => group.owns cursor) eqFound
  cases found with
  | catalog => simp [Backup.Group.owns] at ownsCursor
  | shard id range =>
    refine ⟨range, ?_, of_decide_eq_true ownsCursor⟩
    simp [locateOwner, eqFound]

def uncoveredSubrange (cursor : Position) (owner : KeyRange) : KeyRange :=
  ⟨cursor, owner.stop⟩

theorem uncovered_subrange_subset_and_progress (cursor : Position) (owner : KeyRange)
    (ownsCursor : owner.owns cursor) :
    (∀ key, (uncoveredSubrange cursor owner).owns key → owner.owns key) ∧
      (∀ stop, owner.stop = some stop → cursor < stop) := by
  refine ⟨?_, ?_⟩
  · intro key inUncovered
    exact ⟨Nat.le_trans ownsCursor.1 inUncovered.1, inUncovered.2⟩
  · intro stop eqStop
    have below := ownsCursor.2
    simpa [eqStop, belowStop] using below

def exportSubrange (subrange : KeyRange) (logicalCutRows : List Row) : List Row :=
  logicalCutRows.filter fun row => decide (subrange.owns (rowPosition row))

/-- Multi-step range cursor traversal across `[startPos, ∞)` at a single pinned
    `backup_ts`. Between any two steps, `SplitShard` or `MergeShard` may replace
    the `Catalog` shard layout arbitrarily, provided each observed `groups`
    remains a valid partition from `startPos`. -/
inductive DynamicRangeRun (startPos : Position) (logicalCutRows : List Row) :
    Option Position → List Row → Prop where
  | finished : DynamicRangeRun startPos logicalCutRows none []
  | step (cursor : Position) (groups : List Group) (owner : KeyRange) (tail : List Row)
      (inDomain : startPos ≤ cursor)
      (validLayout : shardLayoutFrom startPos groups = true)
      (located : locateOwner groups cursor = some owner)
      (rest : DynamicRangeRun startPos logicalCutRows owner.stop tail) :
      DynamicRangeRun startPos logicalCutRows (some cursor)
        (exportSubrange (uncoveredSubrange cursor owner) logicalCutRows ++ tail)

private theorem sorted_tail_empty_below (tail : List Row) (cursor next : Position)
    (allAtOrAboveNext : ∀ r ∈ tail, next ≤ rowPosition r) :
    (tail.filter fun r => decide (cursor ≤ rowPosition r ∧ rowPosition r < next)) = [] := by
  apply List.filter_eq_nil_iff.mpr
  intro r member
  have geNext := allAtOrAboveNext r member
  simp [Nat.not_lt.mpr geNext]

private theorem filter_split_interval (rows : List Row) (cursor next : Position)
    (sorted : rows.Pairwise (fun a b => rowPosition a ≤ rowPosition b))
    (ordered : cursor ≤ next) :
    (rows.filter fun row => decide (cursor ≤ rowPosition row ∧ rowPosition row < next)) ++
      (rows.filter fun row => decide (next ≤ rowPosition row)) =
      rows.filter fun row => decide (cursor ≤ rowPosition row) := by
  induction rows with
  | nil => rfl
  | cons row tail ih =>
    obtain ⟨relTail, sortedTail⟩ := List.pairwise_cons.mp sorted
    by_cases hNext : next ≤ rowPosition row
    · have hCursor : cursor ≤ rowPosition row := Nat.le_trans ordered hNext
      have notFirst : decide (cursor ≤ rowPosition row ∧ rowPosition row < next) = false :=
        decide_eq_false (fun both => Nat.not_lt.mpr hNext both.2)
      have emptyFirst :
          (tail.filter fun r => decide (cursor ≤ rowPosition r ∧ rowPosition r < next)) = [] :=
        sorted_tail_empty_below tail cursor next (fun r mem => Nat.le_trans hNext (relTail r mem))
      have eqTailGe :
          (tail.filter fun r => decide (next ≤ rowPosition r)) =
            (tail.filter fun r => decide (cursor ≤ rowPosition r)) := by
        apply List.filter_congr
        intro r mem
        have geNext : next ≤ rowPosition r := Nat.le_trans hNext (relTail r mem)
        have geCursor : cursor ≤ rowPosition r := Nat.le_trans ordered geNext
        simp [geNext, geCursor]
      rw [List.filter_cons, List.filter_cons, List.filter_cons,
        notFirst, decide_eq_true hNext, decide_eq_true hCursor, emptyFirst, eqTailGe]
      rfl
    · have ltNext : rowPosition row < next := Nat.lt_of_not_ge hNext
      by_cases hCursor : cursor ≤ rowPosition row
      · have inFirst : decide (cursor ≤ rowPosition row ∧ rowPosition row < next) = true :=
          decide_eq_true ⟨hCursor, ltNext⟩
        rw [List.filter_cons, List.filter_cons, List.filter_cons,
          inFirst, decide_eq_false hNext, decide_eq_true hCursor]
        simp only [↓reduceIte, Bool.false_eq_true, List.cons_append]
        exact congrArg (row :: ·) (ih sortedTail)
      · have notFirst : decide (cursor ≤ rowPosition row ∧ rowPosition row < next) = false :=
          decide_eq_false (fun both => hCursor both.1)
        rw [List.filter_cons, List.filter_cons, List.filter_cons,
          notFirst, decide_eq_false hNext, decide_eq_false hCursor]
        exact ih sortedTail

private theorem located_owner_owns_cursor (groups : List Group) (startPos cursor : Position)
    (owner : KeyRange)
    (valid : shardLayoutFrom startPos groups = true) (inDomain : startPos ≤ cursor)
    (located : locateOwner groups cursor = some owner) :
    owner.owns cursor := by
  obtain ⟨expected, eqExpected, ownsExpected⟩ :=
    valid_layout_locates_owner groups startPos cursor valid inDomain
  rw [eqExpected] at located
  cases Option.some.inj located
  exact ownsExpected

private def expectedSuffix (logicalCutRows : List Row) : Option Position → List Row
  | none => []
  | some cursor => logicalCutRows.filter (fun row => decide (cursor ≤ rowPosition row))

private theorem dynamic_range_run_suffix (startPos : Position) (logicalCutRows : List Row)
    (sorted : logicalCutRows.Pairwise (fun a b => rowPosition a ≤ rowPosition b))
    (cursorOpt : Option Position) (assembled : List Row)
    (run : DynamicRangeRun startPos logicalCutRows cursorOpt assembled) :
    assembled = expectedSuffix logicalCutRows cursorOpt := by
  induction run with
  | finished => rfl
  | step cursor groups owner tail inDomain validLayout located _ ih =>
    have ownsCursor := located_owner_owns_cursor groups startPos cursor owner
      validLayout inDomain located
    cases hStop : owner.stop with
    | none =>
      rw [hStop] at ih
      simp only [expectedSuffix] at ih
      subst ih
      simp [expectedSuffix, exportSubrange, uncoveredSubrange, hStop, Topology.Range.owns, belowStop]
    | some next =>
      rw [hStop] at ih
      simp only [expectedSuffix] at ih
      subst ih
      have ltNext : cursor < next :=
        (uncovered_subrange_subset_and_progress cursor owner ownsCursor).2 next hStop
      have subEq : exportSubrange (uncoveredSubrange cursor owner) logicalCutRows =
          logicalCutRows.filter (fun row => decide (cursor ≤ rowPosition row ∧ rowPosition row < next)) := by
        simp [exportSubrange, uncoveredSubrange, hStop, Topology.Range.owns, belowStop]
      rw [subEq]
      exact filter_split_interval logicalCutRows cursor next sorted (Nat.le_of_lt ltNext)

theorem dynamic_split_merge_assembly_exact_ordered_rows (startPos : Position)
    (logicalCutRows assembled : List Row)
    (strictlyOrdered : logicalCutRows.Pairwise (fun a b => rowPosition a < rowPosition b))
    (allInDomain : ∀ row ∈ logicalCutRows, startPos ≤ rowPosition row)
    (run : DynamicRangeRun startPos logicalCutRows (some startPos) assembled) :
    assembled = logicalCutRows ∧
      assembled.Nodup ∧
      assembled.Pairwise (fun a b => rowPosition a < rowPosition b) ∧
      digestFrames assembled = digestFrames logicalCutRows := by
  have weakSorted : logicalCutRows.Pairwise (fun a b => rowPosition a ≤ rowPosition b) :=
    strictlyOrdered.imp (fun lt => Nat.le_of_lt lt)
  have suffixEq := dynamic_range_run_suffix startPos logicalCutRows weakSorted
    (some startPos) assembled run
  have filterAll :
      (logicalCutRows.filter fun row => decide (startPos ≤ rowPosition row)) = logicalCutRows := by
    apply List.filter_eq_self.mpr
    intro row member
    exact decide_eq_true (allInDomain row member)
  have exactEq : assembled = logicalCutRows := suffixEq.trans filterAll
  have nodupRows : logicalCutRows.Nodup :=
    strictlyOrdered.imp (fun lt eqRow => Nat.ne_of_lt lt (congrArg rowPosition eqRow))
  subst exactEq
  exact ⟨rfl, nodupRows, strictlyOrdered, rfl⟩

private theorem merge_preserves_shard_layout_from (before after : List Group)
    (startPos : Position) (leftId rightId : Nat) (leftRange rightRange : KeyRange)
    (valid : shardLayoutFrom startPos
      (before ++ .shard leftId leftRange :: .shard rightId rightRange :: after) = true) :
    shardLayoutFrom startPos
      (before ++ .shard leftId (leftRange.merged rightRange) :: after) = true := by
  induction before generalizing startPos with
  | nil =>
    simp only [List.nil_append, shardLayoutFrom] at valid
    cases hStopL : leftRange.stop with
    | none => simp [hStopL] at valid
    | some mid =>
      simp only [hStopL] at valid
      rcases Bool.and_eq_true_iff.mp valid with ⟨leftOk, tailValid⟩
      obtain ⟨eqStartL, ltMid⟩ := of_decide_eq_true leftOk
      cases after with
      | nil =>
        simp only [shardLayoutFrom, decide_eq_true_eq] at tailValid
        simp [shardLayoutFrom, Topology.Range.merged, eqStartL, tailValid.2]
      | cons next tail =>
        simp only [shardLayoutFrom] at tailValid
        cases hStopR : rightRange.stop with
        | none => simp [hStopR] at tailValid
        | some rStop =>
          simp only [hStopR] at tailValid
          rcases Bool.and_eq_true_iff.mp tailValid with ⟨rightOk, restValid⟩
          obtain ⟨_, ltRStop⟩ := of_decide_eq_true rightOk
          have startLtRStop : startPos < rStop := Nat.lt_trans ltMid ltRStop
          simp [shardLayoutFrom, Topology.Range.merged, hStopR, eqStartL, startLtRStop, restValid]
  | cons head rest ih =>
    cases head with
    | catalog => cases valid
    | shard gid gRange =>
      cases rest with
      | nil =>
        simp only [List.cons_append, List.nil_append, shardLayoutFrom] at valid ⊢
        cases hG : gRange.stop with
        | none => rw [hG] at valid; cases valid
        | some gStop =>
          rw [hG] at valid
          dsimp only at valid ⊢
          rcases Bool.and_eq_true_iff.mp valid with ⟨gOk, nextValid⟩
          exact Bool.and_eq_true_iff.mpr ⟨gOk, ih gStop nextValid⟩
      | cons second more =>
        simp only [List.cons_append, shardLayoutFrom] at valid ⊢
        cases hG : gRange.stop with
        | none => rw [hG] at valid; cases valid
        | some gStop =>
          rw [hG] at valid
          dsimp only at valid ⊢
          rcases Bool.and_eq_true_iff.mp valid with ⟨gOk, nextValid⟩
          exact Bool.and_eq_true_iff.mpr ⟨gOk, ih gStop nextValid⟩

theorem merge_preserves_shard_layout_unique_coverage (before after : List Group)
    (startPos key : Position) (leftId rightId : Nat) (leftRange rightRange : KeyRange)
    (valid : shardLayoutFrom startPos
      (before ++ .shard leftId leftRange :: .shard rightId rightRange :: after) = true) :
    let mergedGroups := before ++ .shard leftId (leftRange.merged rightRange) :: after
    shardLayoutFrom startPos mergedGroups = true ∧
      (mergedGroups.countP fun group => group.owns key) = if startPos ≤ key then 1 else 0 := by
  have mergedValid := merge_preserves_shard_layout_from before after startPos
    leftId rightId leftRange rightRange valid
  exact ⟨mergedValid, shard_layout_covers_each_physical_key_exactly_once _ startPos key mergedValid⟩

end Hitch.Operations.OnlineBackup
