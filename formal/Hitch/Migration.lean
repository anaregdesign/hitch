import Hitch.KV
import Hitch.Topology

/-! The legacy decoder supplies verified logical rows and settled primary
decisions. The model translates their namespace addresses and preserves their
data. SHA-256 checks, bounded Tarp staging and durable filesystem publication are
evidence supplied by the offline command and restore tooling. -/

namespace Hitch.Migration

open Hitch.KV
open Hitch.Topology

abbrev LegacyId := { id : Nat // 0 < id ∧ id < 4294967296 }

private def byteFromChar (ch : Char) : Byte := Fin.ofNat 256 ch.toNat

def decimalName (id : LegacyId) : List Byte :=
  (Nat.toDigits 10 id.val).map byteFromChar

theorem decimal_name_decodes_to_legacy_id (id : LegacyId) :
    Nat.ofDigitChars 10 ((decimalName id).map fun digit => Char.ofNat digit.val) 0 = id.val := by
  unfold decimalName
  rw [List.map_map]
  have decoded : (Nat.toDigits 10 id.val).map (fun ch => Char.ofNat (byteFromChar ch).val) =
      Nat.toDigits 10 id.val := by
    conv => rhs; rw [← List.map_id (Nat.toDigits 10 id.val)]
    apply List.map_congr_left
    intro ch member
    have digit := Char.isDigit_iff_toNat.mp (Nat.isDigit_of_mem_toDigits (by decide) (by decide) member)
    have byteFits : ch.toNat < 256 := by
      have last := digit.2
      change ch.toNat ≤ 57 at last
      omega
    simp [byteFromChar, Fin.ofNat, Nat.mod_eq_of_lt byteFits]
  rw [show (fun ch => Char.ofNat (byteFromChar ch).val) =
    (fun digit => Char.ofNat digit.val) ∘ byteFromChar from rfl] at decoded
  rw [decoded]
  exact Nat.ofDigitChars_ten_toDigits

theorem decimal_fallback_is_injective {left right : LegacyId}
    (equal : decimalName left = decimalName right) : left = right := by
  apply Subtype.ext
  rw [← decimal_name_decodes_to_legacy_id left, ← decimal_name_decodes_to_legacy_id right, equal]

theorem decimal_fallback_has_at_most_ten_bytes (id : LegacyId) : (decimalName id).length ≤ 10 := by
  rw [decimalName, List.length_map, Nat.length_toDigits_le_iff (by decide) (by decide)]
  exact Nat.lt_trans id.property.2 (by decide)

theorem decimal_fallback_name_is_valid (id : LegacyId) : validKeyspace (decimalName id) := by
  have ascii : ∀ byte ∈ decimalName id, keyspaceLead byte := by
    intro byte member
    rcases List.mem_map.mp member with ⟨ch, digit, rfl⟩
    have bounds := Char.isDigit_iff_toNat.mp
      (Nat.isDigit_of_mem_toDigits (by decide) (by decide) digit)
    change 48 ≤ ch.toNat ∧ ch.toNat ≤ 57 at bounds
    have fits : ch.toNat < 256 := by omega
    exact .inl (by simpa [byteFromChar, Fin.ofNat, Nat.mod_eq_of_lt fits] using bounds)
  have count := decimal_fallback_has_at_most_ten_bytes id
  cases name : decimalName id with
  | nil =>
    unfold decimalName at name
    have nonempty := @Nat.toDigits_ne_nil id.val 10
    cases dig : Nat.toDigits 10 id.val with
    | nil => exact False.elim (nonempty dig)
    | cons digit digits => simp [dig] at name
  | cons lead rest =>
    simp only [name, List.length_cons] at count
    refine ⟨ascii lead (by simp [name]), by omega, List.all_eq_true.mpr ?_⟩
    intro byte member
    exact decide_eq_true (.inl (ascii byte (by simp [name, member])))

theorem decimal_fallback_is_available (id : LegacyId) :
    ∃ space, selectKeyspace (decimalName id) = some space := by
  exact ⟨⟨decimalName id, decimal_fallback_name_is_valid id⟩,
    by simp [selectKeyspace, decimal_fallback_name_is_valid]⟩

structure NamePolicy where
  explicit : List (LegacyId × List Byte)
  decimalFallback : Bool

def explicitName (policy : NamePolicy) (id : LegacyId) : Option (List Byte) :=
  (policy.explicit.find? fun pair => decide (pair.1 = id)).map Prod.snd

def resolveName (policy : NamePolicy) (id : LegacyId) : Option Keyspace :=
  match explicitName policy id with
  | some name => selectKeyspace name
  | none => if policy.decimalFallback then selectKeyspace (decimalName id) else none

def checkedIds (policy : NamePolicy) (usedIds : List LegacyId) : List LegacyId :=
  (usedIds ++ policy.explicit.map Prod.fst).eraseDups

def checkMapping (policy : NamePolicy) (usedIds : List LegacyId) : Bool :=
  decide (policy.explicit.map Prod.fst).Nodup &&
    (checkedIds policy usedIds).all (fun id => (resolveName policy id).isSome) &&
    (checkedIds policy usedIds).all (fun left =>
      (checkedIds policy usedIds).all fun right =>
        decide (left = right ∨ resolveName policy left ≠ resolveName policy right))

theorem accepted_mapping_covers_every_required_id (policy : NamePolicy) (usedIds : List LegacyId)
    (check : checkMapping policy usedIds = true) {id : LegacyId}
    (used : id ∈ usedIds ∨ id ∈ policy.explicit.map Prod.fst) :
    ∃ space, resolveName policy id = some space := by
  have inCheck : id ∈ checkedIds policy usedIds := by
    simpa [checkedIds] using used
  simp only [checkMapping, Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq] at check
  exact Option.isSome_iff_exists.mp (check.1.2 id inCheck)

theorem accepted_mapping_is_injective_on_required_ids (policy : NamePolicy) (usedIds : List LegacyId)
    (check : checkMapping policy usedIds = true) {left right : LegacyId}
    (leftUsed : left ∈ checkedIds policy usedIds) (rightUsed : right ∈ checkedIds policy usedIds)
    (collision : resolveName policy left = resolveName policy right) :
    left = right := by
  simp only [checkMapping, Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq] at check
  exact (check.2 left leftUsed right rightUsed).resolve_right (fun distinct => distinct collision)

theorem unmapped_id_without_fallback_rejects (policy : NamePolicy) (usedIds : List LegacyId)
    (id : LegacyId) (used : id ∈ usedIds) (fallback : policy.decimalFallback = false)
    (absent : explicitName policy id = none) :
    checkMapping policy usedIds = false := by
  apply Bool.eq_false_iff.mpr
  intro accepted
  obtain ⟨space, resolved⟩ := accepted_mapping_covers_every_required_id policy usedIds accepted (.inl used)
  simp [resolveName, absent, fallback] at resolved

theorem invalid_explicit_name_rejects (policy : NamePolicy) (usedIds : List LegacyId)
    (id : LegacyId) (name : List Byte)
    (mapped : id ∈ policy.explicit.map Prod.fst)
    (explicit : explicitName policy id = some name)
    (invalid : selectKeyspace name = none) :
    checkMapping policy usedIds = false := by
  apply Bool.eq_false_iff.mpr
  intro accepted
  obtain ⟨space, resolved⟩ := accepted_mapping_covers_every_required_id policy usedIds accepted (.inr mapped)
  simp [resolveName, explicit, invalid] at resolved

theorem duplicate_target_rejects_even_with_decimal_fallback (policy : NamePolicy)
    (usedIds : List LegacyId) {left right : LegacyId}
    (leftUsed : left ∈ checkedIds policy usedIds) (rightUsed : right ∈ checkedIds policy usedIds)
    (different : left ≠ right) (collision : resolveName policy left = resolveName policy right) :
    checkMapping policy usedIds = false :=
  Bool.eq_false_iff.mpr fun accepted =>
    different (accepted_mapping_is_injective_on_required_ids policy usedIds accepted leftUsed rightUsed collision)

theorem duplicate_explicit_id_is_rejected (policy : NamePolicy) (usedIds : List LegacyId)
    (duplicate : ¬ (policy.explicit.map Prod.fst).Nodup) :
    checkMapping policy usedIds = false := by
  simp [checkMapping, duplicate]

inductive TerminalOutcome where
  | committed (commitTimestamp : Nat)
  | rolledBack (failedCheck : Option Nat)
  deriving DecidableEq, Repr

inductive LegacyTxnIdentity where
  | onePhase (attempt : Fin (2 ^ 128))
  | twoPhase (startTimestamp : Nat)
  deriving DecidableEq, Repr

inductive RowData where
  | visible (value : Value) (versionTimestamp : Nat)
  | primaryDecision (coordinator : List Byte) (identity : LegacyTxnIdentity) (outcome : TerminalOutcome)
  deriving DecidableEq, Repr

structure Boundary (Namespace : Type) where
  space : Namespace
  key : Key
  deriving DecidableEq

structure Row (Namespace : Type) where
  address : Boundary Namespace
  data : RowData
  deriving DecidableEq

abbrev OldBoundary := Boundary LegacyId
abbrev OldRow := Row LegacyId
abbrev NewBoundary := Boundary Keyspace
abbrev NewRow := Row Keyspace

def translateBoundary (policy : NamePolicy) (old : OldBoundary) : Option NewBoundary :=
  (resolveName policy old.space).map fun space => ⟨space, old.key⟩

def translateRow (policy : NamePolicy) (old : OldRow) : Option NewRow :=
  (translateBoundary policy old.address).map fun address => ⟨address, old.data⟩

theorem translation_preserves_payload_and_legacy_logical_key (policy : NamePolicy)
    (old : OldRow) (new : NewRow) (translated : translateRow policy old = some new) :
    new.data = old.data ∧ new.address.key = old.address.key ∧
      resolveName policy old.address.space = some new.address.space := by
  cases resolved : resolveName policy old.address.space <;>
    simp [translateRow, translateBoundary, resolved] at translated
  subst new
  simp

def position (address : NewBoundary) : Position :=
  physicalPosition 16449 (physical address.space address.key)

def sortRows (rows : List NewRow) : List NewRow :=
  rows.mergeSort (fun left right => decide (position left.address ≤ position right.address))

theorem global_reorder_preserves_every_translated_occurrence (rows : List NewRow) :
    (sortRows rows).Perm rows :=
  List.mergeSort_perm _ _

theorem global_reorder_is_in_canonical_physical_order (rows : List NewRow) :
    (sortRows rows).Pairwise (fun left right => position left.address ≤ position right.address) := by
  have transitive : ∀ (left middle right : NewRow),
      decide (position left.address ≤ position middle.address) = true →
      decide (position middle.address ≤ position right.address) = true →
      decide (position left.address ≤ position right.address) = true := by
    intro left middle right h₁ h₂
    exact decide_eq_true (Nat.le_trans (of_decide_eq_true h₁) (of_decide_eq_true h₂))
  have total : ∀ (left right : NewRow),
      (decide (position left.address ≤ position right.address) ||
        decide (position right.address ≤ position left.address)) = true := by
    intro left right
    cases Nat.le_total (position left.address) (position right.address) <;> simp [*]
  simpa [sortRows] using List.pairwise_mergeSort transitive total rows

private def one : LegacyId := ⟨1, by decide⟩
private def two : LegacyId := ⟨2, by decide⟩
private def seventeen : LegacyId := ⟨17, by decide⟩

theorem decimal_order_reverses_legacy_boundaries :
    one.val < two.val ∧ two.val < seventeen.val ∧
      ByteLex (decimalName one ++ [0]) (decimalName seventeen ++ [0]) ∧
      ByteLex (decimalName seventeen ++ [0]) (decimalName two ++ [0]) ∧
      ¬ ByteLex (decimalName two ++ [0]) (decimalName seventeen ++ [0]) := by
  decide

private def orders : Keyspace := ⟨[111, 114, 100, 101, 114, 115], by decide⟩
private def accounts : Keyspace := ⟨[97, 99, 99, 111, 117, 110, 116, 115], by decide⟩

theorem explicit_rename_can_reverse_legacy_order :
    let policy : NamePolicy := ⟨[(one, orders.name), (two, accounts.name)], false⟩
    checkMapping policy [one, two] = true ∧ one.val < two.val ∧
      resolveName policy one = some orders ∧ resolveName policy two = some accounts ∧
      ByteLex (physical accounts []) (physical orders []) ∧
      ¬ ByteLex (physical orders []) (physical accounts []) := by
  decide

def targetMinimum : Position := physicalPosition 16449 minPhysicalPosition

theorem target_position_at_or_above_minimum (address : NewBoundary)
    (validLength : address.key.length ≤ 16384) : targetMinimum ≤ position address := by
  rcases min_physical_position_lower_bound address.space address.key with equal | less
  · simp [targetMinimum, position, equal]
  · have positioned := (physical_position_preserves_byte_lexicographic_order 16449
      (left := minPhysicalPosition) (right := physical address.space address.key)
      (by decide) (physical_key_length_bound _ _ validLength)).mpr less
    exact Nat.le_of_lt positioned

private def orderedBoundariesDec (start : Position) :
    (bounds : List Position) → Decidable (orderedBoundaries start bounds)
  | [] => isTrue trivial
  | boundary :: rest =>
    letI := orderedBoundariesDec boundary rest
    inferInstanceAs (Decidable (start < boundary ∧ orderedBoundaries boundary rest))

instance (start : Position) (bounds : List Position) :
    Decidable (orderedBoundaries start bounds) := orderedBoundariesDec start bounds

def translatedDefaultBounds (translated : List NewBoundary) : List Position :=
  let valid := (translated.map position).filter (fun bound => decide (targetMinimum < bound))
  (valid.mergeSort (fun left right => decide (left ≤ right))).eraseDups

theorem translated_default_bounds_keep_only_positions_above_minimum
    (translated : List NewBoundary) (bound : Position) :
    bound ∈ translatedDefaultBounds translated ↔
      bound ∈ translated.map position ∧ targetMinimum < bound := by
  unfold translatedDefaultBounds
  rw [List.mem_eraseDups, (List.mergeSort_perm _ _).mem_iff, List.mem_filter]
  simp

def partition (ranges : List Range) (rows : List NewRow) : List (List NewRow) :=
  ranges.map fun range => rows.filter fun row => decide (range.owns (position row.address))

def placedCopies (row : NewRow) : List (List NewRow) → Nat
  | [] => 0
  | shard :: rest => shard.count row + placedCopies row rest

private theorem partition_copy_count (ranges : List Range) (rows : List NewRow) (row : NewRow) :
    placedCopies row (partition ranges rows) =
      ownerCount (position row.address) ranges * rows.count row := by
  induction ranges with
  | nil => simp [placedCopies, partition, ownerCount]
  | cons range rest ih =>
    have countWhenOwned (owned : range.owns (position row.address)) :
        (rows.filter fun item => decide (range.owns (position item.address))).count row = rows.count row :=
      List.count_filter (decide_eq_true owned)
    have countWhenOutside (outside : ¬range.owns (position row.address)) :
        (rows.filter fun item => decide (range.owns (position item.address))).count row = 0 := by
      apply List.count_eq_zero.mpr
      simp [outside]
    change (rows.filter fun item => decide (range.owns (position item.address))).count row +
      placedCopies row (partition rest rows) =
      ownerCount (position row.address) (range :: rest) * rows.count row
    by_cases owned : range.owns (position row.address)
    · simp [ownerCount, owned, ih, countWhenOwned, Nat.add_mul]
    · simp [ownerCount, owned, ih, countWhenOutside]

theorem repartition_keeps_every_translated_occurrence_exactly_once (rows : List NewRow)
    (bounds : List Position) (row : NewRow) (fits : targetMinimum ≤ position row.address)
    (ordered : orderedBoundaries targetMinimum bounds) :
    placedCopies row (partition (initialRanges targetMinimum bounds) (sortRows rows)) =
      rows.count row := by
  rw [partition_copy_count, initial_catalog_partition _ _ ordered, ite_eq_left fits, Nat.one_mul]
  exact (global_reorder_preserves_every_translated_occurrence rows).count_eq row

structure SourceEvidence where
  sourceFormat : Nat
  stoppedAndQuiesced : Bool
  manifestVerified : Bool
  catalogDigestMatches : Bool
  everyShardDigestMatches : Bool
  logicalHashMatches : Bool
  decisionHashMatches : Bool
  timestampFloorVerified : Bool
  rangeCoverageComplete : Bool

def verifySource (source : SourceEvidence) : Bool :=
  decide (source.sourceFormat = 1) && source.stoppedAndQuiesced &&
    source.manifestVerified && source.catalogDigestMatches && source.everyShardDigestMatches &&
    source.logicalHashMatches && source.decisionHashMatches && source.timestampFloorVerified &&
    source.rangeCoverageComplete

structure InputCut where
  evidence : SourceEvidence
  rows : List OldRow
  sourceBounds : List OldBoundary
  highWater : Nat

structure Draft where
  ranges : List Range
  shards : List (List NewRow)
  highWater : Nat

private def collectOptions (select : α → Option β) : List α → Option (List β)
  | [] => some []
  | entry :: rest => do
    let next ← select entry
    let tail ← collectOptions select rest
    pure (next :: tail)

private theorem collectOptions_covers (select : α → Option β) (inputs : List α) (outputs : List β)
    (collected : collectOptions select inputs = some outputs) (input : α) (member : input ∈ inputs) :
    ∃ result, select input = some result ∧ result ∈ outputs := by
  induction inputs generalizing outputs with
  | nil => simp at member
  | cons head tail ih =>
    cases headResult : select head <;> cases tailResult : collectOptions select tail <;>
      simp [collectOptions, headResult, tailResult] at collected
    subst outputs
    rcases List.mem_cons.mp member with rfl | tailMember
    · exact ⟨_, headResult, List.mem_cons_self ..⟩
    · obtain ⟨result, translated, contained⟩ := ih _ tailResult tailMember
      exact ⟨result, translated, List.mem_cons_of_mem _ contained⟩

private def neededIds (input : InputCut) : List LegacyId :=
  input.rows.map (fun row => row.address.space) ++ input.sourceBounds.map (·.space)

private def checkedBounds (input : InputCut) (policy : NamePolicy)
    (targetBounds : Option (List NewBoundary)) : Option (List Position) :=
  match targetBounds with
  | some proposed =>
    if proposed.all (fun bound => decide (bound.key.length ≤ 16384)) then
      some (proposed.map position)
    else none
  | none =>
    if input.sourceBounds.all (fun bound => decide (bound.key.length ≤ 16384)) then
      (collectOptions (translateBoundary policy) input.sourceBounds).map translatedDefaultBounds
    else none

private def recordLengthsValid (rows : List NewRow) : Bool :=
  rows.all fun row => decide (1 ≤ row.address.key.length ∧ row.address.key.length ≤ 16384)

def stage (input : InputCut) (policy : NamePolicy) (targetBounds : Option (List NewBoundary)) :
    Option Draft :=
  if verifySource input.evidence && checkMapping policy (neededIds input) then
    do
      let rows ← collectOptions (translateRow policy) input.rows
      let bounds ← checkedBounds input policy targetBounds
      if recordLengthsValid rows && decide (orderedBoundaries targetMinimum bounds) then
        let ranges := initialRanges targetMinimum bounds
        some ⟨ranges, partition ranges (sortRows rows), input.highWater⟩
      else none
  else none

theorem staged_cut_keeps_translated_payloads_and_repartitions_every_occurrence
    (input : InputCut) (policy : NamePolicy) (targetBounds : Option (List NewBoundary))
    (draft : Draft) (staged : stage input policy targetBounds = some draft) :
    ∃ translated : List NewRow,
      (∀ old ∈ input.rows, ∃ row ∈ translated, translateRow policy old = some row ∧ row.data = old.data) ∧
      (∀ row, placedCopies row draft.shards = translated.count row) ∧ draft.highWater = input.highWater := by
  by_cases validated : (verifySource input.evidence && checkMapping policy (neededIds input)) = true
  · cases rowsResult : collectOptions (translateRow policy) input.rows <;>
      cases boundsResult : checkedBounds input policy targetBounds <;>
      simp [stage, validated, rowsResult, boundsResult] at staged
    rename_i rows bounds
    have valid := staged.1.1
    have ordered := staged.1.2
    have identical := staged.2
    subst draft
    refine ⟨rows, ?_, ?_, rfl⟩
    · intro old member
      obtain ⟨row, result, contains⟩ := collectOptions_covers _ _ _ rowsResult old member
      exact ⟨row, contains, result, (translation_preserves_payload_and_legacy_logical_key _ _ _ result).1⟩
    · intro row
      by_cases member : row ∈ rows
      · have keyFits := (of_decide_eq_true (List.all_eq_true.mp valid row member)).2
        exact repartition_keeps_every_translated_occurrence_exactly_once rows bounds row
          (target_position_at_or_above_minimum row.address keyFits) ordered
      · rw [partition_copy_count, (global_reorder_preserves_every_translated_occurrence rows).count_eq]
        simp [List.count_eq_zero.mpr member]
  · simp [stage, validated] at staged

structure PublicationEvidence where
  stagingCharge : Nat
  stagingIndexCharge : Nat
  everyImageDurable : Bool
  targetImagesAndDigestVerified : Bool
  directoryDurable : Bool

def verifyOutput (evidence : PublicationEvidence) : Bool :=
  decide (evidence.stagingCharge ≤ 16 * 1024 * 1024 ∧
    evidence.stagingIndexCharge ≤ 16 * 1024 * 1024) &&
    evidence.everyImageDurable && evidence.targetImagesAndDigestVerified && evidence.directoryDurable

def targetBackupFormat : Nat := 2

def targetStoreCompatibility : Nat := 5

def targetLogicalMagic : List Byte :=
  ("hitch-logical-shard".toList.map byteFromChar) ++ [3]

structure OutputCut where
  backupFormat : Nat
  logicalMagic : List Byte
  draft : Draft

def publish (input : InputCut) (policy : NamePolicy) (targetBounds : Option (List NewBoundary))
    (evidence : PublicationEvidence) : Option OutputCut := do
  let draft ← stage input policy targetBounds
  if verifyOutput evidence then
    some ⟨targetBackupFormat, targetLogicalMagic, draft⟩
  else none

theorem source_validation_failure_produces_no_cut (input : InputCut) (policy : NamePolicy)
    (bounds : Option (List NewBoundary)) (evidence : PublicationEvidence)
    (unverified : verifySource input.evidence = false) :
    publish input policy bounds evidence = none := by
  simp [publish, stage, unverified]

theorem publish_requires_verified_source_and_durable_target (input : InputCut) (policy : NamePolicy)
    (bounds : Option (List NewBoundary)) (evidence : PublicationEvidence) (cut : OutputCut)
    (published : publish input policy bounds evidence = some cut) :
    verifySource input.evidence = true ∧ verifyOutput evidence = true ∧ cut.backupFormat = 2 := by
  cases checked : verifySource input.evidence
  · simp [publish, stage, checked] at published
  · cases emitted : stage input policy bounds <;> cases verified : verifyOutput evidence <;>
      simp [publish, emitted, verified] at published
    subst cut
    exact ⟨rfl, rfl, rfl⟩

theorem published_cut_keeps_translated_payloads_and_repartitions_every_occurrence
    (input : InputCut) (policy : NamePolicy) (bounds : Option (List NewBoundary))
    (evidence : PublicationEvidence) (cut : OutputCut) (published : publish input policy bounds evidence = some cut) :
    ∃ translated : List NewRow,
      (∀ old ∈ input.rows, ∃ row ∈ translated, translateRow policy old = some row ∧ row.data = old.data) ∧
      (∀ row, placedCopies row cut.draft.shards = translated.count row) ∧ cut.draft.highWater = input.highWater := by
  cases staged : stage input policy bounds <;> cases verified : verifyOutput evidence <;>
    simp [publish, staged, verified] at published
  subst cut
  exact staged_cut_keeps_translated_payloads_and_repartitions_every_occurrence _ _ _ _ staged

def mayRestore (cut : OutputCut) (sourceIncarnation restoredIncarnation storeFormat : Nat)
    (liveCutVerified : Bool) : Bool :=
  decide (cut.backupFormat = targetBackupFormat ∧ cut.logicalMagic = targetLogicalMagic ∧
    storeFormat = targetStoreCompatibility ∧ sourceIncarnation ≠ restoredIncarnation) &&
    liveCutVerified

theorem migration_cannot_admit_clients_at_old_incarnation_or_legacy_format
    (cut : OutputCut) (source restored storeFormat : Nat) (verified : Bool)
    (wrong : cut.backupFormat ≠ targetBackupFormat ∨ storeFormat ≠ targetStoreCompatibility ∨
      source = restored) :
    mayRestore cut source restored storeFormat verified = false := by
  rcases wrong with format | format | same <;> simp [mayRestore, *]

end Hitch.Migration
