import Hitch.KV

namespace Hitch.Storage

open Hitch.KV (Byte Keyspace physical splitNamespace)

def escapeZeros : List Byte → List Byte
  | [] => []
  | byte :: rest => if byte = 0 then 0 :: 255 :: escapeZeros rest else byte :: escapeZeros rest

def frameKey (key : List Byte) : List Byte := escapeZeros key ++ [0, 0]

def unframeKey : List Byte → Option (List Byte × List Byte)
  | 0 :: 0 :: rest => some ([], rest)
  | 0 :: 255 :: rest => (unframeKey rest).map fun (key, suffix) => (0 :: key, suffix)
  | byte :: rest =>
    if byte = 0 then none
    else (unframeKey rest).map fun (key, suffix) => (byte :: key, suffix)
  | [] => none

theorem unframeFrameKey (key suffix : List Byte) :
    unframeKey (frameKey key ++ suffix) = some (key, suffix) := by
  induction key with
  | nil => rfl
  | cons byte rest ih =>
    simp only [frameKey, List.append_assoc, List.cons_append, List.nil_append] at ih
    by_cases hz : byte = 0
    · subst byte
      simp [frameKey, escapeZeros, unframeKey, ih]
    · simp [frameKey, escapeZeros, hz, unframeKey, ih]

private theorem bytePos {byte : Byte} (h : byte ≠ 0) : (0 : Byte) < byte := by
  apply Fin.lt_def.mpr
  change 0 < byte.val
  exact Nat.pos_of_ne_zero fun hv => h (Fin.ext hv)

theorem frameKeyPreservesOrder {a b : List Byte} (order : a < b)
    (aSuffix bSuffix : List Byte) : frameKey a ++ aSuffix < frameKey b ++ bSuffix := by
  induction order with
  | nil =>
    rename_i byte rest
    by_cases hz : byte = 0
    · subst byte
      exact List.Lex.cons (List.Lex.rel (by decide : (0 : Byte) < 255))
    · simpa [frameKey, escapeZeros, hz] using
        (List.Lex.rel (bytePos hz) :
          [0, 0] ++ aSuffix < [byte] ++ frameKey rest ++ bSuffix)
  | rel hab =>
    rename_i a ar b br
    have hb : b ≠ 0 := by
      intro heq
      subst b
      have hval := Fin.lt_def.mp hab
      change a.val < 0 at hval
      omega
    by_cases ha : a = 0
    · subst a
      simpa [frameKey, escapeZeros, hb] using
        (List.Lex.rel hab :
          [0, 255] ++ frameKey ar ++ aSuffix < [b] ++ frameKey br ++ bSuffix)
    · simpa [frameKey, escapeZeros, ha, hb] using
        (List.Lex.rel hab :
          [a] ++ frameKey ar ++ aSuffix < [b] ++ frameKey br ++ bSuffix)
  | @cons byte ar br _ ih =>
    by_cases hz : byte = 0
    · simpa [frameKey, escapeZeros, hz] using List.Lex.cons (a := (0 : Byte))
        (List.Lex.cons (a := (255 : Byte)) ih)
    · simpa [frameKey, escapeZeros, hz] using List.Lex.cons (a := byte) ih

inductive Family
  | index | intent | version | primary | decided | resolved | work
  deriving DecidableEq

def Family.tag : Family → Byte
  | .index => 105
  | .intent => 108
  | .version => 118
  | .primary => 112
  | .decided => 100
  | .resolved => 114
  | .work => 119

def Family.ordered : Family → Bool
  | .index | .intent => false
  | _ => true

def versionKey (family : Byte) (space : Keyspace) (key suffix : List Byte) : List Byte :=
  family :: physical space (frameKey key ++ suffix)

def versionParts (encoded : List Byte) :
    Option (Byte × List Byte × List Byte × List Byte) := do
  match encoded with
  | [] => none
  | family :: rest =>
    let (name, ordered) ← splitNamespace rest
    let (key, suffix) ← unframeKey ordered
    return (family, name, key, suffix)

theorem versionKeyRoundTrip (family : Byte) (space : Keyspace) (key suffix : List Byte) :
    versionParts (versionKey family space key suffix) = some (family, space.name, key, suffix) := by
  simp [versionKey, versionParts, physical, Hitch.KV.split_namespace_roundtrip, unframeFrameKey]

theorem versionKeyInjective {familyA familyB : Byte} {spaceA spaceB : Keyspace}
    {keyA keyB tsA tsB : List Byte}
    (h : versionKey familyA spaceA keyA tsA = versionKey familyB spaceB keyB tsB) :
    (familyA, spaceA, keyA, tsA) = (familyB, spaceB, keyB, tsB) := by
  obtain ⟨family, space, key, timestamp⟩ :
      familyA = familyB ∧ spaceA.name = spaceB.name ∧ keyA = keyB ∧ tsA = tsB := by
    simpa only [versionKeyRoundTrip, Option.some.injEq, Prod.mk.injEq] using
      congrArg versionParts h
  have matchSpace : spaceA = spaceB := by
    cases spaceA
    cases spaceB
    simp_all
  simp [family, matchSpace, key, timestamp]

theorem versionKeyPreservesLogicalOrder (family : Byte) (space : Keyspace)
    {a b : List Byte} (order : a < b) (tsA tsB : List Byte) :
    versionKey family space a tsA < versionKey family space b tsB :=
  List.Lex.cons ((Hitch.KV.keyspace_preserves_unsigned_order space _ _).mpr
    (frameKeyPreservesOrder order tsA tsB))

private theorem escapedBoundaryBeforeSameRecord (key suffix : List Byte) :
    escapeZeros key < frameKey key ++ suffix := by
  rw [frameKey, List.append_assoc]
  simpa only [List.append_nil, List.cons_append, List.nil_append] using
    (List.append_left_lt_iff (escapeZeros key)).mpr (List.nil_lt_cons 0 (0 :: suffix))

private theorem earlierRecordBeforeEscapedBoundary {a b : List Byte} (order : a < b)
    (suffix : List Byte) : frameKey a ++ suffix < escapeZeros b := by
  induction order with
  | nil =>
    rename_i byte rest
    by_cases hz : byte = 0
    · subst byte
      exact List.Lex.cons (List.Lex.rel (by decide : (0 : Byte) < 255))
    · simpa [frameKey, escapeZeros, hz] using
        (List.Lex.rel (bytePos hz) :
          [0, 0] ++ suffix < byte :: escapeZeros rest)
  | rel hab =>
    rename_i a ar b br
    have hb : b ≠ 0 := by
      intro eq
      subst b
      have hval := Fin.lt_def.mp hab
      change a.val < 0 at hval
      omega
    by_cases ha : a = 0
    · subst a
      simpa [frameKey, escapeZeros, hb] using
        (List.Lex.rel hab : [0, 255] ++ frameKey ar ++ suffix < b :: escapeZeros br)
    · simpa [frameKey, escapeZeros, ha, hb] using
        (List.Lex.rel hab : [a] ++ frameKey ar ++ suffix < b :: escapeZeros br)
  | @cons byte ar br _ ih =>
    by_cases hz : byte = 0
    · simpa [frameKey, escapeZeros, hz] using List.Lex.cons (a := (0 : Byte))
        (List.Lex.cons (a := (255 : Byte)) ih)
    · simpa [frameKey, escapeZeros, hz] using List.Lex.cons (a := byte) ih

private theorem orderOfEscapedBoundary {record bound : List Byte} (suffix : List Byte) :
    frameKey record ++ suffix < escapeZeros bound ↔ record < bound := by
  constructor
  · intro earlier
    by_cases earlierLogical : record < bound
    · exact earlierLogical
    have later := List.le_iff_lt_or_eq.mp (List.not_lt.mp earlierLogical)
    have crossed : escapeZeros bound < frameKey record ++ suffix := by
      rcases later with less | same
      · have framed := frameKeyPreservesOrder less [] suffix
        have before := escapedBoundaryBeforeSameRecord bound []
        exact Std.lt_trans before framed
      · subst bound
        exact escapedBoundaryBeforeSameRecord record suffix
    exact False.elim (Std.lt_irrefl (Std.lt_trans earlier crossed))
  · exact fun h => earlierRecordBeforeEscapedBoundary h suffix

def recordKey (family : Family) (space : Keyspace) (key suffix : List Byte) : List Byte :=
  if family.ordered then versionKey family.tag space key suffix
  else family.tag :: physical space key

def addressKeyParts (encoded : List Byte) : Option (Byte × Keyspace × List Byte) := do
  match encoded with
  | [] => none
  | family :: rest =>
    let (space, key) ← Hitch.KV.splitPhysicalPosition rest
    return (family, space, key)

theorem addressRecordRoundTrip (family : Family) (space : Keyspace) (key suffix : List Byte)
    (addressed : family.ordered = false) (fits : key.length ≤ 16384) :
    addressKeyParts (recordKey family space key suffix) = some (family.tag, space, key) := by
  simp [addressKeyParts, recordKey, addressed, Hitch.KV.split_physical_position_roundtrip, fits]

def splitSeedBound (family : Family) (space : Keyspace) (key : List Byte) : List Byte :=
  family.tag :: physical space (if family.ordered then escapeZeros key else key)

theorem splitSeedBoundPartitionsEveryFamily (family : Family) (recordSpace boundSpace : Keyspace)
    (record bound suffix : List Byte) :
    recordKey family recordSpace record suffix < splitSeedBound family boundSpace bound ↔
      physical recordSpace record < physical boundSpace bound := by
  cases h : family.ordered
  · simp [recordKey, splitSeedBound, h]
  · simp only [recordKey, splitSeedBound, h, ite_true, versionKey, List.cons_lt_cons_iff,
      Std.lt_irrefl, false_or, true_and]
    change Hitch.KV.ByteLex (physical recordSpace (frameKey record ++ suffix))
      (physical boundSpace (escapeZeros bound)) ↔
        Hitch.KV.ByteLex (physical recordSpace record) (physical boundSpace bound)
    rw [Hitch.KV.keyspaces_ordered_by_prefix, Hitch.KV.keyspaces_ordered_by_prefix]
    exact or_congr Iff.rfl (and_congr_right fun _ => orderOfEscapedBoundary suffix)

theorem bareSplitSeedBound (family : Family) (space : Keyspace) :
    splitSeedBound family space [] = family.tag :: space.prefix := by
  cases family <;> simp [splitSeedBound, Family.ordered, escapeZeros, physical]

theorem frameKeyLengthBound (key : List Byte) : (frameKey key).length ≤ 2 * key.length + 2 := by
  induction key with
  | nil => decide
  | cons byte rest ih =>
    simp [frameKey] at ih
    by_cases hz : byte = 0 <;> simp [frameKey, escapeZeros, hz] <;> omega

private theorem frameZerosLength (n : Nat) :
    (frameKey (List.replicate n 0)).length = 2 * n + 2 := by
  induction n with
  | zero => rfl
  | succ n ih =>
    simp [List.replicate_succ, frameKey, escapeZeros] at ih ⊢
    omega

theorem maxVersionKeyFits (family : Byte) (space : Keyspace) (key timestamp : List Byte)
    (hk : key.length ≤ 16384) (ht : timestamp.length = 8) :
    (versionKey family space key timestamp).length ≤ 32844 := by
  have frame := frameKeyLengthBound key
  have longest := space.prefix_bounds.2
  simp [versionKey, physical, ht]
  omega

theorem zeroKeyReachesVersionKeyBound (family : Byte) (space : Keyspace)
    (longest : space.name.length = 64) (timestamp : List Byte) (ht : timestamp.length = 8) :
    (versionKey family space (List.replicate 16384 0) timestamp).length = 32844 := by
  simp only [versionKey, physical, Keyspace.prefix, List.length_cons, List.length_append,
    List.length_nil, frameZerosLength, longest, ht]

structure Limits where
  command : Nat
  transport : Nat
  record : Nat
  cache : Nat
  batch : Nat

/-- Sizes of canonical encodings prepared for the same command on every replica. -/
structure WriteCost where
  command : Nat
  envelope : Nat
  records : List Nat
  cache : Nat
  appliedMarker : Nat
  framing : Nat

def WriteCost.batch (cost : WriteCost) : Nat :=
  cost.records.sum + cost.appliedMarker + cost.framing

def admits (limits : Limits) (cost : WriteCost) : Bool :=
  cost.command ≤ limits.command && cost.command ≤ cost.envelope &&
    cost.envelope ≤ limits.transport &&
    cost.records.all (· ≤ limits.record) && cost.appliedMarker ≤ limits.record &&
    cost.cache ≤ limits.cache && cost.batch ≤ limits.batch

theorem admittedFits (limits : Limits) (cost : WriteCost) (h : admits limits cost = true) :
    cost.command ≤ limits.command ∧ cost.command ≤ cost.envelope ∧
    cost.envelope ≤ limits.transport ∧
    (∀ size ∈ cost.records, size ≤ limits.record) ∧ cost.appliedMarker ≤ limits.record ∧
    cost.cache ≤ limits.cache ∧ cost.records.sum + cost.appliedMarker ≤ limits.batch := by
  simp [admits, List.all_eq_true] at h
  rcases h with ⟨⟨⟨⟨⟨⟨hc, hcomp⟩, ht⟩, hr⟩, hm⟩, hcache⟩, hb⟩
  exact ⟨hc, hcomp, ht, hr, hm, hcache, by unfold WriteCost.batch at hb; omega⟩

/-- Durable journal state. A Raft entry is reflected in the complete batch at its index. -/
structure Image (Users Txns : Type) where
  users : Users
  transactions : Txns
  applied : Nat
  term : Nat

structure Entry (Users Txns : Type) where
  index : Nat
  term : Nat
  apply : Users → Txns → Users × Txns

def applyEntry (image : Image Users Txns) (entry : Entry Users Txns) : Image Users Txns :=
  if image.applied + 1 = entry.index then
    let (users, transactions) := entry.apply image.users image.transactions
    ⟨users, transactions, entry.index, entry.term⟩
  else image

theorem applyDoesNotSkip (image : Image Users Txns) (entry : Entry Users Txns) :
    (applyEntry image entry).applied = image.applied ∨
    (applyEntry image entry).applied = image.applied + 1 := by
  by_cases h : image.applied + 1 = entry.index
  · exact Or.inr (by simp [applyEntry, h])
  · exact Or.inl (by simp [applyEntry, h])

theorem appliedBatchHasAllEffects (image : Image Users Txns) (entry : Entry Users Txns)
    (h : image.applied + 1 = entry.index) :
    ((applyEntry image entry).users, (applyEntry image entry).transactions,
      (applyEntry image entry).applied) =
      ((entry.apply image.users image.transactions).1,
        (entry.apply image.users image.transactions).2, entry.index) := by
  simp [applyEntry, h]

def afterInterruption (batchDurable : Bool) (image : Image Users Txns) (entry : Entry Users Txns) :
    Image Users Txns :=
  if batchDurable then applyEntry image entry else image

theorem replayAfterUncertainApply (batchDurable : Bool)
    (image : Image Users Txns) (entry : Entry Users Txns) :
    applyEntry (afterInterruption batchDurable image entry) entry = applyEntry image entry := by
  cases batchDurable
  · rfl
  · by_cases h : image.applied + 1 = entry.index
    · simp [afterInterruption, applyEntry, h]
    · simp [afterInterruption, applyEntry, h]

structure Peer (Users Txns : Type) where
  generation : Nat
  retired : Bool
  image : Image Users Txns

def installSnapshot (peer : Peer Users Txns) (generation : Nat)
    (snapshot : Image Users Txns) : Peer Users Txns :=
  if !peer.retired && generation == peer.generation && peer.image.applied < snapshot.applied then
    { peer with image := snapshot }
  else peer

theorem snapshotCannotRewind (peer : Peer Users Txns) (gen : Nat) (snapshot : Image Users Txns) :
    peer.image.applied ≤ (installSnapshot peer gen snapshot).image.applied := by
  simp only [installSnapshot]
  split
  · rename_i h
    simp at h
    exact Nat.le_of_lt h.2
  · exact Nat.le_refl _

theorem snapshotCannotReopenRetiredPeer (peer : Peer Users Txns) (gen : Nat)
    (snapshot : Image Users Txns) (retired : peer.retired = true) :
    installSnapshot peer gen snapshot = peer := by simp [installSnapshot, retired]

theorem lostSnapshotReplyIsSafe (peer : Peer Users Txns) (gen : Nat) (snapshot : Image Users Txns) :
    installSnapshot (installSnapshot peer gen snapshot) gen snapshot =
      installSnapshot peer gen snapshot := by
  unfold installSnapshot
  split <;> simp

theorem interruptedSnapshotRecovers (interruptedBeforePublish : Bool) (peer : Peer Users Txns)
    (gen : Nat) (snapshot : Image Users Txns) :
    installSnapshot
        (if interruptedBeforePublish then peer else installSnapshot peer gen snapshot)
        gen snapshot = installSnapshot peer gen snapshot := by
  cases interruptedBeforePublish <;> simp [lostSnapshotReplyIsSafe]

structure MaintenanceBudget where
  foregroundUnderPressure : Bool
  freeBytes : Nat
  ioBudget : Nat
  catchUpBudget : Nat

def permitsPhysicalSort (budget : MaintenanceBudget) (bytes io catchUp : Nat) : Bool :=
  !budget.foregroundUnderPressure && bytes ≤ budget.freeBytes &&
    io ≤ budget.ioBudget && catchUp ≤ budget.catchUpBudget

theorem maintenanceYieldsToForeground (budget : MaintenanceBudget) (bytes io catchUp : Nat)
    (pressured : budget.foregroundUnderPressure = true) :
    permitsPhysicalSort budget bytes io catchUp = false := by
  simp [permitsPhysicalSort, pressured]

end Hitch.Storage
