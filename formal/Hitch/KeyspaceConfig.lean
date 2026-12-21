import Hitch.KV
import Hitch.Topology

/-! String Keyspace split configuration and the distinct validation rules for
    a shard boundary and a finite Scan endpoint. -/

set_option autoImplicit false

namespace Hitch.KeyspaceConfig

open Hitch.KV (Byte Key PhysicalKey Keyspace selectKeyspace physical splitPhysicalPosition
  minPhysicalPosition keyspaceEnd ScanBounds ByteLex validKey scanBoundsValid scanContains)
open Hitch.Topology (Position Range)

private def hexNibble (byte : Byte) : Option (Fin 16) :=
  let code := byte.val
  if digit : 48 ≤ code ∧ code ≤ 57 then some ⟨code - 48, by omega⟩
  else if upper : 65 ≤ code ∧ code ≤ 70 then some ⟨code - 65 + 10, by omega⟩
  else if lower : 97 ≤ code ∧ code ≤ 102 then some ⟨code - 97 + 10, by omega⟩
  else none

def decodeHex : List Byte → Option Key
  | [] => some []
  | [_] => none
  | high :: low :: rest =>
    match hexNibble high, hexNibble low, decodeHex rest with
    | some a, some b, some decoded =>
      some (⟨a.val * 16 + b.val, by omega⟩ :: decoded)
    | _, _, _ => none

theorem decodedHexLength (encoded : List Byte) (key : Key) (decoded : decodeHex encoded = some key) :
    encoded.length = 2 * key.length := by
  match encoded with
  | [] =>
    simp [decodeHex] at decoded
    subst key
    rfl
  | [_] => simp [decodeHex] at decoded
  | high :: low :: rest =>
    cases h : hexNibble high <;> cases l : hexNibble low <;> cases tail : decodeHex rest <;>
      simp [decodeHex, h, l, tail] at decoded
    rename_i highNibble lowNibble restKey
    subst key
    have sizes := decodedHexLength rest restKey tail
    simp only [List.length_cons]
    omega
termination_by encoded.length

theorem oddLengthHexIsRejected (encoded : List Byte) (odd : encoded.length % 2 = 1) :
    decodeHex encoded = none := by
  cases decoded : decodeHex encoded with
  | none => rfl
  | some key =>
    have sizes := decodedHexLength encoded key decoded
    omega

def validShardBoundary (position : PhysicalKey) : Prop :=
  (splitPhysicalPosition position).isSome = true ∧ minPhysicalPosition < position

private def parseBoundaryParts (name digits : List Byte) : Option PhysicalKey :=
  if digits.length ≤ 2 * 16384 then
    match selectKeyspace name, decodeHex digits with
    | some space, some key =>
      let position := physical space key
      if minPhysicalPosition < position then some position else none
    | _, _ => none
  else none

def parseBoundary (entry : List Byte) : Option PhysicalKey :=
  match entry.splitOn 58 with
  | [name, digits] => parseBoundaryParts name digits
  | _ => none

theorem boundaryPartsAcceptExactlyCanonicalInputs (name digits : List Byte) (pos : PhysicalKey) :
    parseBoundaryParts name digits = some pos ↔
      ∃ space key, selectKeyspace name = some space ∧ decodeHex digits = some key ∧
        key.length ≤ 16384 ∧ pos = physical space key ∧ minPhysicalPosition < pos := by
  constructor
  · intro parsed
    by_cases fits : digits.length ≤ 2 * 16384
    · cases named : selectKeyspace name <;> cases decoded : decodeHex digits <;>
        simp [parseBoundaryParts, fits, named, decoded] at parsed
      rename_i space key
      rcases parsed with ⟨above, rfl⟩
      have sizes := decodedHexLength digits key decoded
      exact ⟨space, key, rfl, rfl, by omega, rfl, above⟩
    · simp [parseBoundaryParts, fits] at parsed
  · rintro ⟨space, key, named, decoded, fits, rfl, above⟩
    have sizes := decodedHexLength digits key decoded
    have encodedFits : digits.length ≤ 2 * 16384 := by omega
    simp [parseBoundaryParts, encodedFits, named, decoded, above]

theorem oversizedHexBoundaryIsRejected (entry name digits : List Byte)
    (fields : entry.splitOn 58 = [name, digits]) (oversized : 2 * 16384 < digits.length) :
    parseBoundary entry = none := by
  simp [parseBoundary, fields, parseBoundaryParts, Nat.not_le.mpr oversized]

theorem parsedBoundaryIsValidAndBounded (entry : List Byte) (pos : PhysicalKey)
    (parsed : parseBoundary entry = some pos) : validShardBoundary pos ∧ pos.length ≤ 16449 := by
  unfold parseBoundary at parsed
  split at parsed
  · rename_i name digits _
    rcases (boundaryPartsAcceptExactlyCanonicalInputs name digits pos).mp parsed with
      ⟨space, key, _, _, fits, rfl, above⟩
    exact ⟨⟨by simp [Hitch.KV.split_physical_position_roundtrip space key fits], above⟩,
      Hitch.KV.physical_key_length_bound space key fits⟩
  · contradiction

private def readBoundaries : List (List Byte) → Option (List PhysicalKey)
  | [] => some []
  | entry :: rest =>
    match parseBoundary entry, readBoundaries rest with
    | some pos, some positions => some (pos :: positions)
    | _, _ => none

private theorem readBoundariesValid (entries : List (List Byte)) (positions : List PhysicalKey)
    (parsed : readBoundaries entries = some positions) :
    positions.length = entries.length ∧
      ∀ pos ∈ positions, validShardBoundary pos ∧ pos.length ≤ 16449 := by
  induction entries generalizing positions with
  | nil =>
    simp [readBoundaries] at parsed
    subst positions
    simp
  | cons first rest ih =>
    cases firstParsed : parseBoundary first <;> cases tailParsed : readBoundaries rest <;>
      simp [readBoundaries, firstParsed, tailParsed] at parsed
    rename_i pos tail
    subst positions
    obtain ⟨size, allTail⟩ := ih tail tailParsed
    refine ⟨by simp [size], ?_⟩
    intro probe member
    rcases List.mem_cons.mp member with rfl | inTail
    · exact parsedBoundaryIsValidAndBounded first probe firstParsed
    · exact allTail probe inTail

def utf8Bytes (value : String) : List Byte :=
  value.toUTF8.data.toList.map fun byte => ⟨byte.toNat, byte.toNat_lt⟩

def defaultBootstrapSplits : List Byte := utf8Bytes "default:80"

def parseBootstrapSplits (raw : Option (List Byte)) : Option (List PhysicalKey) :=
  let entries := (raw.getD defaultBootstrapSplits).splitOn 44
  if entries.length ≤ 32 then
    match readBoundaries entries with
    | some boundaries => if boundaries.Pairwise (· < ·) then some boundaries else none
    | none => none
  else none

/-- Interpret bounded byte positions in the same ordering used by Topology. -/
def boundaryRank (position : PhysicalKey) : Position :=
  Topology.physicalPosition 16449 position

theorem parsedBootstrapSplitsAreStrictlyOrdered (raw : Option (List Byte))
    (positions : List PhysicalKey) (parsed : parseBootstrapSplits raw = some positions) :
    positions.length ≤ 32 ∧
      (∀ pos ∈ positions, validShardBoundary pos ∧ boundaryRank minPhysicalPosition < boundaryRank pos) ∧
      (positions.map boundaryRank).Pairwise (· < ·) := by
  let entries := (raw.getD defaultBootstrapSplits).splitOn 44
  change (if entries.length ≤ 32 then
    (match readBoundaries entries with
     | some boundaries => if boundaries.Pairwise (· < ·) then some boundaries else none
     | none => none)
    else none) = some positions at parsed
  by_cases count : entries.length ≤ 32
  · cases result : readBoundaries entries with
    | none => simp [count, result] at parsed
    | some boundaries =>
      by_cases ascending : boundaries.Pairwise (· < ·)
      · simp [count, result, ascending] at parsed
        subst boundaries
        obtain ⟨size, valid⟩ := readBoundariesValid entries positions result
        have rankOrder {a b : PhysicalKey} (aFits : a.length ≤ 16449) (bFits : b.length ≤ 16449) :
            boundaryRank a < boundaryRank b ↔ a < b :=
          Topology.physical_position_preserves_byte_lexicographic_order 16449 aFits bFits
        refine ⟨by omega, ?_, ?_⟩
        · intro pos member
          obtain ⟨boundary, fits⟩ := valid pos member
          have minFits : minPhysicalPosition.length ≤ 16449 := by decide
          exact ⟨boundary, (rankOrder minFits fits).mpr boundary.2⟩
        · rw [List.pairwise_map]
          exact List.Pairwise.imp_of_mem
            (fun {a b} aMem bMem lt => (rankOrder (valid a aMem).2 (valid b bMem).2).mpr lt) ascending
      · simp [count, result, ascending] at parsed
  · simp [count] at parsed

def validScanEnd (space : Keyspace) (position : PhysicalKey) : Prop :=
  position = keyspaceEnd space ∨
    (splitPhysicalPosition position).any (fun pair => decide (pair.1 = space)) = true

theorem scanEndSentinelIsNeverAShardBoundary (space : Keyspace) :
    validScanEnd space (keyspaceEnd space) ∧ ¬ validShardBoundary (keyspaceEnd space) := by
  simp [validScanEnd, validShardBoundary, Hitch.KV.keyspace_end_is_not_physical_position]

theorem scanEndChecksNamespace (selected actual : Keyspace) (key : Key) (fits : key.length ≤ 16384) :
    validScanEnd selected (physical actual key) ↔ selected = actual := by
  have notSentinel : physical actual key ≠ keyspaceEnd selected := by
    intro impossible
    have decoded := congrArg splitPhysicalPosition impossible
    simp [Hitch.KV.split_physical_position_roundtrip actual key fits,
      Hitch.KV.keyspace_end_is_not_physical_position] at decoded
  simp [validScanEnd, notSentinel, Hitch.KV.split_physical_position_roundtrip actual key fits, eq_comm]

/-- Anchor a guarded scan at a record key, even when the range starts at the
    bare namespace prefix. An exclusive end of 00 leaves no key to guard. -/
def guardedStart (bounds : ScanBounds) : Option Key :=
  match bounds.start with
  | some start => some start
  | none => if bounds.stop = some [0] then none else some [0]

private theorem firstRecordKey (key : Key) (valid : validKey key) :
    ([0] = key ∨ ByteLex [0] key) ∧ ¬ ByteLex key [0] := by
  cases key with
  | nil => simp [validKey] at valid
  | cons head tail =>
    constructor
    · by_cases zero : head = 0
      · subst head
        cases tail with
        | nil => exact .inl rfl
        | cons => exact .inr (.cons .nil)
      · exact .inr (.rel (Nat.pos_of_ne_zero (fun h => zero (Fin.ext h))))
    · intro earlier
      cases earlier with
      | rel h => exact Nat.not_lt_zero _ h
      | cons h => cases h

theorem guardedStartPreservesKeys (bounds : ScanBounds) (key : Key) (valid : validKey key) :
    scanContains bounds key ↔ ∃ start, guardedStart bounds = some start ∧
      scanContains { bounds with start := some start } key := by
  obtain ⟨minimum, noEarlier⟩ := firstRecordKey key valid
  cases h : bounds.start with
  | some start => simp [guardedStart, h, scanContains]
  | none =>
    by_cases empty : bounds.stop = some [0]
    · simp [guardedStart, h, empty, scanContains, noEarlier]
    · simp [guardedStart, h, empty, scanContains, minimum]

theorem guardedStartIsRoutable (bounds : ScanBounds) (valid : scanBoundsValid bounds)
    (start : Key) (found : guardedStart bounds = some start) :
    validKey start ∧ scanContains bounds start := by
  cases h : bounds.start with
  | some lower =>
    simp [guardedStart, h] at found
    subst lower
    exact ⟨valid.1 start h, by simp [h], fun stop ending => valid.2.2 start stop h ending⟩
  | none =>
    by_cases empty : bounds.stop = some [0]
    · simp [guardedStart, h, empty] at found
    simp [guardedStart, h, empty] at found
    subst start
    refine ⟨by simp [validKey], by simp [h], ?_⟩
    intro stop ending
    exact (firstRecordKey stop (valid.2.1 stop ending)).1.resolve_left
      (fun eq => empty (eq ▸ ending))

theorem unsetBootstrapSplitsUseDefault :
    parseBootstrapSplits none = some [utf8Bytes "default" ++ [0, 128]] := by decide

theorem splitListAcceptsBareBoundary :
    parseBootstrapSplits (some (utf8Bytes "default:80,orders:")) =
      some [utf8Bytes "default" ++ [0, 128], utf8Bytes "orders" ++ [0]] := by decide

theorem splitListRejectsMalformedBoundaries :
    (["", ":00", "default", "default:0", "default:zz", "default::00", "default:00,",
      "0:", "orders:,default:80", "orders:,orders:"].all fun text =>
        (parseBootstrapSplits (some (utf8Bytes text))).isNone) = true := by decide

end Hitch.KeyspaceConfig
