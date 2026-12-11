import Hitch.KV
import Hitch.Topology

namespace Hitch.Namespace

open Hitch.KV (Keyspace Key PhysicalKey physical keyspaceUpper)
open Hitch.Topology (Position Range physicalPosition)

/-- The routing domain includes a framed Keyspace name and up to 16 KiB of logical key. -/
def rank (key : PhysicalKey) : Position := physicalPosition 16449 key

def scanRange (space : Keyspace) : Range :=
  ⟨rank (physical space []), (keyspaceUpper space).map rank⟩

private theorem rankLt {left right : PhysicalKey} (l : left.length ≤ 16449)
    (r : right.length ≤ 16449) : rank left < rank right ↔ left < right :=
  Hitch.Topology.physical_position_preserves_byte_lexicographic_order 16449 l r

private theorem rankLe {left right : PhysicalKey} (l : left.length ≤ 16449)
    (r : right.length ≤ 16449) : rank left ≤ rank right ↔ left ≤ right := by
  rw [← Nat.not_lt, ← List.not_lt]
  exact not_congr (rankLt r l)

private theorem recordFits (space : Keyspace) {key : Key} (fits : key.length ≤ 16384) :
    (physical space key).length ≤ 16449 :=
  Hitch.KV.physical_key_length_bound space key fits

private theorem upperFits {space : Keyspace} {upper : PhysicalKey}
    (h : keyspaceUpper space = some upper) : upper.length ≤ 16449 := by
  simp only [keyspaceUpper, Option.some.injEq] at h
  subst upper
  have := space.name_bounds.2
  simp [Hitch.KV.keyspaceEnd]
  omega

theorem rankedScanIsolatesNamespace (selected actual : Keyspace) (key : Key)
    (fits : key.length ≤ 16384) :
    (scanRange selected).owns (rank (physical actual key)) ↔ selected = actual := by
  have lowerBound := rankLe (recordFits selected (key := []) (by decide))
    (recordFits actual fits)
  have upperBound : Hitch.Topology.belowStop (rank (physical actual key))
      ((keyspaceUpper selected).map rank) ↔
        (∀ bound, keyspaceUpper selected = some bound → physical actual key < bound) := by
    cases h : keyspaceUpper selected with
    | none => simp [Hitch.Topology.belowStop]
    | some bound =>
      simpa [Hitch.Topology.belowStop] using rankLt (recordFits actual fits) (upperFits h)
  change (rank (physical selected []) ≤ rank (physical actual key) ∧
    Hitch.Topology.belowStop (rank (physical actual key)) ((keyspaceUpper selected).map rank)) ↔ _
  rw [lowerBound, upperBound, List.le_iff_lt_or_eq, or_comm]
  simp only [show physical selected [] = selected.prefix by simp [physical]]
  change Hitch.KV.inPhysicalKeyspace selected (physical actual key) ↔ selected = actual
  exact ⟨Hitch.KV.keyspace_interval_excludes_other_records, fun same => by
    subst actual
    exact Hitch.KV.keyspace_interval_contains_record selected key⟩

theorem splitPreservesNamespaceScan (range : Range) (boundary : Position)
    (valid : range.interior boundary) (selected actual : Keyspace)
    (key : Key) (fits : key.length ≤ 16384) :
    let position := rank (physical actual key)
    (scanRange selected).owns position ∧
        ((range.lower boundary).owns position ∨ (range.upper boundary).owns position) ↔
      selected = actual ∧ range.owns position := by
  dsimp only
  rw [rankedScanIsolatesNamespace _ _ _ fits]
  have ownership := Hitch.Topology.split_owns_exactly_one (key := rank (physical actual key)) valid
  constructor
  · rintro ⟨same, lower | upper⟩
    · exact ⟨same, ownership.mpr (.inl ⟨lower, fun overlap =>
        Nat.not_lt_of_ge overlap.1 lower.2⟩)⟩
    · exact ⟨same, ownership.mpr (.inr ⟨upper, fun overlap =>
        Nat.not_lt_of_ge upper.1 overlap.2⟩)⟩
  · rintro ⟨same, owned⟩
    rcases ownership.mp owned with ⟨lower, _⟩ | ⟨upper, _⟩
    · exact ⟨same, .inl lower⟩
    · exact ⟨same, .inr upper⟩

theorem mergePreservesNamespaceScan (left right : Range)
    (adj : left.adjacent right) (selected actual : Keyspace)
    (key : Key) (fits : key.length ≤ 16384) :
    let position := rank (physical actual key)
    (scanRange selected).owns position ∧ (left.merged right).owns position ↔
      selected = actual ∧ (left.owns position ∨ right.owns position) := by
  dsimp only
  rw [rankedScanIsolatesNamespace _ _ _ fits]
  have ownership := Hitch.Topology.merge_owns_iff_either (key := rank (physical actual key)) adj
  constructor
  · rintro ⟨same, mergedOwns⟩
    rcases ownership.mp mergedOwns with ⟨lOwns, _⟩ | ⟨rOwns, _⟩
    · exact ⟨same, .inl lOwns⟩
    · exact ⟨same, .inr rOwns⟩
  · rintro ⟨same, lOwns | rOwns⟩
    · refine ⟨same, ownership.mpr (.inl ⟨lOwns, ?_⟩)⟩
      intro rOwns
      have eqStop := adj.2.1
      have below := lOwns.2
      have ltStart : rank (physical actual key) < right.start := by
        simpa [eqStop, Hitch.Topology.belowStop] using below
      exact Nat.not_lt_of_ge rOwns.1 ltStart
    · refine ⟨same, ownership.mpr (.inr ⟨rOwns, ?_⟩)⟩
      intro lOwns
      have eqStop := adj.2.1
      have below := lOwns.2
      have ltStart : rank (physical actual key) < right.start := by
        simpa [eqStop, Hitch.Topology.belowStop] using below
      exact Nat.not_lt_of_ge rOwns.1 ltStart

end Hitch.Namespace
