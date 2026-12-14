import Lean
import Tarp
import Hitch.ConcurrentPipeline
import Hitch.Decisions

/-! #121 and #123. Import the actual storage model shipped by the Go module.
Each replica decodes a verified extent as a state and progress together.
The suffix is replayed only through the proven Raft commit index. -/
namespace Composition

open Tarp.SingleSync Hitch.Decisions Hitch.ConcurrentPipeline

variable {S C : Type} (step : S → C → S)

/-- The refinement assumption is the encoding of each complete image.
Whether recovery selects the old or the new image follows from Tarp. -/
theorem replaySelected (decode : Extent → S × Nat) (base : S)
    (group suffix : List C) (prior : Nat) {anchor : Boundary}
    {old fresh selected : Extent} {d : Disk} {stage : Stage}
    (images : decode old = (base, prior) ∧
      decode fresh = (view step base group, prior + group.length))
    (allowed : possible old fresh stage d.selector) (opened : inspect anchor d = some selected) :
    let durable := decode selected
    view step durable.1 ((group ++ suffix).drop (durable.2 - prior)) =
      view step base (group ++ suffix) ∧
    (outcome stage = .committed → durable.2 = prior + group.length) := by
  obtain ⟨whole, ack, _⟩ := whole_group allowed opened
  intro durable
  constructor
  · rcases whole with eq | eq
    · simp [durable, eq, images.1]
    · simp [durable, eq, images.2, materialize]
  · intro success
    simp [durable, ack success, images.2]

/-- Tarp's single-sync charge applies to the interleaved successful
execution, assuming ordered storage. The example encodes one index per
abstract byte and models a prior checkpoint plus four new commands.
The general recovery theorem above is independent of this encoding. -/
theorem jointWitness :
    let a := exampleAttempt
    let old : Extent := ⟨⟨1, 0, 0, 0⟩, []⟩
    let fresh : Extent := ⟨⟨1, 1, 4, 4⟩, [2, 3, 4, 5]⟩
    ∃ s : Hitch.ConcurrentPipeline.State,
      Trace a s ∧ Safe a s ∧
      Hitch.AtomicCommit.lookup s.txn = some (.committed (stamp 4 0)) ∧
      s.txn.settled = false ∧
      (∀ k ∈ a.request.keys, ∃ item ∈ s.txn.prepared, item.key = k) ∧
      a.start < stamp 3 (lane 1 0) ∧ stamp 3 (lane 1 0) < stamp 4 0 ∧
      s.log.trimmed = fresh.boundary.sequence ∧
      (charge true .anchored).1 = 1 ∧
      inspect old.boundary ⟨some fresh, fresh.expected⟩ = some fresh ∧
      Hitch.Replication.expand (fun _ => some (8 : Nat)) 0
        [.payload 3, .reuse] = some [3,8] := by
  intro a old fresh
  obtain ⟨s, trace, safe, gc, committed, unresolved, before, after, delta⟩ := simultaneous
  have coverage := Hitch.AtomicCommit.ack_evidence (participantTrace trace) committed (.refl _)
  exact ⟨s, trace, safe, committed, unresolved, coverage.2.2.1, before, after, gc, rfl,
    open_complete ⟨Or.inr ⟨rfl, by decide, by decide, by decide⟩, rfl, List.prefix_refl _⟩,
    delta⟩

/-- A sufficient joint cost envelope. Service and arrivals use the same
work unit over the same interval. Independent primary and secondary
prewrites can overlap when the extra scheduling cost is smaller than
both. Catalog and final decision costs are unchanged. Exclude retries
and stalls from this comparison. -/
theorem costEnvelope (wait rpc copy peer journal primary secondary finish overhead
    debt arrivals service full saved hint : Nat)
    (clock : wait < rpc) (dispatch : 0 < copy) (overlap : peer < journal)
    (parallel : overhead < min primary secondary) (pending : 0 < debt) (capacity : arrivals < service)
    (inImage : saved ≤ full) (reuse : hint < saved) :
    wait + max (copy + peer) journal < rpc + (copy + max peer journal) ∧
    max (copy + peer) journal < copy + max peer journal ∧
    max primary secondary + overhead + rpc + finish < primary + secondary + rpc + finish ∧
    debt + arrivals - service < debt ∧ full - saved + hint < full ∧
    (charge true .anchored).1 < (charge false .portable).1 := by
  have pipeline := (Hitch.Replication.pipelineBound copy peer journal).2.mpr ⟨dispatch, overlap⟩
  exact ⟨by omega, pipeline, by omega, drains pending capacity,
    (Hitch.Replication.smallerTransfer full saved hint inImage).mpr reuse, by decide⟩

/-- The same constants can satisfy every strict inequality at once. -/
example :
    1 + max (2 + 3) 4 < 5 + (2 + max 3 4) ∧ max (2 + 3) 4 < 2 + max 3 4 ∧
    max 3 4 + 1 + 5 + 4 < 3 + 4 + 5 + 4 ∧ 10 + 2 - 3 < 10 ∧ 100 - 40 + 1 < 100 ∧
    (charge true .anchored).1 < (charge false .portable).1 :=
  costEnvelope 1 5 2 3 4 3 4 4 1 10 2 3 100 40 1 (by decide) (by decide)
    (by decide) (by decide) (by decide) (by decide) (by decide) (by decide)

end Composition

open Lean Elab Command in
run_cmd do
  for name in [`Composition.replaySelected, `Composition.jointWitness, `Composition.costEnvelope] do
    for ax in ← Lean.collectAxioms name do
      unless #[`propext, `Classical.choice, `Quot.sound].contains ax do
        throwError "Unexpected axiom {ax} in {name}"
  logInfo "Verified Tarp selection, Hitch replay and joint execution."
