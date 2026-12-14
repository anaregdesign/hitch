import Std

/-!
Recovery and retirement for #119. Each position belongs to one replica,
generation and log. The model assumes Raft's committed-prefix property and a
deterministic command evaluator. A selected, verified disk frame is atomic.
We do not assume that a commit or a memory publication is a disk checkpoint.
-/
namespace Hitch.Journal

structure Positions where
  checkpoint : Nat
  persisted : Nat
  applied : Nat
  committed : Nat
  last : Nat

def Ordered (p : Positions) : Prop :=
  p.checkpoint ≤ p.persisted ∧ p.persisted ≤ p.applied ∧
  p.applied ≤ p.committed ∧ p.committed ≤ p.last

/-- Changes to a single active storage generation. A memory publication may
    advance several entries but the worker persists only a contiguous cut. -/
inductive Step : Positions → Positions → Prop where
  | append (p : Positions) (last : Nat) (stable : p.committed ≤ last) :
      Step p {p with last := last}
  | decide (p : Positions) (k : Nat) (stable : p.committed ≤ k) (present : k ≤ p.last) :
      Step p {p with committed := k}
  | apply (p : Positions) (a : Nat) (next : p.applied ≤ a) (chosen : a ≤ p.committed) :
      Step p {p with applied := a}
  | save (p : Positions) (cut : Nat) (next : p.persisted ≤ cut) (visible : cut ≤ p.applied) :
      Step p {p with persisted := cut}
  | seal (p : Positions) (c : Nat) (newer : p.checkpoint ≤ c) (saved : c ≤ p.persisted) :
      Step p {p with checkpoint := c}

theorem step_preserves_order {p q : Positions} (h : Ordered p) (s : Step p q) :
    Ordered q ∧ p.committed ≤ q.committed ∧ p.persisted ≤ q.persisted ∧
    p.checkpoint ≤ q.checkpoint := by
  cases s <;> simp [Ordered] at * <;> omega

/-- Once the worker has stopped with an uncertain result, the new marker is
    read from the selected state. A smaller fresh prefix cannot be invented. -/
def Reopened (p : Positions) (cut verified : Nat) : Prop :=
  verified = p.persisted ∨ verified = cut

theorem reopen_bounds {p : Positions} {cut verified : Nat} (h : Ordered p)
    (requested : p.persisted ≤ cut ∧ cut ≤ p.applied) (disk : Reopened p cut verified) :
    p.checkpoint ≤ verified ∧ verified ≤ p.committed ∧
    Ordered {p with persisted := verified, applied := verified} := by
  simp [Reopened, Ordered] at *
  omega

/-- For journal metadata folded into normal appends, the durable marker can
    lag the application image. Observing RAM alone cannot advance it. -/
def marker (prior verified applied commit : Nat) : Nat :=
  max prior (min verified (min applied commit))

theorem journal_cannot_skip_ram {p : Positions} (h : Ordered p) (prior verified : Nat)
    (old : prior ≤ p.persisted) (known : verified ≤ p.persisted)
    (gap : p.persisted < p.applied) :
    marker prior verified p.applied p.committed < p.applied ∧
    marker prior p.applied p.applied p.committed = p.applied := by
  unfold marker
  unfold Ordered at h
  omega

/-- Restore a deterministic ordered sequence. Commands include no-ops and
    membership operations. The state type can include receipts and Outbox. -/
def restore {S E : Type} (apply : S → E → S) (initial : S)
    (entries : List E) (cut k : Nat) : S :=
  let through := entries.take k
  let image := (through.take cut).foldl apply initial
  (through.drop cut).foldl apply image

theorem replay_from_verified_image {S E : Type} (apply : S → E → S)
    (initial : S) (entries : List E) (cut k : Nat) :
    restore apply initial entries cut k = (entries.take k).foldl apply initial := by
  unfold restore
  simp only [← List.foldl_append, List.take_append_drop]

theorem repeated_recovery {S E : Type} (apply : S → E → S) (initial : S)
    (entries : List E) (cut₁ cut₂ k : Nat) :
    restore apply initial entries cut₁ k = restore apply initial entries cut₂ k := by
  rw [replay_from_verified_image, replay_from_verified_image]

/-- Checked replay with the actual log, an independently supplied image,
    and a claimed commit index. Refuse holes and captures past the cut. -/
def replay {S E : Type} (apply : S → E → S) (image : S)
    (cut k : Nat) (suffix : List E) : Option S :=
  if cut ≤ k ∧ k ≤ cut + suffix.length then
    some ((suffix.take (k - cut)).foldl apply image)
  else none

theorem no_speculative_suffix {S E : Type} (apply : S → E → S) (image : S)
    (cut : Nat) (committed speculative : List E) :
    replay apply image cut (cut + committed.length) (committed ++ speculative) =
      some (committed.foldl apply image) := by
  simp [replay]

theorem reject_gap {S E : Type} (apply : S → E → S) (image : S)
    (cut k : Nat) (suffix : List E) (gap : cut + suffix.length < k) :
    replay apply image cut k suffix = none := by
  simp [replay, Nat.not_le.mpr gap]

/-- A local checkpoint is allowed to advance by reusing the old image and
    a verified delta. A future replay cannot distinguish the representation. -/
theorem incremental_checkpoint {S E : Type} (apply : S → E → S) (image : S)
    (delta tail : List E) :
    tail.foldl apply (delta.foldl apply image) = (delta ++ tail).foldl apply image :=
  (List.foldl_append ..).symm

/-- A recovery route needs all entries strictly above its verified cut up
    to and including the committed bound. -/
structure Route where
  group : Nat
  cut : Nat
  committed : Nat

structure Entry where
  group : Nat
  index : Nat

def Needed (r : Route) (e : Entry) : Prop :=
  e.group = r.group ∧ r.cut < e.index ∧ e.index ≤ r.committed

def Covered (routes : List Route) (live : Entry → Prop) : Prop :=
  ∀ r ∈ routes, ∀ e, Needed r e → live e

def Removable (routes : List Route) (segment copied : Entry → Prop) : Prop :=
  ∀ r ∈ routes, ∀ e, Needed r e → segment e → copied e

theorem shared_segment_retirement (routes : List Route) (live segment copied : Entry → Prop)
    (covered : Covered routes live) :
    Covered routes (fun e => (live e ∧ ¬segment e) ∨ copied e) ↔
      Removable routes segment copied := by
  constructor
  · intro ok r hr e needed old
    rcases ok r hr e needed with ⟨_, other⟩ | relocated
    · exact False.elim (other old)
    · exact relocated
  · intro ok r hr e needed
    by_cases old : segment e
    · exact Or.inr (ok r hr e needed old)
    · exact Or.inl ⟨covered r hr e needed, old⟩

theorem older_checkpoint_requires_suffix (p : Positions) (h : Ordered p)
    (gap : p.checkpoint < p.persisted) (group : Nat) :
    Needed ⟨group, p.checkpoint, p.committed⟩ ⟨group, p.persisted⟩ ∧
    ¬Needed ⟨group, p.persisted, p.committed⟩ ⟨group, p.persisted⟩ := by
  simp [Needed, gap]
  unfold Ordered at h
  omega

/-- Starting at the newly saved image rather than the older checkpoint
    produces the identical state even with an uncommitted tail on disk. -/
theorem recovery_paths_agree {S E : Type} (apply : S → E → S) (image : S)
    (c : Nat) (saved pending speculative : List E) :
    replay apply image c (c + (saved ++ pending).length)
        ((saved ++ pending) ++ speculative) =
      replay apply (saved.foldl apply image) (c + saved.length)
        (c + saved.length + pending.length) (pending ++ speculative) := by
  rw [no_speculative_suffix, no_speculative_suffix, incremental_checkpoint]

/-- Each durable frame updates the visible map of log rows. A range trim
    affects just its own group and includes both endpoints. -/
def trim (owner start stop : Nat) (old : Entry → Option Nat) (e : Entry) : Option Nat :=
  if e.group = owner ∧ start ≤ e.index ∧ e.index ≤ stop then none else old e

theorem trim_preserves_other_routes (owner start stop : Nat) (old : Entry → Option Nat)
    (r : Route) (e : Entry) (safe : r.group = owner → stop ≤ r.cut) (needed : Needed r e) :
    trim owner start stop old e = old e := by
  unfold Needed at needed
  unfold trim
  split
  · exfalso
    omega
  · rfl

/-- Bounded worker progress under a fixed input cut. A positive persistence
    budget strictly decreases the gap whenever a save actually completes. -/
theorem save_makes_progress (p : Positions) (h : Ordered p)
    (debt : p.persisted < p.applied) (budget : Nat) (positive : 0 < budget) :
    let target := min p.applied (p.persisted + budget)
    Ordered {p with persisted := target} ∧
      p.applied - target < p.applied - p.persisted := by
  simp [Ordered] at *
  omega

end Hitch.Journal
