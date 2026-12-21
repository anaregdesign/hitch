import Hitch.Replication
import Hitch.AtomicCommit

/-! Issues #121 and #123. Bucket time is relative to a common externally bounded clock.
Indices below refer to one fixed incarnation and generation. The Journal
supplies the committed suffix after the selected checkpoint. -/
namespace Hitch.ConcurrentPipeline

def stamp (bucket offset : Nat) := bucket * 262144 + offset
def lane (store slot : Nat) := 131072 + (store - 1) * 64 + slot

theorem disjoint {a b i j : Nat} (lower : 0 < a) (order : a < b) (upper : b ≤ 2048)
    (x : i < 64) (y : j < 64) :
    65535 < lane a i ∧ lane a i < lane b j ∧ lane b j < 262144 := by
  unfold lane
  omega

/-- Earlier handout waits for lower ≥ its chosen bucket. A later operation
samples an upper bound, even after a crash and a change of owner. -/
theorem externalOrder {b c i j lower ended began upper : Nat}
    (fits : i < 262144) (waited : b ≤ lower) (valid₁ : lower ≤ ended)
    (after : ended ≤ began) (valid₂ : began ≤ upper) (fresh : upper < c) :
    stamp b i < stamp c j := by
  unfold stamp
  omega

theorem staleBlock : 6 < (9 : Nat) ∧ ¬ (stamp 9 0 < stamp 6 1) := by decide

structure Prefix where
  -- selected is the validated durable Tarp selector, durable the data it covers.
  committed : Nat := 0
  applied : Nat := 0
  durable : Nat := 0
  selected : Nat := 0
  checkpoint : Nat := 0
  trimmed : Nat := 0
  deriving DecidableEq

def Ordered (p : Prefix) : Prop :=
  p.trimmed ≤ p.checkpoint ∧ p.checkpoint ≤ p.selected ∧ p.selected ≤ p.durable ∧
  p.durable ≤ p.applied ∧ p.applied ≤ p.committed ∧ p.applied - p.selected ≤ 64

inductive Move : Prefix → Prefix → Prop where
  | decide (p) (r : Replication.Round) (proof : Replication.Sound r) (ack : r.replied = true) :
      Move p {p with committed := p.committed + 1}
  | apply (p : Prefix) (ready : p.applied < p.committed) (room : p.applied < p.selected + 64) :
      Move p {p with applied := p.applied + 1}
  | sync (p : Prefix) (n : Nat) (advance : p.durable ≤ n) (written : n ≤ p.applied) :
      Move p {p with durable := n, selected := n}
  | cut (p : Prefix) (n : Nat) (advance : p.checkpoint ≤ n) (verified : n ≤ p.selected) :
      Move p {p with checkpoint := n}
  | gc (p : Prefix) (n : Nat) (advance : p.trimmed ≤ n) (covered : n ≤ p.checkpoint) :
      Move p {p with trimmed := n}
  | recover (p : Prefix) :
      Move p {p with applied := p.selected, durable := p.selected}

theorem ordered {p q : Prefix} (h : Ordered p) (step : Move p q) : Ordered q := by
  cases step <;> simp only [Ordered] at * <;> omega

theorem noEarlyTrim : ¬ Ordered { committed := 1, applied := 1, trimmed := 1 } := by
  simp [Ordered]

/-- Per scheduling period, bandwidth for maintenance is reserved even when
the worker and the foreground share a device. Bound is in service units. -/
theorem drains {debt arrivals service : Nat} (busy : 0 < debt) (slack : arrivals < service) :
    debt + arrivals - service < debt := by omega

/-- Independent events can interleave with either participant. A durable
participant step consumes a completed round of its own replicated log. -/
structure State where
  log : Prefix := {}
  txn : AtomicCommit.State := {}

inductive Step (a : AtomicCommit.Attempt) : State → State → Prop where
  | background (s : State) (p) (m : Move s.log p) : Step a s {s with log := p}
  | participant (s : State) (t) (r : Replication.Round) (safe : Replication.Sound r)
      (ack : r.replied = true) (change : AtomicCommit.Step a s.txn t) :
      Step a s ⟨{s.log with committed := s.log.committed + 1}, t⟩

def Safe (a : AtomicCommit.Attempt) (s : State) :=
  Ordered s.log ∧ AtomicCommit.Consistent a s.txn

theorem initial (a) : Safe a {} := ⟨by simp [Ordered], AtomicCommit.initial_consistent a⟩

theorem preserve {a s t} (h : Safe a s) (m : Step a s t) : Safe a t := by
  cases m with
  | background _ step => exact ⟨ordered h.1 step, h.2⟩
  | participant t r safe ack change =>
    exact ⟨ordered h.1 (.decide _ r safe ack), AtomicCommit.preserve h.2 change⟩

inductive Trace (a : AtomicCommit.Attempt) : State → Prop where
  | start : Trace a {}
  | next {s t} : Trace a s → Step a s t → Trace a t

theorem interleaving {a s} (h : Trace a s) : Safe a s := by
  induction h with
  | start => exact initial a
  | next _ step ih => exact preserve ih step

theorem participantTrace {a s} (history : Trace a s) :
    AtomicCommit.Trace a AtomicCommit.initial s.txn := by
  induction history with
  | start => exact .refl _
  | next _ step ih =>
    cases step with
    | background => exact ih
    | participant _ _ _ _ change => exact .next ih change

/-- The third key is a guard. The secondary orders the guard and a write
in a single group. Both groups must prepare before FinishPrimary. -/
def exampleAttempt : AtomicCommit.Attempt :=
  let space : KV.Keyspace := ⟨[65], by decide⟩
  ⟨⟨space, [⟨[165], .absent⟩], [⟨[36], .put [1]⟩, ⟨[164], .put [2]⟩]⟩,
   ⟨1, 1, 1, space, [36]⟩, stamp 2 0⟩

/-- One 1PC command interleaves with the two prepares and primary
decision. The selected prefix includes all four events before trimming. -/
theorem simultaneous :
    let a := exampleAttempt
    let ts := stamp 4 0
    ∃ s, Trace a s ∧ Safe a s ∧ s.log.trimmed = 4 ∧
      AtomicCommit.lookup s.txn = some (.committed ts) ∧ s.txn.settled = false ∧
      a.start < stamp 3 (lane 1 0) ∧ stamp 3 (lane 1 0) < ts ∧
      Replication.expand (fun _ => some (8 : Nat)) 0 [.payload 3, .reuse] = some [3,8] := by
  intro a ts
  obtain ⟨sound, sent, replied⟩ := Replication.overlapped
  have ok := Replication.traceSound (Replication.traceSound sound sent) replied
  let primary : KV.PreparedKey := ⟨[36], a.start + 1, true⟩
  let secondary : KV.PreparedKey := ⟨[164], a.start + 1, false⟩
  let guard : KV.PreparedKey := ⟨[165], a.start + 1, false⟩
  let db : KV.Database := fun _ => none
  let unlocked : KV.Key → Bool := fun _ => false
  have h1 := Trace.next (.start (a := a))
    (.participant _ _ _ ok rfl (.prepare _ db [⟨[36], 0, 0, none⟩] unlocked true [primary]
      rfl (by simp) rfl))
  have h2 := Trace.next h1 (.background _ _ (.decide _ _ ok rfl))
  have h3 := Trace.next h2 (.participant _ _ _ ok rfl
    (.prepare _ db [⟨[164], 0, 0, none⟩, ⟨[165], 0, 0, none⟩] unlocked false
      [guard, secondary, primary] rfl (by simp) rfl))
  have h4 := Trace.next h3 (.participant _ _ _ ok rfl (.finish _ ts rfl rfl))
  have h5 := Trace.next h4 (.background _ _ (.apply _ (by dsimp <;> decide) (by dsimp <;> decide)))
  have h6 := Trace.next h5 (.background _ _ (.apply _ (by dsimp <;> decide) (by dsimp <;> decide)))
  have h7 := Trace.next h6 (.background _ _ (.apply _ (by dsimp <;> decide) (by dsimp <;> decide)))
  have h8 := Trace.next h7 (.background _ _ (.apply _ (by dsimp <;> decide) (by dsimp <;> decide)))
  have h9 := Trace.next h8 (.background _ _ (.sync _ 4 (by dsimp <;> decide) (by dsimp <;> decide)))
  have h10 := Trace.next h9 (.background _ _ (.cut _ 4 (by dsimp <;> decide) (by dsimp <;> decide)))
  have h11 := Trace.next h10 (.background _ _ (.gc _ 4 (by dsimp <;> decide) (by dsimp <;> decide)))
  exact ⟨_, h11, interleaving h11, rfl, rfl, rfl,
    by simp [a, exampleAttempt, lane, stamp], by simp [lane, stamp, ts], rfl⟩

/-- Model the cursor budget on an otherwise eligible shard. -/
def pageBudget (debt pressure foreground : Bool) : Nat :=
  if debt then 1 else if pressure then 8 else if foreground then 32 else 128

theorem fairSlice (debt pressure foreground : Bool) :
    0 < pageBudget debt pressure foreground ∧ pageBudget debt pressure foreground ≤ 128 ∧
    (debt → pageBudget debt pressure foreground = 1) := by
  cases debt <;> cases pressure <;> cases foreground <;> decide

/-- Grant handoff skips the unissued suffix, even if the time bound
has not yet caught up with the old leader's high-water mark. -/
theorem grantHandoff (a b high slot : Nat) (inGrant : a ≤ high)
    (fresh : high < b) (fits : slot < 65536) :
    stamp a slot < stamp b 0 := by unfold stamp; omega

theorem catalogCut (b c slot : Nat) (burned : b < c) (fits : slot < 262144) :
    stamp b slot < stamp c 1 ∧ stamp c 1 < stamp c (lane 1 0) := by
  unfold stamp lane
  omega

end Hitch.ConcurrentPipeline
