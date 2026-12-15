import Hitch.Producer

/-!
# Fixed destination producer lanes (#153)

All destinations are logical Topic partitions. All sources are logical
Keyspace/key FIFOs across Topics. Producer.Lane.slots is now a *ghost*
of the last append per source and partition. It need never be allocated,
looked up or persisted. Only the fixed physical table below is consulted.
Receipt.rows models authenticated count and collision-free digest. A
retained group may include a historical prefix of a still-active source.
-/
namespace Hitch.Messaging.Lanes

open Hitch.Messaging.Producer
open Hitch.Messaging.Progress (Item)

abbrev Slot := Fin 16
abbrev Entry := ProducerId × Receipt

structure Group where
  sequence : Nat
  stop : Nat
  entries : List Entry
  bytes : Nat

structure Partition where
  tail : Nat
  watermark : Nat
  table : Slot → Option Group

structure State where
  fifo : ProducerId → Producer.Lane
  log : Nat → Partition

def initial : State := ⟨fun _ => empty, fun _ => ⟨0, 0, fun _ => none⟩⟩

def Has (s : State) (p : ProducerId) (d : Nat) (r : Receipt) : Prop :=
  ∃ i b, (s.log d).table i = some b ∧ (p, r) ∈ b.entries

-- The offset allocator is the ordinary data path, with one contiguous
-- range per nonempty prefix. There is no additional sequence input.
inductive Placed : Nat → List Entry → Nat → Prop
  | nil (n) : Placed n [] n
  | cons {n stop p r xs} (start : r.offset = n) (nz : r.rows ≠ [])
      (next : Placed (n + r.rows.length) xs stop) :
      Placed n ((p, r) :: xs) stop

theorem interval {n stop xs} (placed : Placed n xs stop) :
    n ≤ stop ∧ (xs ≠ [] → n < stop) ∧
    ∀ p r, (p, r) ∈ xs → n ≤ r.offset ∧ r.offset < r.offset + r.rows.length ∧
      r.offset + r.rows.length ≤ stop := by
  induction placed with
  | nil => simp
  | @cons n stop p r xs start nz _ ih =>
    have len := List.length_pos_iff.mpr nz
    have upper := ih.1
    refine ⟨by omega, fun _ => by omega, ?_⟩
    intro k y mem
    rcases List.mem_cons.mp mem with eq | later
    · obtain ⟨rfl, rfl⟩ := Prod.mk.inj eq
      omega
    · have h := ih.2.2 k y later
      omega

theorem disjoint {n stop xs} (placed : Placed n xs stop) :
    xs.Pairwise (fun a b => a.2.offset + a.2.rows.length ≤ b.2.offset) := by
  induction placed with
  | nil => simp
  | cons start _ next ih =>
    refine List.pairwise_cons.mpr ⟨?_, ih⟩
    rintro ⟨p, r⟩ mem
    rw [start]
    exact ((interval next).2.2 p r mem).1

def Fits (l : Partition) : Prop :=
  let groups := (List.finRange 16).filterMap l.table
  (groups.map (fun g => g.entries.length)).sum ≤ 128 ∧
  (groups.map Group.bytes).sum ≤ 48 * 1024

def Valid (l : Partition) : Prop :=
  l.watermark ≤ l.tail ∧ ∀ i b, l.table i = some b →
    Placed b.sequence b.entries b.stop ∧ b.sequence < b.stop ∧ b.stop ≤ l.tail

-- 'act d r' labels exactly the new committed rows. Replay, including
-- replay mixed into a fresh batch, is quiet for that producer.
def quiet : Nat → Receipt → Prop := fun _ _ => False

inductive Action (s : Producer.Lane) : Producer.Lane → (Nat → Receipt → Prop) → Prop where
  | enqueue (xs : List Item) : Action s (post s xs) quiet
  | renewAt (g : Nat) (drained : s.pending = []) (newer : s.seq.generation < g) :
      Action s (renew s g) quiet
  | append (d : Nat) (r : Receipt) (proof : Fresh s d r) :
      Action s (accept s d r) (fun e y => e = d ∧ y = r)
  | release (d : Nat) (r : Receipt) (seen : s.slots d = some r) (head : Head s d r) :
      Action s (retire s r) quiet
  | idle : Action s s quiet

theorem projects {s t act} (a : Action s t act) : Move s none t := by
  cases a with
  | enqueue xs => exact .enqueue xs
  | renewAt g h k => exact .rollover g h k
  | append d r ok => exact .append d r ok
  | release d r seen h => exact .release d r seen h
  | idle => exact .unchanged

structure Step (s t : State) : Prop where
  monotone : ∀ d, (s.log d).tail ≤ (t.log d).tail ∧ (s.log d).watermark ≤ (t.log d).watermark
  effects : ∀ p, ∃ act, Action (s.fifo p) (t.fifo p) act ∧
    (∀ d r, act d r → Has t p d r ∧ (s.log d).tail ≤ r.offset) ∧
    (∀ d r, Has t p d r → Has s p d r ∨ act d r)
  refresh : ∀ d i b, (t.log d).table i = some b →
    (s.log d).table i = some b ∨ (s.log d).tail ≤ b.sequence
  removed : ∀ p d r, Has s p d r → Has t p d r ∨
    (Before r (s.fifo p).seq ∧ r.offset + r.rows.length ≤ (t.log d).watermark)

inductive History (s : State) : State → Prop
  | start : History s s
  | more {t u} (past : History s t) (step : Step t u) : History s u

theorem projection {s t} (h : History s t) (p : ProducerId) (d : Nat) :
    Run d (s.fifo p) 0 (t.fifo p) 0 := by
  induction h with
  | start => exact .start
  | more _ step ih =>
    obtain ⟨_, a, _⟩ := step.effects p
    exact .more ih (projects a) (by decide) (by simp)

theorem accounting {s} (past : History initial s) (p : ProducerId) :
    (∃ rest, (s.fifo p).admitted = (s.fifo p).accepted ++ rest ∧
      ∃ pending, (s.fifo p).pending = pending ++ rest) ∧
    (∀ i < (s.fifo p).accepted.length, (s.fifo p).accepted[i]? = (s.fifo p).admitted[i]?) ∧
    ((s.fifo p).admitted.Nodup → (s.fifo p).accepted.Nodup) :=
  no_loss_or_double_append (projection past p 0)

-- Exact correspondence for every unreleased prefix, in both directions.
-- Stale physical entries outlive source acknowledgement but cannot
-- count as a receipt for another generation or absolute position.
def Linked (s : State) : Prop :=
  ∀ p d r, (Has s p d r → Before r (s.fifo p).seq ∨
      ((s.fifo p).slots d = some r ∧ Head (s.fifo p) d r)) ∧
    ((s.fifo p).slots d = some r → Head (s.fifo p) d r → Has s p d r)

theorem linked {s} (past : History initial s) : Linked s := by
  induction past with
  | start => simp [Linked, Has, initial, empty]
  | @more s t hist step ih =>
    intro p d r
    obtain ⟨act, a, inserted, existsAt⟩ := step.effects p
    have move : Run d (s.fifo p) 0 (t.fifo p) 0 :=
      .more .start (projects a) (by decide) (by simp)
    constructor
    · intro mem
      rcases existsAt d r mem with old | added
      · rcases (ih p d r).1 old with expired | ⟨seen, head⟩
        · exact .inl (before_stable expired move)
        · exact receipt_until_release seen head move
      · right
        have activate : ∀ {x y lab}, Action x y lab → lab d r →
            y.slots d = some r ∧ Head y d r := by
          intro x y lab action occurs
          cases action with
          | append e w fresh =>
            obtain ⟨rfl, rfl⟩ := occurs
            exact ⟨by simp [accept, Progress.put], fresh.1⟩
          | _ => contradiction
        exact activate a added
    · intro seen head
      have prior : ∀ {x y lab}, Action x y lab → y.slots d = some r → Head y d r →
          lab d r ∨ x.slots d = some r := by
        intro x y lab action slot _
        cases action with
        | append e w _ =>
          by_cases eq : d = e
          · subst e
            exact .inl ⟨rfl, by simpa [accept, Progress.put] using slot.symm⟩
          · exact .inr (by simpa [accept, Progress.put, eq] using slot)
        | _ => exact .inr slot
      rcases prior a seen head with added | old
      · exact (inserted d r added).1
      have ok := (trace_sound empty_sound (projection hist p d)).1
      have held := (ok.2.2 d r old).resolve_left
        (fun expired => current_not_before head (before_stable expired move))
      exact (step.removed p d r ((ih p d r).2 old held.1)).resolve_right
        (fun gone => current_not_before held.1 gone.1)


/-! First refinement. Tail samples can precede several independent
quorum reads and the commit gate by an arbitrary number of transitions.
GC of entries already below the sample is harmless. -/
def Missing (s : State) (p : ProducerId) (d : Nat) (q : Producer.Seq) :=
  ∀ old, Has s p d old → old.seq ≠ q

theorem clocks {s t} (past : History s t) (d : Nat) :
    (s.log d).tail ≤ (t.log d).tail ∧ (s.log d).watermark ≤ (t.log d).watermark := by
  induction past with
  | start => simp
  | more _ step ih =>
    exact ⟨Nat.le_trans ih.1 (step.monotone d).1, Nat.le_trans ih.2 (step.monotone d).2⟩

theorem after_sample {sample now p d q} (before : History sample now)
    (absent : Missing sample p d q) {old} (seen : Has now p d old) (eq : old.seq = q) :
    (sample.log d).tail ≤ old.offset := by
  induction before with
  | start => exact absurd eq (absent old seen)
  | more past step ih =>
    obtain ⟨_, _, added, existsAt⟩ := step.effects p
    rcases existsAt d old seen with prior | new
    · exact ih prior
    · exact Nat.le_trans (clocks past d).1 (added d old new).2

private theorem fresh_step {x y act d r} (a : Action x y act) (ready : Fresh x d r) :
    Fresh y d r ∨ ∃ old, act d old ∧ old.seq = r.seq ∧ old.rows ≠ [] := by
  cases a with
  | idle => exact .inl ready
  | enqueue xs =>
    obtain ⟨⟨q, nz, ⟨rest, tail⟩, route⟩, before⟩ := ready
    exact .inl ⟨⟨q, nz, ⟨rest ++ xs, by simp [post, tail]⟩, route⟩, before⟩
  | renewAt g drained _ =>
    obtain ⟨rest, p⟩ := ready.1.2.2.1
    exact absurd (List.append_eq_nil_iff.mp (p.symm.trans drained)).1 ready.1.2.1
  | release _ _ seen head => exact absurd ready (pending_prevents_reappend seen head d r)
  | append e other checked =>
    exact .inr ⟨other, ⟨same_route ready.1 checked.1, rfl⟩,
      checked.1.1.trans ready.1.1.symm, checked.1.2.1⟩

-- If a concurrent append beat us, its entry remains visible OR its
-- exclusive end has passed the sample. A later prefix can be collected
-- even when an older entry still shares a group with a stalled source.
def Protected (n : Nat) (s : State) (p : ProducerId) (d : Nat) (r : Receipt) :=
  Fresh (s.fifo p) d r ∨ n < (s.log d).watermark ∨
    ∃ old, Has s p d old ∧ old.seq = r.seq ∧ n ≤ old.offset ∧ old.rows ≠ []

theorem protected_history {n start now p d r} (past : History start now)
    (lo : n ≤ (start.log d).tail) (guard : Protected n start p d r) :
    Protected n now p d r := by
  induction past with
  | start => exact guard
  | @more s t prior step ih =>
    rcases ih with fresh | bumped | ⟨old, seen, eq, lower, nz⟩
    · obtain ⟨act, a, added, _⟩ := step.effects p
      rcases fresh_step a fresh with stable | ⟨old, new, eq, nz⟩
      · exact .inl stable
      obtain ⟨seen, offset⟩ := added d old new
      exact .inr (.inr ⟨old, seen, eq, Nat.le_trans lo (Nat.le_trans (clocks prior d).1 offset), nz⟩)
    · exact .inr (.inl (Nat.lt_of_lt_of_le bumped (step.monotone d).2))
    · rcases step.removed p d old seen with kept | ⟨_, upper⟩
      · exact .inr (.inr ⟨old, kept, eq, lower, nz⟩)
      · have pos := List.length_pos_iff.mpr nz
        exact .inr (.inl (by omega))

theorem delayed_quorum {sample checked gate p d r}
    (past : History initial checked) (before : History sample checked)
    (after : History checked gate) (head : Head (checked.fifo p) d r)
    (first : Missing sample p d r.seq) (last : Missing gate p d r.seq)
    (fence : (gate.log d).watermark ≤ (sample.log d).tail) :
    Fresh (gate.fifo p) d r := by
  have guard : Protected (sample.log d).tail checked p d r := by
    by_cases f : Fresh (checked.fifo p) d r
    · exact .inl f
    have ok := (trace_sound empty_sound (projection past p d)).1
    have notOld : ¬ ∀ old, (checked.fifo p).slots d = some old → Before old (checked.fifo p).seq :=
      fun all => f ⟨head, all⟩
    obtain ⟨old, seen, notBefore⟩ := by simpa only [Classical.not_forall, Classical.not_imp] using notOld
    have h := ((ok.2.2 d old seen).resolve_left notBefore).1
    have physical := (linked past p d old).2 seen h
    have eq := h.1.trans head.1.symm
    exact .inr (.inr ⟨old, physical, eq, after_sample before first physical eq, h.2.1⟩)
  rcases protected_history after (clocks before d).1 guard with ready | bumped | ⟨old, seen, eq, _⟩
  · exact ready
  · omega
  · exact absurd eq (last old seen)

-- A verified candidate must never consume a prefix which was present at
-- sample time and collected while the verifier was between reads. The
-- collection end alone would not catch that case.
theorem sampled_match_blocks_fresh {sample p d q old}
    (matchAtRead : Has sample p d old) (same : old.seq = q) :
    ¬ Missing sample p d q := fun miss => miss old matchAtRead same


/-! Concrete writer. A batch contains at most one fresh prefix per
source. The list contains only fresh entries, regardless of replay
ordering in the request. -/
theorem by_key {xs : List Entry} (distinct : (xs.map Prod.fst).Nodup)
    (p : ProducerId) (r : Receipt) : xs.lookup p = some r ↔ (p, r) ∈ xs := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    obtain ⟨q, t⟩ := x
    simp only [List.map_cons, List.nodup_cons] at distinct
    by_cases eq : p = q
    · subst q
      have absent : (p, r) ∉ xs := fun h => distinct.1 (List.mem_map_of_mem h)
      simp [absent, eq_comm]
    · simp [List.lookup_cons, beq_eq_false_iff_ne.mpr eq, eq, ih distinct.2]

def setLog (s : State) (d : Nat) (l : Partition) :=
  fun e => if e = d then l else s.log e

def install (l : Partition) (i : Slot) (b : Group) : Partition :=
  {l with tail := b.stop, table := fun j => if j = i then some b else l.table j}

def write (s : State) (d : Nat) (i : Slot) (b : Group) : State :=
  ⟨fun p => match b.entries.lookup p with
    | some r => accept (s.fifo p) d r
    | none => s.fifo p,
   setLog s d (install (s.log d) i b)⟩

structure Ready (l : Partition) (i : Slot) (b : Group) : Prop where
  free : l.table i = none
  assigned : b.sequence = l.tail
  nonempty : b.entries ≠ []
  distinct : (b.entries.map Prod.fst).Nodup
  placed : Placed b.sequence b.entries b.stop
  fits : Fits (install l i b)

theorem install_valid {l i b} (valid : Valid l) (ready : Ready l i b) :
    Valid (install l i b) ∧ Fits (install l i b) ∧ l.tail < (install l i b).tail := by
  have growth := (interval ready.placed).2.1 ready.nonempty
  have more : l.tail < b.stop := ready.assigned ▸ growth
  refine ⟨⟨Nat.le_trans valid.1 (Nat.le_of_lt more), ?_⟩, ready.fits, more⟩
  intro j a seen
  by_cases same : j = i
  · simp [install, same] at seen
    subst a
    exact ⟨ready.placed, growth, Nat.le_refl _⟩
  · obtain ⟨placed, grows, hi⟩ := valid.2 j a (by simpa [install, same] using seen)
    exact ⟨placed, grows, Nat.le_trans hi (Nat.le_of_lt more)⟩

theorem inserted {s d i b} (ready : Ready (s.log d) i b) (p e r) :
    Has (write s d i b) p e r ↔ Has s p e r ∨ (e = d ∧ (p, r) ∈ b.entries) := by
  by_cases eq : e = d
  · subst e
    constructor
    · rintro ⟨j, a, seen, mem⟩
      by_cases same : j = i
      · simp [write, setLog, install, same] at seen
        exact .inr ⟨rfl, seen ▸ mem⟩
      · exact .inl ⟨j, a, by simpa [write, setLog, install, same] using seen, mem⟩
    · rintro (⟨j, a, seen, mem⟩ | ⟨_, mem⟩)
      · have diff : j ≠ i := by
          rintro rfl
          rw [ready.free] at seen
          contradiction
        exact ⟨j, a, by simp [write, setLog, install, diff, seen], mem⟩
      · exact ⟨i, b, by simp [write, setLog, install], mem⟩
  · simp [Has, write, setLog, eq]

theorem multi_key_step {s d i b} (ready : Ready (s.log d) i b)
    (checked : ∀ p r, (p, r) ∈ b.entries → Fresh (s.fifo p) d r) :
    Step s (write s d i b) := by
  constructor
  · intro e
    have growth := (interval ready.placed).2.1 ready.nonempty
    have more : (s.log d).tail < b.stop := ready.assigned ▸ growth
    by_cases eq : e = d <;> simp [write, setLog, install, eq, Nat.le_of_lt more]
  · intro p
    cases found : b.entries.lookup p with
    | none =>
      refine ⟨quiet, ?_, fun _ _ h => False.elim h, ?_⟩
      · simp only [write, found]
        exact .idle
      · intro e r h
        rcases (inserted ready p e r).mp h with old | ⟨_, new⟩
        · exact .inl old
        · rw [(by_key ready.distinct p r).mpr new] at found
          contradiction
    | some r =>
      have mem := (by_key ready.distinct p r).mp found
      refine ⟨fun e y => e = d ∧ y = r, ?_, ?_, ?_⟩
      · simp only [write, found]
        exact .append d r (checked p r mem)
      · rintro _ _ ⟨rfl, rfl⟩
        exact ⟨(inserted ready _ _ _).mpr (.inr ⟨rfl, mem⟩),
          ready.assigned ▸ ((interval ready.placed).2.2 _ _ mem).1⟩
      · intro e y h
        rcases (inserted ready p e y).mp h with old | ⟨same, new⟩
        · exact .inl old
        · exact .inr ⟨same, Option.some.inj (((by_key ready.distinct p y).mpr new).symm.trans found)⟩
  · intro e j a seen
    by_cases eq : e = d
    · subst e
      by_cases same : j = i
      · simp [write, setLog, install, same] at seen
        subst a
        exact .inr (Nat.le_of_eq ready.assigned.symm)
      · exact .inl (by simpa [write, setLog, install, same] using seen)
    · exact .inl (by simpa [write, setLog, eq] using seen)
  · exact fun p e r h => .inl ((inserted ready p e r).mpr (.inl h))

-- The common sample need not be adjacent to any check. Different keys
-- can use quorum reads at different times, even across resharding.
theorem verified_batch {s d i b sample}
    (ready : Ready (s.log d) i b)
    (fence : (s.log d).watermark ≤ (sample.log d).tail)
    (checked : ∀ p r, (p, r) ∈ b.entries → Missing sample p d r.seq ∧ Missing s p d r.seq ∧
      ∃ v, History initial v ∧ History sample v ∧ History v s ∧ Head (v.fifo p) d r) :
    Step s (write s d i b) := by
  apply multi_key_step ready
  intro p r mem
  obtain ⟨first, last, v, past, before, after, head⟩ := checked p r mem
  exact delayed_quorum past before after head first last fence


/-! Collection is an intermediate cut within an admitted write. No
delayed GC can remove a replacement, even at the very same slot. -/
theorem same_slot {sample now d i old current}
    (past : History sample now) (valid : Valid (sample.log d))
    (seen : (sample.log d).table i = some old) (found : (now.log d).table i = some current)
    (same : current.sequence = old.sequence) : current = old := by
  obtain ⟨_, grows, hi⟩ := valid.2 i old seen
  induction past with
  | start => exact Option.some.inj (found.symm.trans seen)
  | more earlier step ih =>
    rcases step.refresh d i current found with unchanged | newer
    · exact ih unchanged
    · have mono := (clocks earlier d).1
      omega

def erase (l : Partition) (i : Slot) (b : Group) : Partition :=
  {l with
    table := fun j => if j = i then none else l.table j
    watermark := max l.watermark b.stop}

def remove (s : State) (d : Nat) (i : Slot) (b : Group) : State :=
  {s with log := setLog s d (erase (s.log d) i b)}

theorem erase_valid {l i b} (valid : Valid l) (seen : l.table i = some b) :
    Valid (erase l i b) ∧ (erase l i b).table i = none ∧ (erase l i b).tail = l.tail := by
  refine ⟨⟨Nat.max_le.mpr ⟨valid.1, (valid.2 i b seen).2.2⟩, ?_⟩, by simp [erase], rfl⟩
  intro j a found
  by_cases same : j = i
  · simp [erase, same] at found
  · exact valid.2 j a (by simpa [erase, same] using found)

theorem gc_step {s d i b} (valid : Valid (s.log d)) (seen : (s.log d).table i = some b)
    (retired : ∀ p r, (p, r) ∈ b.entries → Before r (s.fifo p).seq) :
    Step s (remove s d i b) := by
  have kept : ∀ e j a, ((remove s d i b).log e).table j = some a →
      (s.log e).table j = some a := by
    intro e j a found
    by_cases eq : e = d
    · by_cases same : j = i
      · simp [remove, setLog, erase, eq, same] at found
      · simpa [remove, setLog, erase, eq, same] using found
    · simpa [remove, setLog, eq] using found
  constructor
  · intro e
    by_cases eq : e = d <;> simp [remove, setLog, erase, eq]
    exact Nat.le_max_left _ _
  · intro p
    refine ⟨quiet, .idle, fun _ _ h => False.elim h, ?_⟩
    rintro e r ⟨j, a, found, mem⟩
    exact .inl ⟨j, a, kept e j a found, mem⟩
  · exact fun e j a found => .inl (kept e j a found)
  · rintro p e r ⟨j, a, found, mem⟩
    by_cases eq : e = d
    · subst e
      by_cases same : j = i
      · subst j
        have eqb := Option.some.inj (found.symm.trans seen)
        subst a
        have upper := ((interval (valid.2 i b seen).1).2.2 _ _ mem).2.2
        refine .inr ⟨retired p r mem, ?_⟩
        simp [remove, setLog, erase]
        omega
      · exact .inl ⟨j, a, by simp [remove, setLog, erase, same, found], mem⟩
    · exact .inl ⟨j, a, by simp [remove, setLog, eq, found], mem⟩

theorem checked_collection {sample now d i old current}
    (past : History sample now) (valid : Valid (sample.log d)) (latest : Valid (now.log d))
    (seen : (sample.log d).table i = some old) (found : (now.log d).table i = some current)
    (same : current.sequence = old.sequence)
    (confirmed : ∀ p r, (p, r) ∈ old.entries →
      ∃ v, Before r (v.fifo p).seq ∧ History v now) :
    Step now (remove now d i current) := by
  have eq := same_slot past valid seen found same
  subst current
  apply gc_step latest found
  intro p r mem
  obtain ⟨v, expired, run⟩ := confirmed p r mem
  exact before_stable expired (projection run p d)

theorem member_blocks_gc {s : State} {b : Group} {p d r}
    (member : (p, r) ∈ b.entries) (live : Head (s.fifo p) d r) :
    ¬ (∀ q t, (q, t) ∈ b.entries → Before t (s.fifo q).seq) :=
  fun all => current_not_before live (all p r member)

-- Replacing the entire producer table or truncating the tail on trim or
-- restart would violate one of these two consequences.
theorem reuse_advances {l i a b} (valid : Valid l) (seen : l.table i = some a)
    (ready : Ready (erase l i a) i b) :
    a.sequence < b.sequence ∧ a.stop ≤ b.sequence ∧
      (erase l i a).watermark ≤ b.sequence := by
  obtain ⟨_, grows, hi⟩ := valid.2 i a seen
  rw [ready.assigned, (erase_valid valid seen).2.2]
  exact ⟨Nat.lt_of_lt_of_le grows hi, hi, (erase_valid valid seen).1.1⟩


/-! Replay and independent source acknowledgement. A source operation
changes no destination metadata. Receipt retention is not acknowledgement
and a failed or lost reply never retires an unchecked prefix. -/
def atSource (s : State) (p : ProducerId) (x : Producer.Lane) :=
  {s with fifo := update s.fifo p x}

theorem source_step {s p x} (change : Action (s.fifo p) x quiet) :
    Step s (atSource s p x) := by
  constructor
  · intro d
    exact ⟨Nat.le_refl _, Nat.le_refl _⟩
  · intro q
    refine ⟨quiet, ?_, fun _ _ h => False.elim h, fun _ _ h => .inl h⟩
    by_cases eq : q = p
    · simpa [atSource, update, eq] using change
    · simp only [atSource, update, ite_eq_right eq]
      exact .idle
  · exact fun _ _ _ seen => .inl seen
  · exact fun _ _ _ seen => .inl seen

theorem nonempty_receipt {s p d r} (past : History initial s) (seen : Has s p d r) :
    r.rows ≠ [] := by
  induction past with
  | start => simp [Has, initial] at seen
  | more _ step ih =>
    obtain ⟨act, a, _, existsAt⟩ := step.effects p
    rcases existsAt d r seen with old | added
    · exact ih old
    · have nz : ∀ {x y lab}, Action x y lab → lab d r → r.rows ≠ [] := by
        intro x y lab action occurs
        cases action with
        | append e w fresh =>
          obtain ⟨rfl, rfl⟩ := occurs
          exact fresh.1.2.1
        | _ => contradiction
      exact nz a added

theorem current_entry {s p d r} (past : History initial s) (seen : Has s p d r)
    (same : r.seq = (s.fifo p).seq) :
    (s.fifo p).slots d = some r ∧ Head (s.fifo p) d r := by
  apply ((linked past p d r).1 seen).resolve_left
  have pos := List.length_pos_iff.mpr (nonempty_receipt past seen)
  simp [Before, same, pos]

-- A retry can offer a longer prefix. It gets the original receipt only
-- when the exact original rows can be authenticated.
def Replays (s : State) (p : ProducerId) (d : Nat) (offer r : Receipt) :=
  Has s p d r ∧ r.seq = offer.seq ∧ offer.rows.take r.rows.length = r.rows

theorem replay_unique {s p d offer r t} (past : History initial s)
    (current : offer.seq = (s.fifo p).seq) (one : Replays s p d offer r)
    (two : Replays s p d offer t) : r = t :=
  Option.some.inj ((current_entry past one.1 (one.2.1.trans current)).1.symm.trans
    (current_entry past two.1 (two.2.1.trans current)).1)

theorem ack_one {s p d offer r} (past : History initial s)
    (current : offer.seq = (s.fifo p).seq) (matchOffer : Replays s p d offer r) :
    Step s (atSource s p (retire (s.fifo p) r)) ∧
    (∀ q, q ≠ p → (atSource s p (retire (s.fifo p) r)).fifo q = s.fifo q) ∧
    (retire (s.fifo p) r).pending.length < (s.fifo p).pending.length := by
  obtain ⟨seen, head⟩ := current_entry past matchOffer.1 (matchOffer.2.1.trans current)
  exact ⟨source_step (.release d r seen head), fun q diff => by simp [atSource, update, diff],
    (replay_after_recovery seen head).2⟩

-- No grouping or capacity assumption appears on recovery. This holds
-- separately for any subset of a previously lost batch and any set of
-- intervening writes, trims, ACKs, GC and ownership changes.
theorem regrouped_retry {s d i b t} (ready : Ready (s.log d) i b)
    (checked : ∀ p r, (p, r) ∈ b.entries → Fresh (s.fifo p) d r)
    (history : History initial t) (later : History (write s d i b) t)
    (p r) (member : (p, r) ∈ b.entries) :
    Before r (t.fifo p).seq ∨
    (Replays t p d ⟨(t.fifo p).seq, (t.fifo p).pending, 0⟩ r ∧
      ∀ e new, ¬ Fresh (t.fifo p) e new) := by
  have stored : ((write s d i b).fifo p).slots d = some r := by
    simp [write, (by_key ready.distinct p r).mpr member, accept, Progress.put]
  have head : Head ((write s d i b).fifo p) d r := by
    simp only [write, (by_key ready.distinct p r).mpr member]
    exact (checked p r member).1
  rcases receipt_until_release stored head (projection later p d) with expired | ⟨slot, live⟩
  · exact .inl expired
  obtain ⟨rest, tail⟩ := live.2.2.1
  exact .inr ⟨⟨(linked history p d r).2 slot live, live.1, by simp [tail]⟩,
    pending_prevents_reappend slot live⟩

theorem mixed_deferred {s d i b p e offer r} (ready : Ready (s.log d) i b)
    (old : Replays s p e offer r) (excluded : p ∉ b.entries.map Prod.fst) :
    Replays (write s d i b) p e offer r ∧ (write s d i b).fifo p = s.fifo p := by
  refine ⟨⟨(inserted ready p e r).mpr (.inl old.1), old.2⟩, ?_⟩
  cases found : b.entries.lookup p with
  | none => simp [write, found]
  | some a =>
    exact absurd (List.mem_map_of_mem ((by_key ready.distinct p a).mp found)) excluded

theorem full_table {l : Partition} (full : ∀ i, l.table i ≠ none) :
    ¬ ∃ i b, Ready l i b := by
  rintro ⟨i, b, ready⟩
  exact full i ready.free


/-! Sequence erasure. Erasing the lane sequence leaves exactly the
ordinary offset allocation problem. The unique extension is a projection
of the already needed partition tail. This rules out a sequencing RPC,
grant, gap recovery, cross-partition order or extra counter in this
model. It says nothing about the runtime of admission checks. -/
theorem allocation_equivalence (l : Partition) (xs : List Entry) (stop : Nat) :
    Placed l.tail xs stop ↔
      ∃ seq, seq = l.tail ∧ Placed seq xs stop ∧
        ∀ other, other = l.tail → Placed other xs stop → other = seq := by
  constructor
  · exact fun h => ⟨l.tail, rfl, h, fun _ eq _ => eq⟩
  · rintro ⟨_, rfl, h, _⟩
    exact h

theorem independent_partitions (s : State) {d e : Nat} (i : Slot) (b : Group)
    (diff : e ≠ d) (j : Slot) (a : Group) :
    (write s d i b).log e = s.log e ∧
    (Ready ((write s d i b).log e) j a ↔ Ready (s.log e) j a) := by
  simp [write, setLog, diff]

theorem sequences_never_reused {s d i b t j a}
    (first : Ready (s.log d) i b) (past : History (write s d i b) t)
    (next : Ready (t.log d) j a) : b.sequence < a.sequence ∧ b.stop ≤ a.sequence := by
  have lo := (interval first.placed).2.1 first.nonempty
  have hi := (clocks past d).1
  simp only [write, setLog, ↓reduceIte, install] at hi
  rw [next.assigned]
  exact ⟨Nat.lt_of_lt_of_le lo hi, hi⟩

-- The old and new authority may be the only physical difference.
-- Transporting the entire partition row transports the table, tail and
-- watermark together. Apply the generic range lemmas separately to each
-- FIFO, since one group can span many source Shards.
open Hitch.Topology

theorem split_partition {parent : Range} {middle key : Position}
    (inside : parent.interior middle) (owned : parent.owns key) (s : State) (d : Nat) :
    (mounted (parent.lower middle) key (s.log d) = some (s.log d) ∧
      mounted (parent.upper middle) key (s.log d) = none) ∨
    (mounted (parent.upper middle) key (s.log d) = some (s.log d) ∧
      mounted (parent.lower middle) key (s.log d) = none) :=
  split_preserves_row _ inside owned

theorem merge_partition {left right : Range} {key : Position}
    (adj : left.adjacent right) (s : State) (d : Nat) :
    mounted (left.merged right) key (s.log d) = some (s.log d) ↔
    (mounted left key (s.log d) = some (s.log d) ∧ mounted right key (s.log d) = none) ∨
    (mounted right key (s.log d) = some (s.log d) ∧ mounted left key (s.log d) = none) :=
  merge_preserves_row _ adj

def applyAt (request now : Authority) (committed proposed : State) :=
  if request = now then proposed else committed

theorem fenced_recovery {request now : Authority} {s : State} (proposed : State)
    (cut : History initial s)
    (changed : request.incarnation ≠ now.incarnation ∨ request.shard ≠ now.shard ∨
      request.epoch ≠ now.epoch ∨ request.term ≠ now.term) :
    applyAt request now s proposed = s ∧ History initial (applyAt request now s proposed) ∧
    Linked (applyAt request now s proposed) := by
  have diff : request ≠ now := by rintro rfl; simp at changed
  simp only [applyAt, ite_eq_right diff]
  exact ⟨trivial, cut, linked cut⟩

/-! Idle scan fairness. Fix the finite sorted eligible keys of one Shard
and start each attempt without outstanding jobs or reservations. The
first ready key has a full source read budget. Count only that key per
attempt, even if later jobs (including a wrapped page) make progress.
Later dispatches cannot overwrite the cursor of the first dispatch.
This is an attempt bound under stable eligibility, not a time bound. -/

def firstDispatches {α : Type} : Nat → List α → List α
  | 0, _ => []
  | _ + 1, [] => []
  | n + 1, x :: xs => x :: firstDispatches n (xs ++ [x])

-- The rank of any not-yet-first head drops by exactly one on each
-- rotation. The initial circular order is (strictly after cursor)
-- followed by (at or below cursor), with a single wrap.
theorem idle_rotation {α : Type} (prior rest : List α) (n : Nat) :
    firstDispatches (prior.length + n) (prior ++ rest) =
      prior ++ firstDispatches n (rest ++ prior) := by
  induction prior generalizing rest with
  | nil => simp
  | cons x xs ih =>
    rw [List.length_cons, Nat.succ_add, List.cons_append, firstDispatches,
      List.append_assoc, ih (rest ++ [x])]
    simp

theorem idle_scan_bound {α : Type} (higher wrapped : List α) :
    firstDispatches (higher ++ wrapped).length (higher ++ wrapped) = higher ++ wrapped := by
  simpa [firstDispatches] using idle_rotation (higher ++ wrapped) [] 0

theorem idle_rank {α : Type} (prior rest : List α) (x : α) :
    prior.length < (prior ++ x :: rest).length ∧
    firstDispatches (prior.length + 1) (prior ++ x :: rest) = prior ++ [x] := by
  rw [idle_rotation]
  simp [firstDispatches]

-- A saturated destination needs no free slot to confirm the stored
-- prefix when its key reaches the front. The source may have grown.
theorem idle_replay {s p d r limit} (past : History initial s) (seen : Has s p d r)
    (same : r.seq = (s.fifo p).seq) (fits : r.rows.length ≤ limit)
    (prior rest : List ProducerId) :
    firstDispatches (prior.length + 1) (prior ++ p :: rest) = prior ++ [p] ∧
    Replays s p d ⟨(s.fifo p).seq, (s.fifo p).pending.take limit, 0⟩ r := by
  obtain ⟨tail, pending⟩ := (current_entry past seen same).2.2.2.1
  exact ⟨(idle_rank prior rest p).2, seen, same, by simp [pending, List.take_take, Nat.min_eq_left fits]⟩

-- Counterexample to saving the last dispatch. A=0 and B=1 each use
-- the entire 128-event budget of their page, C=2 holds a replay. With
-- all lanes pinned neither fresh offer can make the eligible set shrink.
-- Starting after A, the page [B,C] offers B and the wrap [A] offers A.
private def lastDispatches : Nat → Nat → List Nat
  | 0, _ => []
  | n + 1, cursor =>
    let keys := [0, 1, 2]
    let pages := [keys.filter (cursor < ·), keys.filter (· ≤ cursor)]
    let offered := pages.filterMap List.head?
    offered ++ lastDispatches n (offered.getLast?.getD cursor)

theorem last_dispatch_starves (n : Nat) :
    2 ∉ lastDispatches n 0 ∧ 2 ∈ firstDispatches 2 [1, 2, 0] := by
  refine ⟨?_, by decide⟩
  induction n with
  | zero => simp [lastDispatches]
  | succ n ih =>
    change 2 ∉ [1, 0] ++ lastDispatches n 0
    simp [ih]

end Hitch.Messaging.Lanes
