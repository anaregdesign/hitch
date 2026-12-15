import Hitch.MessageProgress
import Hitch.Topology

/-!
# Producer progress across ownership changes (#147)

A Lane is the projection onto one logical producer (Keyspace and source
key), across *all* Topics in its FIFO. Each destination denotes a distinct
Topic partition. The accepted rows are the concatenation of actual append
intervals in decision order, projected to this producer. Admitted, retired
and accepted are ghost lists for reasoning about all past commits. They are
not retained histories in the implementation. A receipt's rows stand for the
exact immutable prefix bound by count, identity and collision-free digest.
Offsets are partition-local. Naturals model checked nonwrapping counters.
-/
namespace Hitch.Messaging.Producer

open Hitch.Messaging.Progress (Item put)

structure Seq where
  generation : Nat
  first : Nat
  deriving DecidableEq

structure Receipt where
  seq : Seq
  rows : List Item
  offset : Nat
  deriving DecidableEq

structure Lane where
  seq : Seq
  pending : List Item
  slots : Nat → Option Receipt
  admitted : List Item
  retired : List Item
  accepted : List Item

def empty : Lane := ⟨⟨0, 0⟩, [], fun _ => none, [], [], []⟩

def Before (r : Receipt) (q : Seq) : Prop :=
  r.seq.generation < q.generation ∨
  (r.seq.generation = q.generation ∧ r.seq.first + r.rows.length ≤ q.first)

def Head (s : Lane) (d : Nat) (r : Receipt) : Prop :=
  r.seq = s.seq ∧ r.rows ≠ [] ∧
  (∃ rest, s.pending = r.rows ++ rest) ∧ (∀ x ∈ r.rows, x.dest = d)

def Held (s : Lane) (d : Nat) (r : Receipt) : Prop :=
  Head s d r ∧ s.accepted = s.retired ++ r.rows

-- Slots can outlive their source prefix. At most one represents a
-- still-pending prefix across all destinations for this producer.
def Sound (s : Lane) : Prop :=
  s.admitted = s.retired ++ s.pending ∧
  (s.accepted = s.retired ∨ ∃ d r, s.slots d = some r ∧ Held s d r) ∧
  ∀ d r, s.slots d = some r → Before r s.seq ∨ Held s d r

theorem empty_sound : Sound empty := by simp [Sound, empty]

theorem current_not_before {s : Lane} {d : Nat} {r : Receipt} (h : Head s d r) :
    ¬ Before r s.seq := by
  have pos := List.length_pos_iff.mpr h.2.1
  simp [Before, h.1, pos]

theorem same_route {s : Lane} {d e : Nat} {r t : Receipt}
    (a : Head s d r) (b : Head s e t) : d = e := by
  obtain ⟨_, ha, ⟨ra, pa⟩, da⟩ := a
  obtain ⟨_, hb, ⟨rb, pb⟩, db⟩ := b
  cases xa : r.rows with
  | nil => contradiction
  | cons x xs =>
    cases xb : t.rows with
    | nil => contradiction
    | cons y ys =>
      rw [xa] at pa
      rw [xb] at pb
      have eq := (List.cons.inj (pa.symm.trans pb)).1
      exact (da x (by simp [xa])).symm.trans (db x (by simp [xb, eq]))

def post (s : Lane) (more : List Item) : Lane :=
  {s with admitted := s.admitted ++ more, pending := s.pending ++ more}

theorem post_sound {s : Lane} (ok : Sound s) (more : List Item) : Sound (post s more) := by
  have stable : ∀ d r, Held s d r → Held (post s more) d r := by
    rintro _ _ ⟨⟨q, np, ⟨rest, p⟩, route⟩, rows⟩
    exact ⟨⟨q, np, ⟨rest ++ more, by simp [post, p]⟩, route⟩, rows⟩
  refine ⟨by simp [post, ok.1], ?_, fun d r h => (ok.2.2 d r h).imp_right (stable d r)⟩
  rcases ok.2.1 with eq | ⟨d, r, seen, h⟩
  · exact .inl eq
  · exact .inr ⟨d, r, seen, stable d r h⟩

-- Creating a new generation is legal only after the queue drained.
-- Future rows in a still-live generation instead extend that queue.
def renew (s : Lane) (g : Nat) : Lane := {s with seq := ⟨g, 0⟩}

theorem renewed_sound {s : Lane} (ok : Sound s) (drained : s.pending = [])
    (g : Nat) (newer : s.seq.generation < g) : Sound (renew s g) := by
  have impossible : ∀ d r, ¬ Held s d r := by
    rintro _ r ⟨⟨_, ne, ⟨rest, h⟩, _⟩, _⟩
    rw [drained] at h
    exact ne (List.append_eq_nil_iff.mp h.symm).1
  refine ⟨ok.1, .inl ?_, ?_⟩
  · rcases ok.2.1 with yes | ⟨d, r, _, held⟩
    · exact yes
    · exact absurd held (impossible d r)
  · intro d r seen
    have old := (ok.2.2 d r seen).resolve_right (impossible d r)
    simp only [Before, renew] at old ⊢
    exact .inl (.inl (by omega))

-- The authority check supplies exactly the live head. Only this
-- producer's slot matters, even if another producer has an unresolved ACK.
def Fresh (s : Lane) (d : Nat) (r : Receipt) : Prop :=
  Head s d r ∧ ∀ old, s.slots d = some old → Before old s.seq

def accept (s : Lane) (d : Nat) (r : Receipt) : Lane :=
  {s with slots := put s.slots d (some r), accepted := s.accepted ++ r.rows}

theorem append_starts_at_frontier {s : Lane} {d : Nat} {r : Receipt}
    (ok : Sound s) (fresh : Fresh s d r) : s.accepted = s.retired := by
  rcases ok.2.1 with yes | ⟨e, old, seen, h⟩
  · exact yes
  · have same := same_route fresh.1 h.1
    subst e
    exact absurd (fresh.2 old seen) (current_not_before h.1)

theorem accepted_sound {s : Lane} {d : Nat} {r : Receipt}
    (ok : Sound s) (fresh : Fresh s d r) : Sound (accept s d r) := by
  have now : Held (accept s d r) d r :=
    ⟨fresh.1, by simp [accept, append_starts_at_frontier ok fresh]⟩
  refine ⟨ok.1, .inr ⟨d, r, by simp [accept, put], now⟩, ?_⟩
  intro e old seen
  by_cases same : e = d
  · subst e
    simp [accept, put] at seen
    exact .inr (seen ▸ now)
  · rcases ok.2.2 e old (by simpa [accept, put, same] using seen) with before | h
    · exact .inl before
    · exact absurd (same_route h.1 fresh.1) same

theorem pending_prevents_reappend {s : Lane} {d : Nat} {r : Receipt}
    (seen : s.slots d = some r) (h : Head s d r) (e : Nat) (new : Receipt) :
    ¬ Fresh s e new := by
  intro fresh
  have same := same_route h fresh.1
  subst e
  exact current_not_before h (fresh.2 r seen)

def retire (s : Lane) (r : Receipt) : Lane :=
  {s with
    retired := s.retired ++ r.rows
    pending := s.pending.drop r.rows.length
    seq := {s.seq with first := s.seq.first + r.rows.length}}

theorem retired_sound {s : Lane} {d : Nat} {r : Receipt}
    (ok : Sound s) (seen : s.slots d = some r) (head : Head s d r) :
    Sound (retire s r) := by
  have held := (ok.2.2 d r seen).resolve_left (current_not_before head)
  obtain ⟨rest, pending⟩ := head.2.2.1
  refine ⟨by simp [retire, ok.1, pending], .inl held.2, ?_⟩
  intro e old has
  left
  rcases ok.2.2 e old has with done | past
  · simp only [Before, retire] at done ⊢
    omega
  · have same := same_route head past.1
    subst e
    have eq := Option.some.inj (seen.symm.trans has)
    subst old
    simp [Before, retire, head.1]

def collect (s : Lane) (d : Nat) : Lane := {s with slots := put s.slots d none}

theorem collected_sound {s : Lane} {d : Nat} (ok : Sound s)
    (proof : ∀ r, s.slots d = some r → Before r s.seq) : Sound (collect s d) := by
  refine ⟨ok.1, ?_, ?_⟩
  · rcases ok.2.1 with eq | ⟨e, r, seen, h⟩
    · exact .inl eq
    · have diff : e ≠ d := by
        rintro rfl
        exact current_not_before h.1 (proof r seen)
      exact .inr ⟨e, r, by simp [collect, put, diff, seen], h⟩
  · intro e r seen
    by_cases diff : e = d
    · simp [diff, collect, put] at seen
    · exact ok.2.2 e r (by simpa [collect, put, diff] using seen)

/-! A step projects exactly one ordered quorum change. Label an eviction
with its affected destination. Stutters include rejected proposals, lost
replies, prefix trimming, fault recovery from the same cut, ownership
changes and activity of other producers. An append evicting a different
producer is an append on one lane and an eviction on the other. -/
inductive Move (s : Lane) : Option Nat → Lane → Prop where
  | enqueue (xs : List Item) : Move s none (post s xs)
  | rollover (g : Nat) (drained : s.pending = []) (newer : s.seq.generation < g) :
      Move s none (renew s g)
  | append (d : Nat) (r : Receipt) (proof : Fresh s d r) : Move s none (accept s d r)
  | release (d : Nat) (r : Receipt) (seen : s.slots d = some r) (head : Head s d r) :
      Move s none (retire s r)
  | evict (d : Nat) (checked : ∀ r, s.slots d = some r → Before r s.seq) :
      Move s (some d) (collect s d)
  | unchanged : Move s none s

theorem step_sound {s t : Lane} {gc : Option Nat} (ok : Sound s) (m : Move s gc t) :
    Sound t := by
  cases m with
  | enqueue xs => exact post_sound ok xs
  | rollover g h h' => exact renewed_sound ok h g h'
  | append _ _ proof => exact accepted_sound ok proof
  | release _ _ seen head => exact retired_sound ok seen head
  | evict _ checked => exact collected_sound ok checked
  | unchanged => exact ok

-- The fence at a chosen destination is monotone and strictly advances
-- when its own producer slot is evicted. It may also advance on eviction
-- of another producer in the same destination.
inductive Run (d : Nat) (s : Lane) (fence : Nat) : Lane → Nat → Prop where
  | start : Run d s fence s fence
  | more {t u : Lane} {i j : Nat} {gc : Option Nat} (earlier : Run d s fence t i)
      (step : Move t gc u) (mono : i ≤ j) (bump : gc = some d → i < j) :
      Run d s fence u j

theorem trace_sound {s t : Lane} {d i j : Nat} (ok : Sound s) (h : Run d s i t j) :
    Sound t ∧ i ≤ j := by
  induction h with
  | start => exact ⟨ok, Nat.le_refl _⟩
  | more _ step mono _ ih => exact ⟨step_sound ih.1 step, Nat.le_trans ih.2 mono⟩

-- The history of actual appends is a prefix of *exactly* the committed
-- messages. The suffix has not yet been appended. It is still present in
-- the source FIFO, possibly behind a confirmed but not retired interval.
theorem exact_accounting {s : Lane} (inv : Sound s) :
    ∃ outstanding rest, s.admitted = s.accepted ++ rest ∧
      s.accepted = s.retired ++ outstanding ∧ s.pending = outstanding ++ rest := by
  rcases inv.2.1 with done | ⟨d, r, _, ⟨head, written⟩⟩
  · exact ⟨[], s.pending, by rw [done, inv.1], by simp [done], rfl⟩
  · obtain ⟨rest, tail⟩ := head.2.2.1
    exact ⟨r.rows, rest, by rw [inv.1, written, tail, List.append_assoc], written, tail⟩

theorem no_loss_or_double_append {t : Lane} {d i j : Nat} (run : Run d empty i t j) :
    (∃ rest, t.admitted = t.accepted ++ rest ∧ ∃ head, t.pending = head ++ rest) ∧
    (∀ k < t.accepted.length, t.accepted[k]? = t.admitted[k]?) ∧
    (t.admitted.Nodup → t.accepted.Nodup) := by
  obtain ⟨outstanding, rest, admitted, _, pending⟩ :=
    exact_accounting (trace_sound empty_sound run).1
  refine ⟨⟨rest, admitted, outstanding, pending⟩, ?_, ?_⟩
  · intro k hk
    rw [admitted, List.getElem?_append_left hk]
  · rw [admitted]
    exact fun nd => (List.nodup_append.mp nd).1

theorem drained_exact {s : Lane} (ok : Sound s) (done : s.pending = []) :
    s.accepted = s.admitted := by
  obtain ⟨xs, ys, eq, _, h⟩ := exact_accounting ok
  rw [done] at h
  rw [eq, (List.append_eq_nil_iff.mp h.symm).2, List.append_nil]

-- Faults never shorten the append history. In particular an index
-- discharged once cannot be appended again as a second position, even
-- if the caller reuses a payload or two messages have identical values.
theorem append_prefix {s t : Lane} {d i j : Nat} (run : Run d s i t j) :
    ∃ tail, t.accepted = s.accepted ++ tail := by
  induction run with
  | start => exact ⟨[], by simp⟩
  | more _ step _ _ ih =>
    obtain ⟨tail, ht⟩ := ih
    cases step with
    | append _ r _ => exact ⟨tail ++ r.rows, by simp [accept, ht]⟩
    | _ => exact ⟨tail, ht⟩

def NewerEq (a b : Seq) :=
  b.generation < a.generation ∨ (b.generation = a.generation ∧ b.first ≤ a.first)

-- A proof fetched earlier either still names the same prefix or was
-- superseded by a receipt that the incoming sequence cannot overwrite.
def Covered (s : Lane) (d : Nat) (r : Receipt) :=
  ∃ stored, s.slots d = some stored ∧ stored.rows ≠ [] ∧ NewerEq stored.seq r.seq

def Witness (s : Lane) (d : Nat) (r : Receipt) := Head s d r ∨ Covered s d r

theorem covered_blocks_fresh {s : Lane} {d : Nat} {r : Receipt}
    (covered : Covered s d r) (openSlot : ∀ old, s.slots d = some old → Before old r.seq) :
    False := by
  obtain ⟨old, seen, nz, ord⟩ := covered
  have before := openSlot old seen
  have pos := List.length_pos_iff.mpr nz
  unfold Before at before
  unfold NewerEq at ord
  omega

theorem witness_step {s t : Lane} {d : Nat} {r : Receipt} {gc : Option Nat}
    (w : Witness s d r) (step : Move s gc t) (kept : gc ≠ some d) : Witness t d r := by
  rcases w with h | ⟨old, seen, nz, ord⟩
  · cases step with
    | enqueue xs =>
      obtain ⟨q, nz, ⟨rest, p⟩, route⟩ := h
      exact .inl ⟨q, nz, ⟨rest ++ xs, by simp [post, p]⟩, route⟩
    | rollover g drained newer =>
      obtain ⟨rest, p⟩ := h.2.2.1
      exact absurd (List.append_eq_nil_iff.mp (p.symm.trans drained)).1 h.2.1
    | release e stored seen head =>
      have eq := same_route head h
      subst e
      exact .inr ⟨stored, seen, head.2.1, by simp [NewerEq, head.1, h.1]⟩
    | _ => exact .inl h
  · right
    cases step with
    | append e stored fresh =>
      by_cases eq : e = d
      · subst e
        have before := fresh.2 old seen
        refine ⟨stored, by simp [accept, put], fresh.1.2.1, ?_⟩
        rw [fresh.1.1]
        unfold Before at before
        unfold NewerEq at ord ⊢
        omega
      · exact ⟨old, by simp [accept, put, Ne.symm eq, seen], nz, ord⟩
    | evict e _ =>
      have diff : d ≠ e := by rintro rfl; exact kept rfl
      exact ⟨old, by simp [collect, put, diff, seen], nz, ord⟩
    | _ => exact ⟨old, seen, nz, ord⟩

theorem concurrent_verification {s t : Lane} {d i j : Nat} {r : Receipt}
    (checked : Head s d r) (run : Run d s i t j) (fence : i = j)
    (openSlot : ∀ old, t.slots d = some old → Before old r.seq) : Fresh t d r := by
  have stable : ∀ {u : Lane} {a}, Run d s i u a → i ≤ a := by
    intro u a h
    induction h with
    | start => exact Nat.le_refl _
    | more _ _ m _ ih => exact Nat.le_trans ih m
  have result : Witness t d r := by
    clear openSlot
    induction run with
    | start => exact .inl checked
    | more earlier step mono bump ih =>
      have previous := stable earlier
      exact witness_step (ih (by omega)) step (fun erased => by have := bump erased; omega)
  have head := result.resolve_right (fun stale => covered_blocks_fresh stale openSlot)
  exact ⟨head, fun old seen => head.1 ▸ openSlot old seen⟩


-- The sampling read need not be atomic with the source quorum read.
-- Exact equality on the sample and the destination commit suffices.
theorem sampled_before_quorum {a s t : Lane} {d i j k : Nat} {r : Receipt}
    (ok : Sound a) (before : Run d a i s j) (head : Head s d r)
    (after : Run d s j t k) (cas : i = k)
    (openSlot : ∀ old, t.slots d = some old → Before old r.seq) :
    Fresh t d r ∧ Sound (accept t d r) := by
  obtain ⟨checked, ij⟩ := trace_sound ok before
  obtain ⟨now, jk⟩ := trace_sound checked after
  have fresh := concurrent_verification head after (by omega) openSlot
  exact ⟨fresh, accepted_sound now fresh⟩

-- Use an authoritative advanced/empty read of the exact victim. Absence
-- on a stale replica is not an authoritative empty read. The global source
-- FIFO cannot move backwards, so intervening activity cannot revive it.
theorem before_stable {s t : Lane} {d i j : Nat} {r : Receipt}
    (old : Before r s.seq) (run : Run d s i t j) : Before r t.seq := by
  induction run with
  | start => exact old
  | more _ step _ _ ih =>
    cases step with
    | release _ _ _ _ => simp only [Before, retire] at ih ⊢; omega
    | rollover _ _ _ => simp only [Before, renew] at ih ⊢; omega
    | _ => exact ih

theorem checked_eviction {s t : Lane} {d i j : Nat} {r : Receipt}
    (ok : Sound s) (seen : s.slots d = some r) (past : ¬ Head s d r)
    (run : Run d s i t j) (same : t.slots d = some r) :
    Move t (some d) (collect t d) ∧ Sound (collect t d) := by
  have done := (ok.2.2 d r seen).resolve_right (fun h => past h.1)
  have safe : ∀ stored, t.slots d = some stored → Before stored t.seq := by
    intro stored observed
    rw [Option.some.inj (observed.symm.trans same)]
    exact before_stable done run
  exact ⟨.evict d safe, collected_sound (trace_sound ok run).1 safe⟩

-- A longer retry can include newly posted rows. The stored receipt,
-- including original count and offset, is the only result returned.
def replay (s : Lane) (d : Nat) (q : Seq) (offer : List Item) : Option Receipt :=
  (s.slots d).bind fun r =>
    if r.seq = q ∧ offer.take r.rows.length = r.rows then some r else none

theorem replay_exact {s : Lane} {d : Nat} {q : Seq} {offer : List Item} {r : Receipt} :
    replay s d q offer = some r ↔
    s.slots d = some r ∧ r.seq = q ∧ offer.take r.rows.length = r.rows := by
  unfold replay
  cases h : s.slots d with
  | none => simp
  | some stored =>
    simp only [Option.bind_some]
    by_cases eq : stored = r <;> simp [eq] <;> split <;> simp_all

theorem lost_reply (s : Lane) (d : Nat) (r : Receipt) (more suffixRows : List Item) :
    replay (post (accept s d r) more) d r.seq (r.rows ++ suffixRows) = some r := by
  exact replay_exact.mpr ⟨by simp [post, accept, put], rfl, by simp⟩

theorem replay_after_recovery {s : Lane} {d : Nat} {r : Receipt}
    (seen : s.slots d = some r) (head : Head s d r) :
    replay s d s.seq s.pending = some r ∧
    (retire s r).pending.length < s.pending.length := by
  obtain ⟨rest, tail⟩ := head.2.2.1
  have pos := List.length_pos_iff.mpr head.2.1
  refine ⟨replay_exact.mpr ⟨seen, head.1, by simp [tail]⟩, ?_⟩
  simp [retire, tail, pos]

theorem release_once {s t : Lane} {d i j : Nat} {r : Receipt}
    (head : Head s d r) (run : Run d (retire s r) i t j) : ¬ Head t d r := by
  have done : Before r (retire s r).seq := by simp [Before, retire, head.1]
  intro again
  exact current_not_before again (before_stable done run)

-- A producer is the logical Keyspace and source key. Physical Shard ID
-- and Leader term intentionally do not participate in equality.
structure ProducerId where
  keyspace : Nat
  key : List (Fin 256)
  deriving DecidableEq

def update (lanes : ProducerId → Lane) (p : ProducerId) (s : Lane) :=
  fun k => if k = p then s else lanes k

theorem independent_producers (lanes : ProducerId → Lane) {p q : ProducerId}
    (different : p ≠ q) (d : Nat) (r : Receipt) (change : Lane) :
    Fresh (update lanes q change p) d r ↔ Fresh (lanes p) d r := by
  simp [update, different]

-- Bounded admission. Units can be slots or bytes. 'live' excludes
-- validated victims and the slot being replaced, 'charge' is the new
-- record. Replays do not allocate. Trimming payloads leaves receipts and
-- the monotone exclusive tail/fence unchanged.
structure Budget where
  tail : Nat
  reclaimedAt : Nat
  used : Nat
  limit : Nat

def Budget.Valid (b : Budget) := b.reclaimedAt ≤ b.tail ∧ b.used ≤ b.limit

def admit (b : Budget) (live charge count : Nat) (evict : Bool) : Option Budget :=
  if 0 < count ∧ live + charge ≤ b.limit then
    some ⟨b.tail + count, if evict then b.tail + count else b.reclaimedAt,
      live + charge, b.limit⟩
  else none

theorem bounded_progress {b next : Budget} {live charge count : Nat} {evict : Bool}
    (ok : b.Valid) (committed : admit b live charge count evict = some next) :
    next.Valid ∧ b.tail < next.tail ∧ b.reclaimedAt ≤ next.reclaimedAt ∧
    (evict = true → b.reclaimedAt < next.reclaimedAt) ∧
    (evict = false → b.reclaimedAt = next.reclaimedAt) := by
  unfold admit at committed
  split at committed
  · cases committed
    cases evict <;> simp [Budget.Valid] at ok ⊢ <;> omega
  · contradiction

theorem at_capacity (b : Budget) (count charge : Nat) (full : b.used = b.limit)
    (positive : 0 < charge) (s : Lane) (d : Nat) (r : Receipt)
    (seen : s.slots d = some r) (head : Head s d r) :
    admit b b.used charge count false = none ∧ replay s d s.seq s.pending = some r :=
  ⟨by simp [admit, full, positive], (replay_after_recovery seen head).1⟩


-- A reply is lost, the retry succeeds, then a different producer forces
-- GC. Comparing only the initially absent and finally absent slot admits
-- a stale offer checked before the first append. The fence prevents it.
private def item : Item := ⟨0, ⟨1, 0, 1, .publication⟩, 1⟩
private def initial := post (renew empty 1) [item]
private def ticket : Receipt := ⟨⟨1,0⟩, [item], 0⟩
private def lost := accept initial 0 ticket
private def done := retire lost ticket
private def reclaimed := collect done 0

private theorem initial_head : Head initial 0 ticket := by
  refine ⟨rfl, by decide, ⟨[], rfl⟩, ?_⟩
  simp [ticket, item]

theorem absent_slot_aba :
    Head initial 0 ticket ∧ Run 0 initial 0 reclaimed 2 ∧
    replay lost 0 ticket.seq [item] = some ticket ∧
    initial.slots 0 = reclaimed.slots 0 ∧
    reclaimed.admitted = [item] ∧ (accept reclaimed 0 ticket).accepted = [item, item] ∧
    ¬ Fresh reclaimed 0 ticket := by
  have a : Run 0 initial 0 lost 0 :=
    .more .start (.append 0 ticket ⟨initial_head, by simp [initial, post, renew, empty]⟩)
      (by decide) (by simp)
  have b : Run 0 initial 0 done 0 :=
    .more a (.release 0 ticket rfl initial_head) (by decide) (by simp)
  have c : Run 0 initial 0 reclaimed 2 := by
    apply Run.more b (.evict 0 ?_) (by decide) (by decide)
    intro r seen
    have eq : ticket = r := Option.some.inj seen
    subst r
    exact .inr ⟨rfl, Nat.le_refl _⟩
  exact ⟨initial_head, c, rfl, rfl, rfl, rfl, fun h => by
    have bad : 0 = (1 : Nat) := congrArg Seq.first h.1.1
    contradiction⟩

theorem stale_after_gc {i j : Nat} (run : Run 0 initial i reclaimed j) :
    i < j := by
  have ok := post_sound (renewed_sound empty_sound rfl 1 (by decide)) [item]
  have mono := (trace_sound ok run).2
  apply Nat.lt_of_le_of_ne mono
  intro eq
  exact absent_slot_aba.2.2.2.2.2.2
    (concurrent_verification initial_head run (by omega) (by simp [reclaimed, collect, put]))

-- Reusing a generation after draining an old queue could make a newly
-- committed identical row look like a replay and retire without appending.
theorem generation_reuse_loses :
    let bad := post (renew done 1) [item]
    replay bad 0 bad.seq bad.pending = some ticket ∧
    (retire bad ticket).pending = [] ∧ bad.accepted.length < bad.admitted.length := by
  decide

-- Reconstituting a source from after ACK and a destination from before
-- append similarly loses the message. A backup must preserve both sides.
theorem mixed_cut_loses :
    let bad := { done with slots := initial.slots, accepted := initial.accepted }
    bad.pending = [] ∧ bad.accepted ≠ bad.admitted := by
  decide


/-! Physical ownership. Apply these independently at the source key
(FIFO and sequence) and the destination key (progress, trim and tail).
Published ranges determine which copy is authoritative. Staging and
cleanup of non-authoritative copies are outside the logical history.
-/
open Hitch.Topology

def mounted {α : Type} (range : Range) (key : Position) (v : α) :=
  if range.owns key then some v else none

theorem split_preserves_row {α : Type} (v : α) {parent : Range} {middle key : Position}
    (inside : parent.interior middle) (owned : parent.owns key) :
    (mounted (parent.lower middle) key v = some v ∧
      mounted (parent.upper middle) key v = none) ∨
    (mounted (parent.upper middle) key v = some v ∧
      mounted (parent.lower middle) key v = none) := by
  simpa [mounted] using (split_owns_exactly_one inside).mp owned

theorem merge_preserves_row {α : Type} (v : α) {left right : Range} {key : Position}
    (adj : left.adjacent right) :
    mounted (left.merged right) key v = some v ↔
    (mounted left key v = some v ∧ mounted right key v = none) ∨
    (mounted right key v = some v ∧ mounted left key v = none) := by
  simpa [mounted] using (merge_owns_iff_either (key := key) adj)

-- Authority is checked on each linearizable read and at the destination
-- apply boundary. A completed read may still be used after source
-- leadership changes by sampled_before_quorum. In-flight proposals
-- cannot be installed in a different incarnation.
structure Authority where
  incarnation : Nat
  shard : Nat
  epoch : Nat
  term : Nat
  deriving DecidableEq

def guarded (ticketAuthority now : Authority) (before after : Lane) :=
  if ticketAuthority = now then after else before

theorem stale_authority (request now : Authority) (s t : Lane)
    (changed : request.incarnation ≠ now.incarnation ∨ request.shard ≠ now.shard ∨
      request.epoch ≠ now.epoch ∨ request.term ≠ now.term) :
    guarded request now s t = s := by
  have diff : request ≠ now := by rintro rfl; simp at changed
  simp [guarded, diff]

theorem consistent_restore {s : Lane} {d i j : Nat} (cut : Run d empty i s j)
    {before after : Authority} (fresh : before.incarnation < after.incarnation)
    (stale : Lane) :
    Sound s ∧ Run d empty i (guarded before after s stale) j := by
  rw [stale_authority before after _ _ (.inl (Nat.ne_of_lt fresh))]
  exact ⟨(trace_sound empty_sound cut).1, cut⟩


/-! Conditional liveness. Define fairness per logical producer, not for the
partition as a whole. A nonempty queue eventually gets a successful
append or confirmed retirement. This requires reachable quorums, a
deliverable head, resources (including reclaimable capacity for fresh
appends), fair scheduling and successful retries. No deadlines, bounded
failure counts or cessation of concurrent posts are assumed.
-/
inductive Service (s : Lane) : Lane → Prop where
  | append (d : Nat) (r : Receipt) (proof : Fresh s d r) : Service s (accept s d r)
  | release (d : Nat) (r : Receipt) (seen : s.slots d = some r) (head : Head s d r) :
      Service s (retire s r)

-- Once fresh storage/admission is available, the producer protocol itself
-- imposes no wait. A held receipt instead works even at capacity.
theorem service_enabled {s : Lane} (ok : Sound s) (busy : s.pending ≠ [])
    (tail : Nat) : ∃ t, Service s t := by
  rcases ok.2.1 with done | ⟨d, r, seen, held⟩
  · cases eq : s.pending with
    | nil => contradiction
    | cons x xs =>
      let r : Receipt := ⟨s.seq, [x], tail⟩
      refine ⟨_, .append x.dest r ⟨⟨rfl, by simp [r], ⟨xs, eq⟩, by simp [r]⟩, ?_⟩⟩
      intro old seen
      apply (ok.2.2 _ _ seen).resolve_right
      intro h
      have nz := List.length_pos_iff.mpr h.1.2.1
      have len := congrArg List.length (done.symm.trans h.2)
      simp only [List.length_append] at len
      omega
  · exact ⟨_, .release d r seen held.1⟩

def work (s : Lane) := s.accepted.length + s.retired.length

theorem service_progress {s t : Lane} (h : Service s t) : work s < work t := by
  cases h with
  | append _ _ proof =>
    have nz := List.length_pos_iff.mpr proof.1.2.1
    simp only [work, accept, List.length_append]
    omega
  | release _ _ _ head =>
    have nz := List.length_pos_iff.mpr head.2.1
    simp only [work, retire, List.length_append]
    omega

def Execution (states : Nat → Lane) :=
  Sound (states 0) ∧ ∀ i, ∃ gc, Move (states i) gc (states (i + 1))

def Fair (states : Nat → Lane) :=
  ∀ i, (states i).pending ≠ [] → ∃ j, i ≤ j ∧ Service (states j) (states (j + 1))

theorem execution_sound {states : Nat → Lane} (h : Execution states) (i : Nat) :
    Sound (states i) := by
  induction i with
  | zero => exact h.1
  | succ i ih =>
    obtain ⟨_, step⟩ := h.2 i
    exact step_sound ih step

theorem work_and_admits_monotone {states : Nat → Lane} (h : Execution states)
    {i j : Nat} (later : i ≤ j) :
    work (states i) ≤ work (states j) ∧
    ∃ more, (states j).admitted = (states i).admitted ++ more := by
  induction later with
  | refl => exact ⟨Nat.le_refl _, [], by simp⟩
  | @step j _ ih =>
    obtain ⟨_, step⟩ := h.2 j
    obtain ⟨hw, more, eq⟩ := ih
    constructor
    · apply Nat.le_trans hw
      generalize states j = s at step ⊢
      generalize states (j + 1) = t at step ⊢
      cases step <;> simp [work, retire, accept, collect, renew, post] <;> omega
    · generalize states j = s at step eq
      generalize states (j + 1) = t at step ⊢
      cases step with
      | enqueue xs => exact ⟨more ++ xs, by simp [post, eq]⟩
      | _ => exact ⟨more, eq⟩

-- Every prefix known to the source at any instant is eventually an exact
-- prefix of actual appends. Later posts may arrive arbitrarily often.
theorem fair_delivery {states : Nat → Lane} (h : Execution states)
    (fair : Fair states) (start : Nat) :
    ∃ j, start ≤ j ∧ ∃ extra, (states j).accepted = (states start).admitted ++ extra := by
  have bound : ∀ n : Nat, ∃ j, start ≤ j ∧
      ((states j).pending = [] ∨ n ≤ work (states j)) := by
    intro n
    induction n with
    | zero => exact ⟨start, Nat.le_refl _, .inr (Nat.zero_le _)⟩
    | succ n ih =>
      obtain ⟨i, begins, prev⟩ := ih
      by_cases drained : (states i).pending = []
      · exact ⟨i, begins, .inl drained⟩
      obtain ⟨j, later, success⟩ := fair i drained
      have mono := (work_and_admits_monotone h later).1
      have gain := service_progress success
      have prior := prev.resolve_left drained
      exact ⟨j + 1, by omega, .inr (by omega)⟩
  obtain ⟨j, later, result⟩ := bound (2 * (states start).admitted.length)
  obtain ⟨more, eq⟩ := (work_and_admits_monotone h later).2
  have ok := execution_sound h j
  refine ⟨j, later, ?_⟩
  rcases result with emptyQueue | enough
  · exact ⟨more, (drained_exact ok emptyQueue).trans eq⟩
  obtain ⟨outstanding, rest, accounted, written, _⟩ := exact_accounting ok
  have len : (states start).admitted.length ≤ (states j).accepted.length := by
    have w := congrArg List.length written
    simp only [List.length_append] at w
    unfold work at enough
    omega
  refine ⟨(states j).accepted.drop (states start).admitted.length, ?_⟩
  have first := congrArg (List.take (states start).admitted.length) (accounted.symm.trans eq)
  rw [List.take_append_of_le_length len, List.take_left] at first
  exact (List.take_append_drop _ _).symm.trans (congrArg (· ++ _) first)


-- A quorum check on the entire offer also certifies a nonempty prefix
-- selected under the writer gate. Capacity can shorten a fresh append,
-- never a replay. The partition offset is assigned only after this check.
theorem verified_subprefix {s : Lane} {d : Nat} {offer chosen : Receipt}
    (verified : Head s d offer) (same : chosen.seq = offer.seq)
    (positive : chosen.rows ≠ []) (smaller : ∃ rest, offer.rows = chosen.rows ++ rest) :
    Head s d chosen := by
  obtain ⟨rest, shortened⟩ := smaller
  obtain ⟨tail, rows⟩ := verified.2.2.1
  refine ⟨same.trans verified.1, positive,
    ⟨rest ++ tail, by simp [rows, shortened]⟩, ?_⟩
  intro x hx
  exact verified.2.2.2 x (by simp [shortened, hx])

-- As long as the source still owes retirement of a committed prefix,
-- all other actions (including retention, re-election and GC of other
-- producers) preserve the *exact* count, digest and offset of its replay.
theorem receipt_until_release {s t : Lane} {d i j : Nat} {r : Receipt}
    (seen : s.slots d = some r) (head : Head s d r) (run : Run d s i t j) :
    Before r t.seq ∨ (t.slots d = some r ∧ Head t d r) := by
  induction run with
  | start => exact .inr ⟨seen, head⟩
  | @more t u a b gc _ step mono bump ih =>
    rcases ih with old | ⟨stored, current⟩
    · exact .inl (before_stable old (.more (.start (d := d) (fence := a)) step mono bump))
    cases step with
    | enqueue xs =>
      obtain ⟨q, nz, ⟨rest, p⟩, route⟩ := current
      exact .inr ⟨stored, q, nz, ⟨rest ++ xs, by simp [post, p]⟩, route⟩
    | rollover g drained newer =>
      obtain ⟨rest, p⟩ := current.2.2.1
      exact absurd (List.append_eq_nil_iff.mp (p.symm.trans drained)).1 current.2.1
    | append e other fresh => exact absurd fresh (pending_prevents_reappend stored current e other)
    | release e other found live =>
      have route := same_route current live
      subst e
      have exactRecord := Option.some.inj (stored.symm.trans found)
      subst other
      exact .inl (by simp [Before, retire, current.1])
    | evict e checked =>
      have diff : d ≠ e := by
        rintro rfl
        exact current_not_before current (checked r stored)
      exact .inr ⟨by simp [collect, put, diff, stored], current⟩
    | unchanged => exact .inr ⟨stored, current⟩

-- Project one Topic partition. The exclusive tail does not reset when
-- the final payload is trimmed. An offset is shared only by replays.
inductive Commits (b : Budget) : Budget → Prop where
  | nil : Commits b b
  | push {a c : Budget} {live charge count : Nat} {evict : Bool}
      (earlier : Commits b a) (later : admit a live charge count evict = some c) :
      Commits b c

theorem offset_intervals_disjoint {first next later : Budget}
    {live charge : Nat} {evict : Bool} {r : Receipt} (ok : first.Valid)
    (assign : r.offset = first.tail)
    (committed : admit first live charge r.rows.length evict = some next)
    (after : Commits next later) :
    r.offset + r.rows.length ≤ later.tail ∧ later.Valid := by
  induction after with
  | nil =>
    refine ⟨?_, (bounded_progress ok committed).1⟩
    unfold admit at committed
    split at committed
    · cases committed
      simp [assign]
    · contradiction
  | push _ later ih =>
    obtain ⟨valid, advances, _⟩ := bounded_progress ih.2 later
    exact ⟨Nat.le_trans ih.1 (Nat.le_of_lt advances), valid⟩

end Hitch.Messaging.Producer
