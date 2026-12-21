import Hitch.Messaging

/-!
Event-driven Relay and server-streaming Subscribe (#129). Wakeups are hints.
Group.next is the durable exclusive ACK. Group.sent bounds an outstanding
delivery and is never an SDK resume cursor. No change to the Ack transition.
-/
namespace Hitch.Messaging.Stream

-- One waiter. A broadcast wakes every interested waiter, coalescing any
-- number of signals into one dirty bit. Serial is a ghost counter of durable
-- changes, including an append, ACK or a newly eligible source head.
structure Waiter where
  serial : Nat
  armed : Bool
  dirty : Bool

def arm (s : Waiter) : Waiter := {s with armed := true, dirty := false}
def wake (s : Waiter) : Waiter :=
  {s with serial := s.serial + 1, dirty := s.dirty || s.armed}
def forget (s : Waiter) : Waiter := {s with armed := false, dirty := false}

-- Check-then-register can sleep through the only transition. Registering
-- first but dropping the pending signal after the scan has the same bug.
theorem late_arm_loses_edge :
    let s := Waiter.mk 0 false false
    s.serial < (arm (wake s)).serial ∧ (arm (wake s)).dirty = false ∧
    (arm (wake (arm s))).dirty = false := by decide

-- A new leader cannot wait for a second edge as a prerequisite to scanning.
theorem recovery_needs_scan :
    let s := forget (wake (arm ⟨0, false, false⟩))
    s.serial = 1 ∧ s.dirty = false := by decide

def changes (s : Waiter) : Nat → Waiter
  | 0 => s
  | n + 1 => wake (changes s n)

theorem registration_survives_scan (s : Waiter) (n : Nat) :
    let t := changes (arm s) n
    t.serial = s.serial + n ∧ t.armed ∧ (t.dirty = true ↔ 0 < n) := by
  induction n with
  | zero => simp [changes, arm]
  | succ n ih => simp [changes, wake, ih.1, ih.2.1, Nat.add_assoc]

-- A change missed by a read taken after arming must leave the waiter
-- ready. A read after failover starts a new registration and scan.
theorem seen_or_woken (s : Waiter) (n observed : Nat) (read : s.serial ≤ observed) :
    let t := changes (arm s) n
    t.serial ≤ observed ∨ t.dirty = true := by
  obtain ⟨serial, _, ready⟩ := registration_survives_scan s n
  dsimp only
  rw [ready, serial]
  omega

-- A durable one-event range can be delivered, then lost in transit. An
-- optimistic local cursor would treat that unread event as complete.
theorem optimistic_resume_skips :
    let g := Group.mk 0 1 0 1
    let bad := {g with next := g.sent}
    offer bad 0 1 1 1 = some bad ∧ offer g 0 1 1 1 = some g ∧
      g.next < bad.next := by decide

-- Re-offering at a higher tail can also extend an unacknowledged range,
-- invalidating its token and allowing a second in-flight interval.
theorem naive_reoffer_extends_token :
    let g := Group.mk 0 1 0 1
    let larger := {g with sent := 2}
    offer g 0 2 2 2 = some larger ∧ ack larger g = larger ∧
      (ack g g).next = 1 := by decide

-- Hold the current assignment's exact upper bound while an ACK is pending.
-- Reject insufficient credit instead of splitting an outstanding range.
def issue (g : Group) (low high count bytesFit : Nat) : Option Group :=
  if g.next < g.sent then
    if low ≤ g.next ∧ g.sent ≤ high ∧ g.sent - g.next ≤ min count bytesFit then some g
    else none
  else if g.next < high ∧ min count bytesFit = 0 then none
  else offer g low high count bytesFit

theorem single_outstanding (g : Group) (low high count bytesFit : Nat)
    (pending : g.next < g.sent) :
    issue g low high count bytesFit = some g ↔
      low ≤ g.next ∧ g.sent ≤ high ∧ g.sent - g.next ≤ count ∧ g.sent - g.next ≤ bytesFit := by
  simp [issue, pending, Nat.le_min]

theorem bounded_issue {g t : Group} {low high count bytesFit : Nat}
    (ok : issue g low high count bytesFit = some t) :
    t.next = g.next ∧ low ≤ t.next ∧ t.next ≤ t.sent ∧ t.sent ≤ high ∧
      t.sent - t.next ≤ count ∧ t.sent - t.next ≤ bytesFit ∧
      (g.next < g.sent → t = g) := by
  unfold issue at ok
  split at ok
  · split at ok
    · rename_i fit
      cases ok
      simp only [Nat.le_min] at fit
      exact ⟨rfl, fit.1, by omega, fit.2.1, fit.2.2.1, fit.2.2.2, fun _ => rfl⟩
    · contradiction
  · rename_i idle
    split at ok
    · contradiction
    · obtain ⟨a,b,c,d,e,f⟩ := offer_credit ok
      exact ⟨a,b,c,d,e,f, fun h => False.elim (idle h)⟩

inductive Frame where
  | expired
  | fenced
  | insufficient
  | send (delivery : Group)
  | wait
  deriving DecidableEq

-- The authoritative read verifies the live assignment. A change of owner
-- closes the old stream. On a new connection the volatile sent token is absent.
-- Empty readiness and idle heartbeat frames carry no ACK.
def respond (g : Group) (low high count fit : Nat) (alreadySent : Option Group)
    (current first heartbeat : Bool) : Frame :=
  if !current then .fenced
  else if g.next < low then .expired
  else match issue g low high count fit with
  | none => .insufficient
  | some t =>
    if t.next < t.sent then
      if alreadySent = some t then .wait else .send t
    else if first || heartbeat then .send t else .wait

theorem immediate_readiness (g : Group) (low count fit : Nat)
    (idle : g.sent = g.next) (retained : low ≤ g.next) :
    respond g low g.next count fit none true true false = .send g ∧
    respond g low g.next count fit none true false true = .send g ∧
    respond g low g.next count fit none true false false = .wait := by
  have same : issue g low g.next count fit = some g := by
    have bound : min g.next (g.next + min count fit) = g.next := by omega
    have record : {g with sent := g.next} = g := by cases g; simp_all
    simp [issue, idle, offer, Nat.not_lt.mpr retained, bound, record]
  simp [respond, same, Nat.not_lt.mpr retained, idle]

theorem held_until_ack (g : Group) (low high count fit : Nat)
    (pending : g.next < g.sent) (retained : low ≤ g.next) (tail : g.sent ≤ high)
    (events : g.sent - g.next ≤ count) (bytes : g.sent - g.next ≤ fit)
    (tick : Bool) :
    respond g low high count fit (some g) true false tick = .wait ∧
    respond g low high count fit none true true tick = .send g := by
  have issued := (single_outstanding g low high count fit pending).mpr
    ⟨retained, tail, events, bytes⟩
  simp [respond, Nat.not_lt.mpr retained, issued, pending]

theorem timed_expiry_is_explicit (g : Group) (low high count fit : Nat)
    (past : g.next < low) (localToken : Option Group) (first tick : Bool) :
    respond g low high count fit localToken true first tick = .expired := by
  simp [respond, past]

-- Failed opens must retain a caller's request for complete history. An
-- empty readiness frame is enough to establish the assignment. Neither
-- a retry nor a new leader should see a locally computed resume offset.
inductive ClientStep where
  | frame (delivery : Group)
  | retry
  | reroute

def reconnectStart (initial : Option Nat) : List ClientStep → Option Nat
  | [] => initial
  | .frame _ :: _ => none
  | .retry :: rest | .reroute :: rest => reconnectStart initial rest

theorem reconnect_uses_durable_position (initial : Option Nat) (steps : List ClientStep) :
    (∀ g, ClientStep.frame g ∉ steps) ∧ reconnectStart initial steps = initial ∨
    (∃ g, ClientStep.frame g ∈ steps) ∧ reconnectStart initial steps = none := by
  induction steps with
  | nil => exact Or.inl ⟨by simp, rfl⟩
  | cons step rest ih =>
    cases step with
    | frame g => exact Or.inr ⟨⟨g, List.mem_cons_self⟩, rfl⟩
    | _ => simpa [reconnectStart] using ih

-- An outstanding range carries its assignment deadline across reconnects.
-- Resetting it on each wake would let an unresponsive consumer hold forever.
def deadline (g : Group) (now previous lease : Nat) : Nat :=
  if g.next < g.sent then previous else now + lease

theorem outstanding_deadline_stable (g : Group) (now previous lease : Nat)
    (pending : g.next < g.sent) :
    deadline g now previous lease = previous ∧
    (previous ≤ now → ¬ now < deadline g now previous lease) := by
  simp [deadline, pending]

theorem first_unread_deliverable (g : Group) (low high count fit : Nat)
    (idle : g.sent = g.next) (retained : low ≤ g.next) (backlog : g.next < high)
    (room : 0 < count ∧ 0 < fit) :
    ∃ t, respond g low high count fit none true true false = .send t ∧
      t.next = g.next ∧ g.next < t.sent := by
  have within : ¬ high < g.next := by omega
  have enough : min count fit ≠ 0 := by omega
  have advances : g.next < min high (g.next + min count fit) := by omega
  refine ⟨{g with sent := min high (g.next + min count fit)}, ?_, rfl, advances⟩
  simp [respond, issue, idle, offer, Nat.not_lt.mpr retained, enough, within, advances]

/-!
A trace follows one configured Group in a single partition, starting from
a certified recovery cut. 'done i' is independently durable evidence of the
consumer effect for physical offset i. The consumer must never authorize an
ACK for work it has not completed. A lost ACK response allows either a step
with the committed ACK or a disconnect with no such step.
-/
def reassign (g : Group) (scope : Nat) : Group :=
  ⟨scope, g.epoch + 1, g.next, g.next⟩

inductive Advance (done : Nat → Prop) (g : Group) : Group → Prop where
  | frame (low high count fit : Nat) (t : Group)
      (issued : issue g low high count fit = some t) : Advance done g t
  | confirm (token : Group)
      (durable : ∀ i, token.next ≤ i → i < token.sent → done i) :
      Advance done g (ack g token)
  | rotate (scope : Nat) : Advance done g (reassign g scope)
  | disconnect : Advance done g g

inductive Session (done : Nat → Prop) (s : Group) : Group → Prop where
  | start : Session done s s
  | next {g t : Group} (prior : Session done s g) (step : Advance done g t) : Session done s t

theorem cursor_prefix {done : Nat → Prop} {s t : Group}
    (cut : s.next ≤ s.sent) (run : Session done s t) :
    s.next ≤ t.next ∧ t.next ≤ t.sent ∧
    ∀ i, s.next ≤ i → i < t.next → done i := by
  induction run with
  | start => exact ⟨Nat.le_refl _, cut, fun _ _ _ => by omega⟩
  | @next g t _ step ih =>
    obtain ⟨next, valid, covered⟩ := ih
    cases step with
    | frame _ _ _ _ t issued =>
      obtain ⟨resume, _, ordered, _⟩ := bounded_issue issued
      exact ⟨by omega, ordered, fun i lo hi => covered i lo (by omega)⟩
    | rotate scope => exact ⟨next, Nat.le_refl _, covered⟩
    | disconnect => exact ⟨next, valid, covered⟩
    | confirm token durable =>
      by_cases same : g = token
      · subst token
        simp only [ack, ↓reduceIte]
        refine ⟨by omega, Nat.le_refl _, ?_⟩
        intro i lo hi
        by_cases before : i < g.next
        · exact covered i lo before
        · exact durable i (by omega) hi
      · simpa [ack, same] using And.intro next (And.intro valid covered)

-- Rotate on lease takeover or a restored incarnation. No token from the
-- prior assignment can advance the new position, even for the same owner.
theorem rotated_restarts_at_ack (g : Group) (scope : Nat) :
    (reassign g scope).next = g.next ∧ (reassign g scope).sent = g.next ∧
    ack (reassign g scope) g = reassign g scope :=
  ⟨rfl, rfl, restored_or_reassigned _ _ (Or.inr (Nat.lt_succ_self _))⟩

-- A new owner can use different credits or see additional appends. Only
-- the start is fixed. A larger replacement still fences the prior token.
theorem reassigned_range {g t : Group} {scope low high count fit : Nat}
    (ok : issue (reassign g scope) low high count fit = some t) :
    t.next = g.next ∧ t.sent = min high (g.next + min count fit) ∧
    ack t g = t ∧ (g.sent < high → g.sent < g.next + min count fit → g.sent < t.sent) := by
  unfold issue at ok
  split at ok
  · simp [reassign] at *
  split at ok
  · contradiction
  unfold offer at ok
  split at ok
  · contradiction
  cases ok
  refine ⟨rfl, rfl, restored_or_reassigned _ _ (Or.inr (Nat.lt_succ_self _)), ?_⟩
  simp only [reassign]
  omega

open Protected in
-- The trace and the protected queue agree at the two cuts. The intervening
-- queue may include other Groups' ACKs and arbitrary append or recovery work.
-- A size at an offset is the queue model's representative of that entry.
theorem protected_no_loss {cap : Nat} {q r : Queue} {s t : Group}
    {done : Nat → Prop} (inv : bounded cap q) (queue : Run cap q r)
    (beginPin : s.next ∈ q.pins) (endPin : t.next ∈ r.pins)
    (cut : s.next ≤ s.sent) (session : Session done s t)
    (i : Nat) (needed : s.next ≤ i) (present : i < tail q) :
    done i ∨ (t.next ≤ i ∧ r.low ≤ i ∧ i < tail r ∧
      r.bytes[i - r.low]? = q.bytes[i - q.low]?) := by
  obtain ⟨_, _, processed⟩ := cursor_prefix cut session
  by_cases advanced : i < t.next
  · exact Or.inl (processed i needed advanced)
  obtain ⟨boundedR, _, tailR⟩ := protected_trace inv queue
  obtain ⟨extra, same⟩ := unread_suffix inv queue t.next endPin
  have lowQ := (inv.2 _ beginPin).1
  have lowR := (boundedR.2 _ endPin).1
  refine Or.inr ⟨by omega, by omega, by omega, ?_⟩
  have atOffset := congrArg (fun xs : List Nat => xs[i - t.next]?) same
  simp only [List.getElem?_drop] at atOffset
  rw [show t.next - r.low + (i - t.next) = i - r.low by omega,
      show t.next - q.low + (i - t.next) = i - q.low by omega] at atOffset
  unfold tail at present
  rw [atOffset, List.getElem?_append_left (by omega)]

-- A tick is an observation point. Fairness means that while an offset
-- is outstanding the Group eventually completes some nonempty prefix.
-- This needs an available quorum, a reachable owner, adequate credit and
-- successful durable processing and ACK. No latency bound follows.
theorem eventually_handled (s : Group) (atTick : Nat → Group) (done : Nat → Prop)
    (cut : s.next ≤ s.sent) (runs : ∀ n, Session done s (atTick n))
    (i : Nat) (needed : s.next ≤ i)
    (fair : ∀ n, (atTick n).next ≤ i →
      ∃ m, n < m ∧ (atTick n).next < (atTick m).next) :
    ∃ m, i < (atTick m).next ∧ done i := by
  have reaches : ∀ k, k ≤ i + 1 → ∃ m, k ≤ (atTick m).next := by
    intro k
    induction k with
    | zero => exact fun _ => ⟨0, Nat.zero_le _⟩
    | succ k ih =>
      intro bound
      obtain ⟨n, current⟩ := ih (by omega)
      by_cases past : i < (atTick n).next
      · exact ⟨n, by omega⟩
      obtain ⟨m, _, advances⟩ := fair n (by omega)
      exact ⟨m, by omega⟩
  obtain ⟨m, passed⟩ := reaches (i + 1) (Nat.le_refl _)
  exact ⟨m, passed, (cursor_prefix cut (runs m)).2.2 i needed passed⟩

-- An idle scan can wait for the fallback timer. A failed handoff needs
-- its own retry even if the partition is remote and no new signal arrives.
-- The timer is a bound on the scheduled delay, excluding execution time.
def scanDelay (dirty progressing blocked : Bool) (retry idle : Nat) : Nat :=
  if dirty || progressing then 0 else if blocked then retry else idle

theorem bounded_recheck (dirty progressing blocked : Bool) (retry idle : Nat)
    (shorter : retry ≤ idle) :
    scanDelay dirty progressing blocked retry idle ≤ idle ∧
    (blocked → scanDelay dirty progressing blocked retry idle ≤ retry) ∧
    (dirty || progressing → scanDelay dirty progressing blocked retry idle = 0) := by
  cases dirty <;> cases progressing <;> cases blocked <;> simp [scanDelay, shorter]

-- The next scheduled check is governed by the lease only while quiet.
-- Any number of changes during a read or send latch a single wake.
-- This describes eligibility, not execution time or RPC latency.
def subscriptionDelay (s : Waiter) (untilLeaseAction : Nat) : Nat :=
  if s.dirty then 0 else untilLeaseAction

theorem wake_rechecks_now (s : Waiter) (n remaining : Nat) :
    subscriptionDelay (changes (arm s) n) remaining =
      if 0 < n then 0 else remaining := by
  simp [subscriptionDelay, (registration_survives_scan s n).2.2]

-- A stream remembers only the scope of its most recent check. An
-- unrelated Group may change freely. A pending delivery already covers
-- the next offset until ACK, fencing or retention loss.
structure Watch where
  epoch : Nat
  cursor : Nat
  lease : Nat
  pending : Bool

structure Published where
  epoch : Nat
  cursor : Nat
  lease : Nat
  now : Nat
  oldest : Nat
  tail : Nat

def relevant (w : Watch) (c : Published) : Prop :=
  w.epoch = 0 ∨ c.epoch ≠ w.epoch ∨ c.cursor ≠ w.cursor ∨
  c.lease ≠ w.lease ∨ w.lease ≤ c.now ∨ w.cursor < c.oldest ∨
  (w.pending = false ∧ w.cursor < c.tail)

-- Missing Groups and leader loss are unconditional wakes. If the Group
-- is present, ignoring a publication cannot hide a new deliverable range,
-- a completed ACK, changed authority or a retention gap.
theorem quiet_publication (w : Watch) (c : Published)
    (valid : c.cursor ≤ c.tail) (quiet : ¬ relevant w c) :
    0 < w.epoch ∧ c.epoch = w.epoch ∧ c.cursor = w.cursor ∧
    c.lease = w.lease ∧ c.now < w.lease ∧ c.oldest ≤ w.cursor ∧
    (w.pending = true ∨ c.tail = w.cursor) := by
  unfold relevant at quiet
  cases h : w.pending <;> simp [h] at quiet ⊢ <;> omega

-- A protected pin can keep the physical floor below the replay floor.
-- A waiter samples the acceptance time at its durable cursor while the
-- quorum image is available. Zero age disables this hint for protected
-- or idle readers. An applied notice carries only time and the new tail.
def replayRecheck (accepted age observedTail now tail : Nat) (narrowBytes : Bool) : Bool :=
  decide (0 < age ∧ (accepted + age ≤ now ∨ narrowBytes = true ∧ observedTail < tail))

-- A positive budget denotes a narrower per-Group byte cap. The size of
-- the immutable suffix at the same cursor cannot grow without an append.
-- Together with the physical check this covers all three expiry modes.
theorem quiet_replay_visible (w : Watch) (c : Published)
    (accepted age observedTail budget used latest : Nat)
    (valid : c.cursor ≤ c.tail) (quiet : ¬ relevant w c)
    (replay : 0 < age) (fits : 0 < budget → used ≤ budget)
    (stable : c.tail ≤ observedTail → latest ≤ used)
    (silent : replayRecheck accepted age observedTail c.now c.tail (decide (0 < budget)) = false) :
    c.oldest ≤ w.cursor ∧ c.now < accepted + age ∧ (0 < budget → latest ≤ budget) := by
  have kept := (quiet_publication w c valid quiet).2.2.2.2.2.1
  simp [replayRecheck, replay] at silent
  exact ⟨kept, by omega, by intro narrow; exact Nat.le_trans (stable (by omega)) (fits narrow)⟩

theorem mixed_retention_wakes :
    ¬ relevant ⟨1,0,30001,true⟩ ⟨1,0,30001,1001,0,2⟩ ∧
    replayRecheck 1 1000 1 1001 2 false = true := by
  unfold relevant
  decide

-- The destination takes one quorum cut, verifies the source, and then
-- reopens the partition under the writer gate. Scope includes replica,
-- term and target incarnation. Receipt denotes the exact ID, digest and
-- key. Revision covers the entire record, including all Group positions.
structure Cut where
  scope : Nat
  tail : Nat
  receipt : Nat
  revision : Nat
  cursor : Nat

def sameAppend (a b : Cut) : Prop :=
  a.scope = b.scope ∧ a.tail = b.tail ∧ a.receipt = b.receipt

-- A new append increments tail without wrapping. An ACK, a new
-- assignment or retention trim can update the revision but not the tail.
inductive Interleaving (a : Cut) : Cut → Nat → Prop where
  | refl : Interleaving a a 0
  | progress {b : Cut} {k : Nat} (h : Interleaving a b k) (rev cur : Nat) :
      Interleaving a {b with revision := rev, cursor := cur} k
  | append {b : Cut} {k : Nat} (h : Interleaving a b k) (rev id : Nat) :
      Interleaving a {b with tail := b.tail + 1, receipt := id, revision := rev} (k+1)

theorem no_intervening_append {a b : Cut} {k : Nat}
    (trace : Interleaving a b k) (ok : sameAppend a b) : k = 0 := by
  have grows : b.tail = a.tail + k := by
    clear ok
    induction trace with
    | refl => rfl
    | progress _ _ _ ih => exact ih
    | append _ _ _ ih => simp [ih, Nat.add_assoc]
  have := ok.2.1
  omega

-- Replacing the pre-verification snapshot would undo a concurrent ACK.
-- Build the append from the fresh state, guarded by its exact digest.
def finishRelay (checked fresh : Cut) (actualRevision id : Nat) : Option Cut :=
  if checked.scope == fresh.scope && checked.tail == fresh.tail &&
      checked.receipt == fresh.receipt && actualRevision == fresh.revision then
    some {fresh with tail := fresh.tail + 1, receipt := id, revision := fresh.revision + 1}
  else none

theorem relay_preserves_ack {a b out : Cut} {k rev id : Nat}
    (trace : Interleaving a b k) (ok : finishRelay a b rev id = some out) :
    k = 0 ∧ rev = b.revision ∧ out.cursor = b.cursor ∧ out.tail = a.tail + 1 := by
  unfold finishRelay at ok
  split at ok
  · rename_i checks
    simp only [Bool.and_eq_true, beq_iff_eq] at checks
    obtain ⟨⟨⟨scope, tail⟩, receipt⟩, version⟩ := checks
    cases ok
    exact ⟨no_intervening_append trace ⟨scope, tail, receipt⟩, version, rfl, by simp [tail]⟩
  · contradiction

end Hitch.Messaging.Stream
