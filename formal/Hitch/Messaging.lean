/-!
Transactional messaging (#119).

One lane projects a Topic partition onto one immutable (Keyspace, Topic,
ordering key). Positions count events in this projection. They are not Raft
indices, timestamps or physical offsets. A commit makes the entire ordered
event vector recoverable. A participant with an unresolved predecessor cannot
append to that vector. The durable decision and authoritative ownership tests
are assumptions supplied by the transaction and routing layers.
-/
namespace Hitch.Messaging

inductive Decision where
  | pending | aborted | committed
  deriving DecidableEq

inductive Origin where
  | publication | userChange | internal
  deriving DecidableEq

/-- Each operation number denotes the complete authenticated operation
identity, each body denotes its canonical bytes, including the routing key. -/
structure Event where
  operation : Nat
  ordinal : Nat
  body : Nat
  origin : Origin
  deriving DecidableEq

structure Attempt where
  decision : Decision
  registered : Bool
  ordered : List Event

def eligible (a : Attempt) (e : Event) : Bool :=
  match a.decision, e.origin with
  | .committed, .publication => true
  | .committed, .userChange => a.registered
  | _, _ => false

def obligations (a : Attempt) := a.ordered.filter (eligible a)

theorem obligations_iff (a : Attempt) (e : Event) :
    e ∈ obligations a ↔ e ∈ a.ordered ∧ a.decision = .committed ∧
      (e.origin = .publication ∨ (e.origin = .userChange ∧ a.registered = true)) := by
  cases a with
  | mk d r events =>
    cases e with
    | mk op ord body origin =>
      cases d <;> cases origin <;> simp [obligations, eligible]

/-- Ghost history records evidence of delivery even after retention expires.
The source stores the suffix from handed. The Topic needs a replay receipt
from released through appended, independently of its consumer history. -/
structure Lane where
  decisions : List Attempt
  handed : Nat
  appended : Nat
  released : Nat
  epoch : Nat

def history (s : Lane) := s.decisions.flatMap obligations
def safe (s : Lane) :=
  s.released ≤ s.handed ∧ s.handed ≤ s.appended ∧
  s.appended ≤ s.handed + 1 ∧ s.appended ≤ (history s).length

inductive Step (s : Lane) : Lane → Prop where
  | decide (a : Attempt) : Step s {s with decisions := s.decisions ++ [a]}
  | append (requestEpoch : Nat) (current : requestEpoch = s.epoch)
      (head : s.appended = s.handed) (available : s.handed < (history s).length) :
      Step s {s with appended := s.appended + 1}
  | mark (confirmed : s.handed < s.appended) :
      Step s {s with handed := s.handed + 1}
  | release (floor : Nat) (advanced : s.released ≤ floor) (retired : floor ≤ s.handed) :
      Step s {s with released := floor, epoch := s.epoch + 1}
  | fence : Step s {s with epoch := s.epoch + 1}
  | crash : Step s s

theorem step_preserves (s t : Lane) (h : safe s) (op : Step s t) :
    safe t ∧ s.handed ≤ t.handed ∧ s.appended ≤ t.appended ∧
      s.epoch ≤ t.epoch ∧ ∃ suffix, history t = history s ++ suffix := by
  cases op with
  | decide a =>
    refine ⟨?_, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, obligations a, ?_⟩
    · simp [safe, history] at h ⊢
      omega
    · simp [history]
  | _ =>
    refine ⟨?_, ?_, ?_, ?_, [], ?_⟩ <;> simp [safe, history] at * <;> omega

inductive Trace (s : Lane) : Lane → Prop where
  | refl : Trace s s
  | next {t u} : Trace s t → Step t u → Trace s u

theorem recovery_prefix {s t : Lane} (inv : safe s) (run : Trace s t) :
    safe t ∧ s.handed ≤ t.handed ∧ s.appended ≤ t.appended ∧
      s.epoch ≤ t.epoch ∧ ∃ suffix, history t = history s ++ suffix := by
  induction run with
  | refl => exact ⟨inv, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _, [], by simp⟩
  | next _ op ih =>
    obtain ⟨a, b, c, d, u, hu⟩ := ih
    obtain ⟨a', b', c', d', v, hv⟩ := step_preserves _ _ a op
    exact ⟨a', by omega, by omega, by omega, u ++ v, by rw [hv, hu, List.append_assoc]⟩

theorem committed_deliveries {s : Lane} {e : Event}
    (present : e ∈ (history s).take s.appended) :
    ∃ a ∈ s.decisions, a.decision = .committed ∧ e ∈ a.ordered ∧ e.origin ≠ .internal := by
  have h : e ∈ history s := List.mem_of_mem_take present
  obtain ⟨a, ha, hm⟩ := List.mem_flatMap.mp h
  obtain ⟨he, hd, ho⟩ := (obligations_iff a e).mp hm
  refine ⟨a, ha, hd, he, ?_⟩
  rcases ho with h | ⟨h,_⟩ <;> simp [h]

/-- Every committed position remains in the Outbox, has a durable Topic
append, or both. During the overlap, its receipt cannot have been reclaimed. -/
theorem no_handoff_gap {s : Lane} (h : safe s) (i : Nat) (valid : i < (history s).length) :
    (s.handed ≤ i ∧ i < (history s).length ∨ i < s.appended) ∧
    (s.handed ≤ i → i < s.appended → s.released ≤ i) := by
  unfold safe at h
  omega

inductive Dispatch where
  | stale | reject | retry | append
  deriving DecidableEq

/-- Compare canonical bytes for the *current* source head, then check the
receipt. A repeated ID with altered content cannot become an append. -/
def dispatch (s : Lane) (epoch : Nat) (e : Event) : Dispatch :=
  if epoch ≠ s.epoch then .stale
  else if (history s)[s.handed]? ≠ some e then .reject
  else if s.handed < s.appended then .retry
  else .append

theorem uncertain_handoff_retries {s : Lane} {e : Event}
    (head : (history s)[s.handed]? = some e) (durable : s.handed < s.appended) :
    dispatch s s.epoch e = .retry := by simp [dispatch, head, durable]

theorem changed_payload_rejected {s : Lane} {e e' : Event}
    (head : (history s)[s.handed]? = some e) (changed : e.body ≠ e'.body) :
    dispatch s s.epoch e' = .reject := by
  have diff : e ≠ e' := fun eq => changed (congrArg Event.body eq)
  simp [dispatch, head, diff]

theorem old_relay_fenced {s t : Lane} (h : safe s) (run : Trace s t)
    {old : Nat} (fenced : old < s.epoch) (e : Event) :
    dispatch t old e = .stale := by
  have p := (recovery_prefix h run).2.2.2.1
  have ne : old ≠ t.epoch := by omega
  simp [dispatch, ne]

/-- Counterexample to releasing the source on a send attempt. -/
theorem premature_retirement_loses_evidence :
    let a : Attempt := ⟨.committed, false, [⟨1, 0, 8, .publication⟩]⟩
    let s : Lane := ⟨[a], 1, 0, 0, 0⟩
    (history s).length = 1 ∧ ¬ (s.handed ≤ 0 ∨ 0 < s.appended) := by decide


/-- One outstanding range per subscription. The scope includes authenticated
principal, incarnation, Keyspace, Topic identity, partition, Group and owner.
The token also binds both exclusive cursors and the assignment epoch. -/
structure Group where
  scope : Nat
  epoch : Nat
  next : Nat
  sent : Nat
  deriving DecidableEq

def offer (g : Group) (low high count bytesFit : Nat) : Option Group :=
  if g.next < low ∨ high < g.next then none
  else some {g with sent := min high (g.next + min count bytesFit)}

def ack (g token : Group) : Group :=
  if g = token then {g with next := g.sent} else g

theorem offer_credit {g t : Group} {low high count bytesFit : Nat}
    (issued : offer g low high count bytesFit = some t) :
    t.next = g.next ∧ low ≤ t.next ∧ t.next ≤ t.sent ∧ t.sent ≤ high ∧
      t.sent - t.next ≤ count ∧ t.sent - t.next ≤ bytesFit := by
  unfold offer at issued
  split at issued
  · contradiction
  · cases issued
    simp
    omega

theorem expires_without_seek (g : Group) (low high count bytesFit : Nat)
    (expired : g.next < low) : offer g low high count bytesFit = none := by
  simp [offer, expired]

theorem no_ack_gap (g token : Group) (advanced : g.next < (ack g token).next) :
    token.scope = g.scope ∧ token.epoch = g.epoch ∧ token.next = g.next ∧
    (ack g token).next = g.sent := by
  by_cases h : g = token
  · simp [h, ack]
  · simp [ack, h] at advanced

theorem duplicate_ack (g t : Group) : ack (ack g t) t = ack g t := by
  unfold ack
  split
  · split <;> rfl
  · rfl

theorem restored_or_reassigned (g token : Group)
    (stale : token.scope ≠ g.scope ∨ token.epoch < g.epoch) : ack g token = g := by
  have h : g ≠ token := by
    intro he
    subst token
    simp at stale
  simp [ack, h]

/-- Quota is reserved at prepare, so converting a reservation to committed
Outbox bytes cannot invalidate admission of an overlapping transaction. -/
theorem reserved_handoff (cap reserved pending size doneBytes : Nat)
    (fits : pending + reserved ≤ cap) (prepared : size ≤ reserved)
    (confirmed : doneBytes ≤ pending) :
    pending - doneBytes + size + (reserved - size) ≤ cap ∧
    pending - doneBytes + size + (reserved - size) = pending + reserved - doneBytes := by
  omega

/-- Observing a later secondary first advances a timestamp-only cursor
past the older event. The ordered vector still retains both obligations. -/
theorem late_secondary_skipped (older newer : Event) (early late : Nat)
    (lag : early < late) (diff : older ≠ newer) :
    let observed := [(late, newer)]
    let arrivals := observed ++ [(early, older)]
    older ∉ observed.map Prod.snd ++
      (arrivals.filter (fun pair => decide (late < pair.1))).map Prod.snd ∧
    older ∈ arrivals.map Prod.snd := by
  have back : ¬ late < early := by omega
  simp [back, diff]

/-- After reassigning a partition, a fresh owner resumes at the previous
ACK, including a range whose owner crashed after processing. -/
theorem redelivery (g : Group) (low high count bytesFit : Nat)
    (pinned : low ≤ g.next) (issued : g.next < g.sent) (retained : g.sent ≤ high)
    (countCredit : g.sent - g.next ≤ count) (bytesCredit : g.sent - g.next ≤ bytesFit) :
    ∃ t, offer {g with epoch := g.epoch + 1, sent := g.next} low high count bytesFit = some t ∧
      t.next = g.next ∧ g.sent ≤ t.sent ∧ ack t g = t := by
  unfold offer
  simp only
  split
  · omega
  · refine ⟨_, rfl, rfl, ?_, ?_⟩
    · simp
      omega
    · apply restored_or_reassigned
      exact Or.inr (Nat.lt_succ_self _)

end Hitch.Messaging
