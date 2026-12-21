import Hitch.Streaming
import Hitch.Journal

/-!
# Independent message records and bounded progress (#135)

A source is an authenticated Keyspace/key. A destination is an immutable
Topic partition. Item equality models collision-free comparison of the
ordered Event IDs and canonical payload digest. Event includes operation,
ordinal and body. Lists are logical ordered rows, not serialized blobs.
Retired or trimmed rows in histories below are ghost evidence, unavailable
for delivery. A real receipt needs only its key, first identity, count,
digest and exclusive end. Natural positions require checked non-wrapping
arithmetic. Authorization, quorum, epoch and exact revision checks at the
transition boundary are supplied by the existing transaction/Relay models.
No throughput or unconditional progress follows from these safety proofs.
-/
namespace Hitch.Messaging.Progress

structure Item where
  dest : Nat
  event : Event
  bytes : Nat
  deriving DecidableEq

structure Source where
  next : Nat
  pending : List Item
  deriving DecidableEq

structure Batch where
  key : Nat
  start : Nat
  items : List Item
  deriving DecidableEq

def Batch.stop (b : Batch) := b.start + b.items.length
def cost (xs : List Item) := (xs.map Item.bytes).sum

-- The source prefix must be nonempty and on one destination. Never sort
-- the queue by Topic or pick entries on the far side of a blocked head.
def Head (s : Source) (d : Nat) (b : Batch) : Prop :=
  b.start = s.next ∧ b.items ≠ [] ∧ (∃ rest, s.pending = b.items ++ rest) ∧
  ∀ x ∈ b.items, x.dest = d

def enqueue (s : Source) (more : List Item) : Source :=
  {s with pending := s.pending ++ more}

def retire (s : Source) (b : Batch) : Source :=
  ⟨b.stop, s.pending.drop b.items.length⟩

theorem tail_does_not_change_proof {s : Source} {d : Nat} {b : Batch}
    (h : Head s d b) (more : List Item) : Head (enqueue s more) d b := by
  obtain ⟨pos, live, ⟨rest, rfl'⟩, route⟩ := h
  exact ⟨pos, live, ⟨rest ++ more, by simp [enqueue, rfl']⟩, route⟩

theorem atomic_retirement {s : Source} {d : Nat} {b : Batch}
    (h : Head s d b) :
    s.next < (retire s b).next ∧ (retire s b).next = b.stop ∧
    s.pending = b.items ++ (retire s b).pending ∧
    cost s.pending = cost b.items + cost (retire s b).pending := by
  obtain ⟨pos, live, ⟨rest, rows⟩, _⟩ := h
  have positive := List.length_pos_iff.mpr live
  simp [retire, Batch.stop, pos, rows, cost, positive]

private theorem same_head_destination {s : Source} {d e : Nat} {a b : Batch}
    (ha : Head s d a) (hb : Head s e b) : d = e := by
  obtain ⟨_, na, ⟨r, ra⟩, fa⟩ := ha
  obtain ⟨_, nb, ⟨u, rb⟩, fb⟩ := hb
  have eq := ra.symm.trans rb
  cases xa : a.items with
  | nil => contradiction
  | cons x xs =>
    cases xb : b.items with
    | nil => contradiction
    | cons y ys =>
      rw [xa, xb] at eq
      have same := (List.cons.inj eq).1
      exact (fa x (by simp [xa])).symm.trans (fb x (by simp [xb, same]))

-- Separating ordered offsets from mutable cursors is independent of the
-- physical choice of one event per row or immutable segments.
structure Log where
  batches : List Batch
  low : Nat
  deriving DecidableEq

def Log.rows (l : Log) := l.batches.flatMap Batch.items
def Log.receipt (l : Log) := l.batches.getLast?
def Log.tail (l : Log) := l.rows.length
def Log.bytes (l : Log) := cost (l.rows.drop l.low)
def Log.push (l : Log) (b : Batch) : Log := {l with batches := l.batches ++ [b]}

theorem immutable_offsets (l : Log) (b : Batch) :
    (l.push b).tail = l.tail + b.items.length ∧
    (l.push b).receipt = some b ∧
    (∀ i < l.tail, (l.push b).rows[i]? = l.rows[i]?) ∧
    (l.push b).rows.drop l.tail = b.items := by
  simp [Log.push, Log.tail, Log.receipt, Log.rows]
  exact fun _ h => List.getElem?_append_left (by simpa using h)

def put {α : Type} (f : Nat → α) (k : Nat) (a : α) : Nat → α :=
  fun j => if j = k then a else f j

structure State where
  src : Nat → Source
  dst : Nat → Log

def posted (s : State) (k : Nat) (more : List Item) : State :=
  {s with src := put s.src k (enqueue (s.src k) more)}

def appended (s : State) (d : Nat) (b : Batch) : State :=
  {s with dst := put s.dst d ((s.dst d).push b)}

def retired (s : State) (b : Batch) : State :=
  {s with src := put s.src b.key (retire (s.src b.key) b)}

def Released (s : State) (b : Batch) := b.stop ≤ (s.src b.key).next

-- Exactly the predecessor receipt is consulted, regardless of Group trim.
def Open (s : State) (d : Nat) : Prop :=
  ∀ b, (s.dst d).receipt = some b → Released s b

def Ready (s : State) (d : Nat) (b : Batch) (cap : Nat) : Prop :=
  Head (s.src b.key) d b ∧ Open s d ∧ b.items.length ≤ 128 ∧
  (s.dst d).bytes + cost b.items ≤ cap

-- For every destination, all earlier handoffs are already retired at the
-- source. An unretired vector must still be the exact pending source prefix
-- and have the unique final receipt. This includes a crash after append.
def Sound (s : State) : Prop :=
  ∀ d b, b ∈ (s.dst d).batches →
    Released s b ∨ ((s.dst d).receipt = some b ∧ Head (s.src b.key) d b)

theorem empty_sound : Sound ⟨fun _ => ⟨0, []⟩, fun _ => ⟨[], 0⟩⟩ := by
  simp [Sound]

theorem posted_sound {s : State} (inv : Sound s) (k : Nat) (more : List Item) :
    Sound (posted s k more) := by
  intro d b mem
  rcases inv d b mem with h | ⟨last, head⟩
  · left
    unfold Released at *
    by_cases same : b.key = k <;> simpa [posted, put, same, enqueue] using h
  · right
    refine ⟨last, ?_⟩
    by_cases same : b.key = k
    · simpa [posted, put, same] using tail_does_not_change_proof head more
    · simpa [posted, put, same] using head

theorem no_overlap {s : State} {d : Nat} {b : Batch} {cap : Nat}
    (inv : Sound s) (ready : Ready s d b cap) (e : Nat) (a : Batch)
    (old : a ∈ (s.dst e).batches) (same : a.key = b.key) : a.stop ≤ b.start := by
  rw [ready.1.1, ← same]
  rcases inv e a old with done | ⟨last, head⟩
  · exact done
  have sameDest := same_head_destination head (same.symm ▸ ready.1 : Head (s.src a.key) d b)
  subst e
  exact ready.2.1 a last

theorem appended_sound {s : State} {d : Nat} {b : Batch} {cap : Nat}
    (inv : Sound s) (ready : Ready s d b cap) : Sound (appended s d b) := by
  intro e a mem
  by_cases same : e = d
  · subst e
    simp [appended, put, Log.push] at mem
    rcases mem with old | rfl
    · left
      rcases inv d a old with done | ⟨last, _⟩
      · exact done
      · exact ready.2.1 a last
    · right
      exact ⟨by simp [appended, put, Log.receipt, Log.push], ready.1⟩
  · simpa [appended, put, same, Released] using inv e a (by simpa [appended, put, same] using mem)

theorem retired_sound {s : State} {d : Nat} {b : Batch}
    (inv : Sound s) (last : (s.dst d).receipt = some b)
    (head : Head (s.src b.key) d b) : Sound (retired s b) := by
  intro e a mem
  by_cases same : a.key = b.key
  · left
    simp [Released, retired, put, same, retire]
    rcases inv e a mem with done | ⟨old, earlier⟩
    · unfold Released at done
      rw [same] at done
      exact Nat.le_trans done (Nat.le_of_lt (atomic_retirement head).1)
    · rw [same] at earlier
      have dest := same_head_destination earlier head
      subst e
      have eq := Option.some.inj (old.symm.trans last)
      exact eq ▸ Nat.le_refl _
  · simpa [retired, put, same, Released] using inv e a mem

-- An ACK/trim changes the visible floor but never destroys the receipt.
def trimmed (s : State) (d low : Nat) : State :=
  {s with dst := put s.dst d {s.dst d with low}}

theorem trimmed_sound {s : State} (inv : Sound s) (d low : Nat) :
    Sound (trimmed s d low) := by
  intro e a mem
  by_cases same : e = d <;>
    simpa [trimmed, put, same, Released, Log.receipt] using
      inv e a (by simpa [trimmed, put, same] using mem)


-- The sender can offer more rows on retry. Match the entire previously
-- accepted prefix, even when all retained payloads have been reclaimed.
def confirm (l : Log) (offer : Batch) : Option (Nat × Nat) :=
  match l.receipt with
  | none => none
  | some b =>
    if offer.key = b.key ∧ offer.start = b.start ∧
       offer.items.take b.items.length = b.items then
      some (b.items.length, l.tail)
    else none

theorem replay_after_trim (l : Log) (b : Batch) (more : List Item) :
    confirm {l.push b with low := (l.push b).tail} {b with items := b.items ++ more} =
      some (b.items.length, l.tail + b.items.length) := by
  have r := immutable_offsets l b
  change confirm (l.push b) _ = _
  simp [confirm, r.1, r.2.1]

theorem confirmed_exact {l : Log} {offered : Batch} {n endPos : Nat}
    (ok : confirm l offered = some (n, endPos)) :
    ∃ b, l.receipt = some b ∧ b.key = offered.key ∧ b.start = offered.start ∧
      b.items = offered.items.take n ∧ n = b.items.length ∧ endPos = l.tail := by
  unfold confirm at ok
  split at ok
  · contradiction
  · rename_i b h
    split at ok
    · rename_i bound
      cases ok
      exact ⟨b, h, bound.1.symm, bound.2.1.symm, bound.2.2.symm, rfl, rfl⟩
    · contradiction

theorem replay_cannot_append {s : State} {d cap : Nat} {b : Batch}
    (head : Head (s.src b.key) d b) (last : (s.dst d).receipt = some b)
    (candidate : Batch) :
    ¬ Ready s d candidate cap := by
  intro ready
  have closed := ready.2.1 b last
  have before := (atomic_retirement head).1
  exact Nat.not_le_of_lt before closed

theorem independent_destinations {s : State} {d e cap : Nat} {a b : Batch}
    (distinct : e ≠ d) (ready : Ready s e b cap) :
    Ready (appended s d a) e b cap ∧
    appended (appended s d a) e b = appended (appended s e b) d a := by
  constructor
  · simpa [Ready, Open, Released, appended, put, distinct] using ready
  · unfold appended
    congr 1
    funext i
    by_cases he : i = e
    · subst i
      simp [put, distinct]
    · by_cases hd : i = d <;> simp [put, he, hd, Ne.symm distinct]

-- S2 reservation accounting. Each amount denotes the full charged size,
-- including row and progress overhead. Retire subtracts only a durable
-- receipt's exact prefix, and commit consumes its own prepare reservation.
structure Budget where
  pending : Nat
  reserved : Nat
  deriving DecidableEq

inductive Charge (cap : Nat) (b : Budget) : Budget → Prop where
  | direct (n : Nat) (fits : b.pending + b.reserved + n ≤ cap) :
      Charge cap b {b with pending := b.pending + n}
  | prepare (n : Nat) (fits : b.pending + b.reserved + n ≤ cap) :
      Charge cap b {b with reserved := b.reserved + n}
  | resolve (n used : Nat) (held : n ≤ b.reserved) (fits : used ≤ n) :
      Charge cap b ⟨b.pending + used, b.reserved - n⟩
  | trim (n : Nat) (confirmed : n ≤ b.pending) :
      Charge cap b {b with pending := b.pending - n}
  | recover : Charge cap b b

theorem reservation_bound {b t : Budget} {cap : Nat} (fits : b.pending + b.reserved ≤ cap)
    (step : Charge cap b t) : t.pending + t.reserved ≤ cap := by
  cases step <;> (try simp) <;> omega

-- One admission pool spans all active transfers, even across destinations.
def admitted (active : List Batch) (slots bytes : Nat) : Prop :=
  active.length ≤ slots ∧ (active.map fun b => cost b.items).sum ≤ bytes

theorem parallel_budget (active : List Batch) (b : Batch) (slots bytes : Nat)
    (room : active.length < slots)
    (fits : cost b.items + (active.map fun a => cost a.items).sum ≤ bytes) :
    admitted (b :: active) slots bytes := by
  exact ⟨room, by simpa using fits⟩


/-! S4. A range token denotes its authenticated exclusive end within an
assignment. The durable cursor and lengths recover every start. The byte
charge is computed from the actual immutable row slice on issue. An ACK
asserts durable application processing, which a Store cannot independently
observe. No completion is inferred from sending, disconnect or timeout. -/
structure Descriptor where
  token : Nat
  events : Nat
  bytes : Nat
  deadline : Nat
  done : Bool
  deriving DecidableEq

structure Window where
  scope : Nat
  epoch : Nat
  next : Nat
  lease : Nat
  ranges : List Descriptor
  last : Option (List Nat)
  deriving DecidableEq

structure Request where
  scope : Nat
  epoch : Nat
  tokens : List Nat
  deriving DecidableEq

def units (xs : List Descriptor) := (xs.map Descriptor.events).sum
def volume (xs : List Descriptor) := (xs.map Descriptor.bytes).sum
def Window.sent (g : Window) := g.next + units g.ranges

def layout (start : Nat) : List Descriptor → Prop
  | [] => True
  | x :: xs => 0 < x.events ∧ x.token = start + x.events ∧ layout x.token xs

def charged (xs : List Descriptor) (events bytes : Nat) : Prop :=
  xs.length ≤ 16 ∧ units xs ≤ events ∧ volume xs ≤ bytes

def live (g : Window) (now : Nat) :=
  now < g.lease ∧ ∀ x ∈ g.ranges, now < x.deadline

def descriptor (l : Log) (g : Window) (n expiry : Nat) : Descriptor :=
  ⟨g.sent + n, n, cost ((l.rows.drop g.sent).take n), expiry, false⟩

-- A new range cannot extend the oldest outstanding deadline. On the
-- first issue an idle assignment adopts that range's fixed deadline.
def firstDeadline (ranges : List Descriptor) (fallback : Nat) : Nat :=
  match ranges with
  | [] => fallback
  | first :: _ => first.deadline

def extend (l : Log) (g : Window) (n expiry : Nat) : Window :=
  {g with ranges := g.ranges ++ [descriptor l g n expiry],
          lease := firstDeadline g.ranges expiry}

def CanIssue (l : Log) (g : Window) (n now expiry events bytes : Nat) : Prop :=
  live g now ∧ now < expiry ∧ 0 < n ∧ l.low ≤ g.next ∧ g.sent + n ≤ l.tail ∧
    g.ranges.length < 16 ∧ units g.ranges + n ≤ events ∧
    volume g.ranges + (descriptor l g n expiry).bytes ≤ bytes

private theorem layout_append (xs ys : List Descriptor) (start : Nat) :
    layout start (xs ++ ys) ↔ layout start xs ∧ layout (start + units xs) ys := by
  induction xs generalizing start with
  | nil => simp [layout, units]
  | cons x xs ih =>
    simp only [List.cons_append, layout, ih]
    have sum : start + units (x :: xs) = start + x.events + units xs := by
      simp [units, Nat.add_assoc]
    rw [sum]
    by_cases h : x.token = start + x.events <;> simp [h, and_assoc]

theorem issue_bounded {l : Log} {g : Window} {n now expiry events bytes : Nat}
    (valid : layout g.next g.ranges) (ok : CanIssue l g n now expiry events bytes) :
    let t := extend l g n expiry
    layout t.next t.ranges ∧ charged t.ranges events bytes ∧
      t.next = g.next ∧ t.sent = g.sent + n ∧ t.sent ≤ l.tail ∧
      (∀ x ∈ g.ranges, x ∈ t.ranges) := by
  obtain ⟨_, _, pos, _, tail, slots, count, size⟩ := ok
  have charge : charged (g.ranges ++ [descriptor l g n expiry]) events bytes := by
    refine ⟨by simp; omega, ?_, ?_⟩
    · simpa [units, descriptor] using count
    · simpa [volume] using size
  have sent : (extend l g n expiry).sent = g.sent + n := by
    simp [extend, Window.sent, units, descriptor, Nat.add_assoc]
  refine ⟨?_, charge, rfl, sent, by rw [sent]; exact tail, ?_⟩
  · exact (layout_append ..).mpr ⟨valid, by simp [layout, descriptor, Window.sent, pos, extend]⟩
  · intro x hx
    exact List.mem_append_left _ hx

theorem old_deadline_pins_window (l : Log) (g : Window) (n expiry now : Nat)
    (x : Descriptor) (held : x ∈ g.ranges) (expired : x.deadline ≤ now) :
    ¬ live (extend l g n expiry) now := by
  intro h
  exact Nat.not_lt_of_le expired (h.2 x (List.mem_append_left _ held))

def completed (ids : List Nat) (x : Descriptor) : Bool :=
  x.done || decide (x.token ∈ ids)

def marks (ids : List Nat) (xs : List Descriptor) :=
  xs.map fun x => {x with done := completed ids x}

def advance (g : Window) (ids : List Nat) : Window :=
  let closed := g.ranges.takeWhile (completed ids)
  let rest := g.ranges.dropWhile (completed ids)
  {g with next := g.next + units closed, ranges := marks ids rest,
          lease := firstDeadline rest g.lease, last := some ids}

def authorized (g : Window) (r : Request) (now : Nat) : Prop :=
  r.scope = g.scope ∧ r.epoch = g.epoch ∧ live g now

def validTokens (g : Window) (ids : List Nat) : Prop :=
  ids ≠ [] ∧ ids.length ≤ 16 ∧ ids.Nodup ∧ ∀ i ∈ ids, i ∈ g.ranges.map Descriptor.token

instance (g : Window) (r : Request) (now : Nat) : Decidable (authorized g r now) := by
  unfold authorized live
  infer_instance

instance (g : Window) (ids : List Nat) : Decidable (validTokens g ids) := by
  unfold validTokens
  infer_instance

def acknowledge (g : Window) (r : Request) (now : Nat) : Option Window :=
  if authorized g r now then
    if g.last = some r.tokens then some g
    else if validTokens g r.tokens then some (advance g r.tokens) else none
  else none

private theorem contiguous (xs : List Descriptor) (ids : List Nat) :
    (∀ x ∈ xs.takeWhile (completed ids), x.done = true ∨ x.token ∈ ids) ∧
    (∀ x rest, xs.dropWhile (completed ids) = x :: rest →
      x.done = false ∧ x.token ∉ ids) := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    by_cases hx : completed ids x = true
    · rw [List.takeWhile_cons_of_pos hx, List.dropWhile_cons_of_pos hx]
      refine ⟨?_, ih.2⟩
      intro y hy
      rcases List.mem_cons.mp hy with rfl | hy
      · simpa [completed] using hx
      · exact ih.1 y hy
    · rw [List.takeWhile_cons_of_neg hx, List.dropWhile_cons_of_neg hx]
      simp [completed] at hx
      simp [hx]

private theorem layout_marks (xs : List Descriptor) (ids : List Nat) (start : Nat) :
    layout start (marks ids xs) ↔ layout start xs := by
  induction xs generalizing start with
  | nil => simp [marks, layout]
  | cons x xs ih =>
    change layout start ({x with done := completed ids x} :: marks ids xs) ↔ _
    simp [layout, ih]

theorem prefix_only (g : Window) (ids : List Nat) :
    ∃ closed rest, g.ranges = closed ++ rest ∧
      (∀ x ∈ closed, x.done = true ∨ x.token ∈ ids) ∧
      (∀ x xs, rest = x :: xs → x.done = false ∧ x.token ∉ ids) ∧
      (advance g ids).next = g.next + units closed ∧
      (advance g ids).ranges = marks ids rest := by
  exact ⟨_, _, List.takeWhile_append_dropWhile.symm,
    (contiguous g.ranges ids).1, (contiguous g.ranges ids).2, rfl, rfl⟩

theorem ack_preserves_credit {g : Window} {events bytes : Nat}
    (valid : layout g.next g.ranges) (bound : charged g.ranges events bytes)
    (ids : List Nat) :
    let t := advance g ids
    layout t.next t.ranges ∧ charged t.ranges events bytes ∧
      g.next ≤ t.next ∧ t.sent = g.sent := by
  obtain ⟨a, b, parts, _, _, next, remaining⟩ := prefix_only g ids
  rw [parts, layout_append] at valid
  rw [parts] at bound
  dsimp only
  rw [next, remaining, layout_marks]
  refine ⟨valid.2, ?_, Nat.le_add_right _ _, ?_⟩
  · simp [charged, volume, units] at bound
    have h : charged b events bytes := by
      unfold charged volume units
      omega
    simpa [charged, marks, volume, units, Function.comp_def] using h
  · unfold Window.sent
    rw [next, remaining, parts]
    simp [marks, units, Function.comp_def, Nat.add_assoc]

theorem ack_atomic {g t : Window} {r : Request} {now : Nat}
    (commit : acknowledge g r now = some t) :
    authorized g r now ∧ ((g.last = some r.tokens ∧ t = g) ∨
      (validTokens g r.tokens ∧ t = advance g r.tokens)) ∧
    t.last = some r.tokens := by
  unfold acknowledge at commit
  split at commit
  · rename_i auth
    split at commit
    · rename_i dup
      cases commit
      exact ⟨auth, .inl ⟨dup, rfl⟩, dup⟩
    · split at commit
      · rename_i valid
        cases commit
        exact ⟨auth, .inr ⟨valid, rfl⟩, rfl⟩
      · contradiction
  · contradiction

theorem lost_reply {g t : Window} {r : Request} {now again : Nat}
    (commit : acknowledge g r now = some t) (current : authorized t r again) :
    acknowledge t r again = some t := by
  simp [acknowledge, current, (ack_atomic commit).2.2]

-- Until a new issue, idle renewal or reassignment, an ACK that drains
-- the window leaves the old lease in force, including its exact boundary.
theorem drained_retry {g t : Window} {r : Request} {now : Nat}
    (commit : acknowledge g r now = some t) (empty : t.ranges = []) (again : Nat) :
    t.lease = g.lease ∧
    acknowledge t r again = if again < g.lease then some t else none := by
  obtain ⟨⟨scope, epoch, _⟩, result, last⟩ := ack_atomic commit
  have same : r.scope = t.scope ∧ r.epoch = t.epoch ∧ t.lease = g.lease := by
    rcases result with ⟨_, rfl⟩ | ⟨_, rfl⟩
    · exact ⟨scope, epoch, rfl⟩
    · simp [advance, marks] at empty
      exact ⟨scope, epoch, by simp [advance, empty, firstDeadline]⟩
  exact ⟨same.2.2, by simp [acknowledge, authorized, live, same.1, same.2.1,
    same.2.2, empty, last]⟩

def reconnect (g : Window) := g.ranges.filter fun x => !x.done

theorem same_assignment_retry (g : Window) (x : Descriptor) :
    x ∈ reconnect g ↔ x ∈ g.ranges ∧ x.done = false := by
  simp [reconnect]

def fence (g : Window) (scope lease : Nat) : Window :=
  ⟨scope, g.epoch + 1, g.next, lease, [], none⟩

theorem stale_token (g : Window) (r : Request) (now scope lease : Nat)
    (old : r.epoch ≤ g.epoch) :
    acknowledge (fence g scope lease) r now = none ∧
    (fence g scope lease).next = g.next ∧ (fence g scope lease).sent = g.next := by
  have stale : ¬ authorized (fence g scope lease) r now := by
    unfold authorized fence
    simp
    omega
  refine ⟨by simp [acknowledge, stale], rfl, by simp [fence, Window.sent, units]⟩

theorem overdue_ack (g : Window) (r : Request) (now : Nat) (stale : ¬ live g now) :
    acknowledge g r now = none := by
  simp [acknowledge, authorized, stale]


/-! Joint transitions. Protected membership is fixed by the policy.
Every configured Group has a position, including an unconnected Group
represented by the initial zero cursor. A sweep can be delayed but cannot
cross a durable pin. No event write is part of a Group transition. -/
structure Limits where
  groups : Nat → List Nat
  capacity : Nat → Nat
  events : Nat
  bytes : Nat

structure Machine where
  data : State
  groups : Nat → Nat → Window

def putWindow (s : Machine) (d k : Nat) (g : Window) : Machine :=
  {s with groups := put s.groups d (put (s.groups d) k g)}

theorem isolated_update (s : Machine) (d k : Nat) (g : Window) :
    let t := putWindow s d k g
    t.data = s.data ∧ t.groups d k = g ∧
    ∀ e j, e ≠ d ∨ j ≠ k → t.groups e j = s.groups e j := by
  refine ⟨rfl, by simp [putWindow, put], ?_⟩
  intro e j different
  by_cases same : e = d
  · have other := different.resolve_left (by simp [same])
    simp [putWindow, put, same, other]
  · simp [putWindow, put, same]

def pins (c : Limits) (s : Machine) (d : Nat) :=
  (c.groups d).map fun k => (s.groups d k).next

def reclaimTo (c : Limits) (s : Machine) (d : Nat) :=
  Protected.floor (s.data.dst d).tail (pins c s d)

theorem protected_minimum (c : Limits) (s : Machine) (d n : Nat) :
    n ≤ reclaimTo c s d ↔ n ≤ (s.data.dst d).tail ∧
      ∀ k ∈ c.groups d, n ≤ (s.groups d k).next := by
  simp [reclaimTo, pins, Protected.reclaim_iff]

theorem unopened_pins_zero {c : Limits} {s : Machine} {d k : Nat}
    (member : k ∈ c.groups d) (newGroup : (s.groups d k).next = 0) :
    reclaimTo c s d = 0 := by
  have h := ((protected_minimum c s d _).mp (Nat.le_refl (reclaimTo c s d))).2 k member
  omega

def Within (c : Limits) (l : Log) (g : Window) : Prop :=
  l.low ≤ g.next ∧ g.sent ≤ l.tail ∧ layout g.next g.ranges ∧
  charged g.ranges c.events c.bytes

def PartitionOK (c : Limits) (d : Nat) (l : Log) (groups : Nat → Window) : Prop :=
  l.low ≤ l.tail ∧ l.bytes ≤ c.capacity d ∧ ∀ k ∈ c.groups d, Within c l (groups k)

def Good (c : Limits) (s : Machine) : Prop :=
  Sound s.data ∧ ∀ d, PartitionOK c d (s.data.dst d) (s.groups d)

def initial : Machine :=
  ⟨⟨fun _ => ⟨0, []⟩, fun _ => ⟨[], 0⟩⟩, fun _ k => ⟨k, 0, 0, 0, [], none⟩⟩

theorem boot (c : Limits) : Good c initial := by
  refine ⟨empty_sound, ?_⟩
  simp [initial, PartitionOK, Within, Log.bytes, Log.tail, Log.rows, cost,
    Window.sent, layout, charged, units, volume]

inductive CursorStep (c : Limits) (l : Log) (g : Window) : Window → Prop where
  | issue (n now expiry : Nat) (ok : CanIssue l g n now expiry c.events c.bytes) :
      CursorStep c l g (extend l g n expiry)
  | ack (r : Request) (now : Nat) (t : Window) (ok : acknowledge g r now = some t) :
      CursorStep c l g t
  | reassign (scope expiry : Nat) : CursorStep c l g (fence g scope expiry)
  | renew (expiry : Nat) (idle : g.ranges = []) : CursorStep c l g {g with lease := expiry}

theorem cursor_safe {c : Limits} {l : Log} {g t : Window}
    (before : Within c l g) (step : CursorStep c l g t) :
    Within c l t ∧ g.next ≤ t.next := by
  obtain ⟨low, high, shape, fit⟩ := before
  cases step with
  | issue n now expiry ok =>
    obtain ⟨ordered, credit, same, _, tail, _⟩ := issue_bounded shape ok
    exact ⟨⟨by rw [same]; exact low, tail, ordered, credit⟩, Nat.le_of_eq same.symm⟩
  | ack r now t ok =>
    rcases (ack_atomic ok).2.1 with ⟨_, rfl⟩ | ⟨_, rfl⟩
    · exact ⟨⟨low, high, shape, fit⟩, Nat.le_refl _⟩
    obtain ⟨ordered, credit, advanceBy, same⟩ := ack_preserves_credit shape fit r.tokens
    exact ⟨⟨Nat.le_trans low advanceBy, same ▸ high, ordered, credit⟩, advanceBy⟩
  | reassign scope expiry =>
    have next : g.next ≤ l.tail := Nat.le_trans (Nat.le_add_right _ _) high
    simp [Within, fence, layout, charged, Window.sent, units, volume, low, next]
  | renew expiry _ => exact ⟨⟨low, high, shape, fit⟩, Nat.le_refl _⟩

private theorem pushed_capacity {l : Log} (valid : l.low ≤ l.tail) (b : Batch) :
    (l.push b).bytes = l.bytes + cost b.items := by
  have rows : (l.push b).rows = l.rows ++ b.items := by simp [Log.rows, Log.push]
  change cost ((l.push b).rows.drop l.low) = _
  rw [rows, List.drop_append_of_le_length valid]
  simp [Log.bytes, cost]

private theorem trim_cost (l : Log) {m : Nat} (forward : l.low ≤ m) :
    cost (l.rows.drop m) ≤ l.bytes := by
  have e := congrArg cost (List.take_append_drop (m - l.low) (l.rows.drop l.low))
  rw [List.drop_drop, Nat.add_sub_of_le forward] at e
  simp only [cost, List.map_append, List.sum_append] at e
  unfold Log.bytes cost
  omega

theorem push_safe {c : Limits} {s : Machine} {d : Nat} {b : Batch}
    (inv : Good c s) (ok : Ready s.data d b (c.capacity d)) :
    Good c {s with data := appended s.data d b} := by
  refine ⟨appended_sound inv.1 ok, ?_⟩
  intro e
  by_cases same : e = d
  · subst e
    simp only [appended, put, ite_true]
    obtain ⟨low, _, readers⟩ := inv.2 d
    have grow : (s.data.dst d).tail ≤ ((s.data.dst d).push b).tail :=
      (immutable_offsets (s.data.dst d) b).1 ▸ Nat.le_add_right _ _
    refine ⟨Nat.le_trans low grow, ?_, ?_⟩
    · rw [pushed_capacity low]
      exact ok.2.2.2
    · intro k member
      obtain ⟨p, q, shape, fit⟩ := readers k member
      exact ⟨p, Nat.le_trans q grow, shape, fit⟩
  · simpa [appended, put, same] using inv.2 e

theorem sweep_safe {c : Limits} {s : Machine} (inv : Good c s) (d : Nat) :
    Good c {s with data := trimmed s.data d (reclaimTo c s d)} := by
  refine ⟨trimmed_sound inv.1 _ _, ?_⟩
  intro e
  by_cases same : e = d
  · subst e
    simp only [trimmed, put, ite_true]
    obtain ⟨low, space, readers⟩ := inv.2 d
    have bounds := (protected_minimum c s d _).mp (Nat.le_refl (reclaimTo c s d))
    have forward := (protected_minimum c s d _).mpr
      ⟨low, fun k member => (readers k member).1⟩
    exact ⟨bounds.1, Nat.le_trans (trim_cost (s.data.dst d) forward) space,
      fun k member => ⟨bounds.2 k member, (readers k member).2⟩⟩
  · simpa [trimmed, put, same] using inv.2 e

theorem update_safe {c : Limits} {s : Machine} {d k : Nat} {g : Window}
    (inv : Good c s) (step : CursorStep c (s.data.dst d) (s.groups d k) g) :
    Good c (putWindow s d k g) := by
  refine ⟨inv.1, ?_⟩
  intro e
  obtain ⟨low, space, readers⟩ := inv.2 e
  refine ⟨low, space, ?_⟩
  intro j member
  by_cases both : e = d ∧ j = k
  · obtain ⟨rfl, rfl⟩ := both
    rw [(isolated_update ..).2.1]
    exact (cursor_safe (readers _ member) step).1
  · have ne : e ≠ d ∨ j ≠ k := by omega
    rw [(isolated_update ..).2.2 e j ne]
    exact readers _ member


-- Representative projection of one decision onto its ordered key. The
-- existing eligibility filter excludes aborts and internal writes. Routing
-- and measured encoded size are fixed before a decision is applied.
def project (a : Attempt) (dest size : Event → Nat) :=
  (obligations a).map fun e => Item.mk (dest e) e (size e)

theorem no_uncommitted_item (a : Attempt) (dest size : Event → Nat)
    (x : Item) (postedItem : x ∈ project a dest size) :
    a.decision = .committed ∧ x.event ∈ a.ordered ∧
    (x.event.origin = .publication ∨
      (x.event.origin = .userChange ∧ a.registered = true)) := by
  obtain ⟨e, mem, rfl⟩ := List.mem_map.mp postedItem
  obtain ⟨row, decided, kind⟩ := (obligations_iff a e).mp mem
  exact ⟨decided, row, kind⟩

inductive Move (c : Limits) (s : Machine) : Machine → Prop where
  | decision (k : Nat) (a : Attempt) (dest size : Event → Nat) :
      Move c s {s with data := posted s.data k (project a dest size)}
  | handoff (d : Nat) (b : Batch) (ok : Ready s.data d b (c.capacity d)) :
      Move c s {s with data := appended s.data d b}
  | retireVector (d : Nat) (b : Batch) (last : (s.data.dst d).receipt = some b)
      (matched : Head (s.data.src b.key) d b) :
      Move c s {s with data := retired s.data b}
  | progress (d k : Nat) (g : Window) (member : k ∈ c.groups d)
      (change : CursorStep c (s.data.dst d) (s.groups d k) g) :
      Move c s (putWindow s d k g)
  | trim (d : Nat) : Move c s {s with data := trimmed s.data d (reclaimTo c s d)}
  | noChange : Move c s s

theorem joint_step {c : Limits} {s t : Machine} (good : Good c s)
    (op : Move c s t) : Good c t := by
  cases op with
  | decision k a dest size => exact ⟨posted_sound good.1 _ _, good.2⟩
  | handoff d b ok => exact push_safe good ok
  | retireVector d b last h => exact ⟨retired_sound good.1 last h, good.2⟩
  | progress d k g _ h => exact update_safe good h
  | trim d => exact sweep_safe good d
  | noChange => exact good

/-! S5. A Delta denotes the deterministic effect of one committed entry,
including a rejected transition represented as a no-op. 'Legal' checks the
actual sequence of source, log, cursor and reclaim transitions in order.
A flush advances the verified base by an ordered prefix. Recovery is from
that durable base and a complete quorum journal prefix. No local pending
buffer constitutes durable proof. The index includes non-message no-ops.
-/
abbrev Delta := Machine → Machine
def applyDelta (s : Machine) (delta : Delta) := delta s

inductive Legal (c : Limits) : Machine → List Delta → Prop where
  | nil (s : Machine) : Legal c s []
  | cons {s : Machine} (δ : Delta) (ds : List Delta) (first : Move c s (δ s))
      (rest : Legal c (δ s) ds) : Legal c s (δ :: ds)

theorem joint_trace {c : Limits} {s : Machine} {ds : List Delta}
    (good : Good c s) (run : Legal c s ds) :
    Good c (ds.foldl applyDelta s) := by
  induction run with
  | nil => exact good
  | cons _ _ first _ ih => exact ih (joint_step good first)

structure Image where
  base : Machine
  durable : Nat
  pending : List Delta

def Image.visible (i : Image) := i.pending.foldl applyDelta i.base
def Image.applied (i : Image) := i.durable + i.pending.length
def flush (i : Image) (n : Nat) : Image :=
  ⟨(i.pending.take n).foldl applyDelta i.base,
    i.durable + (i.pending.take n).length, i.pending.drop n⟩

theorem materialize_prefix (i : Image) (n : Nat) :
    (flush i n).visible = i.visible ∧ (flush i n).applied = i.applied ∧
    i.durable ≤ (flush i n).durable ∧ (flush i n).durable ≤ i.applied := by
  simp [flush, Image.visible, Image.applied, ← List.foldl_append]
  omega

theorem replay_after_flush (i : Image) (n : Nat) (future : List Delta) :
    let j := flush i n
    Hitch.Journal.replay applyDelta j.base j.durable i.applied (j.pending ++ future) =
      some i.visible := by
  have h := materialize_prefix i n
  have cut : i.applied = (flush i n).durable + (flush i n).pending.length := h.2.1.symm
  dsimp only
  rw [cut, Hitch.Journal.no_speculative_suffix]
  exact congrArg some h.1

theorem joint_recovery {c : Limits} {s : Machine} {journal : List Delta} {k : Nat}
    (safe : Good c s) (run : Legal c s (journal.take k)) (base : Nat) :
    let restored := Hitch.Journal.restore applyDelta s journal base k
    restored = (journal.take k).foldl applyDelta s ∧ Good c restored := by
  dsimp only
  rw [Hitch.Journal.replay_from_verified_image]
  exact ⟨rfl, joint_trace safe run⟩

-- The minimum of each verified, durable frontier is the only journal
-- deletion permission. An asynchronous queue reaching RAM is insufficient.
theorem no_early_release (i : Image) (k : Nat) (lag : i.durable < k) :
    Hitch.Journal.replay applyDelta i.base i.durable k [] = none := by
  exact Hitch.Journal.reject_gap _ _ _ _ _ (by simp [lag])

/-! Executable counterexamples and boundary traces. -/
private def row (n : Nat) : Item := ⟨0, ⟨n, 0, n, .publication⟩, 1⟩
private def pair : Batch := ⟨7, 0, [row 1, row 2]⟩
private def longer : Batch := ⟨7, 0, [row 1, row 2, row 3]⟩

theorem changed_retry_shape :
    pair ≠ longer ∧ confirm ⟨[pair], 2⟩ longer = some (2, 2) ∧
    confirm ⟨[pair], 2⟩ ⟨7, 0, [row 1]⟩ = none ∧
    confirm ⟨[pair], 2⟩ ⟨7, 0, [row 1, row 9]⟩ = none ∧
    confirm ⟨[pair], 2⟩ ⟨8, 0, pair.items⟩ = none := by decide

-- Removing just the first source row destroys the ability to retry a
-- two-row receipt, even though its second member is still pending.
theorem partial_retirement_strands_receipt :
    let s : Source := ⟨1, [row 2, row 3]⟩
    row 2 ∈ s.pending ∧ ¬ Released ⟨fun _ => s, fun _ => ⟨[pair], 2⟩⟩ pair ∧
      confirm ⟨[pair], 2⟩ ⟨7, s.next, s.pending⟩ = none := by
  simp [Released, Batch.stop, pair, confirm, Log.receipt]

private def single (pos : Nat) : Descriptor := ⟨pos + 1, 1, 7, 30, false⟩
private def three : Window := ⟨9, 1, 10, 30, [single 10, single 11, single 12], none⟩

-- Tokens are exclusive ends. A maximum-token cursor would report 13,
-- incorrectly crossing 11. A failure must keep 12 charged behind that gap.
theorem hole_at_eleven :
    let r : Request := ⟨9, 1, [11, 13]⟩
    let t := advance three r.tokens
    acknowledge three r 4 = some t ∧ t.next = 11 ∧ t.sent = 13 ∧
    units t.ranges = 2 ∧ volume t.ranges = 14 ∧ reconnect t = [single 11] ∧
    acknowledge t r 5 = some t ∧ acknowledge t ⟨9, 1, [12, 18]⟩ 5 = none ∧
    ((acknowledge t ⟨9, 1, [12]⟩ 5).map Window.next = some 13) ∧
    (fence t 9 60).next = 11 ∧ acknowledge t r 30 = none := by decide

theorem staggered_ack_deadlines :
    let log : Log := ⟨[pair], 0⟩
    let first := extend log ⟨1, 1, 0, 30001, [], none⟩ 1 30001
    let both := extend log first 1 40001
    let r : Request := ⟨1, 1, [1, 2]⟩
    let empty := advance both r.tokens
    both.lease = 30001 ∧ (advance both [1]).lease = 40001 ∧
      acknowledge both r 20001 = some empty ∧ empty.next = 2 ∧ empty.ranges = [] ∧
      acknowledge empty r 30000 = some empty ∧ acknowledge empty r 30001 = none := by decide

-- Applying the ACK before assignment cannot reconstruct the durable
-- cursor. This distinguishes ordered replay from an unordered key merge.
theorem replay_order_matters :
    let r : Request := ⟨9, 1, [11]⟩
    let empty := {three with ranges := []}
    (acknowledge three r 7).map Window.next = some 11 ∧
      acknowledge empty r 7 = none ∧ three.next ≠ 11 := by decide

end Hitch.Messaging.Progress
