/-!
Issue #119. Commands include all nondeterministic inputs. "State" includes
the reply, guards, outstanding intent, relay and ownership metadata. A batch
publishes the terminal state and end index atomically. Safety is independent
of notification delivery or the relative speeds of the two consumers.
-/
namespace Hitch.Decisions

section Replica
variable {State Cmd : Type} (step : State → Cmd → State)

/-- The base and pending suffix may be separated at any command boundary. -/
def view (base : State) (suffix : List Cmd) := suffix.foldl step base

theorem materialize (s : State) (xs ys : List Cmd) :
    view step (view step s xs) ys = view step s (xs ++ ys) := by
  simp [view, List.foldl_append]

/-- Losing volatile state during a write leaves either old or new durable
    state. Both lead to the identical response after the unflushed suffix. -/
theorem crashDuringFlush (s : State) (xs ys zs : List Cmd) (published : Bool) :
    (if published then view step (view step s xs) (ys ++ zs)
     else view step s (xs ++ ys ++ zs)) =
      view step (view step s (xs ++ ys)) zs := by
  cases published <;> simp [view, List.foldl_append]

/-- A durable offset published ahead of its effect loses a command. -/
theorem offsetOnlyLoss :
    view Nat.add 0 [2] ≠ view Nat.add 0 [1,2] := by decide

theorem dataOnlyReplay :
    view Nat.add 1 [1,2] ≠ view Nat.add 0 [1,2] := by decide

structure Queue where
  base : State
  pending : List Cmd
  persisted : Nat
  applied : Nat

def healthy (q : Queue (State := State) (Cmd := Cmd)) (budget : Nat) :=
  q.persisted + q.pending.length = q.applied ∧ q.pending.length ≤ budget

def flush (q : Queue (State := State) (Cmd := Cmd)) (count : Nat) :=
  { q with base := view step q.base (q.pending.take count)
           pending := q.pending.drop count
           persisted := q.persisted + min count q.pending.length }

theorem flushPreserves (q : Queue (State := State) (Cmd := Cmd)) (n cap : Nat)
    (h : healthy q cap) :
    healthy (flush step q n) cap ∧
    view step (flush step q n).base (flush step q n).pending =
      view step q.base q.pending := by
  constructor
  · simp only [healthy, flush, List.length_drop] at *
    omega
  · simp [flush, materialize]

theorem flushProgress (q : Queue (State := State) (Cmd := Cmd)) (n : Nat)
    (work : 0 < q.pending.length) (service : 0 < n) :
    (flush step q n).pending.length < q.pending.length := by
  simp only [flush, List.length_drop]
  omega

/-- The Scan waits for the post-quorum cut. A publication may include
    some later commands without requiring every newer frame to drain. -/
theorem scanAfterBarrier (s : State) (cut later : List Cmd) (n : Nat)
    (covers : cut.length ≤ n) :
    view step s ((cut ++ later).take n) =
      view step (view step s cut) (later.take (n - cut.length)) := by
  rw [List.take_append, List.take_of_length_le covers, materialize]

/-- A resolution that is still pending can hide an intent from an older
    range index if the reader uses the current RAM flag for both prefixes. -/
theorem scanIntentMismatch :
    let update := fun (_ : Bool) (intent : Bool) => intent
    view update false [true] ≠ view update false [true, false] := by decide

end Replica

/-- A local probe can only reject a proven conflict. Under the assumption
    that this conflict persists, skipping the probe when the latch is free
    preserves the verdict of the mandatory post-latch check. -/
theorem uncontendedPrewrite (earlyConflict : Bool) (afterLatch : Option Nat)
    (irreversible : earlyConflict = true → afterLatch = none) :
    (if earlyConflict then none else afterLatch) = afterLatch := by
  split
  · exact (irreversible ‹_›).symm
  · rfl

/-- Model the maximum remaining voluntary delay, in microseconds. The
    scheduler and I/O completion times are independent of this bound. -/
def collectDelay (oldest now frames bytes entries waiters : Nat) : Nat :=
  if frames ≥ 16 ∨ entries ≥ 16384 ∨ bytes ≥ 262144 ∨ waiters > 0 then 0
  else oldest + 6000 - now

theorem oldestDeadline (first now later n b e w : Nat) (ordered : now ≤ later) :
    collectDelay first later n b e w ≤ first + 6000 - now := by
  unfold collectDelay
  split <;> omega

theorem demandDrains (first now n b e w : Nat)
    (demand : n ≥ 16 ∨ e ≥ 16384 ∨ b ≥ 262144 ∨ w > 0 ∨ first + 6000 ≤ now) :
    collectDelay first now n b e w = 0 := by
  unfold collectDelay
  split <;> omega

/-- Resolve against a fixed, immutable manifest. Pending participants never
    count towards the fast path. Votes are terminal certificates, not locks. -/
inductive Vote where | waiting | sealed | rejected deriving DecidableEq
inductive Verdict where | commit | abort | unknown deriving DecidableEq

def resolve (votes : List Vote) : Verdict :=
  if Vote.rejected ∈ votes then .abort
  else if votes ≠ [] ∧ ∀ v ∈ votes, v = .sealed then .commit
  else .unknown

theorem noPreparedACK (votes : List Vote) (missing : Vote.waiting ∈ votes) :
    resolve votes ≠ .commit := by
  unfold resolve
  split
  · decide
  · split
    · rename_i h
      cases h.2 .waiting missing
    · decide

theorem immutableCommit (votes : List Vote) (ok : resolve votes = .commit)
    (later : List Vote) (evidence : ∀ v ∈ votes, v ≠ .waiting → v ∈ later)
    (refinement : ∀ v ∈ later, v ∈ votes ∨ Vote.waiting ∈ votes) :
    resolve later = .commit := by
  unfold resolve at *
  split at ok
  · contradiction
  split at ok
  · rename_i h
    have closed : Vote.waiting ∉ votes := fun hw => by cases h.2 .waiting hw
    have all : ∀ v ∈ later, v = .sealed := fun v hv => h.2 v ((refinement v hv).resolve_right closed)
    have noAbort : Vote.rejected ∉ later := fun hv => by cases all .rejected hv
    obtain ⟨v, hv⟩ := List.exists_mem_of_ne_nil votes h.1
    have hv' := evidence v hv (by rw [h.2 v hv]; decide)
    exact ite_eq_right noAbort |>.trans (ite_eq_left ⟨List.ne_nil_of_mem hv', all⟩)
  · contradiction

/-- The operation identity includes its original scope, request digest,
    incarnation and epoch. Lookup precedes expiry. A committed epoch floor
    fences the ID after eviction, even when the transport retry is fresh. -/
inductive Lookup where | join | returnResult (result : Nat) | execute | expired
  deriving DecidableEq

def lookup (floor epoch : Nat) (pending : Bool) (receipt : Option Nat) :=
  match receipt with
  | some r => Lookup.returnResult r
  | none => if pending then .join else if epoch ≤ floor then .expired else .execute

theorem retiredNeverExecutes (old new epoch : Nat) (sealed : epoch ≤ old)
    (monotone : old ≤ new) (busy : Bool) (record : Option Nat) :
    lookup new epoch busy record ≠ .execute := by
  cases record <;> cases busy <;> simp [lookup, Nat.le_trans sealed monotone]

theorem retentionFromDecision (issued decided now : Nat)
    (delay : issued + 60 ≤ decided) (fresh : now < decided + 600) :
    decided + 600 > now ∧ issued + 600 < decided + 600 := by omega

/-- The final guard transaction certifies the observations at its
    serialization point. A miss is checked, including read-only keys.
    The proof assumes successful revision checks imply value equality. -/
theorem consistentBatch {K V : Type} (keys : List K) (observed current : K → Option V)
    (checks : ∀ k ∈ keys, observed k = current k) :
    keys.map observed = keys.map current := by
  exact List.map_congr_left checks

theorem missingGuardCounterexample :
    ([some 0, none] : List (Option Nat)) ≠ [some 0, some 1] := by decide

/-- Range checks carry a monotone last-change counter per covered interval;
    equality excludes mutations even if their visible effects cancel out. -/
theorem rangeStable (observed validated changes : Nat)
    (history : validated = observed + changes) (guard : observed = validated) :
    changes = 0 := by omega

/-- Cursor counts only fully decided candidates. The first withheld row is
    the first candidate of the suffix. A page can produce zero records. -/
theorem scanResume {Key : Type} (visible : Key → Bool) (xs : List Key) (n : Nat) :
    (xs.take n).filter visible ++ (xs.drop n).filter visible = xs.filter visible := by
  rw [← List.filter_append, List.take_append_drop]

theorem scanProgress {Key : Type} (xs : List Key) (n : Nat) (live : 0 < xs.length)
    (worked : 0 < n) : (xs.drop n).length < xs.length := by
  rw [List.length_drop]
  omega

/-- Recovery capacity is reserved before foreground admission. -/
def admit (capacity reserved backlog offered : Nat) := min offered (capacity - reserved - backlog)

theorem bounded (cap reserve debt incoming : Nat) (ok : reserve + debt ≤ cap) :
    reserve + debt + admit cap reserve debt incoming ≤ cap := by
  unfold admit
  omega

/-- Each refresh accounts for in-flight RPCs, and no credit is refunded
    merely because an RPC has returned. A failed probe grants no credit. -/
theorem chargedWithinSample (free reserve inflight spent next : Nat)
    (positive : next > 0)
    (allowed : next ≤ free - reserve - inflight - spent) :
    reserve + inflight + spent + next ≤ free := by omega

/-- Recovery slots include both running and queued transactions. -/
def canQueue (capacity running queued reserved : Nat) : Prop :=
  running + queued + reserved ≤ capacity

theorem reservedScanCounterexample : ¬ canQueue 8 0 8 1 := by
  unfold canQueue
  omega

theorem pipelinedRecovery (batch capacity : Nat) :
    canQueue capacity batch batch 1 ↔ 2 * batch + 1 ≤ capacity := by
  unfold canQueue
  omega

/-- The work marker and its matching primary are resolved at the same
    prefix. Overlaying the newest absolute operations agrees with replay
    at every key, including deletes and the no-write case. -/
def overlay {K V : Type} [DecidableEq K] (base : K → Option V)
    (writes : List (K × Option V)) (key : K) : Option V :=
  writes.foldl (fun value w => if w.1 = key then w.2 else value) (base key)

theorem recoveryOverlaySplit {K V : Type} [DecidableEq K] (base : K → Option V)
    (published pending : List (K × Option V)) (key : K) :
    overlay (overlay base published) pending key =
      overlay base (published ++ pending) key := by
  simp [overlay, List.foldl_append]

theorem completionShadowsWork {K V : Type} [DecidableEq K] (base : K → Option V)
    (pending : List (K × Option V)) (key : K) :
    overlay base (pending ++ [(key, none)]) key = none := by
  simp [overlay, List.foldl_append]

theorem drain (debt incoming service : Nat) (occupied : 0 < debt)
    (surplus : incoming < service) : debt + incoming - service < debt := by omega

/-- A second incarnation rejects an old activity even when the wall clock
    is reset. Reader and backup pins constrain the same GC frontier. -/
def canRetire (anchor newer lower oldestReader oldestBackup : Nat) :=
  anchor < newer ∧ newer ≤ min lower (min oldestReader oldestBackup)

theorem protectedHistory (a b floor reader backup : Nat)
    (gc : canRetire a b floor reader backup) :
    a < reader ∧ a < backup ∧ b ≤ floor := by
  unfold canRetire at gc
  omega

def admissible (original current born instant maxAge : Nat) :=
  original = current ∧ born ≤ instant ∧ instant < born + maxAge

theorem restoreFence (prior current born instant lease : Nat)
    (change : prior ≠ current) : ¬admissible prior current born instant lease :=
  fun h => change h.1

theorem leaseCannotRenewOnRead (gen born instant delta : Nat)
    (expired : born + 60 ≤ instant) :
    ¬admissible gen gen born (instant + delta) 60 := by
  unfold admissible
  omega

/-- If the allocator reserves disjoint blocks the second block cannot commit
    using a timestamp from a previously acknowledged first block. The
    contract also requires explicit read and commit fences at application. -/
theorem noReuse (first oldEnd start second : Nat)
    (before : first ≤ oldEnd) (reserved : oldEnd < start)
    (allocated : start ≤ second) : first < second := by omega

/-- A transaction with a pending guard cannot be made irrevocable by
    parallel transport alone. Splitting a decision from its manifest is
    unsafe if one participant can subsequently reject. -/
theorem partialManifestCounterexample :
    resolve [.sealed] = .commit ∧ resolve [.sealed, .rejected] = .abort := by decide

end Hitch.Decisions

namespace Hitch.Decisions

/-- A guard covers a complete shard. Admission excludes earlier intents.
    Every subsequent local mutation, including insertion into a gap, needs
    a free guard. No split is permitted until the last guarded lock resolves. -/
structure Guard where
  generation : Nat
  intents : Nat
  reserved : Bool
  deriving DecidableEq

inductive ProtectedStep : Guard → Guard → Prop where
  | wait (s) : ProtectedStep s s
  | mutate (n k) : ProtectedStep ⟨n, k, false⟩ ⟨n + 1, k, false⟩
  | prewrite (n k) : ProtectedStep ⟨n, k, false⟩ ⟨n, k+1, false⟩
  | split (n k) : ProtectedStep ⟨n, k, false⟩ ⟨n+1, 0, false⟩

inductive BeforeDecision : Guard → Guard → Prop where
  | refl (s) : BeforeDecision s s
  | extend {a b c} : BeforeDecision a b → ProtectedStep b c → BeforeDecision a c

theorem noPhantomBeforeDecision {a b : Guard}
    (held : a.reserved = true) (path : BeforeDecision a b) : a = b := by
  induction path with
  | refl => rfl
  | extend prior step ih =>
    have active := (congrArg Guard.reserved ih).symm.trans held
    cases step <;> simp_all

theorem resolvingLastLock (locks : Nat) (p : locks > 0) :
    (locks - 1 == 0) = true ↔ locks = 1 := by simp; omega

/-- Delayed rollback or an older leader cannot overwrite a retired decision. -/
theorem staleClockClosed (issued now retry : Nat) (closed : issued + 60000 ≤ now) :
    ¬ max now retry < issued + 60000 := by omega

/-- Reverting a rejected command's clock along with its mutations would
    let a slower leader admit the same ID in the following log position. -/
theorem rejectedClockRollback :
    1000 + 60000 ≤ max 0 61000 ∧ max 0 60000 < 1000 + 60000 := by decide

theorem rejectionFence (issued prior now retry : Nat) (closed : issued + 60000 ≤ max prior now) :
    ¬ max (max prior now) retry < issued + 60000 :=
  staleClockClosed issued (max prior now) retry closed

theorem certifiedFloorAfterMerge (start localCut remoteCut : Nat)
    (closed : start ≤ localCut ∨ start ≤ remoteCut) :
    ¬ max localCut remoteCut < start := by omega

/-- Healthy leader with default intervals, monotone mutation counter
    and both cursors sharing a shard visit. Retry and pressure override
    this schedule. Durations are deliberate waits in milliseconds. -/
def nextVisit (cursor review pending : Bool) (changes : Nat) : Nat :=
  if cursor then 25
  else if 1024 ≤ changes then 25
  else if 0 < changes then 1000
  else if review then 25
  else if pending then 1000
  else 30000

theorem coalesceSmallWave (review pending : Bool) (changes : Nat)
    (lo : 0 < changes) (hi : changes < 1024) :
    nextVisit false review pending changes = 1000 := by
  simp [nextVisit, lo, Nat.not_le.mpr hi]

theorem resumeCursor (review pending : Bool) (changes : Nat) :
    nextVisit true review pending changes = 25 := by simp [nextVisit]

theorem fixedVisit (now due : Nat) (early : now < due) :
    now + (due - now) = due := by omega

/-- If each clock is within five seconds of real time, compensate for both
    endpoint errors before retiring a result first seen after the decision. -/
theorem observationRetention (decision first seen current wall : Nat)
    (after : decision ≤ first) (observed : first ≤ seen + 5000)
    (boundedClock : wall ≤ current + 5000) (elapsed : seen + 610000 ≤ wall) :
    decision + 600000 ≤ current := by omega

end Hitch.Decisions
