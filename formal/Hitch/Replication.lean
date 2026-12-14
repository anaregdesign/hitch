import Std

/-!
Issue #121. One fixed entry in a stable three-voter term, plus reconstruction
of a pinned checkpoint. A transition advances evidence only for that exact
entry. This is a refinement boundary with the Raft and storage contracts.
-/
namespace Hitch.Replication

structure Round where
  fixed : Bool
  sent : Bool
  localSync : Bool
  firstSync : Bool
  secondSync : Bool
  applied : Bool
  replied : Bool
  deriving DecidableEq

def Majority (r : Round) : Prop :=
  (r.localSync = true ∧ (r.firstSync = true ∨ r.secondSync = true)) ∨
  (r.firstSync = true ∧ r.secondSync = true)

def Sound (r : Round) : Prop :=
  (r.sent = true → r.fixed = true) ∧
  (r.firstSync = true ∨ r.secondSync = true → r.sent = true) ∧
  (r.applied = true → r.localSync = true ∧ Majority r) ∧
  (r.replied = true → r.applied = true)

/-- The local append thread and remote replication can complete in either
    order. A vote for storage requires sync. No step enters another term. -/
inductive Step : Round → Round → Prop where
  | send (r : Round) (fence : r.fixed = true) : Step r {r with sent := true}
  | leader (r : Round) : Step r {r with localSync := true}
  | first (r : Round) (sent : r.sent = true) : Step r {r with firstSync := true}
  | second (r : Round) (sent : r.sent = true) : Step r {r with secondSync := true}
  | apply (r : Round) (committed : Majority r) (stable : r.localSync = true) :
      Step r {r with applied := true}
  | reply (r : Round) (visible : r.applied = true) : Step r {r with replied := true}

theorem preserve {r t : Round} (safe : Sound r) (s : Step r t) : Sound t := by
  cases s <;> simp [Sound, Majority] at * <;> grind

inductive Trace : Round → Round → Prop where
  | refl (r) : Trace r r
  | more {r t u} : Trace r t → Step t u → Trace r u

theorem traceSound {r t : Round} (safe : Sound r) (steps : Trace r t) : Sound t := by
  induction steps with
  | refl => exact safe
  | more _ s ih => exact preserve ih s

theorem acknowledged {r t : Round} (safe : Sound r) (steps : Trace r t)
    (ack : t.replied = true) :
    t.fixed = true ∧ t.applied = true ∧ t.localSync = true ∧ Majority t := by
  have h := traceSound safe steps
  simp [Sound, Majority] at *
  grind

/-- A complete legal run is possible with a remote sync finishing first. -/
theorem overlapped :
    let initial : Round := ⟨true, false, false, false, false, false, false⟩
    let response : Round := ⟨true, true, false, true, false, false, false⟩
    let finalState : Round := ⟨true, true, true, true, false, true, true⟩
    Sound initial ∧ Trace initial response ∧ Trace response finalState := by
  intro initial response finalState
  refine ⟨by simp [initial, Sound], ?_, ?_⟩
  · have sent := Trace.more (.refl initial) (.send _ rfl)
    exact Trace.more sent (.first _ rfl)
  · have synced := Trace.more (.refl response) (.leader _)
    have visible := Trace.more synced (.apply _ (Or.inl ⟨rfl, Or.inl rfl⟩) rfl)
    exact Trace.more visible (.reply _ rfl)

/-- Treating an enqueued leader write as a durable vote would allow an
    acknowledged entry to vanish after a restart and the loss of voter 1. -/
theorem prematureVote :
    let r : Round := ⟨true, true, false, true, false, false, false⟩
    r.sent = true ∧ r.firstSync = true ∧ ¬ Majority r := by
  simp [Majority]

/-- Both followers can complete before the leader. At that point the entry
    has a majority, but it cannot be applied locally from an unstable log. -/
theorem followerMajority :
    let r : Round := ⟨true, true, false, true, true, false, false⟩
    Sound r ∧ Majority r ∧ ¬ Sound {r with applied := true} := by
  simp [Sound, Majority]

/-- Ideal elapsed time with peer message construction c, remote response
    time r after construction, and local journal latency j, holding costs
    fixed. No claim about scheduling fairness or hardware interference. -/
theorem pipelineBound (c r j : Nat) :
    max (c + r) j ≤ c + max r j ∧
    (max (c + r) j < c + max r j ↔ 0 < c ∧ r < j) := by omega

section Delta
variable {Chunk Digest : Type}

/-- The payload digest and offset sequence bind the ordered target. Each
    reusable item must be read from the same pinned base at the same index. -/
inductive Frame (Chunk : Type) where
  | payload (value : Chunk)
  | reuse

def expand (base : Nat → Option Chunk) (i : Nat) :
    List (Frame Chunk) → Option (List Chunk)
  | [] => some []
  | .payload c :: xs => (expand base (i + 1) xs).map (c :: ·)
  | .reuse :: xs => do
      let c ← base i
      let rest ← expand base (i + 1) xs
      pure (c :: rest)

def encode [DecidableEq Digest] (hash : Chunk → Digest) (hint : Nat → Option Digest)
    (i : Nat) : List Chunk → List (Frame Chunk)
  | [] => []
  | c :: cs =>
      (if hint i = some (hash c) then .reuse else .payload c) :: encode hash hint (i + 1) cs

/-- Equal digests imply equal contents on checked chunks. -/
theorem unchanged [DecidableEq Digest] (hash : Chunk → Digest)
    (binding : ∀ a b, hash a = hash b → a = b)
    (base : Nat → Option Chunk) (i : Nat) (cs : List Chunk) :
    expand base i (encode hash (fun n => (base n).map hash) i cs) = some cs := by
  induction cs generalizing i with
  | nil => rfl
  | cons c cs ih =>
    simp only [encode]
    have h : ∃ b, base i = b := ⟨_, rfl⟩
    obtain ⟨b, hh⟩ := h
    cases b with
    | none => simp [expand, hh, ih]
    | some b =>
      by_cases same : hash b = hash c
      · have eq := binding b c same
        simp [expand, hh, ih, eq]
      · simp [expand, hh, ih, same]

/-- No trust in a hint, the source of a chunk, or resumed bytes. The final
    digest must cover the actual complete bytes, including the prior prefix. -/
theorem acceptedImage (root : List Chunk → Digest)
    (binding : ∀ a b, root a = root b → a = b)
    (prior expected : List Chunk) (actual : List Chunk)
    (checked : root (prior ++ actual) = root expected) : prior ++ actual = expected :=
  binding _ _ checked

/-- A resumed install expands only the unsent suffix. Hash all bytes
    actually read from the staged image before selecting it for recovery. -/
def install [DecidableEq Digest] (root : List Chunk → Digest)
    (expected : Digest) (prior : List Chunk) (base : Nat → Option Chunk)
    (frames : List (Frame Chunk)) : Option (List Chunk) := do
  let rest ← expand base prior.length frames
  let actual := prior ++ rest
  if root actual = expected then some actual else none

theorem installResumed [DecidableEq Digest] (root : List Chunk → Digest)
    (hash : Chunk → Digest) (binding : ∀ a b, hash a = hash b → a = b)
    (base : Nat → Option Chunk) (prior rest : List Chunk) :
    install root (root (prior ++ rest)) prior base
      (encode hash (fun n => (base n).map hash) prior.length rest) = some (prior ++ rest) := by
  simp [install, unchanged hash binding]

theorem installRejectsDamage [DecidableEq Digest] (root : List Chunk → Digest)
    (binding : ∀ a b, root a = root b → a = b)
    (target prior : List Chunk) (base : Nat → Option Chunk)
    (frames : List (Frame Chunk)) (rest : List Chunk)
    (read : expand base prior.length frames = some rest)
    (damage : prior ++ rest ≠ target) :
    install root (root target) prior base frames = none := by
  have mismatch : root (prior ++ rest) ≠ root target := fun h =>
    damage (acceptedImage root binding prior target rest h)
  simp [install, read, mismatch]

theorem staleReference :
    expand (fun _ => some (0 : Nat)) 0 [.reuse] = some [0] ∧
    expand (fun _ => some (0 : Nat)) 0 [.reuse] ≠ some [1] := by decide

theorem absentReference (cs : List (Frame Chunk)) (i : Nat) :
    expand (fun _ => none) i (.reuse :: cs) = none := by simp [expand]

theorem smallerTransfer (full saved manifest : Nat) (bound : saved ≤ full) :
    full - saved + manifest < full ↔ manifest < saved := by omega

end Delta
end Hitch.Replication
