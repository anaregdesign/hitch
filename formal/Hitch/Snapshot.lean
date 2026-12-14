/-!
An explicit reader presents one immutable cut. The Catalog verifies the full
reference, including owner, Keyspace and incarnation, both before and after
the shard read. A routing change may reject the read. Successful re-routing
reuses its original timestamp. Time below is in milliseconds.
-/
namespace Hitch.Snapshot

structure Lease where
  incarnation : Nat
  owner : Nat
  keyspace : Nat
  nonce : Nat
  cut : Nat
  issued : Nat
  ttl : Nat
  deriving DecidableEq

def active (l : Lease) (now : Nat) : Prop :=
  0 < l.ttl ∧ l.ttl ≤ 60000 ∧ l.issued ≤ now ∧ now < l.issued + l.ttl

def valid (reference : Lease) (catalog : Option Lease) (now : Nat) : Prop :=
  catalog = some reference ∧ active reference now

theorem fixedExpiry (l : Lease) (t later : Nat) (elapsed : l.issued + 60000 ≤ t)
    (after : t ≤ later) (catalog : Option Lease) :
    ¬ valid l catalog later := by
  simp only [valid, active]
  omega

theorem noRetarget (l newer : Lease) (t : Nat) (change : newer ≠ l) :
    ¬ valid l (some newer) t := by
  simp [valid, change]

theorem closeStopsReads (l : Lease) (t : Nat) : ¬ valid l none t := by
  simp [valid]

/-- A read spanning expiry or release cannot publish. Between its two
    checks the server uses the smaller of a local deadline and remaining TTL. -/
def publish (l : Lease) (before after : Option Lease) (start finish : Nat) :=
  valid l before start ∧ valid l after finish ∧ start ≤ finish

theorem checkedDuration (l : Lease) (before after : Option Lease) (start finish : Nat)
    (ok : publish l before after start finish) :
    before = after ∧ finish - start < 60000 ∧ finish < l.issued + l.ttl := by
  obtain ⟨⟨a, _, _, b, _⟩, ⟨c, _, d, _, e⟩, _⟩ := ok
  exact ⟨a.trans c.symm, by omega, e⟩

/-- A floor command is allocated before it samples the Catalog. If it
    misses the new pin its timestamp precedes the cut. Otherwise it clips
    against a minimum including every active reader and backup. -/
theorem gcBeforeOrAfter (candidate cut minimum : Nat)
    (observed : candidate < cut ∨ minimum ≤ cut) : min candidate minimum ≤ cut := by
  omega

/-- Successful shard reads select the newest visible committed version.
    Once fenced, any newly committed version has a strictly larger timestamp.
    Resolved pre-existing intents are included in the history premise. -/
def read {V : Type} (cut : Nat) : List (Nat × V) → Option V
  | [] => none
  | (ts,v) :: xs => if ts ≤ cut then some v else read cut xs

theorem fenceStable {V : Type} (cut : Nat) (old extra : List (Nat × V))
    (fenced : ∀ entry ∈ extra, cut < entry.1) :
    read cut (extra ++ old) = read cut old := by
  induction extra with
  | nil => rfl
  | cons entry rest ih =>
    have later := fenced entry (by simp)
    simp only [List.cons_append, read, Nat.not_le.mpr later, ↓reduceIte]
    exact ih (fun e h => fenced e (List.mem_cons_of_mem _ h))

theorem crossShard {K V : Type} (keys : List K) (l : Lease)
    (old later : K → List (Nat × V)) (fence : ∀ k, ∀ row ∈ later k, l.cut < row.1) :
    keys.map (fun k => read l.cut (later k ++ old k)) =
    keys.map (fun k => read l.cut (old k)) := by
  exact List.map_congr_left (fun k _ => fenceStable l.cut (old k) (later k) (fence k))


/-- A write can be allocated before Open and submitted after a current
read that follows Open. A lease alone does not freeze the observed value. -/
theorem missingOwnerFence :
    let old := [(1, false)]
    let changed := (2, true) :: old
    read 3 old = some false ∧ read 3 changed = some true ∧ (2 : Nat) ≤ 3 := by
  decide

/-- One owner fence per routed key, abstracted over a target generation.
A split or a move must carry the fence forward or fail route validation. -/
structure Barrier (K : Type) where
  cut : Nat
  target : K → Nat
  floor : K → Nat
  heldAtOpen : K → Nat → Prop

def Complete {K : Type} (b : Barrier K) (route : K → Nat) (active : Bool) :=
  active = true ∧ ∀ k, route k = b.target k ∧ b.cut ≤ b.floor k

/-- A previously prepared intent remains a protected obligation. A new
1PC, combined decision or new prepare must respect the applied fence. -/
inductive Arrives {K : Type} (b : Barrier K) (k : K) (ts : Nat) : Prop where
  | direct (allowed : b.floor k < ts)
  | prepare (minimum : Nat) (promised : b.floor k < minimum) (enforced : minimum ≤ ts)
  | resolve (pending : b.heldAtOpen k ts)

theorem noLateWrite {K : Type} {b : Barrier K} {route : K → Nat} {live : Bool}
    (ok : Complete b route live) {k : K} {ts : Nat} (delayed : Arrives b k ts)
    (unseen : ¬ b.heldAtOpen k ts) : b.cut < ts := by
  have fenced := (ok.2 k).2
  cases delayed with
  | direct _ => omega
  | prepare _ _ _ => omega
  | resolve held => exact False.elim (unseen held)

theorem barrierStable {K V : Type} {b : Barrier K} {route : K → Nat} {live : Bool}
    (ok : Complete b route live) (k : K) (settled extra : List (Nat × V))
    (newer : ∀ row ∈ extra, Arrives b k row.1 ∧ ¬ b.heldAtOpen k row.1) :
    read b.cut (extra ++ settled) = read b.cut settled := by
  apply fenceStable
  intro row membership
  exact noLateWrite ok (newer row membership).1 (newer row membership).2

theorem changedRoute {K : Type} {b : Barrier K} {route : K → Nat} {live : Bool}
    (k : K) (changed : route k ≠ b.target k) : ¬ Complete b route live :=
  fun ok => changed (ok.2 k).1

end Hitch.Snapshot
