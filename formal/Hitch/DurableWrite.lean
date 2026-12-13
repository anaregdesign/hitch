/-!
Durable writes (Hitch #116 and Tarp #226).

A frontier is identified by the end of a whole immutable batch. We model
one writer, reliable completed syncs, and crash-atomic same-directory rename.
A failed or interrupted rename may have either outcome. Invalid markers must
stop recovery. Disk corruption and arbitrary filesystem implementations are
outside the crash model.
-/
namespace Hitch.DurableWrite

/-- The selected marker may be newer than the last synchronized marker.
    All indices denote batch boundaries. -/
structure Disk where
  ack : Nat
  stable : Nat
  selected : Nat
  dataEnd : Nat
  written : Nat

def safe (s : Disk) : Prop :=
  s.ack ≤ s.stable ∧ s.stable ≤ s.selected ∧
  s.selected ≤ s.dataEnd ∧ s.dataEnd ≤ s.written

/-- On an uncertain result, stop publishing. A later recovery synchronizes
    the observed directory before trimming DATA or admitting another writer.
    A crash during that recovery may still select either marker. -/
def recover (s : Disk) (renamed : Bool) : Disk :=
  let tip := if renamed then s.selected else s.stable
  ⟨s.ack, tip, tip, tip, tip⟩

inductive Step (s : Disk) : Disk → Prop where
  | append (n : Nat) (idle : s.written = s.stable) (more : s.written < n) :
      Step s {s with written := n}
  | syncData : Step s {s with dataEnd := s.written}
  | rename (ready : s.dataEnd = s.written) :
      Step s {s with selected := s.written}
  | syncDirectory : Step s {s with stable := s.selected}
  | reply (done : s.stable = s.written) :
      Step s {s with ack := s.written}
  | restart (renamed : Bool) : Step s (recover s renamed)

theorem step_safe {s t : Disk} (h : safe s) (op : Step s t) :
    safe t ∧ s.ack ≤ t.ack := by
  unfold safe at *
  cases op <;> simp [recover] <;> first | omega | (split <;> omega)

inductive Trace (s : Disk) : Disk → Prop where
  | refl : Trace s s
  | next {t u} : Trace s t → Step t u → Trace s u

theorem crash_prefix {s t : Disk} (h : safe s) (run : Trace s t) (renamed : Bool) :
    s.ack ≤ t.ack ∧ t.ack ≤ (recover t renamed).selected ∧
    (recover t renamed).selected ≤ t.dataEnd ∧
    ((recover t renamed).selected = t.stable ∨ (recover t renamed).selected = t.selected) := by
  have inv : safe t ∧ s.ack ≤ t.ack := by
    induction run with
    | refl => exact ⟨h, Nat.le_refl _⟩
    | next _ op ih =>
      have p := step_safe ih.1 op
      exact ⟨p.1, Nat.le_trans ih.2 p.2⟩
  unfold safe at inv
  cases renamed <;> simp [recover] <;> omega

/-- A decoder maps invalid lengths, encodings, checksums, object types and
    identity mismatches to none. Accept exactly one validated frontier. -/
def selectMarker : List (Option Nat) → Option Nat
  | [some n] => some n
  | _ => none

theorem singleton_iff (markers : List (Option Nat)) (n : Nat) :
    selectMarker markers = some n ↔ markers = [some n] := by
  match markers with
  | [] | [none] | [some _] | _ :: _ :: _ => simp [selectMarker]

/-- Without a DATA barrier, a successful directory sync can select
    an end offset beyond the recovered log. -/
theorem no_data_barrier_counterexample :
    ¬ safe ⟨1, 1, 1, 0, 1⟩ := by
  unfold safe
  decide

/-- Without the directory barrier an ACK can outlive the selected marker. -/
theorem no_directory_barrier_counterexample :
    (recover ⟨1, 0, 1, 1, 1⟩ false).selected < 1 := by decide

/-- Cost in nonnegative ticks. For a stable leader requiring its own append
    and either follower, replication overlaps local journal persistence.
    Additional serial work includes RPCs, admission, timestamping and apply. -/
structure Costs where
  leader : Nat
  followerA : Nat
  followerB : Nat
  serial : Nat

def quorumTime (c : Costs) := max c.leader (min c.followerA c.followerB)
def latency (c : Costs) := quorumTime c + c.serial

/-- Includes queueing changes, filesystem work and loss of batching in
    both observed paths. A faster follower may be hidden by the leader. -/
theorem improvement_iff (old new : Costs) :
    latency new < latency old ↔
    new.leader + new.serial < latency old ∧
    (new.followerA + new.serial < latency old ∨
     new.followerB + new.serial < latency old) := by
  unfold latency quorumTime
  omega

def delayed (c : Costs) (fileSync wait applySync : Nat) : Costs :=
  ⟨c.leader + fileSync, c.followerA + fileSync + wait,
   c.followerB + fileSync + wait, c.serial + applySync⟩

/-- Both followers would wait the full timer. For equal remaining costs,
    the two removed file syncs are on the critical path. Only the unmasked
    portion of the follower delay contributes to the saving. -/
theorem exact_saving (c : Costs) (fileSync wait applySync : Nat) :
    latency (delayed c fileSync wait applySync) = latency c + fileSync + applySync +
      (wait - (c.leader - min c.followerA c.followerB)) := by
  simp [latency, quorumTime, delayed]
  omega

/-- Closed-loop sequential requests cannot fill their own follower timer.
    The next request is issued after the previous reply. -/
theorem sequential_cannot_join (start wait reply next : Nat)
    (blocked : start + wait ≤ reply) (sequential : reply ≤ next) :
    ¬ next < start + wait := by omega

/-- At the same completed workload, let extra count additional batches
    caused by a less patient scheduler. An ordinary old batch used DATA,
    replacement file and directory sync. A new one uses DATA and directory.
    Exclude rotations, checkpoints and startup from this comparison. -/
def barriers (replacement : Bool) (batches : Nat) : Nat :=
  batches + (if replacement then batches else 0) + batches

theorem fewer_syncs_iff (baseline extra : Nat) :
    barriers false (baseline + extra) < barriers true baseline ↔
      2 * extra < baseline := by
  simp [barriers]
  omega

/-- A strict win with different queueing costs. The difference between the
    two outcomes includes a possible loss of overlap at the follower. -/
theorem payback_iff (c : Costs) (fileSync wait applySync penalty : Nat) :
    latency c + penalty < latency (delayed c fileSync wait applySync) ↔
    penalty < fileSync + applySync +
      (wait - (c.leader - min c.followerA c.followerB)) := by
  rw [exact_saving]
  omega

end Hitch.DurableWrite
