import Std

namespace Hitch.Topology

abbrev Position := Nat
abbrev StoreId := Nat
abbrev ShardId := Nat

/-- Rank a bounded physical key using base 257. Digits 1 through 256 encode
the bytes and trailing zeros distinguish a key from a strict extension. -/
def physicalPosition : Nat → List (Fin 256) → Position
  | 0, _ => 0
  | _ + 1, [] => 0
  | width + 1, byte :: rest =>
    (byte.val + 1) * 257 ^ width + physicalPosition width rest

theorem physical_position_below_capacity (width : Nat) (key : List (Fin 256)) :
    physicalPosition width key < 257 ^ width := by
  induction width generalizing key with
  | zero => exact Nat.zero_lt_succ 0
  | succ width ih =>
    cases key with
    | nil => exact Nat.pow_pos (by decide)
    | cons byte rest =>
      have digit : byte.val + 2 ≤ 257 := by
        have bound := byte.isLt
        omega
      calc
        physicalPosition (width + 1) (byte :: rest) <
            (byte.val + 1) * 257 ^ width + 257 ^ width := Nat.add_lt_add_left (ih rest) _
        _ = (byte.val + 2) * 257 ^ width := by
          change (byte.val + 1) * 257 ^ width + 257 ^ width =
            (byte.val + 1 + 1) * 257 ^ width
          simp only [Nat.add_mul, Nat.one_mul]
        _ ≤ 257 * 257 ^ width := Nat.mul_le_mul_right _ digit
        _ = 257 ^ (width + 1) := by rw [Nat.pow_succ, Nat.mul_comm]

private theorem physical_position_head_lt (width : Nat) {left right : Fin 256}
    (leftRest rightRest : List (Fin 256)) (head : left.val < right.val) :
    physicalPosition (width + 1) (left :: leftRest) <
      physicalPosition (width + 1) (right :: rightRest) := by
  calc
    physicalPosition (width + 1) (left :: leftRest) <
        (left.val + 1) * 257 ^ width + 257 ^ width :=
      Nat.add_lt_add_left (physical_position_below_capacity width leftRest) _
    _ = (left.val + 2) * 257 ^ width := by
      change (left.val + 1) * 257 ^ width + 257 ^ width =
        (left.val + 1 + 1) * 257 ^ width
      simp only [Nat.add_mul, Nat.one_mul]
    _ ≤ (right.val + 1) * 257 ^ width := Nat.mul_le_mul_right _ (by omega)
    _ ≤ physicalPosition (width + 1) (right :: rightRest) := Nat.le_add_right _ _

theorem physical_position_preserves_byte_lexicographic_order (width : Nat)
    {left right : List (Fin 256)} (leftFits : left.length ≤ width) (rightFits : right.length ≤ width) :
    physicalPosition width left < physicalPosition width right ↔
      List.Lex (fun a b : Fin 256 => a.val < b.val) left right := by
  induction width generalizing left right with
  | zero =>
    have leftEmpty : left = [] := List.length_eq_zero_iff.mp (Nat.le_zero.mp leftFits)
    have rightEmpty : right = [] := List.length_eq_zero_iff.mp (Nat.le_zero.mp rightFits)
    simp [leftEmpty, rightEmpty, physicalPosition]
  | succ width ih =>
    match left, right with
    | [], [] => simp [physicalPosition]
    | [], byte :: rest =>
      have positive : 0 < (byte.val + 1) * 257 ^ width :=
        Nat.mul_pos (Nat.zero_lt_succ _) (Nat.pow_pos (by decide))
      have extension : 0 < physicalPosition (width + 1) (byte :: rest) :=
        Nat.lt_of_lt_of_le positive (Nat.le_add_right _ _)
      simp [physicalPosition, show 0 < (byte.val + 1) * 257 ^ width + physicalPosition width rest from extension]
    | _ :: _, [] => simp [physicalPosition]
    | leftHead :: leftRest, rightHead :: rightRest =>
      rw [List.cons_lex_cons_iff]
      by_cases equal : leftHead = rightHead
      · subst rightHead
        have tails := ih (Nat.le_of_succ_le_succ leftFits) (Nat.le_of_succ_le_succ rightFits)
        simpa [physicalPosition] using tails
      · have different : leftHead.val ≠ rightHead.val := fun h => equal (Fin.ext h)
        rcases Nat.lt_or_gt_of_ne different with earlier | later
        · simp [earlier, physical_position_head_lt width leftRest rightRest earlier]
        · simp [equal, Nat.not_lt_of_ge (Nat.le_of_lt later),
            Nat.not_lt_of_ge (Nat.le_of_lt (physical_position_head_lt width rightRest leftRest later))]

structure Range where
  start : Position
  stop : Option Position
  deriving DecidableEq, Repr

def belowStop (key : Position) : Option Position → Prop
  | none => True
  | some stop => key < stop

instance (key : Position) (stop : Option Position) : Decidable (belowStop key stop) := by
  cases stop <;> unfold belowStop <;> infer_instance

def Range.owns (range : Range) (key : Position) : Prop :=
  range.start ≤ key ∧ belowStop key range.stop

instance (range : Range) (key : Position) : Decidable (range.owns key) := by
  unfold Range.owns
  infer_instance

def Range.interior (range : Range) (middle : Position) : Prop :=
  range.start < middle ∧ belowStop middle range.stop

instance (range : Range) (middle : Position) : Decidable (range.interior middle) := by
  unfold Range.interior
  infer_instance

def Range.lower (range : Range) (middle : Position) : Range := ⟨range.start, some middle⟩

def Range.upper (range : Range) (middle : Position) : Range := ⟨middle, range.stop⟩

theorem split_owns_exactly_one {range : Range} {middle key : Position}
    (valid : range.interior middle) :
    range.owns key ↔
      ((range.lower middle).owns key ∧ ¬ (range.upper middle).owns key) ∨
      ((range.upper middle).owns key ∧ ¬ (range.lower middle).owns key) := by
  have bounded : ∀ {a b : Position}, a ≤ b → belowStop b range.stop → belowStop a range.stop := by
    intro a b before inside
    cases stop : range.stop with
    | none => exact trivial
    | some upper => exact Nat.lt_of_le_of_lt before (by simpa [stop, belowStop] using inside)
  constructor
  · intro owns
    by_cases upper : middle ≤ key
    · exact .inr ⟨⟨upper, owns.2⟩, fun lower => Nat.not_lt_of_ge upper lower.2⟩
    · have lower := Nat.lt_of_not_ge upper
      exact .inl ⟨⟨owns.1, lower⟩, fun ownsUpper => upper ownsUpper.1⟩
  · intro splitOwns
    rcases splitOwns with ⟨lower, _⟩ | ⟨upper, _⟩
    · exact ⟨lower.1, bounded (Nat.le_of_lt lower.2) valid.2⟩
    · exact ⟨Nat.le_trans (Nat.le_of_lt valid.1) upper.1, upper.2⟩

def ownerCount (key : Position) : List Range → Nat
  | [] => 0
  | range :: rest => (if range.owns key then 1 else 0) + ownerCount key rest

theorem publish_split_preserves_owner_count (before after : List Range) {range : Range}
    {middle : Position} (valid : range.interior middle) (key : Position) :
    ownerCount key (before ++ range.lower middle :: range.upper middle :: after) =
      ownerCount key (before ++ range :: after) := by
  induction before with
  | nil =>
    have ownership := split_owns_exactly_one (key := key) valid
    by_cases lower : (range.lower middle).owns key
    · have upper : ¬ (range.upper middle).owns key :=
        fun overlap => Nat.not_lt_of_ge overlap.1 lower.2
      have original := ownership.mpr (.inl ⟨lower, upper⟩)
      simp [ownerCount, original, lower, upper]
    · by_cases upper : (range.upper middle).owns key
      · have original := ownership.mpr (.inr ⟨upper, lower⟩)
        simp [ownerCount, original, lower, upper]
      · have original : ¬ range.owns key := fun owned =>
          (ownership.mp owned).elim (fun h => lower h.1) (fun h => upper h.1)
        simp [ownerCount, original, lower, upper]
  | cons range before ih => simp [ownerCount, ih]

theorem split_boundary_goes_to_child {range : Range} {middle : Position}
    (valid : range.interior middle) :
    (range.upper middle).owns middle ∧ ¬ (range.lower middle).owns middle := by
  exact ⟨⟨Nat.le_refl _, valid.2⟩, fun lower => Nat.lt_irrefl _ lower.2⟩

def initialRanges (start : Position) : List Position → List Range
  | [] => [⟨start, none⟩]
  | boundary :: rest => ⟨start, some boundary⟩ :: initialRanges boundary rest

def orderedBoundaries (start : Position) : List Position → Prop
  | [] => True
  | boundary :: rest => start < boundary ∧ orderedBoundaries boundary rest

theorem initial_catalog_partition (start : Position) (boundaries : List Position)
    (ordered : orderedBoundaries start boundaries) (key : Position) :
    ownerCount key (initialRanges start boundaries) = (if start ≤ key then 1 else 0) := by
  induction boundaries generalizing start with
  | nil => simp [initialRanges, ownerCount, Range.owns, belowStop]
  | cons boundary rest ih =>
    have first : start < boundary := ordered.1
    have later : orderedBoundaries boundary rest := ordered.2
    have interior : (Range.mk start none).interior boundary := ⟨first, trivial⟩
    have refines := publish_split_preserves_owner_count [] [] interior key
    simp [ownerCount, Range.lower, Range.upper, Range.owns, belowStop] at refines
    simp [initialRanges, ownerCount, ih boundary later, Range.owns, belowStop, refines]

inductive Voter where
  | first | second | third
  deriving DecidableEq, Repr

structure Reports where
  first : Bool := false
  second : Bool := false
  third : Bool := false
  deriving DecidableEq, Repr

def Reports.contains (reports : Reports) : Voter → Bool
  | .first => reports.first
  | .second => reports.second
  | .third => reports.third

def Reports.add (reports : Reports) : Voter → Reports
  | .first => { reports with first := true }
  | .second => { reports with second := true }
  | .third => { reports with third := true }

def Reports.quorum (reports : Reports) : Bool :=
  (reports.first && reports.second) || (reports.first && reports.third) ||
    (reports.second && reports.third)

def Reports.complete (reports : Reports) : Bool :=
  reports.first && reports.second && reports.third

def Reports.empty : Reports := {}

def Reports.remove (reports : Reports) : Voter → Reports
  | .first => { reports with first := false }
  | .second => { reports with second := false }
  | .third => { reports with third := false }

def Reports.full : Reports := ⟨true, true, true⟩

theorem duplicate_report_is_idempotent (reports : Reports) (voter : Voter) :
    (reports.add voter).add voter = reports.add voter := by
  cases voter <;> rfl

theorem single_voter_failure_preserves_quorum (lost : Voter) :
    (Reports.full.remove lost).quorum = true := by
  cases lost <;> decide

theorem three_voter_majorities_intersect (left right : Reports)
    (leftQ : left.quorum = true) (rightQ : right.quorum = true) :
    ∃ voter, left.contains voter = true ∧ right.contains voter = true := by
  rcases left with ⟨a, b, c⟩
  rcases right with ⟨d, e, f⟩
  cases a <;> cases b <;> cases c <;> cases d <;> cases e <;> cases f <;>
    simp [Reports.quorum] at leftQ rightQ <;>
    first
    | exact ⟨.first, rfl, rfl⟩
    | exact ⟨.second, rfl, rfl⟩
    | exact ⟨.third, rfl, rfl⟩

theorem acknowledged_quorum_has_a_surviving_copy (persisted : Reports) (lost : Voter)
    (durableCommit : persisted.quorum = true) :
    ∃ voter, persisted.contains voter = true ∧ voter ≠ lost := by
  have surviving := single_voter_failure_preserves_quorum lost
  obtain ⟨voter, durable, alive⟩ := three_voter_majorities_intersect persisted _ durableCommit surviving
  refine ⟨voter, durable, ?_⟩
  rintro rfl
  cases voter <;> contradiction

structure BootstrapLayout where
  freshInput : Nat
  seedOrigins : List (StoreId × String)
  boundaries : List Position
  restoreManifest : Option Nat
  deriving DecidableEq, Repr

structure StartupMarker where
  store : StoreId
  layout : BootstrapLayout
  deriving DecidableEq, Repr

def canReopen (marker : StartupMarker) (configured : StartupMarker) : Bool :=
  decide (marker = configured)

def canVote (cluster peer : BootstrapLayout) (configured authenticated : StoreId) : Bool :=
  decide (cluster = peer ∧ configured = authenticated)

theorem boot_mismatch_cannot_reopen_or_vote (stored offered : BootstrapLayout)
    (config auth : StoreId) (h : stored ≠ offered) :
    canReopen ⟨auth, stored⟩ ⟨config, offered⟩ = false ∧
    canVote stored offered config auth = false := by
  simp [canReopen, canVote, h]

structure Target where
  incarnation : BootstrapLayout
  shard : ShardId
  rangeEpoch : Nat
  membershipVersion : Nat
  deriving DecidableEq, Repr

structure Route where
  target : Target
  range : Range
  deriving DecidableEq, Repr

def canServe (applied : Route) (offered : Target) (key : Position) : Bool :=
  decide (applied.target = offered ∧ applied.range.owns key)

theorem stale_or_outside_route_rejects {applied : Route} {offered : Target} {key : Position}
    (invalid : applied.target ≠ offered ∨ ¬ applied.range.owns key) :
    canServe applied offered key = false := by
  rcases invalid with invalid | invalid <;> simp [canServe, invalid]

def canAcknowledgeOnePhase (reachable : Reports) (durablyApplied : Bool) : Bool :=
  reachable.quorum && durablyApplied

def canAcknowledgeTwoPhase (reachable : Reports) (prewrittenParticipants : List Bool)
    (durablePrimary : Bool) : Bool :=
  reachable.quorum && prewrittenParticipants.all id && durablePrimary

def canReadCurrent (reachable : Reports) (readBarrier : Bool) : Bool :=
  reachable.quorum && readBarrier

theorem minority_cannot_acknowledge_or_serve_fresh_read (reachable : Reports)
    (applied barrier primary : Bool) (participants : List Bool)
    (minority : reachable.quorum = false) :
    canAcknowledgeOnePhase reachable applied = false ∧
    canAcknowledgeTwoPhase reachable participants primary = false ∧
    canReadCurrent reachable barrier = false := by
  simp [canAcknowledgeOnePhase, canAcknowledgeTwoPhase, canReadCurrent, minority]

theorem two_phase_ack_requires_every_durable_prepare_and_primary_commit
    (reachable : Reports) (prewritten : List Bool) (primary : Bool)
    (ack : canAcknowledgeTwoPhase reachable prewritten primary = true) :
    primary = true ∧ ∀ participant ∈ prewritten, participant = true := by
  simp only [canAcknowledgeTwoPhase, Bool.and_eq_true, List.all_eq_true, id_eq] at ack
  exact ⟨ack.2, ack.1.2⟩

inductive RecordKind where
  | version | tombstone | intent | primaryDecision | readFence
  deriving DecidableEq, Repr

structure Record where
  key : Position
  kind : RecordKind
  revision : Nat
  payload : List UInt8
  deriving DecidableEq, Repr

abbrev Snapshot := List Record

def selectRange (range : Range) (checkpoint : Snapshot) : Snapshot :=
  checkpoint.filter fun record => decide (range.owns record.key)

theorem split_preserves_record_and_revision (checkpoint : Snapshot) {range : Range}
    {middle : Position} (valid : range.interior middle) (record : Record) :
    record ∈ selectRange range checkpoint ↔
      (record ∈ selectRange (range.lower middle) checkpoint ∧
        record ∉ selectRange (range.upper middle) checkpoint) ∨
      (record ∈ selectRange (range.upper middle) checkpoint ∧
        record ∉ selectRange (range.lower middle) checkpoint) := by
  have ownership := split_owns_exactly_one (key := record.key) valid
  simp only [selectRange, List.mem_filter, decide_eq_true_eq]
  grind only

structure FenceEvidence where
  currentTarget : Bool
  exactAppliedIndex : Bool
  matchingAssignment : Bool
  seedFits : Bool
  allVotersHaveHeadroom : Bool
  freshPolicyAndSamples : Bool
  noConflict : Bool
  quorumAndApplyLagHealthy : Bool
  deriving DecidableEq, Repr

def FenceEvidence.matches (evidence : FenceEvidence) : Bool :=
  evidence.currentTarget && evidence.exactAppliedIndex && evidence.matchingAssignment

def FenceEvidence.permits (evidence : FenceEvidence) : Bool :=
  evidence.matches && evidence.seedFits && evidence.allVotersHaveHeadroom &&
    evidence.freshPolicyAndSamples && evidence.noConflict && evidence.quorumAndApplyLagHealthy

inductive SplitFailure where
  | oversized | expired
  deriving DecidableEq, Repr

inductive SplitState where
  | proposed
  | rejected (failure : SplitFailure)
  | fenced (seed : Snapshot) (reports : Reports)
  | published (seed : Option Snapshot) (reports : Reports)
  deriving DecidableEq, Repr

inductive SplitEvent where
  | fence (evidence : FenceEvidence)
  | expire
  | report (voter : Voter) (assignmentMatches seedDurable readBarrier : Bool)
  deriving DecidableEq, Repr

def bootstrapReport (reports : Reports) (voter : Voter)
    (assignmentMatches seedDurable readBarrier : Bool) : Reports :=
  if assignmentMatches && seedDurable && readBarrier then reports.add voter else reports

def splitStep (initialSeed : Snapshot) (state : SplitState) (event : SplitEvent) : SplitState :=
  match state, event with
  | .proposed, .fence evidence =>
    if evidence.permits then
      .fenced initialSeed Reports.empty
    else if evidence.matches && !evidence.seedFits then
      .rejected .oversized
    else
      state
  | .proposed, .expire => .rejected .expired
  | .fenced seed reports, .report voter assigned durable barrier =>
    let next := bootstrapReport reports voter assigned durable barrier
    if next.quorum then
      .published (if next.complete then none else some seed) next
    else
      .fenced seed next
  | .published seed reports, .report voter assigned durable barrier =>
    let next := bootstrapReport reports voter assigned durable barrier
    .published (if next.complete then none else seed) next
  | _, _ => state

def SplitState.safe (initialSeed : Snapshot) : SplitState → Prop
  | .proposed | .rejected _ => True
  | .fenced seed reports => seed = initialSeed ∧ reports.quorum = false
  | .published seed reports =>
    reports.quorum = true ∧ seed = (if reports.complete then none else some initialSeed)

theorem bootstrap_report_preserves_quorum (reports : Reports) (voter : Voter)
    (assigned durable barrier : Bool) (existing : reports.quorum = true) :
    (bootstrapReport reports voter assigned durable barrier).quorum = true := by
  unfold bootstrapReport
  split
  · rcases reports with ⟨a, b, c⟩
    cases voter <;> cases a <;> cases b <;> cases c <;>
      simp_all [Reports.quorum, Reports.add]
  · exact existing

theorem complete_report_stays_complete (reports : Reports) (voter : Voter)
    (assigned durable barrier : Bool) (existing : reports.complete = true) :
    (bootstrapReport reports voter assigned durable barrier).complete = true := by
  unfold bootstrapReport
  split
  · rcases reports with ⟨a, b, c⟩
    cases voter <;> cases a <;> cases b <;> cases c <;>
      simp_all [Reports.complete, Reports.add]
  · exact existing

theorem split_step_preserves_safety {initialSeed : Snapshot} {state : SplitState}
    (prior : state.safe initialSeed) (event : SplitEvent) :
    (splitStep initialSeed state event).safe initialSeed := by
  cases state with
  | proposed =>
    cases event with
    | fence evidence =>
      simp only [splitStep]
      split
      · exact ⟨rfl, rfl⟩
      · split <;> trivial
    | expire => trivial
    | report => trivial
  | rejected => cases event <;> exact prior
  | fenced seed reports =>
    cases event with
    | fence | expire => exact prior
    | report voter assigned durable barrier =>
      simp only [splitStep]
      split <;> rename_i decision
      · exact ⟨decision, by rw [prior.1]⟩
      · exact ⟨prior.1, by simpa using decision⟩
  | published seed reports =>
    cases event with
    | fence | expire => exact prior
    | report voter assigned durable barrier =>
      refine ⟨bootstrap_report_preserves_quorum reports voter assigned durable barrier prior.1, ?_⟩
      change (if (bootstrapReport reports voter assigned durable barrier).complete then none else seed) =
        (if (bootstrapReport reports voter assigned durable barrier).complete then none else some initialSeed)
      split <;> rename_i complete
      · rfl
      · rw [prior.2]
        split <;> rename_i oldComplete
        · exact False.elim (complete (complete_report_stays_complete reports voter assigned durable barrier oldComplete))
        · rfl

def runSplit (initialSeed : Snapshot) (events : List SplitEvent)
    (state : SplitState := .proposed) : SplitState :=
  events.foldl (splitStep initialSeed) state

theorem split_history_safe_from (initialSeed : Snapshot) (events : List SplitEvent)
    (state : SplitState) (prior : state.safe initialSeed) :
    (runSplit initialSeed events state).safe initialSeed := by
  induction events generalizing state with
  | nil => exact prior
  | cons event events ih =>
    exact ih (splitStep initialSeed state event) (split_step_preserves_safety prior event)

theorem split_never_publishes_without_quorum_and_retains_seed_for_missing_voter
    (initialSeed : Snapshot) (events : List SplitEvent) {seed : Option Snapshot} {reports : Reports}
    (published : runSplit initialSeed events = .published seed reports) :
    reports.quorum = true ∧ (reports.complete = false → seed = some initialSeed) := by
  have safe := split_history_safe_from initialSeed events .proposed trivial
  rw [published] at safe
  exact ⟨safe.1, fun missing => by simpa [missing] using safe.2⟩

theorem stale_fence_proof_leaves_ownership_unchanged (initialSeed : Snapshot)
    (evidence : FenceEvidence) (stale : evidence.matches = false) :
    splitStep initialSeed .proposed (.fence evidence) = .proposed := by
  simp [splitStep, FenceEvidence.permits, stale]

theorem expiry_after_fence_does_not_rollback (snapshot frozen : Snapshot) (reports : Reports) :
    splitStep snapshot (.fenced frozen reports) .expire = .fenced frozen reports := rfl

def SplitEvent.validFence : SplitEvent → Bool
  | .fence evidence => evidence.permits
  | _ => false

def SplitState.ownershipChanged : SplitState → Bool
  | .fenced _ _ | .published _ _ => true
  | _ => false

theorem split_step_without_fence_keeps_original_ownership (initialSeed : Snapshot)
    (state : SplitState) (event : SplitEvent)
    (stable : state.ownershipChanged = false) (noFence : event.validFence = false) :
    (splitStep initialSeed state event).ownershipChanged = false := by
  cases state <;> cases event <;>
    simp_all [splitStep, SplitEvent.validFence, SplitState.ownershipChanged]
  rename_i evidence
  by_cases oversized : evidence.matches = true ∧ evidence.seedFits = false <;>
    simp [oversized]

theorem no_ownership_change_without_a_valid_fence (initialSeed : Snapshot) (events : List SplitEvent)
    (state : SplitState) (stable : state.ownershipChanged = false)
    (noFence : ∀ event ∈ events, event.validFence = false) :
    (runSplit initialSeed events state).ownershipChanged = false := by
  induction events generalizing state with
  | nil => exact stable
  | cons event events ih =>
    exact ih _ (split_step_without_fence_keeps_original_ownership initialSeed state event
      stable (noFence event (List.mem_cons_self ..))) (fun rest member =>
        noFence rest (List.mem_cons_of_mem _ member))

theorem published_history_contains_valid_fence (initialSeed : Snapshot) (events : List SplitEvent)
    {seed : Option Snapshot} {reports : Reports}
    (published : runSplit initialSeed events = .published seed reports) :
    ∃ event ∈ events, event.validFence = true := by
  by_cases found : ∃ event ∈ events, event.validFence = true
  · exact found
  · have unchanged := no_ownership_change_without_a_valid_fence initialSeed events .proposed rfl fun e he =>
      Bool.eq_false_iff.mpr fun accepted => found ⟨e, he, accepted⟩
    simp [published, SplitState.ownershipChanged] at unchanged

theorem published_split_survives_late_expiry_or_report (initialSeed : Snapshot)
    (seed : Option Snapshot) (reports : Reports) (event : SplitEvent) :
    ∃ nextSeed nextReports,
      splitStep initialSeed (.published seed reports) event = .published nextSeed nextReports := by
  cases event <;> exact ⟨_, _, rfl⟩

def publishedRanges (range : Range) (middle : Position) : SplitState → List Range
  | .published _ _ => [range.lower middle, range.upper middle]
  | _ => [range]

theorem split_catalog_publication_preserves_partition (before after : List Range)
    (range : Range) (middle : Position) (state : SplitState) (valid : range.interior middle)
    (partition : ∀ key, ownerCount key (before ++ range :: after) = 1) :
    ∀ key, ownerCount key (before ++ publishedRanges range middle state ++ after) = 1 := by
  intro key
  cases state <;> simp [publishedRanges] <;> try exact partition key
  rw [publish_split_preserves_owner_count before after valid]
  exact partition key

def parentServes (range : Range) (middle : Position) (key : Position) : SplitState → Prop
  | .fenced _ _ | .published _ _ => (range.lower middle).owns key
  | _ => range.owns key

def childServes (range : Range) (middle : Position) (key : Position) : SplitState → Prop
  | .published _ _ => (range.upper middle).owns key
  | _ => False

theorem split_no_simultaneous_service (range : Range) (middle key : Position)
    (state : SplitState) :
    ¬ (parentServes range middle key state ∧ childServes range middle key state) := by
  cases state <;> simp only [parentServes, childServes]
  all_goals
    intro ⟨lower, upper⟩
    first | exact upper | exact Nat.not_lt_of_ge upper.1 lower.2

def recoverSeed (state : SplitState) (voter : Voter) (parentReachable : Reports) : Option Snapshot :=
  match state with
  | .fenced seed reports =>
    if !reports.contains voter && parentReachable.quorum then some seed else none
  | .published seed reports =>
    if !reports.contains voter && parentReachable.quorum then seed else none
  | _ => none

theorem missed_child_voter_recovers_without_child_leader (checkpoint : Snapshot)
    (evidence : FenceEvidence) (ready : evidence.permits = true) :
    let events := [SplitEvent.fence evidence, .report .first true true true,
      .report .second true true true]
    let parentReachable : Reports := ⟨false, true, true⟩
    recoverSeed (runSplit checkpoint events) .third parentReachable = some checkpoint ∧
      ¬ (Reports.mk false true false).quorum = true ∧
      (Reports.mk false true true).quorum = true := by
  simp [runSplit, splitStep, ready, Reports.empty, Reports.add, Reports.quorum,
    bootstrapReport, Reports.complete, recoverSeed, Reports.contains]

inductive TrafficOrigin where
  | client | retry | raftPeer | replay
  deriving DecidableEq, Repr

inductive TrafficOperation where
  | read | write | scan
  deriving DecidableEq, Repr

structure TrafficSample where
  origin : TrafficOrigin
  operation : TrafficOperation
  position : Position
  bytes : Nat
  examined : Nat
  deriving DecidableEq, Repr

def sampleFromLeader (leader servingHere : Bool) (capacity : Nat)
    (samples : List TrafficSample) : List TrafficSample :=
  if leader && servingHere then
    (samples.filter fun sample => decide (sample.origin = .client ∨ sample.origin = .retry)).take capacity
  else
    []

def newDemand (samples : List TrafficSample) : List TrafficSample :=
  samples.filter fun sample => decide (sample.origin = .client)

def retryWork (samples : List TrafficSample) : List TrafficSample :=
  samples.filter fun sample => decide (sample.origin = .retry)

def operationWork (operation : TrafficOperation) (range : Range) (samples : List TrafficSample) :
    Nat × Nat × Nat :=
  let matching := samples.filter fun sample =>
    decide (sample.operation = operation ∧ range.owns sample.position)
  (matching.length, (matching.map (·.bytes)).sum, (matching.map (·.examined)).sum)

theorem sampling_is_bounded_and_excludes_peer_work (leader servingHere : Bool) (capacity : Nat)
    (samples : List TrafficSample) :
    (sampleFromLeader leader servingHere capacity samples).length ≤ capacity ∧
    ∀ sample ∈ sampleFromLeader leader servingHere capacity samples,
      sample.origin = .client ∨ sample.origin = .retry := by
  unfold sampleFromLeader
  split
  · constructor
    · simp only [List.length_take]
      exact Nat.min_le_left _ _
    · intro sample member
      have kept := List.mem_of_mem_take member
      simpa only [List.mem_filter, decide_eq_true_eq] using
        (List.mem_filter.mp kept).2
  · simp

theorem retry_is_never_new_demand (samples : List TrafficSample) (sample : TrafficSample)
    (retry : sample ∈ retryWork samples) : sample ∉ newDemand samples := by
  have retried : sample.origin = .retry := by simpa using (List.mem_filter.mp retry).2
  simp [newDemand, retried]

structure LoadPolicy where
  trigger : Nat
  clearing : Nat
  minSideWork : Nat
  deriving DecidableEq, Repr

structure Window where
  totalWork : Nat
  lowerWork : Nat
  upperWork : Nat
  lowerBytes : Nat
  upperBytes : Nat
  crossBoundary : Nat
  sharedBottleneck : Bool
  spanWholeRange : Bool
  hotKey : Bool
  deriving DecidableEq, Repr

def sustainedWork (policy : LoadPolicy) (windows : List Window) (alreadyTriggered : Bool) :
    Bool :=
  decide (policy.clearing < policy.trigger ∧ 2 ≤ windows.length) &&
    windows.all fun window =>
      decide ((if alreadyTriggered then policy.clearing else policy.trigger) ≤ window.totalWork ∧
        policy.minSideWork ≤ window.lowerWork ∧ policy.minSideWork ≤ window.upperWork ∧
        !window.sharedBottleneck ∧ !window.spanWholeRange ∧ !window.hotKey)

def recommended (policy : LoadPolicy) (range : Range) (boundary : Position) (windows : List Window)
    (alreadyTriggered : Bool) (placementBenefit transientCost : Nat) : Bool :=
  decide (range.interior boundary ∧ transientCost < placementBenefit) &&
    sustainedWork policy windows alreadyTriggered

theorem recommendation_requires_separable_sustained_work (policy : LoadPolicy) (range : Range)
    (boundary : Position) (windows : List Window) (alreadyTriggered : Bool)
    (benefit cost : Nat)
    (yes : recommended policy range boundary windows alreadyTriggered benefit cost = true) :
    range.interior boundary ∧ cost < benefit ∧ policy.clearing < policy.trigger ∧
      2 ≤ windows.length ∧ ∀ window ∈ windows,
        policy.minSideWork ≤ window.lowerWork ∧ policy.minSideWork ≤ window.upperWork := by
  simp only [recommended, sustainedWork, Bool.and_eq_true, decide_eq_true_eq,
    List.all_eq_true] at yes
  exact ⟨yes.1.1, yes.1.2, yes.2.1.1, yes.2.1.2, fun window member =>
    ⟨(yes.2.2 window member).2.1, (yes.2.2 window member).2.2.1⟩⟩

inductive AutomaticMode where
  | off | recommend | execute
  deriving DecidableEq, Repr

structure OperationId where
  incarnation : BootstrapLayout
  bytes : Fin (2 ^ 128)
  deriving DecidableEq, Repr

structure MoveBinding where
  id : OperationId
  source : StoreId
  destination : StoreId
  deriving DecidableEq, Repr

structure SplitIntent where
  target : Target
  boundary : Position
  move : Option MoveBinding
  deriving DecidableEq, Repr

inductive Decision where
  | pending | succeeded | rejected (failure : SplitFailure)
  deriving DecidableEq, Repr

structure JournalRow where
  intent : SplitIntent
  decision : Decision
  diagnostic : Nat := 0
  deriving DecidableEq, Repr

structure Limits where
  clusterActive : Nat
  perStoreActive : Nat
  shards : Nat
  retainedRows : Nat
  checkpointBytes : Nat
  deriving DecidableEq, Repr

structure Catalog where
  incarnation : BootstrapLayout
  enabled : Bool := false
  journal : OperationId → Option JournalRow := fun _ => none
  retainedRows : Nat := 0
  checkpointBytes : Nat := 0
  cooldownUntil : ShardId → Nat := fun _ => 0

structure Admission where
  mode : AutomaticMode
  id : OperationId
  intent : SplitIntent
  currentTarget : Target
  currentRange : Range
  now : Nat
  limits : Limits
  recommended : Bool
  evidence : FenceEvidence
  -- Includes admitted automatic and manual work and outstanding bootstrap assignments.
  activeCluster : Nat
  activeByStore : List Nat
  servingAndReservedShards : Nat
  -- Includes the retained immutable result and the reserved diagnostic and relocation data.
  encodedBytes : Nat

def admissionChecks (catalog : Catalog) (request : Admission) : Bool :=
  catalog.enabled && request.recommended && request.evidence.permits &&
    decide (request.mode = .execute ∧ request.id.incarnation = catalog.incarnation ∧
      request.intent.target = request.currentTarget ∧
      request.currentTarget.incarnation = catalog.incarnation ∧
      request.currentRange.interior request.intent.boundary ∧
      catalog.cooldownUntil request.intent.target.shard ≤ request.now ∧
      request.activeCluster < request.limits.clusterActive ∧
      request.servingAndReservedShards < request.limits.shards ∧
      catalog.retainedRows + 1 ≤ request.limits.retainedRows ∧
      catalog.checkpointBytes + request.encodedBytes ≤ request.limits.checkpointBytes) &&
    request.activeByStore.all fun count => decide (count < request.limits.perStoreActive)

inductive AdmissionReply where
  | accepted | replay (decision : Decision) | conflict | deferred
  deriving DecidableEq, Repr

def recordRow (catalog : Catalog) (id : OperationId) (row : JournalRow) : Catalog :=
  { catalog with journal := fun query => if query = id then some row else catalog.journal query }

def admit (catalog : Catalog) (request : Admission) : Catalog × AdmissionReply :=
  if request.id.incarnation ≠ catalog.incarnation then
    (catalog, .deferred)
  else match catalog.journal request.id with
    | some row =>
      if row.intent = request.intent then (catalog, .replay row.decision) else (catalog, .conflict)
    | none =>
      if admissionChecks catalog request then
        ({ recordRow catalog request.id ⟨request.intent, .pending, 0⟩ with
          retainedRows := catalog.retainedRows + 1
          checkpointBytes := catalog.checkpointBytes + request.encodedBytes }, .accepted)
      else
        (catalog, .deferred)

def emergencyStop (catalog : Catalog) : Catalog :=
  { catalog with enabled := false }

def setCooldown (catalog : Catalog) (parent child : ShardId) (deadline : Nat) : Catalog :=
  { catalog with cooldownUntil := fun shard =>
      if shard = parent ∨ shard = child then max deadline (catalog.cooldownUntil shard)
      else catalog.cooldownUntil shard }

theorem cooldown_covers_both_resulting_ranges (catalog : Catalog) (parent child : ShardId)
    (deadline : Nat) :
    deadline ≤ (setCooldown catalog parent child deadline).cooldownUntil parent ∧
    deadline ≤ (setCooldown catalog parent child deadline).cooldownUntil child := by
  simpa [setCooldown] using
    And.intro (Nat.le_max_left deadline (catalog.cooldownUntil parent))
      (Nat.le_max_left deadline (catalog.cooldownUntil child))

def recordTerminal (catalog : Catalog) (id : OperationId) (decision : Decision) : Catalog :=
  match catalog.journal id with
  | some row =>
    if row.decision = .pending then recordRow catalog id { row with decision } else catalog
  | none => catalog

def updateDiagnostic (catalog : Catalog) (id : OperationId) (diagnostic : Nat) : Catalog :=
  match catalog.journal id with
  | some row => recordRow catalog id { row with diagnostic }
  | none => catalog

theorem accepted_new_operation_is_atomically_recorded_and_charged (catalog : Catalog)
    (request : Admission) (incarnation : request.id.incarnation = catalog.incarnation)
    (new : catalog.journal request.id = none) (ready : admissionChecks catalog request = true) :
    let next := (admit catalog request).1
    (admit catalog request).2 = .accepted ∧
      next.journal request.id = some ⟨request.intent, .pending, 0⟩ ∧
      next.retainedRows = catalog.retainedRows + 1 ∧
      next.checkpointBytes = catalog.checkpointBytes + request.encodedBytes ∧
      next.retainedRows ≤ request.limits.retainedRows ∧
      next.checkpointBytes ≤ request.limits.checkpointBytes := by
  have limits := ready
  simp only [admissionChecks, Bool.and_eq_true, decide_eq_true_eq] at limits
  have ⟨_, _, _, _, _, _, _, _, rowLimit, byteLimit⟩ := limits.1.2
  simp [admit, incarnation, new, ready, recordRow, rowLimit, byteLimit]

theorem recommend_mode_never_creates_topology (catalog : Catalog) (request : Admission)
    (freshId : catalog.journal request.id = none) (mode : request.mode = .recommend) :
    admit catalog request = (catalog, .deferred) := by
  by_cases matching : request.id.incarnation = catalog.incarnation <;>
    simp [admit, matching, freshId, admissionChecks, mode]

theorem stop_blocks_new_admission (catalog : Catalog) (request : Admission)
    (freshId : catalog.journal request.id = none) :
    admit (emergencyStop catalog) request = (emergencyStop catalog, .deferred) := by
  by_cases matching : request.id.incarnation = catalog.incarnation <;>
    simp [admit, emergencyStop, matching, freshId, admissionChecks]

theorem replay_survives_stop_and_diagnostic_changes (catalog : Catalog) (request : Admission)
    (row : JournalRow) (found : catalog.journal request.id = some row)
    (matchingIncarnation : request.id.incarnation = catalog.incarnation)
    (sameIntent : row.intent = request.intent) (diagnostic : Nat) :
    admit (emergencyStop (updateDiagnostic catalog request.id diagnostic)) request =
      (emergencyStop (updateDiagnostic catalog request.id diagnostic), .replay row.decision) := by
  simp [admit, updateDiagnostic, emergencyStop, found, recordRow, matchingIncarnation, sameIntent]

theorem id_reuse_with_changed_intent_conflicts (catalog : Catalog) (request : Admission)
    (row : JournalRow) (found : catalog.journal request.id = some row)
    (matchingIncarnation : request.id.incarnation = catalog.incarnation)
    (different : row.intent ≠ request.intent) :
    admit catalog request = (catalog, .conflict) := by
  simp [admit, found, matchingIncarnation, different]

theorem terminal_decision_is_stable (catalog : Catalog) (id : OperationId) (row : JournalRow)
    (found : catalog.journal id = some row) (terminal : row.decision ≠ .pending)
    (attempt : Decision) :
    recordTerminal catalog id attempt = catalog := by
  simp [recordTerminal, found, terminal]

theorem terminal_failure_keeps_journal_budget_charged (catalog : Catalog) (id : OperationId)
    (reason : SplitFailure) :
    (recordTerminal catalog id (.rejected reason)).retainedRows = catalog.retainedRows ∧
    (recordTerminal catalog id (.rejected reason)).checkpointBytes = catalog.checkpointBytes := by
  unfold recordTerminal
  split
  · split <;> exact ⟨rfl, rfl⟩
  · exact ⟨rfl, rfl⟩

def mayAdmitAutomaticMove (catalog : Catalog) (row : JournalRow) (state : SplitState)
    (planned : MoveBinding) (exactRoutes destinationEligible noConflict fits : Bool) : Bool :=
  match state with
  | .published _ reports =>
    catalog.enabled && reports.complete && exactRoutes && destinationEligible && noConflict && fits &&
      decide (row.decision = .succeeded ∧ row.intent.move = some planned)
  | _ => false

theorem automatic_move_requires_completed_bootstrap_and_recorded_destination
    (catalog : Catalog) (row : JournalRow) (state : SplitState)
    (planned : MoveBinding) (exactRoutes eligible noConflict fits : Bool)
    (admitted : mayAdmitAutomaticMove catalog row state planned exactRoutes eligible noConflict fits = true) :
    catalog.enabled = true ∧ row.intent.move = some planned ∧
      ∃ seed reports, state = .published seed reports ∧ reports.complete = true := by
  cases state <;> simp [mayAdmitAutomaticMove] at admitted
  rename_i seed reports
  exact ⟨admitted.1.1.1.1.1.1, admitted.2.2, seed, reports, rfl, admitted.1.1.1.1.1.2⟩

inductive MovePhase where
  | proposed | learner | promoted | retired
  deriving DecidableEq, Repr

inductive MoveEvent where
  | addLearner (registered outsideGroup freshId : Bool)
  | promote (appliedThroughCommittedIndex : Bool)
  | retire (currentEligibleLeader incomingNoopCommittedAndApplied : Bool)
  deriving DecidableEq, Repr

def moveStep (phase : MovePhase) (event : MoveEvent) : MovePhase :=
  match phase, event with
  | .proposed, .addLearner registered outside fresh =>
    if registered && outside && fresh then .learner else phase
  | .learner, .promote caughtUp => if caughtUp then .promoted else phase
  | .promoted, .retire eligibleLeader proof =>
    if eligibleLeader && proof then .retired else phase
  | _, _ => phase

theorem move_cannot_retire_before_caught_up_promotion_or_current_transfer
    (phase : MovePhase) (eligibleLeader proof : Bool)
    (retired : moveStep phase (.retire eligibleLeader proof) = .retired)
    (freshRetirement : phase ≠ .retired) :
    phase = .promoted ∧ eligibleLeader = true ∧ proof = true := by
  cases phase <;> simp_all [moveStep]

def movePlacement (original : Voter → StoreId) (outgoing : Voter) (destination : StoreId) :
    Voter → StoreId :=
  fun voter => if voter = outgoing then destination else original voter

theorem move_preserves_distinct_store_placement (original : Voter → StoreId)
    (outgoing : Voter) (destination : StoreId)
    (distinct : ∀ a b, original a = original b → a = b)
    (fresh : ∀ voter, original voter ≠ destination) :
    ∀ a b, movePlacement original outgoing destination a =
      movePlacement original outgoing destination b → a = b := by
  intro a b equal
  by_cases aMoved : a = outgoing <;> by_cases bMoved : b = outgoing
  · exact aMoved.trans bMoved.symm
  · exact False.elim (fresh b (by simpa [movePlacement, aMoved, bMoved] using equal.symm))
  · exact False.elim (fresh a (by simpa [movePlacement, aMoved, bMoved] using equal))
  · exact distinct a b (by simpa [movePlacement, aMoved, bMoved] using equal)

def mayReceiveReplacement (phase : MovePhase) (incoming : Bool) : Bool :=
  match phase with
  | .proposed => !incoming
  | .learner | .promoted => true
  | .retired => incoming

theorem retired_replica_cannot_receive_peer_traffic :
    mayReceiveReplacement .retired false = false := rfl

end Hitch.Topology
