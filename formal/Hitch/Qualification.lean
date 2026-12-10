import Std

namespace Hitch.Qualification

/-! The release gates consume evidence from the exact workload and artifacts under test.
They cannot certify a runtime property in the absence of a measurement. -/

inductive Operation
  | get | batchGet | scan | onePhase | twoPhase | catalog | replication | split | move | sort
  deriving DecidableEq

inductive Outcome
  | success | conditionFailed | conflict | unavailable | unknown | other
  deriving DecidableEq

inductive Role
  | direct | gateway | catalog | leader | follower
  deriving DecidableEq

abbrev MetricLabels := Operation × Outcome × Role

def operations : List Operation :=
  [.get, .batchGet, .scan, .onePhase, .twoPhase, .catalog, .replication, .split, .move, .sort]

def outcomes : List Outcome :=
  [.success, .conditionFailed, .conflict, .unavailable, .unknown, .other]

def roles : List Role := [.direct, .gateway, .catalog, .leader, .follower]

def allowedLabels : List MetricLabels :=
  operations.flatMap fun operation =>
    outcomes.flatMap fun outcome =>
      roles.map fun role => (operation, outcome, role)

set_option maxRecDepth 2048 in
theorem labelCardinality : allowedLabels.length = 300 := by
  decide

theorem everyLabelIsBounded (labels : MetricLabels) : labels ∈ allowedLabels := by
  obtain ⟨operation, outcome, role⟩ := labels
  have operationIn : operation ∈ operations := by cases operation <;> decide
  have outcomeIn : outcome ∈ outcomes := by cases outcome <;> decide
  have roleIn : role ∈ roles := by cases role <;> decide
  simp only [allowedLabels, List.mem_flatMap, List.mem_map]
  exact ⟨operation, operationIn, outcome, outcomeIn, role, roleIn, rfl⟩

structure Timing where
  samples : Nat
  throughput : Nat
  p50 : Nat
  p95 : Nat
  p99 : Nat

def Timing.valid (timing : Timing) : Bool :=
  0 < timing.samples && timing.p50 ≤ timing.p95 && timing.p95 ≤ timing.p99

structure Version where
  major : Nat
  minor : Nat
  patch : Nat
  deriving DecidableEq

structure Artifacts where
  commit : String
  storeDigest : String
  gatewayDigest : String
  pbVersion : Version
  sdkVersion : Version
  deriving DecidableEq

inductive Workload
  | readHeavy | writeHeavy | mixed | reservation | flashlight
  deriving DecidableEq

structure Fixture where
  workload : Workload
  placement : List Nat
  stores : Nat
  gateways : Nat
  distribution : String
  offeredRate : Nat
  parameters : String
  deriving DecidableEq

/-- The workload independently enumerates attempts and expected write effects.
    An empty effect list is valid for a planned no-op or check-only attempt. -/
structure ExpectedAttempt where
  attempt : Nat
  effects : List Nat

structure RequiredRun where
  fixture : Fixture
  attempts : List ExpectedAttempt

def RequiredRun.valid (run : RequiredRun) : Bool :=
  !run.attempts.isEmpty &&
    decide ((run.attempts.map ExpectedAttempt.attempt).Pairwise (· < ·)) &&
    run.attempts.all (fun entry => decide (entry.effects.Pairwise (· < ·)))

structure RecoveredEffect where
  effect : Nat
  present : Bool

structure Check where
  attempt : Nat
  observed : Outcome
  recoveredParts : List RecoveredEffect

/-- A settled successful attempt requires all effects. A definite failure
    has none. An uncertain attempt can settle either way, but cannot fracture. -/
def Check.valid (check : Check) : Bool :=
  match check.observed with
  | .success => check.recoveredParts.all (·.present)
  | .conditionFailed | .conflict | .unavailable => check.recoveredParts.all (! ·.present)
  | .unknown | .other =>
    check.recoveredParts.all (·.present) || check.recoveredParts.all (! ·.present)

def Check.matchesPlan (check : Check) (planned : ExpectedAttempt) : Bool :=
  (check.attempt == planned.attempt) &&
    (check.recoveredParts.map RecoveredEffect.effect == planned.effects)

theorem validCheckHasNoPartialCommit {check : Check} (h : check.valid = true) :
    (∀ effect ∈ check.recoveredParts, effect.present = true) ∨
    (∀ effect ∈ check.recoveredParts, effect.present = false) := by
  cases check with
  | mk _ observed effects =>
    cases observed <;> simp [Check.valid, List.all_eq_true] at h ⊢
    · exact Or.inl h
    · exact Or.inr h
    · exact Or.inr h
    · exact Or.inr h
    · exact h
    · exact h

theorem validAcknowledgementSurvives {check : Check} (passed : check.valid = true)
    (ack : check.observed = .success) (part : RecoveredEffect) (member : part ∈ check.recoveredParts) :
    part.present = true := by
  simp [Check.valid, ack, List.all_eq_true] at passed
  exact passed part member

theorem checkMissingExpectedEffectCannotMatchPlan (check : Check) (planned : ExpectedAttempt)
    (effect : Nat) (expected : effect ∈ planned.effects)
    (missing : effect ∉ check.recoveredParts.map RecoveredEffect.effect) :
    check.matchesPlan planned = false := by
  cases matched : check.matchesPlan planned with
  | false => rfl
  | true =>
    simp [Check.matchesPlan] at matched
    exact False.elim (missing (matched.2 ▸ expected))

structure Report where
  artifacts : Artifacts
  fixture : Fixture
  reads : Timing
  onePhase : Timing
  twoPhase : Timing
  attempts : List Check
  recoveryToReads : Option Nat
  recoveryToWrites : Option Nat

def Report.passes (report : Report) (run : RequiredRun) : Bool :=
  run.valid && (report.fixture == run.fixture) &&
    report.reads.valid && report.onePhase.valid && report.twoPhase.valid &&
    (report.attempts.map Check.attempt == run.attempts.map ExpectedAttempt.attempt) &&
    report.attempts.all Check.valid &&
    run.attempts.all (fun planned => report.attempts.any (·.matchesPlan planned)) &&
    report.recoveryToReads.isSome && report.recoveryToWrites.isSome

theorem reportAccountsForEveryAttempt {report : Report} {run : RequiredRun}
    (passed : report.passes run = true) :
    report.attempts.map Check.attempt = run.attempts.map ExpectedAttempt.attempt := by
  simp [Report.passes, and_assoc] at passed
  exact passed.2.2.2.2.2.1

theorem reportRequiresEveryExpectedEffect {report : Report} {run : RequiredRun}
    (passed : report.passes run = true) (planned : ExpectedAttempt) (member : planned ∈ run.attempts) :
    ∃ check ∈ report.attempts, check.attempt = planned.attempt ∧
      check.recoveredParts.map RecoveredEffect.effect = planned.effects := by
  simp [Report.passes, and_assoc, List.all_eq_true, List.any_eq_true, Check.matchesPlan] at passed
  exact passed.2.2.2.2.2.2.2.1 planned member

theorem reportMissingExpectedEffectDoesNotPass (report : Report) (run : RequiredRun)
    (planned : ExpectedAttempt) (member : planned ∈ run.attempts) (effect : Nat)
    (expected : effect ∈ planned.effects)
    (missing : ∀ check ∈ report.attempts, check.attempt = planned.attempt →
      effect ∉ check.recoveredParts.map RecoveredEffect.effect) :
    report.passes run = false := by
  cases passed : report.passes run with
  | false => rfl
  | true =>
    obtain ⟨check, observed, attemptMatch, effectMatch⟩ :=
      reportRequiresEveryExpectedEffect passed planned member
    exact False.elim (missing check observed attemptMatch (effectMatch ▸ expected))

theorem reportChecksEveryAcknowledgedPart {report : Report} {run : RequiredRun}
    (passed : report.passes run = true) {check : Check} (member : check ∈ report.attempts)
    (ack : check.observed = .success) (part : RecoveredEffect) (effect : part ∈ check.recoveredParts) :
    part.present = true := by
  simp [Report.passes, and_assoc, List.all_eq_true] at passed
  exact validAcknowledgementSurvives (passed.2.2.2.2.2.2.1 check member) ack part effect

theorem emptyAttemptPlanDoesNotPass (report : Report) (run : RequiredRun)
    (empty : run.attempts = []) : report.passes run = false := by
  simp [Report.passes, RequiredRun.valid, empty]

theorem zeroSampleTimingDoesNotPass (timing : Timing) (empty : timing.samples = 0) :
    timing.valid = false := by
  simp [Timing.valid, empty]

def qualifies (expected : Artifacts) (required : List RequiredRun) (reports : List Report) : Bool :=
  !required.isEmpty && required.all fun run =>
    reports.any fun report => (report.artifacts == expected) && report.passes run

theorem qualificationRequiresMatchedEvidence {expected : Artifacts} {required : List RequiredRun}
    {reports : List Report} (h : qualifies expected required reports = true)
    {run : RequiredRun} (member : run ∈ required) :
    ∃ report ∈ reports, report.fixture = run.fixture ∧ report.artifacts = expected ∧
      report.passes run = true := by
  simp [qualifies, List.all_eq_true, List.any_eq_true] at h
  obtain ⟨report, present, artifactsMatch, passed⟩ := h.2 run member
  have fixtureMatch : report.fixture = run.fixture := by
    simp [Report.passes, and_assoc] at passed
    exact passed.2.1
  exact ⟨report, present, fixtureMatch, artifactsMatch, passed⟩

theorem emptyRunListDoesNotQualify (expected : Artifacts) (reports : List Report) :
    qualifies expected [] reports = false := rfl

def matchedComparison (run : RequiredRun) (baseline candidate : Report) : Bool :=
  baseline.passes run && candidate.passes run

theorem validComparisonUsesSameConditions {run : RequiredRun} {baseline candidate : Report}
    (h : matchedComparison run baseline candidate = true) :
    baseline.fixture = candidate.fixture := by
  simp only [matchedComparison, Bool.and_eq_true] at h
  have baselinePassed := h.1
  have candidatePassed := h.2
  simp [Report.passes, and_assoc] at baselinePassed candidatePassed
  exact baselinePassed.2.1.trans candidatePassed.2.1.symm

inductive RuntimeEvidence
  | heldOutWorkloads | independentHosts | boundedSplitTransfer | splitProgressUnderWrites
  | matchedSplitPolicy | storeRestart | gatewayFailure | shardRelocation | sortUnderLoad
  | logicalRestore | unknownReconciliation | pinnedPublicArtifacts
  deriving DecidableEq

def requiredForProductionSplit : List RuntimeEvidence :=
  [.independentHosts, .boundedSplitTransfer, .splitProgressUnderWrites, .matchedSplitPolicy]

def qualifiesProductionSplit (evidence : List RuntimeEvidence) : Bool :=
  requiredForProductionSplit.all fun requirement => decide (requirement ∈ evidence)

theorem productionSplitRequiresIndependentHosts (evidence : List RuntimeEvidence)
    (h : qualifiesProductionSplit evidence = true) : .independentHosts ∈ evidence := by
  simp [qualifiesProductionSplit, requiredForProductionSplit] at h
  exact h.1

inductive Component
  | protobuf | sdk | gateway | store | tarp
  deriving DecidableEq

def moduleDependencies : Component → List Component
  | .protobuf | .tarp => []
  | .sdk => [.protobuf]
  | .gateway => [.sdk, .protobuf]
  | .store => [.protobuf, .tarp]

def Component.depth : Component → Nat
  | .protobuf | .tarp => 0
  | .sdk | .store => 1
  | .gateway => 2

theorem dependenciesAreAcyclic {component dependency : Component}
    (h : dependency ∈ moduleDependencies component) : dependency.depth < component.depth := by
  cases component <;> cases dependency <;> simp_all [moduleDependencies, Component.depth]

def fieldNumbers (fieldCount : Nat) : List Nat :=
  (List.range fieldCount).map (· + 1)

theorem protobufFieldsAreConsecutive {count index : Nat} (h : index < count) :
    (fieldNumbers count)[index]'(by simpa [fieldNumbers] using h) = index + 1 := by
  simp [fieldNumbers]

def mayBreakCompatibility (version : Version) : Prop := version.major = 0

def mayDecodePersistedFormat (readable : Nat) (stored : Nat) : Bool := readable == stored

theorem formatBumpRejectsOldBeforeDecode {old new : Nat} (changed : new ≠ old) :
    mayDecodePersistedFormat new old = false := by
  simp [mayDecodePersistedFormat, changed]

end Hitch.Qualification
