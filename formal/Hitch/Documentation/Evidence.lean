import Hitch.Qualification

namespace Hitch.Documentation.Evidence

/-! A benchmark counts the timed responses independently of follow-up receipt observations.
    A revision comparison needs observed stability in both windows, including actual leaders.
    Published qualification consumes the exact artifact pins and the recorded fixture gates. -/

inductive TimedOutcome
  | ack | conditionFailed | conflict | busy | timeout | unknown | other
  deriving DecidableEq

inductive ReceiptObservation
  | matching | missing | unavailable
  deriving DecidableEq

inductive Offer
  | skipped
  | completed (outcome : TimedOutcome) (receipt : Option ReceiptObservation := none)

/-- A matching receipt records the effect of the original attempt. The timed outcome
    remains part of the original window. -/
def Offer.observeReceipt (offer : Offer) (receipt : ReceiptObservation) : Offer :=
  match offer with
  | .completed .unknown _ => .completed .unknown (some receipt)
  | other => other

def Offer.timedOutcome : Offer → Option TimedOutcome
  | .skipped => none
  | .completed outcome _ => some outcome

def timedOutcomes (window : List Offer) : List TimedOutcome :=
  window.filterMap Offer.timedOutcome

def attempted (window : List Offer) : Nat := (timedOutcomes window).length

def acknowledged (window : List Offer) : Nat := (timedOutcomes window).count .ack

theorem timedOutcomeUnchangedByReceipt (offer : Offer) (receipt : ReceiptObservation) :
    (offer.observeReceipt receipt).timedOutcome = offer.timedOutcome := by
  cases offer with
  | skipped => rfl
  | completed outcome _ => cases outcome <;> rfl

theorem followUpPreservesTimedOutcomes (window : List Offer) (receipt : ReceiptObservation) :
    timedOutcomes (window.map (·.observeReceipt receipt)) = timedOutcomes window := by
  induction window with
  | nil => rfl
  | cons offer rest ih =>
    simp only [timedOutcomes, List.map_cons, List.filterMap_cons, timedOutcomeUnchangedByReceipt] at ih ⊢
    rw [ih]

theorem acknowledgedLeAttemptedLeOffered (window : List Offer) :
    acknowledged window ≤ attempted window ∧ attempted window ≤ window.length := by
  exact ⟨List.count_le_length, List.length_filterMap_le Offer.timedOutcome window⟩

theorem matchingReceiptDoesNotAcknowledgeUnknown (receipt : Option ReceiptObservation) :
    acknowledged [(Offer.completed .unknown receipt).observeReceipt .matching] = 0 := by
  rfl

structure LeaderPlacement where
  catalog : Nat
  shards : List (Nat × Nat)
  deriving DecidableEq

structure WindowObservation where
  fixture : Qualification.Fixture
  dataCut : String
  clockDomain : String
  startLeaders : Option LeaderPlacement
  endLeaders : Option LeaderPlacement
  elections : Nat
  collectorValid : Bool

/-- A stable layout has explicit observations at both boundaries and no
    intervening election. An omitted leader hint cannot attest stability. -/
def WindowObservation.stableLayout (window : WindowObservation) : Option LeaderPlacement := do
  let start ← window.startLeaders
  let finish ← window.endLeaders
  if start == finish && window.elections == 0 && window.collectorValid then
    some start
  else
    none

def matchedRevisionComparison (baseline candidate : WindowObservation) : Bool :=
  baseline.fixture == candidate.fixture &&
    baseline.dataCut == candidate.dataCut &&
    baseline.clockDomain == candidate.clockDomain &&
    baseline.stableLayout.isSome && baseline.stableLayout == candidate.stableLayout

theorem missingInitialLeaderObservationCannotEstablishStability (window : WindowObservation)
    (missing : window.startLeaders = none) : window.stableLayout = none := by
  simp [WindowObservation.stableLayout, missing]

theorem electionInvalidatesStableLayout (window : WindowObservation)
    (changed : window.elections ≠ 0) : window.stableLayout = none := by
  cases start : window.startLeaders <;> cases finish : window.endLeaders <;>
    simp [WindowObservation.stableLayout, start, finish, changed]

theorem matchedRevisionComparisonUsesObservedCommonConditions {baseline candidate : WindowObservation}
    (passed : matchedRevisionComparison baseline candidate = true) :
    baseline.fixture = candidate.fixture ∧ baseline.dataCut = candidate.dataCut ∧
      baseline.clockDomain = candidate.clockDomain ∧
      ∃ leaders, baseline.stableLayout = some leaders ∧ candidate.stableLayout = some leaders := by
  simp [matchedRevisionComparison, and_assoc] at passed
  obtain ⟨fixture, cut, clock, present, layouts⟩ := passed
  cases layout : baseline.stableLayout with
  | none => simp [layout] at present
  | some leaders => exact ⟨fixture, cut, clock, leaders, rfl, layouts.symm.trans layout⟩

structure PublicGoModulePin where
  version : Qualification.Version
  revision : String
  moduleChecksum : String
  goModChecksum : String
  deriving DecidableEq

structure PublicImagePin where
  indexDigest : String
  amd64Digest : String
  arm64Digest : String
  deriving DecidableEq

structure ReleasePins where
  serviceTag : Qualification.Version
  serviceRevision : String
  store : PublicImagePin
  gateway : PublicImagePin
  sdk : PublicGoModulePin
  protobuf : PublicGoModulePin
  deriving DecidableEq

structure PublishedRun where
  harnessRevision : String
  observed : ReleasePins
  publicPinsVerified : Bool
  compose : Bool
  kindStoreOnly : Bool
  kindGateway : Bool
  onlineBackupRestore : Bool

def acceptsPublishedRun (expected : ReleasePins) (harnessRevision : String) (run : PublishedRun) : Bool :=
  (run.harnessRevision == harnessRevision) && (run.observed == expected) && run.publicPinsVerified &&
    run.compose && run.kindStoreOnly && run.kindGateway && run.onlineBackupRestore

theorem publishedRunUsesAllExpectedPins {expected : ReleasePins} {harnessRevision : String}
    {run : PublishedRun} (passed : acceptsPublishedRun expected harnessRevision run = true) :
    run.harnessRevision = harnessRevision ∧ run.observed = expected := by
  simp [acceptsPublishedRun, and_assoc] at passed
  exact ⟨passed.1, passed.2.1⟩

theorem wrongPlatformDigestCannotQualify (expected : ReleasePins) (harnessRevision : String)
    (run : PublishedRun) (mismatch : run.observed.store.arm64Digest ≠ expected.store.arm64Digest) :
    acceptsPublishedRun expected harnessRevision run = false := by
  cases passed : acceptsPublishedRun expected harnessRevision run with
  | false => rfl
  | true =>
    exact False.elim (mismatch (congrArg (·.store.arm64Digest) (publishedRunUsesAllExpectedPins passed).2))

theorem failedOnlineBackupRestoreCannotQualify (expected : ReleasePins) (harnessRevision : String)
    (run : PublishedRun) (failed : run.onlineBackupRestore = false) :
    acceptsPublishedRun expected harnessRevision run = false := by
  simp [acceptsPublishedRun, failed]

end Hitch.Documentation.Evidence
