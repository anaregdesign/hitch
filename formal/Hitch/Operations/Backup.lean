import Hitch.KV
import Hitch.Topology

/-! Maintenance admission, complete backup cuts, and isolated restore publication. -/

namespace Hitch.Operations.Backup

inductive Phase where
  | serving
  | draining (cut : String)
  | sealed (cut : String)
  deriving DecidableEq

structure Source where
  phase : Phase
  transactions : Nat
  topologyChanges : Nat
  deriving DecidableEq

inductive Incoming where
  | client
  | topology
  | lookup
  | recovery
  | raft
  deriving DecidableEq

def Source.admits (source : Source) (request : Incoming) : Bool :=
  match request with
  | .client | .topology => decide (source.phase = .serving)
  | .lookup | .raft => true
  | .recovery =>
    match source.phase with
    | .sealed _ => false
    | _ => true

inductive SourceEvent where
  | begin (cut : String)
  | admit (request : Incoming)
  | finishTransaction
  | finishTopologyChange
  | seal (publishedMapStable : Bool)
  | restart

def Source.apply (source : Source) : SourceEvent → Source
  | .begin cut =>
    if source.phase = .serving then { source with phase := .draining cut } else source
  | .admit .client =>
    if source.admits .client then
      { source with transactions := source.transactions + 1 }
    else source
  | .admit .topology =>
    if source.admits .topology then
      { source with topologyChanges := source.topologyChanges + 1 }
    else source
  | .admit _ => source
  | .finishTransaction => { source with transactions := source.transactions - 1 }
  | .finishTopologyChange => { source with topologyChanges := source.topologyChanges - 1 }
  | .seal stable =>
    match source.phase with
    | .draining cut =>
      if stable && (source.transactions == 0) && (source.topologyChanges == 0) then
        { source with phase := .sealed cut }
      else source
    | _ => source
  | .restart => source

theorem backup_fences_both_entrypoints_while_recovery_drains (source : Source) (cut : String)
    (serving : source.phase = .serving) :
    let draining := source.apply (.begin cut)
    draining.admits .client = false ∧ draining.admits .topology = false ∧
      draining.admits .raft = true ∧ draining.admits .recovery = true := by
  simp [Source.apply, Source.admits, serving]

theorem maintenance_fence_survives_any_step (source : Source) (event : SourceEvent)
    (fenced : source.phase ≠ .serving) : (source.apply event).phase ≠ .serving := by
  cases event with
  | begin _ => simp [Source.apply, fenced]
  | admit request =>
    cases request <;> simp [Source.apply, Source.admits, fenced]
  | finishTransaction => exact fenced
  | finishTopologyChange => exact fenced
  | restart => exact fenced
  | «seal» stable =>
    cases phase : source.phase with
    | serving => exact False.elim (fenced phase)
    | draining =>
      by_cases complete : (stable && (source.transactions == 0) && (source.topologyChanges == 0)) = true
      · simp [Source.apply, phase, complete]
      · simp [Source.apply, phase, complete]
    | sealed => simp [Source.apply, phase]

theorem maintenance_admissions_stay_closed_across_restarts_and_drain (source : Source)
    (events : List SourceEvent) (fenced : source.phase ≠ .serving) :
    let current := events.foldl Source.apply source
    current.admits .client = false ∧ current.admits .topology = false := by
  induction events generalizing source with
  | nil => simp [Source.admits, fenced]
  | cons event rest ih =>
    exact ih (source.apply event) (maintenance_fence_survives_any_step source event fenced)

theorem seal_requires_all_pending_work_drained (source : Source) (cut : String) (stable : Bool)
    (draining : source.phase = .draining cut)
    (sealed : (source.apply (.seal stable)).phase = .sealed cut) :
    source.transactions = 0 ∧ source.topologyChanges = 0 ∧ stable = true := by
  simp only [Source.apply, draining] at sealed
  split at sealed
  · rename_i drained
    simp at drained
    exact ⟨drained.1.2, drained.2, drained.1.1⟩
  · simp [draining] at sealed

structure Position where
  term : Nat
  index : Nat
  deriving DecidableEq

abbrev KeyRange := Hitch.Topology.Range

inductive Group where
  | catalog
  | shard (id : Nat) (range : KeyRange)
  deriving DecidableEq

structure GroupCut where
  group : Group
  position : Position
  voters : List Nat
  deriving DecidableEq

def shardLayoutFrom (start : Nat) : List Group → Bool
  | [.shard _ range] => decide (range.start = start ∧ range.stop = none)
  | .shard _ range :: next :: rest =>
    match range.stop with
    | some stop =>
      decide (range.start = start ∧ start < stop) && shardLayoutFrom stop (next :: rest)
    | none => false
  | _ => false

def Group.owns (group : Group) (key : Nat) : Bool :=
  match group with
  | .catalog => false
  | .shard _ range => decide (range.owns key)

theorem shard_layout_covers_each_physical_key_exactly_once (groups : List Group)
    (start key : Nat) (valid : shardLayoutFrom start groups = true) :
    groups.countP (fun group => group.owns key) = if start ≤ key then 1 else 0 := by
  induction groups generalizing start with
  | nil => simp [shardLayoutFrom] at valid
  | cons group rest ih =>
    cases group with
    | catalog =>
      cases rest <;> simp [shardLayoutFrom] at valid
    | shard id range =>
      cases rest with
      | nil =>
        simp [shardLayoutFrom] at valid
        by_cases owned : start ≤ key <;>
          simp [Group.owns, Topology.Range.owns, Topology.belowStop, valid.1, valid.2, owned]
      | cons next rest =>
        cases boundary : range.stop with
        | none => simp [shardLayoutFrom, boundary] at valid
        | some stop =>
          simp [shardLayoutFrom, boundary, and_assoc] at valid
          have countRest := ih stop valid.2.2
          by_cases inTail : stop ≤ key
          · have afterStart := Nat.le_trans (Nat.le_of_lt valid.2.1) inTail
            have afterBoundary := Nat.not_lt_of_ge inTail
            simp [Group.owns, Topology.Range.owns, Topology.belowStop, valid.1, boundary, inTail, afterStart, afterBoundary] at countRest ⊢
            exact countRest
          · have beforeBoundary := Nat.lt_of_not_ge inTail
            by_cases afterStart : start ≤ key <;>
              simp [Group.owns, Topology.Range.owns, Topology.belowStop, valid.1, boundary, inTail, beforeBoundary, afterStart] at countRest ⊢ <;> omega

def completeLayout : List GroupCut → Bool
  | { group := .catalog, .. } :: shards => shardLayoutFrom 0 (shards.map (·.group))
  | _ => false

structure Row where
  keyspace : KV.Keyspace
  key : KV.Key
  value : KV.Value
  versionTimestamp : Nat
  deriving DecidableEq

private def lengthFrame (bytes : List KV.Byte) : List KV.Byte :=
  let octet (n : Nat) : KV.Byte := ⟨n % 256, Nat.mod_lt _ (by decide)⟩
  let size := bytes.length
  [octet (size / 16777216), octet (size / 65536), octet (size / 256), octet size] ++ bytes

/-- In physical order, hash each canonical physical key and logical value as
    two four-byte big-endian length-delimited fields. The physical key contains
    the string Keyspace followed by a zero separator. -/
def digestFrames (rows : List Row) : List KV.Byte :=
  rows.flatMap fun row =>
    lengthFrame (KV.physical row.keyspace row.key) ++ lengthFrame row.value

structure Image where
  state : GroupCut
  byteLength : Nat
  digest : List UInt8
  logicalRows : List Row
  retainedFences : List Nat
  maximumTimestamp : Nat
  deriving DecidableEq

structure ManifestContents where
  format : Nat
  cut : String
  timestampHighWater : Nat
  catalogAndShards : List Image
  logicalDigest : List UInt8
  deriving DecidableEq

structure SeedPlan where
  origins : List (Nat × String)
  ranges : List KeyRange
  deriving DecidableEq

/-- Logical incarnation identity before domain-separated hashing and truncation on the wire. -/
inductive Incarnation where
  | bootstrapped (input : String) (seeds : SeedPlan)
  | restored (source : Incarnation) (manifest : ManifestContents) (input : String) (seeds : SeedPlan)
  deriving DecidableEq

def Incarnation.restoreDepth : Incarnation → Nat
  | .bootstrapped _ _ => 0
  | .restored source _ _ _ => source.restoreDepth + 1

structure Manifest extends ManifestContents where
  sourceIncarnation : Incarnation
  deriving DecidableEq

structure Report where
  cut : String
  sourceIncarnation : Incarnation
  store : Nat
  image : Image
  durable : Bool

structure CapturePlan where
  cut : String
  sourceIncarnation : Incarnation
  groups : List GroupCut
  timestampHighWater : Nat

def matchingVoters (plan : CapturePlan) (image : Image) (reports : List Report) : List Nat :=
  let matching := reports.filter fun report =>
    report.durable && (report.cut == plan.cut) &&
      (report.sourceIncarnation == plan.sourceIncarnation) && (report.image == image) &&
      decide (report.store ∈ image.state.voters)
  (matching.map (·.store)).eraseDups

def hasDurableMajority (plan : CapturePlan) (image : Image) (reports : List Report) : Bool :=
  decide (image.state.voters.Nodup ∧
    image.state.voters.length / 2 < (matchingVoters plan image reports).length)

def Image.boundedAt (image : Image) (floor : Nat) : Bool :=
  decide (image.maximumTimestamp ≤ floor) &&
  image.logicalRows.all (fun row => decide (row.versionTimestamp ≤ image.maximumTimestamp)) &&
  image.retainedFences.all (fun fence => decide (fence ≤ image.maximumTimestamp))

def captureAllowed (source : Source) (plan : CapturePlan) (images : List Image)
    (reports : List Report) (artifactsSynced : Bool) : Bool :=
  decide (source.phase = .sealed plan.cut) &&
  completeLayout plan.groups &&
  decide (images.map (·.state) = plan.groups) &&
  images.all (fun image => hasDurableMajority plan image reports && image.boundedAt plan.timestampHighWater) &&
  artifactsSynced

abbrev Digest := List KV.Byte → List UInt8

def visibleRows (images : List Image) : List Row :=
  images.flatMap (·.logicalRows)

def publishManifest (source : Source) (plan : CapturePlan) (images : List Image)
    (reports : List Report) (artifactsSynced : Bool) (hash : Digest) : Option Manifest :=
  if captureAllowed source plan images reports artifactsSynced then
    some {
      format := 2
      cut := plan.cut
      sourceIncarnation := plan.sourceIncarnation
      timestampHighWater := plan.timestampHighWater
      catalogAndShards := images
      logicalDigest := hash (digestFrames (visibleRows images))
    }
  else none

theorem manifest_publication_requires_full_sealed_durable_cut
    (source : Source) (plan : CapturePlan) (images : List Image)
    (reports : List Report) (artifactsSynced : Bool) (hash : Digest) (manifest : Manifest)
    (published : publishManifest source plan images reports artifactsSynced hash = some manifest) :
    source.phase = .sealed plan.cut ∧
      completeLayout plan.groups = true ∧
      images.map (·.state) = plan.groups ∧
      (∀ image, image ∈ images → hasDurableMajority plan image reports = true ∧
        image.boundedAt plan.timestampHighWater = true) ∧
      artifactsSynced = true := by
  unfold publishManifest at published
  split at published
  · rename_i permitted
    simpa [captureAllowed, and_assoc, List.all_eq_true] using permitted
  · simp at published

theorem duplicate_report_does_not_create_a_durable_majority
    (plan : CapturePlan) (image : Image) (report : Report)
    (threeVoters : image.state.voters.length = 3) :
    hasDurableMajority plan image [report, report] = false := by
  unfold hasDurableMajority matchingVoters
  simp only [threeVoters]
  by_cases reportMatches :
      (report.durable && (report.cut == plan.cut) &&
      (report.sourceIncarnation == plan.sourceIncarnation) && (report.image == image) &&
        decide (report.store ∈ image.state.voters)) = true
  · simp [reportMatches, List.eraseDups_cons]
  · simp [reportMatches]

theorem restore_fences_source_incarnation (source : Incarnation) (manifest : ManifestContents)
    (input : String) (seeds : SeedPlan) :
    Incarnation.restored source manifest input seeds ≠ source := by
  intro same
  have sameDepth := congrArg Incarnation.restoreDepth same
  have deeper : (Incarnation.restored source manifest input seeds).restoreDepth =
      source.restoreDepth + 1 := rfl
  omega

theorem restore_binds_cut_input_and_seed_plan (source otherSource : Incarnation)
    (first second : ManifestContents) (input otherInput : String) (seeds otherSeeds : SeedPlan)
    (agreed : Incarnation.restored source first input seeds =
      Incarnation.restored otherSource second otherInput otherSeeds) :
    source = otherSource ∧ first = second ∧ input = otherInput ∧ seeds = otherSeeds := by
  simpa using agreed

structure RestoreSeed where
  incarnation : Incarnation
  sourceManifest : Manifest
  rows : List Row
  firstAllocateAfter : Nat
  hardState : Position
  bootstrapVoters : List Nat
  expectedOrigins : List (Nat × String)

def backupRanges (manifest : Manifest) : List KeyRange :=
  manifest.catalogAndShards.filterMap fun image =>
    match image.state.group with
    | .catalog => none
    | .shard _ range => some range

def validRestoreImages (manifest : Manifest) (readImages : List Image) (hash : Digest) : Bool :=
  (manifest.format == 2) &&
  completeLayout (manifest.catalogAndShards.map (·.state)) &&
  (readImages == manifest.catalogAndShards) &&
  readImages.all (fun image => image.boundedAt manifest.timestampHighWater) &&
  (hash (digestFrames (visibleRows readImages)) == manifest.logicalDigest)

theorem nativeRestoreRejectsFormatOne (manifest : Manifest)
    (images : List Image) (hash : Digest) (legacy : manifest.format = 1) :
    validRestoreImages manifest images hash = false := by
  simp [validRestoreImages, legacy]

def seedRestore (manifest : Manifest) (readImages : List Image)
    (input : String) (seeds : SeedPlan) (hash : Digest)
    (freshDirectories isolatedNetwork : Bool) : Option RestoreSeed :=
  if freshDirectories && isolatedNetwork &&
      validRestoreImages manifest readImages hash && decide (seeds.ranges = backupRanges manifest) then
    some {
      incarnation := .restored manifest.sourceIncarnation manifest.toManifestContents input seeds
      sourceManifest := manifest
      rows := visibleRows readImages
      firstAllocateAfter := manifest.timestampHighWater
      hardState := { term := 0, index := 0 }
      bootstrapVoters := seeds.origins.map Prod.fst
      expectedOrigins := seeds.origins
    }
  else none

theorem verified_restore_recovers_exact_logical_rows_and_preserves_source
    (manifest : Manifest) (readImages : List Image)
    (input : String) (seeds : SeedPlan) (hash : Digest) (fresh isolated : Bool)
    (restored : RestoreSeed) (seeded : seedRestore manifest readImages input seeds hash
      fresh isolated = some restored) :
    restored.rows = visibleRows manifest.catalogAndShards ∧
      restored.sourceManifest = manifest ∧
      restored.hardState = { term := 0, index := 0 } ∧
      restored.bootstrapVoters = seeds.origins.map Prod.fst ∧
      restored.incarnation = .restored manifest.sourceIncarnation manifest.toManifestContents input seeds ∧
      restored.firstAllocateAfter = manifest.timestampHighWater := by
  unfold seedRestore at seeded
  split at seeded
  · rename_i allowed
    simp only [Bool.and_eq_true, validRestoreImages, beq_iff_eq, decide_eq_true_eq] at allowed
    have sameImages : readImages = manifest.catalogAndShards := allowed.1.2.1.1.2
    simp only [Option.some.injEq] at seeded
    subst restored
    simp [sameImages]
  · simp at seeded

def RestoreSeed.allocate (seed : RestoreSeed) : Nat :=
  seed.firstAllocateAfter + 1

theorem first_restore_allocation_exceeds_retained_version_and_fence
    (seed : RestoreSeed) (image : Image) (row : Row) (fence : Nat)
    (bounded : image.boundedAt seed.firstAllocateAfter = true)
    (retainedRow : row ∈ image.logicalRows) (retainedFence : fence ∈ image.retainedFences) :
    row.versionTimestamp < seed.allocate ∧ fence < seed.allocate := by
  simp [Image.boundedAt, List.all_eq_true, and_assoc] at bounded
  have rowBound := bounded.2.1 row retainedRow
  have fenceBound := bounded.2.2 fence retainedFence
  simp [RestoreSeed.allocate]
  omega

inductive ScopedArtifact where
  | raftMessage
  | routedRequest
  | readView
  | scanContinuation
  | revision
  deriving DecidableEq

def acceptsScope (seed : RestoreSeed) (_ : ScopedArtifact) (scope : Incarnation) : Bool :=
  decide (scope = seed.incarnation)

theorem restored_cluster_rejects_all_source_artifacts (source : Incarnation) (manifest : ManifestContents)
    (input : String) (seeds : SeedPlan) (restored : RestoreSeed)
    (derived : restored.incarnation = .restored source manifest input seeds)
    (artifact : ScopedArtifact) : acceptsScope restored artifact source = false := by
  have fresh := restore_fences_source_incarnation source manifest input seeds
  simp [acceptsScope, derived, Ne.symm fresh]

structure LiveRoute where
  range : KeyRange
  voters : List (Nat × String)
  deriving DecidableEq

structure ShardDigest where
  recordCount : Nat
  logicalDigest : List UInt8
  deriving DecidableEq

def expectedLiveRoutes (seed : RestoreSeed) : List LiveRoute :=
  (backupRanges seed.sourceManifest).map fun range =>
    { range, voters := seed.expectedOrigins }

def expectedShardDigests (seed : RestoreSeed) (hash : Digest) : List ShardDigest :=
  seed.sourceManifest.catalogAndShards.filterMap fun image =>
    match image.state.group with
    | .catalog => none
    | .shard _ _ => some {
        recordCount := image.logicalRows.length
        logicalDigest := hash (digestFrames image.logicalRows)
      }

structure LiveInspection where
  observedIncarnation : Incarnation
  initialRangeMap : List LiveRoute
  finalRangeMap : List LiveRoute
  shardDigests : List ShardDigest
  healthyQuorums : Bool
  recoveryDone : Bool
  isolated : Bool

def verifiesLiveRestore (seed : RestoreSeed) (hash : Digest) (inspection : LiveInspection) : Bool :=
  (inspection.observedIncarnation == seed.incarnation) &&
  (inspection.initialRangeMap == expectedLiveRoutes seed) &&
  (inspection.finalRangeMap == inspection.initialRangeMap) &&
  (inspection.shardDigests == expectedShardDigests seed hash) &&
  inspection.healthyQuorums && inspection.recoveryDone && inspection.isolated

theorem live_verification_checks_all_shards_routes_and_quorums
    (seed : RestoreSeed) (hash : Digest) (report : LiveInspection)
    (verified : verifiesLiveRestore seed hash report = true) :
    report.observedIncarnation = seed.incarnation ∧
      report.initialRangeMap = expectedLiveRoutes seed ∧ report.finalRangeMap = report.initialRangeMap ∧
      report.shardDigests = expectedShardDigests seed hash ∧
      report.healthyQuorums = true ∧ report.recoveryDone = true ∧ report.isolated = true := by
  simpa [verifiesLiveRestore, and_assoc] using verified

inductive RestorePhase where
  | isolated
  | verified
  | guardedProbePassed
  | reopened
  | serving
  deriving DecidableEq

/-- A restore must complete inspection, an isolated revision-guarded probe,
    and restart from the restored directories before normal admission. -/
inductive RestoreStep (seed : RestoreSeed) (hash : Digest) : RestorePhase → RestorePhase → Prop where
  | inspect (report : LiveInspection) (verified : verifiesLiveRestore seed hash report = true) :
      RestoreStep seed hash .isolated .verified
  | probe (conditionalWriteSucceeded : Bool) (verified : conditionalWriteSucceeded = true) :
      RestoreStep seed hash .verified .guardedProbePassed
  | reopen (matchesProbeValueAndRevision : Bool) (verified : matchesProbeValueAndRevision = true) :
      RestoreStep seed hash .guardedProbePassed .reopened
  | openIngress : RestoreStep seed hash .reopened .serving

inductive RestoreRun (seed : RestoreSeed) (hash : Digest) : RestorePhase → RestorePhase → Prop where
  | done (phase : RestorePhase) : RestoreRun seed hash phase phase
  | next {start middle finish : RestorePhase} (step : RestoreStep seed hash start middle)
      (rest : RestoreRun seed hash middle finish) : RestoreRun seed hash start finish

def admitsClient (phase : RestorePhase) : Bool := decide (phase = .serving)

theorem opening_restore_requires_verified_live_check (seed : RestoreSeed) (hash : Digest)
    (finish : RestorePhase) (trace : RestoreRun seed hash .isolated finish) (openIngress : admitsClient finish = true) :
    ∃ inspection, verifiesLiveRestore seed hash inspection = true := by
  cases trace with
  | done => simp [admitsClient] at openIngress
  | next step rest =>
    cases step with
    | inspect inspection verified => exact ⟨inspection, verified⟩

theorem restart_must_precede_opening_ingress (seed : RestoreSeed) (hash : Digest) (prior : RestorePhase)
    (step : RestoreStep seed hash prior .serving) : prior = .reopened := by
  cases step
  rfl

end Hitch.Operations.Backup
