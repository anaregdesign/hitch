import Lean
import Hitch.Benchmark
import Hitch.ConcurrentPipeline
import Hitch.Replication
import Hitch.AtomicCommit
import Hitch.Batch
import Hitch.CapacityBoundaries
import Hitch.Decisions
import Hitch.Snapshot
import Hitch.Journal
import Hitch.Messaging
import Hitch.Streaming
import Hitch.Handoff
import Hitch.Health
import Hitch.AssignmentBatch
import Hitch.SubscriptionSet
import Hitch.SubscriptionBudget
import Hitch.TopicLifecycle
import Hitch.SubscriptionGrant
import Hitch.MessageProgress
import Hitch.Subscription
import Hitch.Producer
import Hitch.Lanes
import Hitch.Documentation.Client
import Hitch.Documentation.Deployment
import Hitch.Documentation.Evidence
import Hitch.DurableWrite
import Hitch.KeyspaceConfig
import Hitch.KV
import Hitch.Namespace
import Hitch.Operations
import Hitch.Qualification
import Hitch.Storage
import Hitch.StoreWALBoundaries
import Hitch.StoreWALMitigation
import Hitch.Topology

open Lean Elab Command System

/-- Require every model source to be imported into the audit. -/
private partial def modelModules (dir : FilePath) (parent : Name) : IO (Array Name) := do
  let mut modules := #[]
  for entry in ← dir.readDir do
    if ← entry.path.isDir then
      modules := modules ++ (← modelModules entry.path (.str parent entry.fileName))
    else if entry.path.extension == some "lean" then
      if let some stem := entry.path.fileStem then
        modules := modules.push (.str parent stem)
  return modules

run_cmd do
  let env ← getEnv
  let modules := env.allImportedModuleNames
  let source := FilePath.mk (← getFileName)
  let dir := source.parent.getD "." / "Hitch"
  for model in ← liftIO (modelModules dir `Hitch) do
    unless modules.contains model do
      throwError "Missing model import in Verify.lean: {model}"
  let allowed := #[`propext, `Classical.choice, `Quot.sound]
  let mut checked : Nat := 0
  for (name, info) in env.constants.toList do
    if let some index := env.getModuleIdxFor? name then
      if Name.isPrefixOf `Hitch modules[index.toNat]! then
        if let .axiomInfo _ := info then
          throwError "Unexpected axiom in Hitch: {name}"
        if let .thmInfo _ := info then
          for axiomName in ← Lean.collectAxioms name do
            unless allowed.contains axiomName do
              throwError "Theorem {name} depends on unexpected axiom {axiomName}"
          checked := checked + 1
  unless checked > 0 do
    throwError "No Hitch proof declarations found"
  logInfo m!"Checked {checked} Hitch theorems for axiom dependencies."
