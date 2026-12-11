import Hitch.Operations.Deployment

/-! Deployment contracts for the documented fixture and Store startup modes.
    These models assume that host eligibility, Compose projects and parsed
    startup inputs describe the real deployment. -/

set_option autoImplicit false

namespace Hitch.Documentation.Deployment

open Hitch.Topology (Voter)
open Hitch.Operations (Deployment gatewayCount)

structure KubernetesPlacement (hosts : Nat) (profile : Deployment) where
  storeHost : Voter → Fin hosts
  gatewayHost : Fin (gatewayCount profile) → Fin hosts
  separateStores : storeHost .first ≠ storeHost .second ∧
    storeHost .first ≠ storeHost .third ∧ storeHost .second ≠ storeHost .third
  separateGateways : ∀ left right, gatewayHost left = gatewayHost right → left = right

theorem kubernetes_anti_affinity_requires_three_hosts {hosts : Nat} {profile : Deployment}
    (placement : KubernetesPlacement hosts profile) : 3 ≤ hosts := by
  have firstSecond : (placement.storeHost .first).val ≠ (placement.storeHost .second).val :=
    fun eq => placement.separateStores.1 (Fin.ext eq)
  have firstThird : (placement.storeHost .first).val ≠ (placement.storeHost .third).val :=
    fun eq => placement.separateStores.2.1 (Fin.ext eq)
  have secondThird : (placement.storeHost .second).val ≠ (placement.storeHost .third).val :=
    fun eq => placement.separateStores.2.2 (Fin.ext eq)
  have firstFits := (placement.storeHost .first).isLt
  have secondFits := (placement.storeHost .second).isLt
  have thirdFits := (placement.storeHost .third).isLt
  omega

/-- Store and Gateway anti-affinity are separate, so both tiers can share hosts. -/
theorem kubernetes_profiles_can_share_three_eligible_hosts (profile : Deployment) :
    Nonempty (KubernetesPlacement 3 profile) := by
  have gatewaysFit : gatewayCount profile ≤ 2 := by cases profile <;> decide
  exact ⟨{
    storeHost := fun
      | .first => 0
      | .second => 1
      | .third => 2
    gatewayHost := fun gateway => ⟨gateway.val, by have := gateway.isLt; omega⟩
    separateStores := by decide
    separateGateways := fun _ _ equal => Fin.ext (congrArg (fun host : Fin 3 => host.val) equal)
  }⟩

/-- The Compose project name scopes volume ownership. Ordinary `down` does
    not select volume removal. Explicit volume removal still uses one project. -/
def afterComposeDown (project : String) (removeVolumes : Bool)
    (volumes : List (String × String)) : List (String × String) :=
  if removeVolumes then volumes.filter (fun volume => volume.1 != project) else volumes

theorem compose_down_preserves_volume_unless_own_project_requests_removal
    (project : String) (removeVolumes : Bool) (volumes : List (String × String))
    (volume : String × String) :
    volume ∈ afterComposeDown project removeVolumes volumes ↔
      volume ∈ volumes ∧ (removeVolumes = false ∨ volume.1 ≠ project) := by
  cases removeVolumes <;> simp [afterComposeDown, bne_iff_ne]

structure StoreStartupInputs where
  bootstrap : Bool
  localSeed : Bool
  incarnationProvided : Bool
  splitsProvided : Bool
  backupCut : Bool
  restore : Bool

inductive StoreStartupPlan where
  | discoverFromSeeds
  | bootstrapFromConfiguration
  | bootstrapFromManifest
  deriving DecidableEq

/-- Check the presence/combination rules after parsing individual settings.
    Restore uses its manifest's layout and a new bootstrap incarnation input. -/
def planStoreStartup (input : StoreStartupInputs) : Option StoreStartupPlan :=
  if input.bootstrap then
    if input.localSeed && input.incarnationProvided then
      if input.restore then
        if input.backupCut || input.splitsProvided then none else some .bootstrapFromManifest
      else some .bootstrapFromConfiguration
    else none
  else if input.localSeed || input.incarnationProvided || input.splitsProvided || input.restore then
    none
  else some .discoverFromSeeds

theorem restore_startup_requires_seed_bootstrap_inputs (input : StoreStartupInputs) :
    planStoreStartup input = some .bootstrapFromManifest ↔
      input.restore = true ∧ input.bootstrap = true ∧ input.localSeed = true ∧
      input.incarnationProvided = true ∧ input.backupCut = false ∧ input.splitsProvided = false := by
  rcases input with ⟨boot, seed, incarnation, splits, backup, restore⟩
  cases boot <;> cases seed <;> cases incarnation <;> cases splits <;> cases backup <;>
    cases restore <;> decide

theorem join_startup_excludes_bootstrap_inputs (input : StoreStartupInputs) :
    planStoreStartup input = some .discoverFromSeeds ↔
      input.bootstrap = false ∧ input.localSeed = false ∧ input.incarnationProvided = false ∧
      input.splitsProvided = false ∧ input.restore = false := by
  rcases input with ⟨boot, seed, incarnation, splits, backup, restore⟩
  cases boot <;> cases seed <;> cases incarnation <;> cases splits <;> cases backup <;>
    cases restore <;> decide

inductive SplitMode where
  | off | recommend | execute
  deriving DecidableEq

def parseSplitMode : Option String → Option SplitMode
  | none | some "off" => some .off
  | some "recommend" => some .recommend
  | some "execute" => some .execute
  | _ => none

/-- A present Boolean represents validation of a supplied credential path. -/
def splitControllerCredentials (mode : SplitMode) (certificate privateKey : Option Bool) :
    Option Bool :=
  if certificate.isNone && privateKey.isNone then some false
  else if mode == .execute && certificate == some true && privateKey == some true then some true
  else none

theorem default_split_mode_disables_the_controller :
    ∃ mode, parseSplitMode none = some mode ∧
      ∀ certificate privateKey, splitControllerCredentials mode certificate privateKey ≠ some true := by
  refine ⟨.off, rfl, ?_⟩
  intro certificate privateKey
  simp [splitControllerCredentials]

theorem configured_split_controller_requires_execute_and_both_paths
    (mode : SplitMode) (certificate privateKey : Option Bool) :
    splitControllerCredentials mode certificate privateKey = some true ↔
      mode = .execute ∧ certificate = some true ∧ privateKey = some true := by
  constructor
  · intro accepted
    unfold splitControllerCredentials at accepted
    split at accepted
    · simp at accepted
    · split at accepted <;> simp_all
  · rintro ⟨rfl, rfl, rfl⟩
    rfl

end Hitch.Documentation.Deployment
