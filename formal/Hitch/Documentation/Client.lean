import Hitch.Operations.Identity
import Hitch.KV

/-!
Models of the documented client and RPC contracts. Transport authentication,
wire decoding, and the observed results of SDK callbacks are inputs. Timing,
jitter, and connections belong to the implementation tests.
-/

set_option autoImplicit false

namespace Hitch.Documentation.Client

open Hitch.Operations (AuthenticatedPeer Role bindCoordinator)

/-- Procedures sharing an authorization rule use the same constructor. -/
inductive Procedure where
  | publicKV -- Client data procedures, including Messaging.
  | operatorAction
  | storeKV
  | lookupShard
  | allocateTimestamp
  | coordinatorPhase
  | recoverExpired
  | inspectOrResolveTransaction
  | reconcileStore
  | raftTransport
  deriving DecidableEq

def allowedRoles : Procedure → List Role
  | .publicKV => [.client]
  | .operatorAction => [.operator]
  | .storeKV | .coordinatorPhase => [.coordinator]
  | .lookupShard => [.coordinator, .store, .operator]
  | .allocateTimestamp | .inspectOrResolveTransaction => [.coordinator, .store]
  | .recoverExpired | .reconcileStore | .raftTransport => [.store]

def admits (procedure : Procedure) (peer : AuthenticatedPeer) : Bool :=
  peer.mutualAuthentication && decide (peer.identity.role ∈ allowedRoles procedure)

theorem public_client_admitted_only_to_gateway_kv (procedure : Procedure)
    (peer : AuthenticatedPeer) (client : peer.identity.role = .client) :
    admits procedure peer = true ↔
      peer.mutualAuthentication = true ∧ procedure = .publicKV := by
  cases procedure <;> simp [admits, allowedRoles, client]

theorem direct_store_kv_requires_authenticated_coordinator (peer : AuthenticatedPeer) :
    admits .storeKV peer = true ↔
      peer.mutualAuthentication = true ∧ peer.identity.role = .coordinator := by
  simp [admits, allowedRoles]

theorem operator_procedure_requires_authenticated_operator (peer : AuthenticatedPeer) :
    admits .operatorAction peer = true ↔
      peer.mutualAuthentication = true ∧ peer.identity.role = .operator := by
  simp [admits, allowedRoles]

theorem timestamp_allocation_admits_only_coordinators_and_stores (peer : AuthenticatedPeer) :
    admits .allocateTimestamp peer = true ↔
      peer.mutualAuthentication = true ∧
        (peer.identity.role = .coordinator ∨ peer.identity.role = .store) := by
  simp [admits, allowedRoles]

def reserveWireTimestamps (high floor count : Nat) : Option KV.TimestampBlock :=
  KV.reserveTimestamps high floor (max count 1)

theorem timestamp_allocation_uses_wire_count_default (high floor count : Nat)
    (block : KV.TimestampBlock)
    (allocated : reserveWireTimestamps high floor count = some block) :
    block.count = max count 1 := by
  unfold reserveWireTimestamps KV.reserveTimestamps at allocated
  split at allocated
  · cases Option.some.inj allocated
    rfl
  · simp at allocated

def gatewayForward (granted : Bool) (inbound outbound : AuthenticatedPeer) : Bool :=
  granted && admits .publicKV inbound && bindCoordinator outbound inbound.identity.name

theorem gateway_forward_binds_both_credential_roles (granted : Bool)
    (inbound outbound : AuthenticatedPeer)
    (forwarded : gatewayForward granted inbound outbound = true) :
    granted = true ∧ (inbound.mutualAuthentication = true ∧ inbound.identity.role = .client) ∧
      (outbound.mutualAuthentication = true ∧ outbound.identity.role = .coordinator ∧
        outbound.identity.name = inbound.identity.name) := by
  simpa [gatewayForward, admits, allowedRoles, bindCoordinator, and_assoc] using forwarded

theorem gateway_cannot_reuse_the_inbound_credential_for_stores (granted : Bool)
    (peer : AuthenticatedPeer) : gatewayForward granted peer peer = false := by
  cases forwarded : gatewayForward granted peer peer
  · rfl
  · obtain ⟨_, ⟨_, client⟩, _, coordinator, _⟩ :=
      gateway_forward_binds_both_credential_roles granted peer peer forwarded
    have impossible : Role.client = Role.coordinator := client.symm.trans coordinator
    cases impossible

inductive PublicOperation where
  | get
  | batchGet
  | scan
  | ping
  | prepareApply
  | apply
  | applySingleShard
  | lookupApply
  | openSnapshot
  | readSnapshot
  | closeSnapshot
  | subscribe
  | ack
  | nack
  | inspect
  deriving DecidableEq

/-- The HTTP adapter supplies the recognized binary-Protobuf media type. -/
def usesRawRead (operation : PublicOperation) (post binaryProtobuf : Bool) : Bool :=
  post && binaryProtobuf && decide (operation = .get ∨ operation = .batchGet ∨ operation = .scan)

theorem raw_handler_requires_binary_protobuf_post_and_read (operation : PublicOperation)
    (post binaryProtobuf : Bool) :
    usesRawRead operation post binaryProtobuf = true ↔
      post = true ∧ binaryProtobuf = true ∧
        (operation = .get ∨ operation = .batchGet ∨ operation = .scan) := by
  simp [usesRawRead, and_assoc]

theorem gateway_apply_always_uses_typed_handler (post binaryProtobuf : Bool) :
    usesRawRead .apply post binaryProtobuf = false := by
  simp [usesRawRead]

/-! Optimistic CAS is an explicit caller-level loop. Its inputs describe the
    observations that would be obtained on each iteration. Only a definite
    failed condition permits observing another iteration. -/

inductive CASObservation where
  | alreadySatisfied
  | buildError
  | cancelled
  | applied
  | conditionFailed (checkIndex : Nat)
  | unknownCommit
  | applyError

inductive CASOutcome where
  | satisfied
  | buildError
  | cancelled
  | applied
  | exhausted (lastFailedCheck : Option Nat)
  | unknownCommit
  | applyError
  | missingObservation
  deriving DecidableEq

structure CASReport where
  submissions : Nat
  outcome : CASOutcome
  deriving DecidableEq

def CASReport.submitted (report : CASReport) : CASReport :=
  { report with submissions := report.submissions + 1 }

def retryCAS : Nat → List CASObservation → CASReport
  | 0, _ => ⟨0, .exhausted none⟩
  | _ + 1, [] => ⟨0, .missingObservation⟩
  | _ + 1, .alreadySatisfied :: _ => ⟨0, .satisfied⟩
  | _ + 1, .buildError :: _ => ⟨0, .buildError⟩
  | _ + 1, .cancelled :: _ => ⟨0, .cancelled⟩
  | _ + 1, .applied :: _ => ⟨1, .applied⟩
  | budget + 1, .conditionFailed check :: rest =>
      if budget = 0 then ⟨1, .exhausted (some check)⟩
      else (retryCAS budget rest).submitted
  | _ + 1, .unknownCommit :: _ => ⟨1, .unknownCommit⟩
  | _ + 1, .applyError :: _ => ⟨1, .applyError⟩

theorem cas_never_exceeds_its_submission_budget (budget : Nat)
    (observations : List CASObservation) : (retryCAS budget observations).submissions ≤ budget := by
  induction budget generalizing observations with
  | zero => simp [retryCAS]
  | succ budget ih =>
    cases observations with
    | nil => simp [retryCAS]
    | cons observation rest =>
      cases observation <;> simp [retryCAS]
      rename_i check
      split
      · exact Nat.succ_le_succ (Nat.zero_le _)
      · exact Nat.succ_le_succ (ih rest)

theorem cas_second_submission_requires_a_failed_condition (budget : Nat)
    (observations : List CASObservation)
    (retried : 1 < (retryCAS budget observations).submissions) :
    ∃ check suffix, observations = .conditionFailed check :: suffix := by
  cases budget with
  | zero => simp [retryCAS] at retried
  | succ budget =>
    cases observations with
    | nil => simp [retryCAS] at retried
    | cons first rest =>
      cases first <;> simp [retryCAS] at retried
      rename_i check
      exact ⟨check, rest, rfl⟩

theorem cas_unknown_commit_stops_without_replay (budget : Nat)
    (failedChecks : List Nat) (remaining : List CASObservation) :
    retryCAS (failedChecks.length + (budget + 1))
      (failedChecks.map CASObservation.conditionFailed ++ .unknownCommit :: remaining) =
      ⟨failedChecks.length + 1, .unknownCommit⟩ := by
  induction failedChecks with
  | nil => simp [retryCAS]
  | cons check checks ih =>
    simp only [List.length_cons, List.map_cons, List.cons_append]
    have next : (checks.length + 1) + (budget + 1) =
        (checks.length + (budget + 1)) + 1 := by omega
    have fuel : checks.length + (budget + 1) ≠ 0 := by omega
    rw [next, retryCAS, ite_eq_right fuel, ih]
    rfl

theorem cas_exhaustion_preserves_the_last_failed_check (failedChecks : List Nat)
    (finalCheck : Nat) (remaining : List CASObservation) :
    retryCAS (failedChecks.length + 1)
      (failedChecks.map CASObservation.conditionFailed ++ .conditionFailed finalCheck :: remaining) =
      ⟨failedChecks.length + 1, .exhausted (some finalCheck)⟩ := by
  induction failedChecks with
  | nil => simp [retryCAS]
  | cons check checks ih =>
    simp only [List.length_cons, List.map_cons, List.cons_append]
    have fuel : checks.length + 1 ≠ 0 := by omega
    rw [retryCAS, ite_eq_right fuel, ih]
    rfl

theorem cas_satisfied_builder_submits_nothing (budget : Nat)
    (remaining : List CASObservation) :
    retryCAS (budget + 1) (.alreadySatisfied :: remaining) = ⟨0, .satisfied⟩ := rfl

end Hitch.Documentation.Client
