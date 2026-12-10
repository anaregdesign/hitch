import Std

/-! Transport identities and atomic, instance-local credential rotation. -/

namespace Hitch.Operations

inductive Role where
  | store
  | gateway
  | coordinator
  | client
  | operator
  deriving DecidableEq

structure Identity where
  role : Role
  name : String
  deriving DecidableEq

structure AuthenticatedPeer where
  mutualAuthentication : Bool
  identity : Identity

structure ReplicaMembership where
  group : Nat
  replica : Nat
  store : String
  deriving DecidableEq

def admitRaft (peer : AuthenticatedPeer) (claimed : ReplicaMembership)
    (acceptedMembers : List ReplicaMembership) : Bool :=
  peer.mutualAuthentication &&
  (peer.identity.role == .store) &&
  (peer.identity.name == claimed.store) &&
  decide (claimed ∈ acceptedMembers)

theorem raft_transport_binds_role_store_and_membership (peer : AuthenticatedPeer)
    (claimed : ReplicaMembership) (members : List ReplicaMembership)
    (allowed : admitRaft peer claimed members = true) :
    peer.mutualAuthentication = true ∧ peer.identity.role = .store ∧
      peer.identity.name = claimed.store ∧ claimed ∈ members := by
  simpa [admitRaft, and_assoc] using allowed

def bindCoordinator (peer : AuthenticatedPeer) (coordinator : String) : Bool :=
  peer.mutualAuthentication && (peer.identity.role == .coordinator) &&
  (peer.identity.name == coordinator)

theorem coordinator_retry_cannot_change_identity (peer : AuthenticatedPeer)
    (original retry : String)
    (originalBound : bindCoordinator peer original = true)
    (retryBound : bindCoordinator peer retry = true) :
    original = retry := by
  simp [bindCoordinator] at originalBound retryBound
  exact originalBound.2.symm.trans retryBound.2

inductive CredentialTarget where
  | store (name : String)
  | gateway (name : String)
  deriving DecidableEq

/-- Structural fingerprint of canonical public material. The wire representation hashes
    framed DER chains and deduplicated, sorted trust anchors. Cryptographic collision
    resistance and X.509 validation are supplied at the transport boundary. -/
structure CredentialGeneration where
  serverChain : List (List UInt8)
  coordinatorChain : Option (List (List UInt8))
  trustAnchors : List (List UInt8)
  deriving DecidableEq

structure ActiveCredentials where
  target : CredentialTarget
  publicMaterial : CredentialGeneration
  localKeySet : Nat

def properShape (target : CredentialTarget) (generation : CredentialGeneration) : Bool :=
  match target, generation.coordinatorChain with
  | .store _, none | .gateway _, some _ => true
  | _, _ => false

structure CandidateCredentials where
  set : ActiveCredentials
  matchingLocalKeyPairs : Bool
  validUsage : Bool
  validTrustBundle : Bool

def validCandidate (candidate : CandidateCredentials) (target : CredentialTarget) : Bool :=
  (candidate.set.target == target) && properShape target candidate.set.publicMaterial &&
  candidate.matchingLocalKeyPairs && candidate.validUsage && candidate.validTrustBundle

/-- An RPC refers only to an instance and public generation. Local key handles never
    enter the request or result types. -/
structure RotationRequest where
  target : CredentialTarget
  desiredGeneration : CredentialGeneration

inductive RotationError where
  | permissionDenied
  | wrongTarget
  | replacementUnavailable
  | invalidReplacement
  | generationMismatch
  deriving DecidableEq

structure RotationFailure where
  reason : RotationError
  activeGeneration : CredentialGeneration
  deriving DecidableEq

abbrev RotationResult := ActiveCredentials × Except RotationFailure CredentialGeneration

def rotate (active : ActiveCredentials) (peer : AuthenticatedPeer) (request : RotationRequest)
    (locallyStaged : Unit → Option CandidateCredentials) : RotationResult :=
  let fail := fun reason => (active, Except.error { reason, activeGeneration := active.publicMaterial })
  if !(peer.mutualAuthentication && (peer.identity.role == .operator)) then
    fail .permissionDenied
  else if request.target != active.target then
    fail .wrongTarget
  else if request.desiredGeneration == active.publicMaterial then
    (active, .ok active.publicMaterial)
  else
    match locallyStaged () with
    | none => fail .replacementUnavailable
    | some candidate =>
      if !validCandidate candidate active.target then
        fail .invalidReplacement
      else if candidate.set.publicMaterial != request.desiredGeneration then
        fail .generationMismatch
      else
        (candidate.set, .ok candidate.set.publicMaterial)

theorem failed_rotation_keeps_and_reports_active_set (active : ActiveCredentials)
    (peer : AuthenticatedPeer) (request : RotationRequest)
    (staged : Unit → Option CandidateCredentials) (failure : RotationFailure)
    (failed : (rotate active peer request staged).2 = .error failure) :
    (rotate active peer request staged).1 = active ∧
      failure.activeGeneration = active.publicMaterial := by
  unfold rotate at *
  split at *
  · simp_all
    cases failed
    rfl
  split at *
  · simp_all
    cases failed
    rfl
  split at *
  · simp_all
  split at *
  · simp_all
    cases failed
    rfl
  split at *
  · simp_all
    cases failed
    rfl
  split at *
  · simp_all
    cases failed
    rfl
  · simp_all

theorem successful_rotation_preserves_instance_identity (active : ActiveCredentials)
    (peer : AuthenticatedPeer) (request : RotationRequest)
    (staged : Unit → Option CandidateCredentials) (generation : CredentialGeneration)
    (success : (rotate active peer request staged).2 = .ok generation) :
    (rotate active peer request staged).1.target = active.target ∧
      generation = request.desiredGeneration := by
  unfold rotate at *
  split at *
  · simp_all
  split at *
  · simp_all
  split at *
  · simp_all
  split at *
  · simp_all
  split at *
  · simp_all
  split at *
  · simp_all
  · simp_all [validCandidate, and_assoc]

theorem rotation_retry_needs_no_staged_files (active : ActiveCredentials)
    (peer : AuthenticatedPeer) (request : RotationRequest)
    (staged : Unit → Option CandidateCredentials)
    (authenticated : peer.mutualAuthentication = true) (operator : peer.identity.role = .operator)
    (target : request.target = active.target) (alreadyActive : request.desiredGeneration = active.publicMaterial) :
    rotate active peer request staged = (active, .ok active.publicMaterial) := by
  simp [rotate, authenticated, operator, target, alreadyActive]

structure ExistingConnection where
  handshakeGeneration : CredentialGeneration

def beginHandshake (active : ActiveCredentials) : ExistingConnection :=
  { handshakeGeneration := active.publicMaterial }

def sessionCanResume (connection : ExistingConnection) (active : ActiveCredentials) : Bool :=
  connection.handshakeGeneration == active.publicMaterial

theorem previous_generation_requires_a_fresh_handshake (connection : ExistingConnection)
    (active : ActiveCredentials) (obsolete : connection.handshakeGeneration ≠ active.publicMaterial) :
    sessionCanResume connection active = false ∧
      (beginHandshake active).handshakeGeneration = active.publicMaterial := by
  simp [sessionCanResume, beginHandshake, obsolete]

/-- An in-flight call retains the credential set acquired at entry. A new call
    snapshots the single active set, including both chains for a Gateway. -/
def acquireWorkCredentials (active : ActiveCredentials) : ActiveCredentials := active

theorem installed_rotation_is_atomic_for_new_work (active : ActiveCredentials)
    (peer : AuthenticatedPeer) (request : RotationRequest) (candidate : CandidateCredentials)
    (authenticated : peer.mutualAuthentication = true) (operator : peer.identity.role = .operator)
    (target : request.target = active.target) (changed : request.desiredGeneration ≠ active.publicMaterial)
    (wellFormed : validCandidate candidate active.target = true)
    (generationMatches : candidate.set.publicMaterial = request.desiredGeneration) :
    let reply := rotate active peer request (fun () => some candidate)
    acquireWorkCredentials reply.1 = candidate.set ∧
      reply.2 = .ok request.desiredGeneration := by
  simp [rotate, acquireWorkCredentials, authenticated, operator, target, changed, wellFormed, generationMatches]

end Hitch.Operations
