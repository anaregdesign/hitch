import Hitch.Storage

/-! Generic `active_protocol_version` quorum gate, storage compatibility windows,
    downgrade rejection, and mixed-version Raft/snapshot decoding safety for
    rolling cluster upgrades. -/

set_option autoImplicit false

namespace Hitch.Operations.Upgrade

structure ProtocolWindow where
  minProtocol : Nat
  maxProtocol : Nat
  deriving DecidableEq, Repr

def ProtocolWindow.valid (window : ProtocolWindow) : Bool :=
  decide (window.minProtocol ≤ window.maxProtocol)

def ProtocolWindow.supports (window : ProtocolWindow) (version : Nat) : Bool :=
  decide (window.minProtocol ≤ version ∧ version ≤ window.maxProtocol)

structure CompatWindow where
  minCompat : Nat
  maxCompat : Nat
  deriving DecidableEq, Repr

def CompatWindow.valid (window : CompatWindow) : Bool :=
  decide (window.minCompat ≤ window.maxCompat)

def CompatWindow.supports (window : CompatWindow) (format : Nat) : Bool :=
  decide (window.minCompat ≤ format ∧ format ≤ window.maxCompat)

def reopenStorageEnvelope (window : CompatWindow) (onDiskCompat : Nat) : Bool :=
  window.valid && window.supports onDiskCompat

theorem storage_envelope_reopens_supported_and_rejects_downgrade
    (window : CompatWindow) (onDiskCompat : Nat) :
    (window.minCompat ≤ onDiskCompat ∧ onDiskCompat ≤ window.maxCompat →
      reopenStorageEnvelope window onDiskCompat = true) ∧
    (window.maxCompat < onDiskCompat →
      reopenStorageEnvelope window onDiskCompat = false) := by
  refine ⟨?_, ?_⟩
  · intro ⟨geMin, leMax⟩
    have validWin : window.minCompat ≤ window.maxCompat := Nat.le_trans geMin leMax
    simp [reopenStorageEnvelope, CompatWindow.valid, CompatWindow.supports,
      validWin, geMin, leMax]
  · intro downgraded
    have notLe : ¬ (onDiskCompat ≤ window.maxCompat) := Nat.not_le.mpr downgraded
    simp [reopenStorageEnvelope, CompatWindow.supports, notLe]

def v050StoreCompatibility : Nat := 5

theorem v050_storage_compatibility_is_singleton_window (onDiskCompat : Nat) :
    reopenStorageEnvelope ⟨v050StoreCompatibility, v050StoreCompatibility⟩ onDiskCompat =
      decide (onDiskCompat = v050StoreCompatibility) := by
  by_cases eqCompat : onDiskCompat = v050StoreCompatibility
  · subst eqCompat
    simp [reopenStorageEnvelope, CompatWindow.valid, CompatWindow.supports]
  · have notBoth : ¬ (v050StoreCompatibility ≤ onDiskCompat ∧
        onDiskCompat ≤ v050StoreCompatibility) := by omega
    simp [reopenStorageEnvelope, CompatWindow.valid, CompatWindow.supports, eqCompat, notBoth]

structure VoterCapabilities where
  storeId : Nat
  protocol : ProtocolWindow
  storage : CompatWindow
  deriving DecidableEq, Repr

structure ClusterProtocolState where
  activeProtocolVersion : Nat
  voters : List VoterCapabilities
  deriving DecidableEq, Repr

def ClusterProtocolState.allVotersSupportActive (state : ClusterProtocolState) : Prop :=
  ∀ voter ∈ state.voters, voter.protocol.supports state.activeProtocolVersion = true

def admitsVoterJoin (activeProtocolVersion : Nat) (voter : VoterCapabilities) : Bool :=
  voter.protocol.valid && voter.storage.valid &&
    voter.protocol.supports activeProtocolVersion

private def upsertVoter (voters : List VoterCapabilities) (incoming : VoterCapabilities) :
    List VoterCapabilities :=
  if voters.any (fun existing => existing.storeId == incoming.storeId) then
    voters.map fun existing =>
      if existing.storeId == incoming.storeId then incoming else existing
  else
    incoming :: voters

def registerOrRejoinVoter (state : ClusterProtocolState) (voter : VoterCapabilities) :
    Option ClusterProtocolState :=
  if admitsVoterJoin state.activeProtocolVersion voter then
    some { state with voters := upsertVoter state.voters voter }
  else
    none

theorem downgraded_voter_rejected (state : ClusterProtocolState) (voter : VoterCapabilities)
    (unsupported : voter.protocol.maxProtocol < state.activeProtocolVersion ∨
      state.activeProtocolVersion < voter.protocol.minProtocol) :
    registerOrRejoinVoter state voter = none := by
  have notSupports : voter.protocol.supports state.activeProtocolVersion = false := by
    unfold ProtocolWindow.supports
    rcases unsupported with tooOld | tooNew
    · exact decide_eq_false (fun both => Nat.not_le.mpr tooOld both.2)
    · exact decide_eq_false (fun both => Nat.not_le.mpr tooNew both.1)
  simp [registerOrRejoinVoter, admitsVoterJoin, notSupports]

theorem register_or_rejoin_preserves_active_and_support (state next : ClusterProtocolState)
    (incoming : VoterCapabilities)
    (invariant : state.allVotersSupportActive)
    (admitted : registerOrRejoinVoter state incoming = some next) :
    next.activeProtocolVersion = state.activeProtocolVersion ∧
      next.allVotersSupportActive := by
  unfold registerOrRejoinVoter at admitted
  split at admitted
  · rename_i okJoin
    cases Option.some.inj admitted
    have incomingSupports : incoming.protocol.supports state.activeProtocolVersion = true :=
      (Bool.and_eq_true_iff.mp okJoin).2
    refine ⟨rfl, ?_⟩
    intro voter member
    dsimp only at member ⊢
    unfold upsertVoter at member
    split at member
    · obtain ⟨orig, origMem, mapped⟩ := List.mem_map.mp member
      by_cases sameId : orig.storeId == incoming.storeId
      · simp [sameId] at mapped
        subst mapped
        exact incomingSupports
      · simp [sameId] at mapped
        subst mapped
        exact invariant orig origMem
    · rcases List.mem_cons.mp member with rfl | oldMem
      · exact incomingSupports
      · exact invariant voter oldMem
  · simp at admitted

theorem rolling_restart_widens_voter_without_advancing_active (state : ClusterProtocolState)
    (storeId V : Nat) (storage : CompatWindow)
    (atVersionV : state.activeProtocolVersion = V)
    (validStorage : storage.valid = true) :
    let upgradedVoter : VoterCapabilities := ⟨storeId, ⟨V, V + 1⟩, storage⟩
    ∃ next, registerOrRejoinVoter state upgradedVoter = some next ∧
      next.activeProtocolVersion = V := by
  intro upgradedVoter
  have joinOk : admitsVoterJoin state.activeProtocolVersion upgradedVoter = true := by
    subst atVersionV
    simp [admitsVoterJoin, upgradedVoter, ProtocolWindow.valid, ProtocolWindow.supports,
      validStorage]
  refine ⟨{ state with voters := upsertVoter state.voters upgradedVoter }, ?_, atVersionV⟩
  simp [registerOrRejoinVoter, joinOk]

def advanceProtocolVersion (state : ClusterProtocolState) (targetVersion : Nat)
    (catalogQuorumCommitted : Bool) : Option ClusterProtocolState :=
  if catalogQuorumCommitted && !state.voters.isEmpty &&
      decide (state.activeProtocolVersion ≤ targetVersion) &&
      state.voters.all (fun voter => voter.protocol.supports targetVersion) then
    some { state with activeProtocolVersion := targetVersion }
  else
    none

inductive ProtocolStep : ClusterProtocolState → ClusterProtocolState → Prop where
  | register (state next : ClusterProtocolState) (voter : VoterCapabilities)
      (ok : registerOrRejoinVoter state voter = some next) :
      ProtocolStep state next
  | advance (state next : ClusterProtocolState) (target : Nat) (quorum : Bool)
      (ok : advanceProtocolVersion state target quorum = some next) :
      ProtocolStep state next

theorem active_protocol_version_monotone (state next : ClusterProtocolState)
    (step : ProtocolStep state next) :
    state.activeProtocolVersion ≤ next.activeProtocolVersion := by
  cases step with
  | register voter ok =>
    unfold registerOrRejoinVoter at ok
    split at ok
    · cases Option.some.inj ok
      exact Nat.le_refl _
    · simp at ok
  | advance target quorum ok =>
    unfold advanceProtocolVersion at ok
    split at ok
    · rename_i guards
      cases Option.some.inj ok
      have leTarget : decide (state.activeProtocolVersion ≤ target) = true := by
        rcases Bool.and_eq_true_iff.mp guards with ⟨left3, _⟩
        exact (Bool.and_eq_true_iff.mp left3).2
      exact of_decide_eq_true leTarget
    · simp at ok

theorem advance_protocol_requires_every_registered_voter (state next : ClusterProtocolState)
    (targetVersion : Nat) (quorum : Bool)
    (advanced : advanceProtocolVersion state targetVersion quorum = some next) :
    quorum = true ∧
      state.voters ≠ [] ∧
      state.activeProtocolVersion ≤ targetVersion ∧
      next.activeProtocolVersion = targetVersion ∧
      next.allVotersSupportActive := by
  unfold advanceProtocolVersion at advanced
  split at advanced
  · rename_i guards
    cases Option.some.inj advanced
    rcases Bool.and_eq_true_iff.mp guards with ⟨left3, allSupport⟩
    rcases Bool.and_eq_true_iff.mp left3 with ⟨left2, leDec⟩
    rcases Bool.and_eq_true_iff.mp left2 with ⟨qTrue, nonEmptyB⟩
    have nonEmpty : state.voters ≠ [] := by
      intro nilVoters
      simp [nilVoters] at nonEmptyB
    refine ⟨qTrue, nonEmpty, of_decide_eq_true leDec, rfl, ?_⟩
    intro voter member
    exact List.all_eq_true.mp allSupport voter member
  · simp at advanced

theorem unupgraded_voter_blocks_premature_activation (state : ClusterProtocolState)
    (voter : VoterCapabilities) (targetVersion : Nat) (quorum : Bool)
    (registered : voter ∈ state.voters)
    (lagsBehind : voter.protocol.maxProtocol < targetVersion) :
    advanceProtocolVersion state targetVersion quorum = none := by
  have notSupported : voter.protocol.supports targetVersion = false :=
    decide_eq_false (fun both => Nat.not_le.mpr lagsBehind both.2)
  have notAll : state.voters.all (fun v => v.protocol.supports targetVersion) = false :=
    Bool.eq_false_iff.mpr fun allOk => by
      have vOk := List.all_eq_true.mp allOk voter registered
      simp [notSupported] at vOk
  simp [advanceProtocolVersion, notAll]

def monolithicCheckpointFormat : Nat := 5
def chunkedCheckpointFormat : Nat := 6

structure GatedRaftCommand (Payload : Type) where
  envelopeProtocol : Nat
  minRequiredProtocol : Nat
  payload : Payload
  deriving DecidableEq, Repr

structure GatedSnapshotArtifact (SnapshotPayload : Type) where
  format : Nat
  envelopeProtocol : Nat
  minRequiredProtocol : Nat
  payload : SnapshotPayload
  deriving DecidableEq, Repr

def leaderMayEmitCommand {P : Type} (activeProtocolVersion : Nat)
    (cmd : GatedRaftCommand P) : Bool :=
  decide (cmd.envelopeProtocol = activeProtocolVersion ∧
    cmd.minRequiredProtocol ≤ activeProtocolVersion)

def leaderMayEmitSnapshot {S : Type} (activeProtocolVersion : Nat)
    (snap : GatedSnapshotArtifact S) : Bool :=
  decide (snap.envelopeProtocol = activeProtocolVersion ∧
    snap.minRequiredProtocol ≤ activeProtocolVersion)

def voterDecodeCommand {P : Type} (voter : VoterCapabilities)
    (cmd : GatedRaftCommand P) : Option P :=
  if voter.protocol.supports cmd.envelopeProtocol &&
      decide (cmd.minRequiredProtocol ≤ voter.protocol.maxProtocol) then
    some cmd.payload
  else
    none

def voterDecodeSnapshot {S : Type} (voter : VoterCapabilities)
    (snap : GatedSnapshotArtifact S) : Option S :=
  if voter.protocol.supports snap.envelopeProtocol &&
      decide (snap.minRequiredProtocol ≤ voter.protocol.maxProtocol) then
    some snap.payload
  else
    none

theorem upgraded_leader_gates_v6_snapshot_until_activation {S : Type}
    (V : Nat) (snap : GatedSnapshotArtifact S)
    (requiresNextProtocol : V + 1 ≤ snap.minRequiredProtocol) :
    leaderMayEmitSnapshot V snap = false := by
  unfold leaderMayEmitSnapshot
  exact decide_eq_false (fun both => by omega)

theorem mixed_quorum_decodes_commands_and_snapshots_identically {P S : Type}
    (state : ClusterProtocolState)
    (invariant : state.allVotersSupportActive)
    (cmd : GatedRaftCommand P) (snap : GatedSnapshotArtifact S)
    (cmdAllowed : leaderMayEmitCommand state.activeProtocolVersion cmd = true)
    (snapAllowed : leaderMayEmitSnapshot state.activeProtocolVersion snap = true) :
    (∀ voter ∈ state.voters, voterDecodeCommand voter cmd = some cmd.payload) ∧
      (∀ voter ∈ state.voters, voterDecodeSnapshot voter snap = some snap.payload) ∧
      (∀ v1 ∈ state.voters, ∀ v2 ∈ state.voters,
        voterDecodeCommand v1 cmd = voterDecodeCommand v2 cmd ∧
        voterDecodeSnapshot v1 snap = voterDecodeSnapshot v2 snap) := by
  obtain ⟨cmdEnvEq, cmdMinLe⟩ :
      cmd.envelopeProtocol = state.activeProtocolVersion ∧
        cmd.minRequiredProtocol ≤ state.activeProtocolVersion :=
    of_decide_eq_true cmdAllowed
  obtain ⟨snapEnvEq, snapMinLe⟩ :
      snap.envelopeProtocol = state.activeProtocolVersion ∧
        snap.minRequiredProtocol ≤ state.activeProtocolVersion :=
    of_decide_eq_true snapAllowed
  have decodeCmdAll : ∀ voter ∈ state.voters, voterDecodeCommand voter cmd = some cmd.payload := by
    intro voter member
    have supActive := invariant voter member
    have activeLeMax : state.activeProtocolVersion ≤ voter.protocol.maxProtocol :=
      (of_decide_eq_true supActive).2
    have minLeMax : cmd.minRequiredProtocol ≤ voter.protocol.maxProtocol :=
      Nat.le_trans cmdMinLe activeLeMax
    have supEnv : voter.protocol.supports cmd.envelopeProtocol = true := by
      simpa [cmdEnvEq] using supActive
    simp [voterDecodeCommand, supEnv, minLeMax]
  have decodeSnapAll : ∀ voter ∈ state.voters, voterDecodeSnapshot voter snap = some snap.payload := by
    intro voter member
    have supActive := invariant voter member
    have activeLeMax : state.activeProtocolVersion ≤ voter.protocol.maxProtocol :=
      (of_decide_eq_true supActive).2
    have minLeMax : snap.minRequiredProtocol ≤ voter.protocol.maxProtocol :=
      Nat.le_trans snapMinLe activeLeMax
    have supEnv : voter.protocol.supports snap.envelopeProtocol = true := by
      simpa [snapEnvEq] using supActive
    simp [voterDecodeSnapshot, supEnv, minLeMax]
  refine ⟨decodeCmdAll, decodeSnapAll, ?_⟩
  intro v1 mem1 v2 mem2
  rw [decodeCmdAll v1 mem1, decodeCmdAll v2 mem2, decodeSnapAll v1 mem1, decodeSnapAll v2 mem2]
  exact ⟨rfl, rfl⟩

end Hitch.Operations.Upgrade
