import Hitch.Topology
import Hitch.Health

/-! Default three-voter availability, Gateway readiness and command startup. -/

namespace Hitch.Operations

open Hitch.Topology (Voter Reports)

private def indicator (present : Bool) : Nat := if present then 1 else 0

def voterCount (reachable : Reports) : Nat :=
  indicator reachable.first + indicator reachable.second + indicator reachable.third

def canAcknowledge (reachable : Reports) (durableLocalApply : Bool) : Bool :=
  reachable.quorum && durableLocalApply

def canServeFreshRead (reachable : Reports) (appliedReadBarrier : Bool) : Bool :=
  reachable.quorum && appliedReadBarrier

theorem minority_cannot_acknowledge_or_serve_fresh_read (reachable : Reports)
    (minority : voterCount reachable < 2) (applied barrier : Bool) :
    canAcknowledge reachable applied = false ∧ canServeFreshRead reachable barrier = false := by
  have noQuorum : reachable.quorum = false := by
    rcases reachable with ⟨first, second, third⟩
    cases first <;> cases second <;> cases third <;>
      simp [voterCount, indicator, Topology.Reports.quorum] at minority ⊢
  simp [canAcknowledge, canServeFreshRead, noQuorum]

inductive Deployment where
  | direct
  | singleGateway
  | redundantGateway

def gatewayCount : Deployment → Nat
  | .direct => 0
  | .singleGateway => 1
  | .redundantGateway => 2

def healthyGatewayCount (deployment : Deployment) (oneLost : Bool) : Nat :=
  gatewayCount deployment - indicator oneLost

def clientPathAvailable (deployment : Deployment) (stores : Reports)
    (oneGatewayLost : Bool) : Bool :=
  stores.quorum &&
    match deployment with
    | .direct => true
    | .singleGateway | .redundantGateway => decide (0 < healthyGatewayCount deployment oneGatewayLost)

theorem default_profiles_survive_one_store_failure (deployment : Deployment) (failed : Voter) :
    clientPathAvailable deployment (Reports.full.remove failed) false = true := by
  cases deployment <;> cases failed <;> decide

theorem gateway_failure_behavior (failed : Voter) :
    clientPathAvailable .direct (Reports.full.remove failed) true = true ∧
    clientPathAvailable .singleGateway (Reports.full.remove failed) true = false ∧
    clientPathAvailable .redundantGateway (Reports.full.remove failed) true = true := by
  cases failed <;> decide

structure GatewayHealth where
  running : Bool
  listening : Bool
  latestProbe : Bool

def catalogProbe (reachable : Reports) (mutualTLS fresh withinDeadline : Bool) : Bool :=
  reachable.quorum && mutualTLS && fresh && withinDeadline

def GatewayHealth.probe (current : GatewayHealth) (reachable : Reports)
    (mutualTLS fresh withinDeadline : Bool) : GatewayHealth :=
  { current with latestProbe := catalogProbe reachable mutualTLS fresh withinDeadline }

def GatewayHealth.bind (current : GatewayHealth) (bindSucceeded : Bool) : GatewayHealth :=
  { current with
    listening := current.listening || (current.running && current.latestProbe && bindSucceeded) }

def GatewayHealth.ready (current : GatewayHealth) : Bool :=
  current.running && current.listening && current.latestProbe

theorem gateway_needs_catalog_discovery_to_bind (current : GatewayHealth)
    (notListening : current.listening = false) (noDiscovery : current.latestProbe = false)
    (bindSucceeded : Bool) : (current.bind bindSucceeded).listening = false := by
  simp [GatewayHealth.bind, notListening, noDiscovery]

theorem gateway_needs_listener_and_probe (current : GatewayHealth)
    (ready : current.ready = true) :
    current.listening = true ∧ current.latestProbe = true := by
  simp [GatewayHealth.ready] at ready
  exact ⟨ready.1.2, ready.2⟩

theorem failed_catalog_probe_withdraws_readiness (current : GatewayHealth)
    (reachable : Reports) (mutualTLS fresh withinDeadline : Bool)
    (failed : catalogProbe reachable mutualTLS fresh withinDeadline = false) :
    let next := current.probe reachable mutualTLS fresh withinDeadline
    next.ready = false ∧ next.listening = current.listening ∧ next.running = current.running := by
  simp [GatewayHealth.probe, GatewayHealth.ready, failed]

theorem subsequent_success_restores_readiness (current : GatewayHealth)
    (running : current.running = true) (listening : current.listening = true)
    (reachable : Reports) (mutualTLS fresh withinDeadline : Bool)
    (success : catalogProbe reachable mutualTLS fresh withinDeadline = true) :
    (current.probe reachable mutualTLS fresh withinDeadline).ready = true := by
  simp [GatewayHealth.probe, GatewayHealth.ready, running, listening, success]

/-- HP-02. A Store publishes its listener only after local recovery.
    The admission gate can close independently of the listener. -/
def storeStatus (route : Health.Route) (bound admitting draining : Bool) : Nat :=
  Health.status route .get true (bound && admitting) draining true

/-- The most recent check is the authenticated lookup shared by probes. -/
def GatewayHealth.status (current : GatewayHealth) (route : Health.Route) (draining : Bool) : Nat :=
  Health.status route .get current.running current.listening draining current.latestProbe

theorem store_ready_iff (bound admitting draining : Bool) :
    storeStatus .ready bound admitting draining = 204 ↔ bound ∧ admitting ∧ ¬draining := by
  simp [storeStatus, Health.ready_iff, and_assoc]

theorem gateway_ready_iff (g : GatewayHealth) (draining : Bool) :
    g.status .ready draining = 204 ↔ g.ready ∧ ¬draining := by
  simp [GatewayHealth.status, GatewayHealth.ready, Health.ready_iff, and_assoc, and_comm,
    and_left_comm]

theorem probes_during_drain (g : GatewayHealth) (running : g.running = true)
    (bound admitting : Bool) :
    storeStatus .live bound admitting true = 204 ∧ storeStatus .ready bound admitting true = 503 ∧
    g.status .live true = 204 ∧ g.status .ready true = 503 := by
  simp [storeStatus, GatewayHealth.status, Health.status, running]

/-- Store peer discovery has its own visibility gate to permit bootstrap before quorum.
    DNS and local recovery are deployment inputs, independent of this Store's client readiness. -/
def peerReachable (publishedDNS recovered validIdentity : Bool) : Bool :=
  publishedDNS && recovered && validIdentity

theorem recovered_peer_reachable_before_quorum :
    (Reports.empty.add .first).quorum = false ∧ peerReachable true true true = true := by
  decide

inductive Command where
  | store
  | gateway
  | backup
  | verifyRestore
  deriving DecidableEq

inductive StartupError where
  | unexpectedArguments
  | invalidVariableName (name : String)
  | missingVariable (name : String)
  | invalidValue (name : String)
  deriving DecidableEq

structure Setting (Value : Type) where
  name : String
  owner : Command
  purpose : String
  format : String
  default : Option Value
  parse : String → Option Value

abbrev Environment := String → Option String

def readSetting (setting : Setting Value) (env : Environment) : Except StartupError Value :=
  if !setting.name.startsWith "HITCH_" then
    .error (.invalidVariableName setting.name)
  else
    match env setting.name with
    | some raw =>
      match setting.parse raw with
      | some value => .ok value
      | none => .error (.invalidValue setting.name)
    | none =>
      match setting.default with
      | some value => .ok value
      | none => .error (.missingVariable setting.name)

def readSettings (env : Environment) : List (Setting Value) → Except StartupError (List Value)
  | [] => .ok []
  | setting :: rest =>
    match readSetting setting env with
    | .error err => .error err
    | .ok value =>
      match readSettings env rest with
      | .error err => .error err
      | .ok values => .ok (value :: values)

/-- Storage/listener effects consume this result, so an error cannot produce a startup plan. -/
structure StartupPlan (Value : Type) where
  command : Command
  values : List Value

def startup (command : Command) (args : List String) (env : Environment)
    (schema : List (Setting Value)) : Except StartupError (StartupPlan Value) :=
  match args with
  | [] =>
    match readSettings env (schema.filter (fun setting => setting.owner == command)) with
    | .error err => .error err
    | .ok values => .ok { command, values }
  | _ :: _ => .error .unexpectedArguments

theorem startup_rejects_all_arguments (command : Command) (arg : String) (args : List String)
    (env : Environment) (schema : List (Setting Value)) :
    startup command (arg :: args) env schema = .error .unexpectedArguments :=
  rfl

theorem missing_required_setting_fails (setting : Setting Value) (env : Environment)
    (validName : setting.name.startsWith "HITCH_" = true) (absent : env setting.name = none)
    (required : setting.default = none) :
    readSetting setting env = .error (.missingVariable setting.name) := by
  simp [readSetting, validName, absent, required]

theorem default_applies_only_when_unset (setting : Setting Value) (env : Environment)
    (validName : setting.name.startsWith "HITCH_" = true) (absent : env setting.name = none)
    (hasDefault : setting.default = some value) :
    readSetting setting env = .ok value := by
  simp [readSetting, validName, absent, hasDefault]

theorem invalid_explicit_value_never_uses_default (setting : Setting Value) (env : Environment)
    (validName : setting.name.startsWith "HITCH_" = true) (present : env setting.name = some raw)
    (badParse : setting.parse raw = none) :
    readSetting setting env = .error (.invalidValue setting.name) := by
  simp [readSetting, validName, present, badParse]

theorem configured_value_overrides_default (setting : Setting Value) (env : Environment)
    (validName : setting.name.startsWith "HITCH_" = true) (present : env setting.name = some raw)
    (goodParse : setting.parse raw = some value) :
    readSetting setting env = .ok value := by
  simp [readSetting, validName, present, goodParse]

theorem settings_succeed_only_after_each_value_is_validated (env : Environment)
    (schema : List (Setting Value)) (values : List Value)
    (started : readSettings env schema = .ok values) (setting : Setting Value)
    (included : setting ∈ schema) :
    ∃ value, readSetting setting env = .ok value := by
  induction schema generalizing values with
  | nil => simp at included
  | cons first rest ih =>
    cases firstResult : readSetting first env with
    | error err => simp [readSettings, firstResult] at started
    | ok firstValue =>
      cases restResult : readSettings env rest with
      | error err => simp [readSettings, firstResult, restResult] at started
      | ok restValues =>
        rcases List.mem_cons.mp included with rfl | included
        · exact ⟨firstValue, firstResult⟩
        · exact ih restValues restResult included

theorem startup_checks_all_settings_for_the_command (command : Command)
    (env : Environment) (schema : List (Setting Value)) (plan : StartupPlan Value)
    (started : startup command [] env schema = .ok plan) (setting : Setting Value)
    (included : setting ∈ schema) (belongs : setting.owner = command) :
    ∃ value, readSetting setting env = .ok value := by
  have selected : setting ∈ schema.filter (fun entry => entry.owner == command) := by
    simp [List.mem_filter, included, belongs]
  cases checked : readSettings env (schema.filter (fun entry => entry.owner == command)) with
  | error err => simp [startup, checked] at started
  | ok values => exact settings_succeed_only_after_each_value_is_validated env _ values checked setting selected

end Hitch.Operations
