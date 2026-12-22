import Lean
import Hitch.TopicLifecycle
import Hitch.KeyspaceConfig
import Hitch.Batch
import Hitch.Streaming
import Hitch.Handoff
import Hitch.AssignmentBatch
import Hitch.SubscriptionSet
import Hitch.SubscriptionBudget
import Hitch.SubscriptionGrant
import Hitch.Operations.OnlineBackup
import Hitch.Operations.Deployment

/-! Emit executable model predictions and their inputs together. The Go tests
    consume these cases using the same checkout's SDK and Store packages. -/

open Lean Hitch.KV Hitch.KeyspaceConfig Hitch.Operations.OnlineBackup
open Hitch.Topology (mergeVotersAligned)

private def app : Keyspace := ⟨[97,112,112], by decide⟩

private def selectors : List Json := Id.run do
  let ascii := (List.range 128).map fun i => String.singleton (Char.ofNat i)
  let limits := [63,64,65].map fun n => String.ofList (List.replicate n 'a')
  let names := ascii ++ ascii.map ("a" ++ ·) ++ limits ++ ["","é","あ","aa-1","a.b","a/b","_a"]
  let suffixes := ["", "00", "01", "fF", "0", "FG", "00:01"]
  let splits := ["app", "a.b", "!", "あ"].flatMap fun s => suffixes.map (s ++ ":" ++ ·)
  let order := ["app:00,app:01", "app:00,app:00", "app:01,app:00"]
  return (names ++ splits ++ order).map fun value =>
    let b := utf8Bytes value
    Json.mkObj [("input",toJson value),("name",toJson (selectKeyspace b).isSome),
      ("split",toJson (parseBootstrapSplits (some b)).isSome)]

private def positions : List Json :=
  [false,true].flatMap fun exclusive => [0,1,16383,16384,16385].map fun n =>
    let key := List.replicate n (0 : Hitch.KV.Byte)
    let p := if exclusive then ScanPosition.afterRecord key else .atBoundary key
    let result := checkScanToken 1 app ⟨none,none⟩ ⟨1,app,⟨none,none⟩,p⟩
    Json.mkObj [("exclusive",toJson exclusive),("length",toJson n),("ok",toJson result.isSome)]

private def ranges : List Json := Id.run do
  let mut rows := []
  for cut in ([0,1,2,127,255] : List Hitch.KV.Byte) do
    for start in ([none, some 0, some 1] : List (Option Hitch.KV.Byte)) do
      for stop in ([none, some 0, some 1, some 2] : List (Option Hitch.KV.Byte)) do
        let b : ScanBounds := ⟨start.map (fun x => [x]), stop.map (fun x => [x])⟩
        if scanBoundsValid b then
          let anchors := match guardedStart b with
            | none => []
            | some first => if first < [cut] ∧ scanContains b [cut] then [first, [cut]] else [first]
          rows := Json.mkObj [("start",toJson (start.map Fin.val)),("stop",toJson (stop.map Fin.val)),
            ("cut",toJson cut.val), ("anchors",toJson (anchors.flatten.map Fin.val))] :: rows
  return rows.reverse

private def budgets : List Json := Id.run do
  let mut rows := []
  for (count,size) in [(0,0),(1,0),(1,524287),(1,524288),(1,524289),(127,0),(128,0),(129,0)] do
    let writes := (List.range count).map fun i =>
      Write.mk [Fin.ofNat 256 i] (.put (List.replicate size 0))
    let req : Hitch.KV.Request := ⟨app,[],writes⟩
    -- These shapes all encode below 4 MiB. Wire limits are exercised separately.
    let code := match coordinatorApply (fun _ => ()) req (size + 4096) with
      | .ok _ => "ok"
      | .error .overflow => "resource_exhausted"
      | .error .malformed => "invalid_argument"
      | .error .unauthorized => "unauthorized"
    rows := Json.mkObj [("count",toJson count),("size",toJson size),("code",toJson code)] :: rows
  return rows.reverse

private def watches : List Json := Id.run do
  let mut rows := []
  for age in [0,25,1000] do
    for now in [100,114,115,116,1089,1090] do
      for tail in [9,10] do
        for narrow in [false,true] do
          let wake := Hitch.Messaging.Stream.replayRecheck 90 age 9 now tail narrow
          rows := Json.mkObj [("age",toJson age),("now",toJson now),("tail",toJson tail),
            ("narrow",toJson narrow),("wake",toJson wake)] :: rows
  return rows.reverse

private def pins (high : Nat) : Json := Id.run do
  let mut catalog : BackupCatalog := ⟨high,[]⟩
  let mut steps := []
  for (id,now,ttl) in [("aaaaaaaaaaaaaaaa",1000,5000),("bbbbbbbbbbbbbbbb",1001,5000),
      ("aaaaaaaaaaaaaaaa",1002,7000),("aaaaaaaaaaaaaaaa",5999,5000),("aaaaaaaaaaaaaaaa",6000,5000)] do
    let out := beginOnlineBackup catalog id now ttl
    let pin := out.map Prod.snd
    if let some (next,_) := out then catalog := next
    steps := Json.mkObj [("id",toJson id),("now",toJson now),("ttl",toJson ttl),
      ("cut",toJson (pin.map BackupPin.backupTs)),("expiry",toJson (pin.map BackupPin.expiresAt)),
      ("high",toJson catalog.highWater)] :: steps
  return Json.mkObj [("initial",toJson high),("steps",toJson steps.reverse)]

private def frames : List Json :=
  [0,109,110].flatMap fun f => [[],[99],[0,255]].map fun v =>
    let frame := Hitch.Operations.Backup.digestRecordFrame f (physical app [98]) v
    Json.mkObj [("family",toJson f.val),("value",toJson (v.map Fin.val)),
      ("frame",toJson (frame.map Fin.val))]

private def placements : List Json := Id.run do
  let mut rows := []
  let left : Hitch.Topology.Voter → Nat := fun | .first => 1 | .second => 2 | .third => 3
  for a in [1:5] do
    for b in [1:5] do
      for c in [1:5] do
        if a != b && b != c && a != c then
          let ok := mergeVotersAligned left (fun | .first => a | .second => b | .third => c)
          rows := Json.mkObj [("stores",toJson [a,b,c]),("ok",toJson ok)] :: rows
  return rows.reverse

/-- All nonempty sequences of at most four keys from a,b | c,d. Key d
    is absent. Resolution order between shards is unconstrained. -/
private def batches : List Json := Id.run do
  let alphabet : List Hitch.KV.Byte := [97,98,99,100]
  let mut inputs := [[]]
  let mut rows := []
  for _ in [:4] do
    inputs := inputs.flatMap fun xs => alphabet.map fun k => k :: xs
    for keys in inputs do
      let participants := alphabet.filter (· ∈ keys)
      let left := (participants.filter (· < 99)).map (fun k => [k])
      let right := (participants.filter (· ≥ 99)).map (fun k => [k])
      let cross := !left.isEmpty && !right.isEmpty
      let validate := decide (Hitch.Batch.dispatch cross false false = .validate)
      let split := decide (Hitch.Batch.dispatch cross true false = .split)
      let decision := if validate then some (Terminal.committed 20) else none
      let targets := Hitch.Batch.targets decision left [right]
      rows := Json.mkObj [("keys", toJson (keys.map Fin.val)),
        ("results", toJson (keys.map fun k => if k = 100 then 0 else k.val)),
        ("split", toJson split), ("validate", toJson validate),
        ("targets", toJson (targets.flatten.map Fin.val))] :: rows
  return rows.reverse

private def handoffs : List Json := Id.run do
  let mut rows := []
  let owner : Hitch.Handoff.Evidence := ⟨1, 1, 0, 1, 1⟩
  for drained in [false, true] do
    let before : Hitch.Handoff.State := ⟨some owner, 1, 30030,
      if drained then 4 else 0, if drained then [] else [1], if drained then some 1 else none⟩
    for now in [30029, 30030, 30031] do
      for principal in [1, 2, 3] do
        for consumer in [1, 2] do
          for generation in [0, 1] do
            for incarnation in [1, 2] do
              for epoch in [0, 1, 2] do
                let evidence := { owner with principal, consumer, generation, incarnation, epoch }
                let result := Hitch.Handoff.release before evidence now (principal != 3)
                let after := result.getD before
                rows := Json.mkObj [("drained", toJson drained), ("now", toJson now),
                  ("principal", toJson principal), ("consumer", toJson consumer),
                  ("generation", toJson generation), ("incarnation", toJson incarnation),
                  ("epoch", toJson epoch), ("accepted", toJson result.isSome),
                  ("next", toJson after.next), ("finalEpoch", toJson after.epoch),
                  ("deadline", toJson after.deadline), ("owned", toJson after.owner.isSome),
                  ("tokens", toJson after.tokens.length), ("receipt", toJson after.receipt.isSome),
                  ("pin", toJson (Hitch.Handoff.pinMatches (some 1) after)),
                  ("available", toJson (Hitch.Handoff.available after now))] :: rows
  return rows

open Lean

open Hitch.SubscriptionSet in
private def grants : List Json := Id.run do
  let mut rows := []
  for attached in [false,true] do
    for pending in [false,true] do
      for held in [false,true] do
        for parked in [false,true] do
          for frames in [0,1,8] do
            for events in [0,1,8] do
              for bytes in [0,328191,328192,4194304] do
                let m : Grant.Request := ⟨attached,pending,held,parked,⟨1,1,328192⟩⟩
                let result := Grant.grant ⟨frames,events,bytes⟩ m
                rows := Json.mkObj [("attached",toJson attached), ("pending",toJson pending),
                  ("held",toJson held),("parked",toJson parked),("frames",toJson frames),
                  ("events",toJson events),("bytes",toJson bytes),("ok",toJson result.isSome)] :: rows
  return rows

open Hitch.SubscriptionSet in
private def setCases : List Json := Id.run do
  let mut rows := []
  for start in [0,1,2] do
    for parked in [0,1,2,3] do
      for events in [0,1,2,3] do
        for bytes in [0,4,8,12] do
          for frames in [0,1,2] do
            let free : Cost := ⟨frames,events,bytes⟩
            let cost := fun i => Cost.mk 1 (i+1) ((3-i)*4)
            let eligible := fun i => i != parked && fits free (cost i)
            let order := [0,1,2].mergeSort (fun a b => distance 3 start a ≤ distance 3 start b)
            let winner := (order.find? eligible).getD 3
            let after := if winner = 3 then free else debit free (cost winner)
            rows := Json.mkObj [("start",toJson start), ("parked",toJson parked),
              ("frames",toJson frames), ("events",toJson events), ("bytes",toJson bytes),
              ("winner",toJson winner), ("free",toJson [after.frames,after.events,after.bytes])] :: rows
  return rows

open Hitch.SubscriptionSet in
private def returns : List Json := Id.run do
  let mut rows := []
  for held in [false,true] do
    for seq in [0,1,2,2^64-1] do
      for frame in [0,1,2,2^64-1] do
        for park in [false,true] do
          let m : Member := ⟨if held then .held else .ready,seq,17,8⟩
          let result := credit m frame park
          rows := Json.mkObj [("held",toJson held), ("seq",toJson seq), ("frame",toJson frame),
            ("park",toJson park), ("accepted",toJson result.isSome),
            ("parked",toJson (decide ((result.getD m).phase = .parked)))] :: rows
  return rows

open Hitch.SubscriptionSet in
private def openings : List Json :=
  [false,true].flatMap fun wait =>
  [1,9,18446744073709551615].flatMap fun seen =>
  [0,2,18446744073709551615].map fun inspected =>
    let acquired := repin ⟨wait,0⟩ seen
    let refreshed := repin acquired inspected
    Json.mkObj [("wait",toJson wait), ("seen",toJson seen), ("inspected",toJson inspected),
      ("first",toJson (standby acquired seen)),("again",toJson (standby refreshed inspected))]

open Hitch.SubscriptionBudget in
private def admissionCases : List Json := Id.run do
  let mut rows := []
  for s in [255,256,257] do
    for m in [65535,65536,65537] do
      for b in [0,1,4095,4096,4097] do
        for ds in [0,1] do
          for dm in [0,1] do
            for db in [0,1,4096] do
              let u : Usage := ⟨s,m,b,0⟩
              let charge : Usage := ⟨ds,dm,db,0⟩
              let cap : Usage := ⟨257,65537,4097,1⟩
              rows := Json.mkObj [("used",toJson [s,m,b]),("charge",toJson [ds,dm,db]),
                ("ok",toJson (fits u cap charge))] :: rows
  return rows

open Hitch.AssignmentBatch in
private def assignmentCases : List Json := Id.run do
  let mut rows := []
  for mask in List.range 32 do
    let pin : Pin := ⟨1,1,1,1,1⟩
    let value := fun bit => 1 + (mask / 2^bit) % 2
    let seen : Pin := ⟨value 0,value 1,value 2,value 3,value 4⟩
    for temporary in [true,false] do
      for live in [true,false] do
        rows := Json.mkObj [("mask",toJson mask),("temporary",toJson temporary),("live",toJson live),
          ("allowed",toJson (retry pin seen temporary live).isSome)] :: rows
  return rows

private def assignmentChunks : List Json :=
  [0,1,255,256,257].flatMap fun n =>
  [0,1,262143,262144,262145].flatMap fun used =>
  [1,2,262144,262145].map fun extra =>
    Json.mkObj [("count",toJson n),("used",toJson used),("extra",toJson extra),
      ("fits",toJson (Hitch.AssignmentBatch.fits n used extra))]

private def assignmentOutcomes : List Json :=
  [true,false].flatMap fun a =>
  [true,false].flatMap fun b =>
  [true,false].map fun c =>
    Json.mkObj [("attempted",toJson a), ("replied",toJson b),("ok",toJson c),
       ("confirmed",toJson (Hitch.AssignmentBatch.confirmed a b c))]


open Hitch.TopicLifecycle in
private def retentionCases : List Json := Id.run do
  let mut rows := []
  for used in [256,4000,524288] do
    for incoming in [256,4096,524288] do
      for quota in [used + incoming - 1, used + incoming, used + incoming + 1, max used incoming] do
        for pinned in [false,true] do
          let p := if pinned then used else 0
          let r := if used + incoming > quota && !pinned then used else 0
          rows := Json.mkObj [("used",toJson used),("incoming",toJson incoming),
            ("quota",toJson quota),("pinned",toJson pinned),
            ("expected",toJson (retain used p r incoming quota))] :: rows
  return rows

open Hitch.TopicLifecycle in
private def routeCases : List Json :=
  [1,256,257].flatMap fun old =>
  [0,1,256,257].flatMap fun n =>
  [0,1,2].map fun pin =>
    let v := switch ⟨1,old,true,0,0⟩ pin n
    Json.mkObj [("old",toJson old),("new",toJson n),("pin",toJson pin),("valid",toJson v.isSome)]

open Hitch.TopicLifecycle in
private def rosterCases : List Json :=
  [0,1,2].flatMap fun prior =>
  [0,1,2].flatMap fun winner =>
  [1,3].map fun rev =>
    let v := assign ⟨2,prior,1,0⟩ rev winner
    Json.mkObj [("prior",toJson prior),("winner",toJson winner),("revision",toJson rev),
       ("epoch",toJson v.epoch),("next",toJson v.next)]

open Hitch.Operations in
private def healthCases : List Json :=
  [true,false].flatMap fun bound =>
  [true,false].flatMap fun passed =>
  [true,false].map fun draining =>
    let g : GatewayHealth := ⟨true, bound, passed⟩
    Json.mkObj [("bound",toJson bound), ("passed",toJson passed), ("draining",toJson draining),
      ("storeLive",toJson (storeStatus .live bound passed draining)),
      ("storeReady",toJson (storeStatus .ready bound passed draining)),
      ("gatewayLive",toJson (g.status .live draining)),
      ("gatewayReady",toJson (g.status .ready draining))]

def main : IO Unit := do
  IO.println (Json.mkObj [("roleProbes",toJson healthCases), ("routes",toJson routeCases),("rosters",toJson rosterCases),("retention",toJson retentionCases),("admission",toJson admissionCases), ("assignmentCases",toJson assignmentCases), ("assignmentChunks",toJson assignmentChunks),
    ("assignmentOutcomes",toJson assignmentOutcomes), ("openings",toJson openings), ("grants",toJson grants), ("setCases",toJson setCases),
    ("returns",toJson returns), ("handoffs",toJson handoffs), ("selectors",toJson selectors),("positions",toJson positions),
    ("ranges",toJson ranges),("budgets",toJson budgets),("watches",toJson watches),
    ("pins",toJson ([5,18446744073709551612,18446744073709551613].map pins)),
    ("frames",toJson frames),("placements",toJson placements),("batches",toJson batches)]).compress
