import Std

/-!
# Hitch KV contract

This model uses applied Raft prefixes, immutable MVCC snapshots, scalar
timestamps, and authenticated identity as inputs at the corresponding
protocol boundaries. A durable result refers to the state returned by
the transition. Runtime persistence and network conformance are covered
by implementation verification.
-/

set_option autoImplicit false

namespace Hitch.KV

abbrev Byte := Fin 256
abbrev Key := List Byte
abbrev Value := List Byte
abbrev PhysicalKey := List Byte

def keyspaceLead (byte : Byte) : Prop :=
  (48 ≤ byte.val ∧ byte.val ≤ 57) ∨
    (65 ≤ byte.val ∧ byte.val ≤ 90) ∨
    (97 ≤ byte.val ∧ byte.val ≤ 122)

instance (byte : Byte) : Decidable (keyspaceLead byte) := by
  unfold keyspaceLead
  infer_instance

def keyspaceTail (byte : Byte) : Prop :=
  keyspaceLead byte ∨ byte.val = 45 ∨ byte.val = 46 ∨ byte.val = 47 ∨ byte.val = 95

instance (byte : Byte) : Decidable (keyspaceTail byte) := by
  unfold keyspaceTail
  infer_instance

def validKeyspace : List Byte → Prop
  | [] => False
  | lead :: tail => keyspaceLead lead ∧ tail.length ≤ 63 ∧
      (tail.all fun byte => decide (keyspaceTail byte)) = true

instance (name : List Byte) : Decidable (validKeyspace name) := by
  cases name <;> unfold validKeyspace <;> infer_instance

structure Keyspace where
  name : List Byte
  valid : validKeyspace name
  deriving DecidableEq

def selectKeyspace (name : List Byte) : Option Keyspace :=
  if valid : validKeyspace name then some ⟨name, valid⟩ else none

theorem unavailable_keyspace_names_rejected (name : List Byte) (invalid : ¬validKeyspace name) :
    selectKeyspace name = none := by
  simp [selectKeyspace, invalid]

theorem Keyspace.name_bounds (space : Keyspace) : 1 ≤ space.name.length ∧ space.name.length ≤ 64 := by
  rcases space with ⟨name, valid⟩
  cases name with
  | nil => cases valid
  | cons lead tail =>
    change keyspaceLead lead ∧ tail.length ≤ 63 ∧ _ at valid
    simp only [List.length_cons]
    omega

theorem Keyspace.name_bytes_above_sentinels (space : Keyspace) (byte : Byte) (member : byte ∈ space.name) :
    1 < byte.val := by
  rcases space with ⟨name, valid⟩
  cases name with
  | nil => simp at member
  | cons lead tail =>
    change keyspaceLead lead ∧ tail.length ≤ 63 ∧ _ at valid
    rcases List.mem_cons.mp member with eq | inside
    · subst byte
      have leadValid := valid.1
      unfold keyspaceLead at leadValid
      omega
    · have allowed := of_decide_eq_true (List.all_eq_true.mp valid.2.2 byte inside)
      unfold keyspaceTail keyspaceLead at allowed
      omega

def Keyspace.prefix (space : Keyspace) : List Byte := space.name ++ [0]

def physical (space : Keyspace) (key : Key) : PhysicalKey := space.prefix ++ key

def keyspaceEnd (space : Keyspace) : PhysicalKey := space.name ++ [1]

def keyspaceUpper (space : Keyspace) : Option PhysicalKey := some (keyspaceEnd space)

def minPhysicalPosition : PhysicalKey := [48, 0]

theorem Keyspace.prefix_bounds (space : Keyspace) :
    2 ≤ space.prefix.length ∧ space.prefix.length ≤ 65 := by
  have sizes := space.name_bounds
  simp [Keyspace.prefix]
  omega

theorem physical_key_length_bound (space : Keyspace) (key : Key) (fits : key.length ≤ 16384) :
    (physical space key).length ≤ 16449 := by
  have sizes := space.prefix_bounds
  simp [physical]
  omega

def splitNamespace : List Byte → Option (List Byte × List Byte)
  | [] => none
  | byte :: rest =>
    if byte = 0 then some ([], rest)
    else (splitNamespace rest).map fun (name, tail) => (byte :: name, tail)

private theorem split_at_first_zero (name tail : List Byte) (nonzero : ∀ byte ∈ name, byte ≠ 0) :
    splitNamespace (name ++ 0 :: tail) = some (name, tail) := by
  induction name with
  | nil => simp [splitNamespace]
  | cons byte rest ih =>
    have headNonzero := nonzero byte (List.mem_cons_self ..)
    have restNonzero : ∀ other ∈ rest, other ≠ 0 :=
      fun other member => nonzero other (List.mem_cons_of_mem _ member)
    simp [splitNamespace, headNonzero, ih restNonzero]

theorem split_namespace_roundtrip (space : Keyspace) (tail : List Byte) :
    splitNamespace (space.prefix ++ tail) = some (space.name, tail) := by
  rw [Keyspace.prefix, List.append_assoc]
  refine split_at_first_zero space.name tail ?_
  intro byte member equalsZero
  subst byte
  have impossible := space.name_bytes_above_sentinels 0 member
  exact (show ¬ (1 < (0 : Byte).val) by decide) impossible

theorem split_namespace_sound (encoded name tail : List Byte)
    (decoded : splitNamespace encoded = some (name, tail)) :
    encoded = name ++ 0 :: tail := by
  induction encoded generalizing name tail with
  | nil => simp [splitNamespace] at decoded
  | cons byte rest ih =>
    by_cases isZero : byte = 0
    · subst byte
      simp [splitNamespace] at decoded
      rcases decoded with ⟨rfl, rfl⟩
      rfl
    · have reduced : ∃ headName, splitNamespace rest = some (headName, tail) ∧
          byte :: headName = name := by
        simpa [splitNamespace, isZero] using decoded
      obtain ⟨headName, fromRest, rfl⟩ := reduced
      rw [ih headName tail fromRest]
      rfl

theorem select_keyspace_name_exact (input : List Byte) (space : Keyspace)
    (decoded : selectKeyspace input = some space) : space.name = input := by
  unfold selectKeyspace at decoded
  split at decoded
  · cases Option.some.inj decoded
    rfl
  · simp at decoded

theorem Keyspace.physical_inj {x y : Keyspace} {a b : Key}
    (equal : physical x a = physical y b) : x = y ∧ a = b := by
  have decoded := congrArg splitNamespace equal
  simp only [physical, split_namespace_roundtrip, Option.some.injEq, Prod.mk.injEq] at decoded
  rcases decoded with ⟨names, keys⟩
  exact ⟨by cases x; cases y; simp_all, keys⟩

def splitPhysicalPosition (pos : PhysicalKey) : Option (Keyspace × Key) := do
  let (name, key) ← splitNamespace pos
  let space ← selectKeyspace name
  if key.length ≤ 16384 then some (space, key) else none

theorem split_physical_position_roundtrip (space : Keyspace) (key : Key) (fits : key.length ≤ 16384) :
    splitPhysicalPosition (physical space key) = some (space, key) := by
  simp [splitPhysicalPosition, physical, split_namespace_roundtrip, selectKeyspace, space.valid, fits]

theorem split_physical_position_sound (encoded : PhysicalKey) (space : Keyspace) (key : Key)
    (decoded : splitPhysicalPosition encoded = some (space, key)) :
    encoded = physical space key ∧ key.length ≤ 16384 := by
  cases pieces : splitNamespace encoded with
  | none => simp [splitPhysicalPosition, pieces] at decoded
  | some pair =>
    rcases pair with ⟨name, tail⟩
    cases ns : selectKeyspace name with
    | none => simp [splitPhysicalPosition, pieces, ns] at decoded
    | some selected =>
      by_cases fits : tail.length ≤ 16384
      · have same : selected = space ∧ tail = key := by
          simpa [splitPhysicalPosition, pieces, ns, fits] using decoded
        rcases same with ⟨rfl, rfl⟩
        have exactName := select_keyspace_name_exact name selected ns
        refine ⟨?_, fits⟩
        simpa [physical, Keyspace.prefix, exactName] using
          split_namespace_sound encoded name tail pieces
      · simp [splitPhysicalPosition, pieces, ns, fits] at decoded

theorem physical_position_rejects_oversize (space : Keyspace) (key : Key) (large : 16384 < key.length) :
    splitPhysicalPosition (physical space key) = none := by
  simp [splitPhysicalPosition, physical, split_namespace_roundtrip, selectKeyspace, space.valid,
    Nat.not_le.mpr large]

abbrev ByteLex := List.Lex (fun (a b : Byte) => a.val < b.val)

private theorem byte_lex_cons {a b : Byte} {xs ys : Key} :
    ByteLex (a :: xs) (b :: ys) ↔ a.val < b.val ∨ (a = b ∧ ByteLex xs ys) := by
  constructor
  · intro h
    cases h with
    | rel lt => exact Or.inl lt
    | cons tail => exact Or.inr ⟨rfl, tail⟩
  · rintro (lt | ⟨rfl, tail⟩)
    · exact .rel lt
    · exact .cons tail

private theorem byte_lex_irrefl (key : Key) : ¬ ByteLex key key := by
  induction key with
  | nil => intro h; cases h
  | cons x xs ih => simpa [byte_lex_cons] using ih

private theorem byte_lex_asymm {x y : Key} (earlier : ByteLex x y) : ¬ ByteLex y x := by
  induction earlier with
  | nil => intro impossible; cases impossible
  | rel lt =>
    intro reverse
    rcases byte_lex_cons.mp reverse with larger | ⟨eq, _⟩
    · omega
    · cases eq
      exact Nat.lt_irrefl _ lt
  | cons tail ih => simpa [byte_lex_cons] using ih

private theorem frame_order (x y : List Byte) (first second : Byte) (a b : Key)
    (smallFirst : first.val ≤ 1) (smallSecond : second.val ≤ 1)
    (xValid : ∀ byte ∈ x, 1 < byte.val) (yValid : ∀ byte ∈ y, 1 < byte.val) :
    ByteLex (x ++ first :: a) (y ++ second :: b) ↔
      ByteLex x y ∨ (x = y ∧ ByteLex (first :: a) (second :: b)) := by
  induction x generalizing y with
  | nil =>
    cases y with
    | nil => simp
    | cons head rest =>
      have above := yValid head (List.mem_cons_self ..)
      have smaller : first.val < head.val := by omega
      exact ⟨fun _ => Or.inl .nil, fun _ => .rel smaller⟩
  | cons head rest ih =>
    cases y with
    | nil =>
      have above := xValid head (List.mem_cons_self ..)
      constructor
      · intro h
        rcases byte_lex_cons.mp h with impossible | ⟨eq, _⟩
        · omega
        · cases eq
          omega
      · rintro (impossible | ⟨impossible, _⟩) <;> cases impossible
    | cons headY restY =>
      have xTail : ∀ byte ∈ rest, 1 < byte.val :=
        fun byte member => xValid byte (List.mem_cons_of_mem _ member)
      have yTail : ∀ byte ∈ restY, 1 < byte.val :=
        fun byte member => yValid byte (List.mem_cons_of_mem _ member)
      simp only [List.cons_append, byte_lex_cons, List.cons.injEq]
      by_cases equal : head = headY
      · subst headY
        simp [ih restY xTail yTail, byte_lex_cons]
      · simp [equal]

theorem keyspaces_ordered_by_prefix (x y : Keyspace) (a b : Key) :
    ByteLex (physical x a) (physical y b) ↔
      ByteLex x.name y.name ∨ (x = y ∧ ByteLex a b) := by
  simp only [physical, Keyspace.prefix, List.append_assoc, List.cons_append, List.nil_append]
  rw [frame_order x.name y.name 0 0 a b (by decide) (by decide)
    x.name_bytes_above_sentinels y.name_bytes_above_sentinels]
  have equal : x.name = y.name ↔ x = y := by
    cases x
    cases y
    simp
  simp [equal, byte_lex_cons]

theorem keyspace_preserves_unsigned_order (space : Keyspace) (a b : Key) :
    ByteLex (physical space a) (physical space b) ↔ ByteLex a b := by
  simp [keyspaces_ordered_by_prefix, byte_lex_irrefl]

theorem keyspace_end_orders_namespaces (x y : Keyspace) (a : Key) :
    ByteLex (physical x a) (keyspaceEnd y) ↔ ByteLex x.name y.name ∨ x = y := by
  simp only [physical, Keyspace.prefix, keyspaceEnd, List.append_assoc, List.cons_append, List.nil_append]
  rw [frame_order x.name y.name 0 1 a [] (by decide) (by decide)
    x.name_bytes_above_sentinels y.name_bytes_above_sentinels]
  have equal : x.name = y.name ↔ x = y := by
    cases x
    cases y
    simp
  simp [equal, byte_lex_cons]

def inPhysicalKeyspace (space : Keyspace) (atKey : PhysicalKey) : Prop :=
  (space.prefix = atKey ∨ ByteLex space.prefix atKey) ∧
    (∀ upper, keyspaceUpper space = some upper → ByteLex atKey upper)

theorem keyspace_interval_contains_record (space : Keyspace) (key : Key) :
    inPhysicalKeyspace space (physical space key) := by
  constructor
  · have startEq : physical space [] = space.prefix := by simp [physical]
    rw [← startEq]
    cases key with
    | nil => exact Or.inl rfl
    | cons _ _ => exact Or.inr ((keyspace_preserves_unsigned_order space _ _).mpr .nil)
  · intro upper h
    have eq : keyspaceEnd space = upper := Option.some.inj h
    rw [← eq, keyspace_end_orders_namespaces]
    exact Or.inr rfl

theorem every_keyspace_has_finite_upper (space : Keyspace) :
    keyspaceUpper space = some (keyspaceEnd space) := rfl

theorem keyspace_interval_excludes_other_records {selected actual : Keyspace} {key : Key}
    (inRange : inPhysicalKeyspace selected (physical actual key)) : selected = actual := by
  obtain ⟨lower, upper⟩ := inRange
  have startEq : physical selected [] = selected.prefix := by simp [physical]
  rw [← startEq] at lower
  rcases lower with eq | lt
  · exact (Keyspace.physical_inj eq).1
  · rcases (keyspaces_ordered_by_prefix selected actual [] key).mp lt with before | ⟨same, _⟩
    · rcases (keyspace_end_orders_namespaces actual selected key).mp (upper _ rfl) with after | same
      · exact False.elim (byte_lex_asymm before after)
      · exact same.symm
    · exact same

theorem keyspace_end_is_not_physical_position (space : Keyspace) :
    splitPhysicalPosition (keyspaceEnd space) = none := by
  have noZero : ∀ byte ∈ space.name ++ [1], byte ≠ 0 := by
    intro byte member zero
    subst byte
    rcases List.mem_append.mp member with inside | last
    · have h := space.name_bytes_above_sentinels 0 inside
      exact (show ¬ (1 < (0 : Byte).val) by decide) h
    · simp at last
  have absent (bytes : List Byte) (allNonzero : ∀ byte ∈ bytes, byte ≠ 0) :
      splitNamespace bytes = none := by
    induction bytes with
    | nil => rfl
    | cons head rest ih =>
      simp [splitNamespace, allNonzero head (List.mem_cons_self ..),
        ih (fun other included => allNonzero other (List.mem_cons_of_mem _ included))]
  simp [splitPhysicalPosition, keyspaceEnd, absent _ noZero]

theorem min_physical_position_lower_bound (space : Keyspace) (key : Key) :
    minPhysicalPosition = physical space key ∨ ByteLex minPhysicalPosition (physical space key) := by
  let first : Keyspace := ⟨[48], by decide⟩
  change physical first [] = physical space key ∨ ByteLex (physical first []) (physical space key)
  cases space with
  | mk name valid =>
    cases name with
    | nil => cases valid
    | cons head tail =>
      have leadValid : keyspaceLead head := valid.1
      have smallest : (48 : Byte).val ≤ head.val := by
        unfold keyspaceLead at leadValid
        change 48 ≤ head.val
        omega
      by_cases equal : (48 : Byte) = head
      · subst head
        cases tail with
        | nil =>
          cases key with
          | nil => exact Or.inl rfl
          | cons _ _ => exact Or.inr <| (keyspace_preserves_unsigned_order first _ _).mpr .nil
        | cons other tail =>
          right
          apply (keyspaces_ordered_by_prefix first _ [] key).mpr
          exact Or.inl (.cons .nil)
      · right
        apply (keyspaces_ordered_by_prefix first _ [] key).mpr
        have lt : (48 : Byte).val < head.val := Nat.lt_of_le_of_ne smallest
          (fun h => equal (Fin.ext h))
        exact Or.inl (.rel lt)

def validKey (key : Key) : Prop := 0 < key.length ∧ key.length ≤ 16384

theorem maximum_physical_key_bound_is_reachable :
    ∃ space key, validKey key ∧ (physical space key).length = 16449 := by
  let space : Keyspace := ⟨48 :: List.replicate 63 65, by decide⟩
  let key : Key := List.replicate 16384 0
  have keyLength : key.length = 16384 := List.length_replicate
  have nameLength : space.name.length = 64 := by
    simp only [space, List.length_cons, List.length_replicate]
  refine ⟨space, key, ?_, ?_⟩
  · simp only [validKey, keyLength]
    decide
  · simp only [physical, Keyspace.prefix, List.length_append, nameLength, keyLength, List.length_cons,
      List.length_nil]

def validValue (value : Value) : Prop := value.length ≤ 524288

def validMessageSize (encoded : Nat) : Prop := encoded ≤ 4194304

/-- The v2 field accepts a length-delimited name after wire decoding. -/
inductive WireKeyspace where
  | unset
  | numeric (oldID : Nat)
  | name (bytes : List Byte)

def decodeWireKeyspace : WireKeyspace → Option Keyspace
  | .name name => selectKeyspace name
  | .unset | .numeric _ => none

theorem old_numeric_wire_selector_rejected (oldID : Nat) :
    decodeWireKeyspace (.numeric oldID) = none := rfl

theorem omitted_wire_selector_rejected :
    decodeWireKeyspace .unset = none ∧ decodeWireKeyspace (.name []) = none :=
  ⟨rfl, rfl⟩

def stampedSize (space : Keyspace) (selector : List Byte) (encodedSize : Nat) : Nat :=
  if selector.isEmpty then encodedSize + (1 + 1 + space.name.length) else encodedSize

def bindSelector (space : Keyspace) (selector : List Byte) (encodedSize : Nat) : Option Nat :=
  if selector = [] ∨ selector = space.name then
    let stamped := stampedSize space selector encodedSize
    if stamped ≤ 4194304 then some stamped else none
  else none

theorem bound_sdk_selector_cannot_cross_namespace (space other : Keyspace) (encodedSize : Nat)
    (distinct : space ≠ other) : bindSelector space other.name encodedSize = none := by
  have occupied : other.name ≠ [] := by
    intro empty
    simpa [empty] using other.name_bounds.1
  have mismatch : other.name ≠ space.name := by
    intro equal
    exact distinct (by cases space; cases other; simp_all)
  simp [bindSelector, occupied, mismatch]

theorem sdk_stamps_actual_name_wire_budget (space : Keyspace) (encodedSize : Nat) :
    bindSelector space [] encodedSize =
    if encodedSize + 2 + space.name.length ≤ 4194304 then
      some (encodedSize + 2 + space.name.length)
    else none := by
  simp [bindSelector, stampedSize, Nat.add_assoc]

def keyspaceLengthByte (space : Keyspace) : Byte :=
  ⟨space.name.length, Nat.lt_of_le_of_lt space.name_bounds.2 (by decide)⟩

def scanCursorNamespaceMaterial (space : Keyspace) : List Byte :=
  keyspaceLengthByte space :: space.name

def readViewNamespaceMaterial (space : Keyspace) : List Byte :=
  [0, 0, 0, keyspaceLengthByte space] ++ space.name

def decodeScanCursorNamespace : List Byte → Option Keyspace
  | [] => none
  | count :: name => if count.val = name.length then selectKeyspace name else none

theorem v2_scan_cursor_decodes_exact_name (space : Keyspace) :
    decodeScanCursorNamespace (scanCursorNamespaceMaterial space) = some space := by
  simp [decodeScanCursorNamespace, scanCursorNamespaceMaterial, keyspaceLengthByte, selectKeyspace, space.valid]

theorem read_view_namespace_hash_material_injective {first second : Keyspace}
    (matchMaterial : readViewNamespaceMaterial first = readViewNamespaceMaterial second) :
    first = second := by
  simp [readViewNamespaceMaterial] at matchMaterial
  have equal := matchMaterial.2
  cases first
  cases second
  simp_all

structure Revision where
  incarnation : Nat
  timestamp : Nat
  deriving DecidableEq

structure Record where
  value : Value
  revision : Revision
  deriving DecidableEq

abbrev Database := PhysicalKey → Option Record

inductive Condition where
  | absent
  | present
  | revision (expected : Revision)
  deriving DecidableEq

def Condition.holds : Condition → Option Record → Bool
  | .absent, none => true
  | .present, some _ => true
  | .revision expected, some record => decide (record.revision = expected)
  | _, _ => false

structure Check where
  key : Key
  condition : Condition
  deriving DecidableEq

inductive Mutation where
  | put (value : Value)
  | delete
  deriving DecidableEq

def Mutation.record (revision : Revision) : Mutation → Option Record
  | .put value => some ⟨value, revision⟩
  | .delete => none

structure Write where
  key : Key
  mutation : Mutation
  deriving DecidableEq

structure Request where
  space : Keyspace
  checks : List Check
  writes : List Write
  deriving DecidableEq

def Request.keys (request : Request) : List Key :=
  request.checks.map Check.key ++ request.writes.map Write.key

def Write.validValue (write : Write) : Prop :=
  match write.mutation with
  | .put value => Hitch.KV.validValue value
  | .delete => True

def Request.validOperations (request : Request) : Prop :=
  0 < request.keys.length ∧ request.keys.length ≤ 128 ∧
    (request.checks.map Check.key).Nodup ∧ (request.writes.map Write.key).Nodup ∧
    (∀ key ∈ request.keys, validKey key) ∧
    (∀ write ∈ request.writes, write.validValue)

def Request.valid (request : Request) (encoded : Nat) : Prop :=
  validMessageSize encoded ∧ request.validOperations

def checksKey (request : Request) (db : Database) (check : Check) : Bool :=
  check.condition.holds (db (physical request.space check.key))

def firstFailure (checks : List Check) (satisfies : Check → Bool) : Option Nat :=
  match checks with
  | [] => none
  | check :: rest =>
      if satisfies check then (firstFailure rest satisfies).map (· + 1) else some 0

theorem condition_failure_index (checks : List Check) (satisfies : Check → Bool) (index : Nat)
    (failure : firstFailure checks satisfies = some index) :
    ∃ check, checks[index]? = some check ∧ satisfies check = false := by
  induction checks generalizing index with
  | nil => simp [firstFailure] at failure
  | cons check rest ih =>
    cases h : satisfies check with
    | false =>
      simp [firstFailure, h] at failure
      subst index
      exact ⟨check, rfl, h⟩
    | true =>
      cases r : firstFailure rest satisfies with
      | none => simp [firstFailure, h, r] at failure
      | some i =>
        simp [firstFailure, h, r] at failure
        subst index
        obtain ⟨failed, atIndex, falseCheck⟩ := ih i r
        exact ⟨failed, by simpa using atIndex, falseCheck⟩

theorem check_list_passes (checks : List Check) (satisfies : Check → Bool) :
    firstFailure checks satisfies = none ↔ ∀ check ∈ checks, satisfies check = true := by
  induction checks with
  | nil => simp [firstFailure]
  | cons check rest ih =>
    cases h : satisfies check <;> simp [firstFailure, h, ih]

def lookupWrite (space : Keyspace) (atKey : PhysicalKey) (writes : List Write) : Option Mutation :=
  (writes.find? fun write => physical space write.key == atKey).map Write.mutation

theorem matched_write_is_participant (request : Request) (atKey : PhysicalKey)
    (mutation : Mutation) (found : lookupWrite request.space atKey request.writes = some mutation) :
    ∃ key ∈ request.keys, physical request.space key = atKey := by
  unfold lookupWrite at found
  obtain ⟨write, matched, _⟩ := Option.map_eq_some_iff.mp found
  have writeIn := List.mem_of_find?_eq_some matched
  have keyIn : write.key ∈ request.writes.map Write.key := List.mem_map.mpr ⟨write, writeIn, rfl⟩
  have same : (physical request.space write.key == atKey) = true :=
    List.find?_some (p := fun (candidate : Write) => physical request.space candidate.key == atKey) matched
  exact ⟨write.key, by simp [Request.keys, keyIn], beq_iff_eq.mp same⟩

def applyAll (db : Database) (request : Request) (revision : Revision) : Database :=
  fun atKey => match lookupWrite request.space atKey request.writes with
    | some mutation => mutation.record revision
    | none => db atKey

theorem namespace_isolation (db : Database) (request : Request) (revision : Revision)
    (other : Keyspace) (key : Key) (different : request.space ≠ other) :
    applyAll db request revision (physical other key) = db (physical other key) := by
  have noMatch (write : Write) :
      (physical request.space write.key == physical other key) = false := by
    apply beq_eq_false_iff_ne.mpr
    intro equal
    exact different (Keyspace.physical_inj equal).1
  suffices (request.writes.find? fun w => physical request.space w.key == physical other key) = none by
    simp [applyAll, lookupWrite, this]
  induction request.writes with
  | nil => rfl
  | cons w rest _ => simp [List.find?, noMatch]

inductive ApplyResult where
  | applied (revision : Option Revision)
  | failed (index : Nat)
  deriving DecidableEq

def applyChecked (db : Database) (request : Request) (revision : Revision) : ApplyResult × Database :=
  match firstFailure request.checks (checksKey request db) with
  | some index => (.failed index, db)
  | none =>
    let hasPut := request.writes.any fun w => match w.mutation with | .put _ => true | .delete => false
    (.applied (if hasPut then some revision else none), applyAll db request revision)

theorem failed_condition_changes_nothing (db : Database) (request : Request) (revision : Revision)
    (index : Nat) (failed : (applyChecked db request revision).1 = .failed index) :
    (applyChecked db request revision).2 = db ∧
      ∃ check, request.checks[index]? = some check ∧ checksKey request db check = false := by
  cases failure : firstFailure request.checks (checksKey request db) with
  | none => simp [applyChecked, failure] at failed
  | some rejected =>
    simp [applyChecked, failure] at failed
    subst index
    exact ⟨by simp [applyChecked, failure], condition_failure_index _ _ _ failure⟩

theorem successful_apply_has_one_revision (db : Database) (request : Request) (revision : Revision)
    (key : Key) (value : Value) (resultRevision : Option Revision)
    (applied : (applyChecked db request revision).1 = .applied resultRevision)
    (write : lookupWrite request.space (physical request.space key) request.writes = some (.put value)) :
    (applyChecked db request revision).2 (physical request.space key) = some ⟨value, revision⟩ := by
  cases failure : firstFailure request.checks (checksKey request db) with
  | none => simp [applyChecked, failure, applyAll, write, Mutation.record]
  | some _ => simp [applyChecked, failure] at applied

theorem absent_guard_prevents_replay (db : Database) (request : Request) (first second : Revision)
    (receipt : Key) (value : Value)
    (check : ⟨receipt, .absent⟩ ∈ request.checks)
    (put : lookupWrite request.space (physical request.space receipt) request.writes = some (.put value))
    (applied : (applyChecked db request first).1 = .applied (some first)) :
    ∃ index, applyChecked (applyChecked db request first).2 request second =
      (.failed index, (applyChecked db request first).2) := by
  have stored := successful_apply_has_one_revision db request first receipt value _ applied put
  let current := (applyChecked db request first).2
  change ∃ index, applyChecked current request second = (.failed index, current)
  change current (physical request.space receipt) = some ⟨value, first⟩ at stored
  cases result : firstFailure request.checks (checksKey request current) with
  | none =>
    have matched := (check_list_passes _ _).mp result _ check
    simp [checksKey, stored, Condition.holds] at matched
  | some index => exact ⟨index, by simp [applyChecked, result]⟩

theorem consumed_grant_prevents_second_use (db : Database) (request : Request)
    (revision : Revision) (grant : Key)
    (check : ⟨grant, .present⟩ ∈ request.checks)
    (delete : lookupWrite request.space (physical request.space grant) request.writes = some .delete)
    (passed : firstFailure request.checks (checksKey request db) = none) :
    ∃ index, applyChecked (applyChecked db request revision).2 request revision =
      (.failed index, (applyChecked db request revision).2) := by
  let current := (applyChecked db request revision).2
  change ∃ index, applyChecked current request revision = (.failed index, current)
  have absent : current (physical request.space grant) = none := by
    simp [current, applyChecked, passed, applyAll, delete, Mutation.record]
  cases result : firstFailure request.checks (checksKey request current) with
  | none =>
    have matched := (check_list_passes _ _).mp result _ check
    simp [checksKey, absent, Condition.holds] at matched
  | some index => exact ⟨index, by simp [applyChecked, result]⟩

theorem stale_revision_rejected (value : Value) {old current : Revision} (stale : old ≠ current) :
    Condition.holds (.revision old) (some ⟨value, current⟩) = false := by
  simp [Condition.holds, Ne.symm stale]

structure Snapshot where
  appliedIndex : Nat
  data : Database

def capture (history : Nat → Database) (confirmed applied : Nat) : Option Snapshot :=
  if confirmed ≤ applied then some ⟨applied, history applied⟩ else none

def readBatch (owner : PhysicalKey → Nat) (shard : Nat) (space : Keyspace)
    (snapshot : Snapshot) (keys : List Key) : Except Unit (List (Option Record)) :=
  if keys.all (fun key => owner (physical space key) == shard) then
    .ok (keys.map fun key => snapshot.data (physical space key))
  else .error ()

theorem batch_read_one_applied_prefix (owner : PhysicalKey → Nat) (shard : Nat) (space : Keyspace)
    (history : Nat → Database) (confirmed applied : Nat) (snapshot : Snapshot) (keys : List Key)
    (captureOK : capture history confirmed applied = some snapshot)
    (owners : ∀ key ∈ keys, owner (physical space key) = shard) :
    confirmed ≤ snapshot.appliedIndex ∧
      readBatch owner shard space snapshot keys =
        .ok (keys.map fun key => history applied (physical space key)) := by
  unfold capture at captureOK
  split at captureOK
  · rename_i appliedEnough
    cases Option.some.inj captureOK
    exact ⟨appliedEnough, by simpa [readBatch] using owners⟩
  · simp at captureOK

theorem batch_read_cross_shard_rejected (owner : PhysicalKey → Nat) (shard : Nat) (space : Keyspace)
    (snapshot : Snapshot) (keys : List Key) (outside : Key)
    (included : outside ∈ keys) (different : owner (physical space outside) ≠ shard) :
    readBatch owner shard space snapshot keys = .error () := by
  have notAll : (keys.all fun key => owner (physical space key) == shard) = false := by
    cases h : (keys.all fun key => owner (physical space key) == shard) with
    | false => rfl
    | true => exact False.elim (different (beq_iff_eq.mp (List.all_eq_true.mp h outside included)))
  simp [readBatch, notAll]

theorem other_namespace_batch_unchanged (owner : PhysicalKey → Nat) (shard : Nat)
    (snapshot : Snapshot) (request : Request) (revision : Revision)
    (other : Keyspace) (keys : List Key) (different : request.space ≠ other) :
    readBatch owner shard other {snapshot with data := applyAll snapshot.data request revision} keys =
      readBatch owner shard other snapshot keys := by
  have equal (key : Key) :
      applyAll snapshot.data request revision (physical other key) =
        snapshot.data (physical other key) :=
    namespace_isolation snapshot.data request revision other key different
  simp [readBatch, equal]

structure ScanBounds where
  start : Option Key
  stop : Option Key
  deriving DecidableEq

inductive ScanPosition where
  | afterRecord (key : Key)
  | atBoundary (key : Key)
  deriving DecidableEq

structure ScanToken where
  incarnation : Nat
  space : Keyspace
  bounds : ScanBounds
  position : ScanPosition
  deriving DecidableEq

def acceptsPosition (position : ScanPosition) (key : Key) : Prop :=
  match position with
  | .afterRecord last => ByteLex last key
  | .atBoundary start => start = key ∨ ByteLex start key

def resumeScan (incarnation : Nat) (space : Keyspace) (bounds : ScanBounds) (token : ScanToken) :
    Option ScanPosition :=
  if token.incarnation = incarnation ∧ token.space = space ∧ token.bounds = bounds then
    some token.position
  else none

def resumeScanV2 (version : Byte) (encodedName : List Byte) (incarnation : Nat)
    (space : Keyspace) (bounds : ScanBounds) (token : ScanToken) : Option ScanPosition :=
  if version = 2 ∧ decodeScanCursorNamespace encodedName = some space then
    resumeScan incarnation space bounds token
  else none

theorem legacy_scan_cursor_rejected (encodedName : List Byte) (incarnation : Nat)
    (space : Keyspace) (bounds : ScanBounds) (token : ScanToken) :
    resumeScanV2 1 encodedName incarnation space bounds token = none := by
  simp [resumeScanV2]

theorem v2_scan_cursor_requires_exact_scope (encodedName : List Byte) (incarnation : Nat)
    (space : Keyspace) (bounds : ScanBounds) (token : ScanToken) (position : ScanPosition)
    (decoded : resumeScanV2 2 encodedName incarnation space bounds token = some position) :
    decodeScanCursorNamespace encodedName = some space ∧ token.space = space := by
  unfold resumeScanV2 at decoded
  split at decoded
  · rename_i binding
    refine ⟨binding.2, ?_⟩
    unfold resumeScan at decoded
    split at decoded
    · rename_i valid
      exact valid.2.1
    · simp at decoded
  · simp at decoded

theorem scan_token_cannot_cross_context (incarnation : Nat) (space : Keyspace)
    (bounds : ScanBounds) (token : ScanToken) (position : ScanPosition)
    (resumed : resumeScan incarnation space bounds token = some position) :
    token.incarnation = incarnation ∧ token.space = space ∧ token.bounds = bounds := by
  unfold resumeScan at resumed
  split at resumed
  · assumption
  · simp at resumed

theorem scan_resume_preserves_exact_boundary (incarnation : Nat) (space : Keyspace)
    (bounds : ScanBounds) (boundary : Key) :
    resumeScan incarnation space bounds ⟨incarnation, space, bounds, .atBoundary boundary⟩ =
      some (.atBoundary boundary) ∧
    acceptsPosition (.atBoundary boundary) boundary ∧ ¬ acceptsPosition (.afterRecord boundary) boundary :=
  ⟨by simp [resumeScan], Or.inl rfl, byte_lex_irrefl boundary⟩

structure TimestampBlock where
  first : Nat
  count : Nat
  deriving DecidableEq

def reserveTimestamps (high floor count : Nat) : Option TimestampBlock :=
  if 0 < count ∧ max high floor + count < 18446744073709551616 then
    some ⟨max high floor + 1, count⟩
  else none

theorem allocation_strictly_above_floor (high floor count : Nat) (block : TimestampBlock)
    (allocated : reserveTimestamps high floor count = some block) (i : Nat) (inBlock : i < block.count) :
    high < block.first + i ∧ floor < block.first + i ∧ block.first + i < 18446744073709551616 := by
  unfold reserveTimestamps at allocated
  split at allocated
  · rename_i bounds
    cases Option.some.inj allocated
    simp only at inBlock ⊢
    have highLe := Nat.le_max_left high floor
    have floorLe := Nat.le_max_right high floor
    omega
  · simp at allocated

theorem newer_allocation_follows_all_prepares (high count : Nat) (bounds : List Nat)
    (block : TimestampBlock)
    (allocated : reserveTimestamps high (bounds.foldl max 0) count = some block)
    (nonempty : 0 < block.count) (bound : Nat) (member : bound ∈ bounds) :
    bound < block.first := by
  have foldLe (xs : List Nat) (n : Nat) : n ≤ xs.foldl max n := by
    induction xs generalizing n with
    | nil => exact Nat.le_refl _
    | cons b rest ih =>
      exact Nat.le_trans (Nat.le_max_left n b) (ih (max n b))
  have covered (xs : List Nat) (initial : Nat) (included : bound ∈ xs) :
      bound ≤ xs.foldl max initial := by
    induction xs generalizing initial with
    | nil => simp at included
    | cons head tail ih =>
      rcases List.mem_cons.mp included with equal | inside
      · subst head
        exact Nat.le_trans (Nat.le_max_right initial bound) (foldLe tail (max initial bound))
      · exact ih (max initial head) inside
  have lt := (allocation_strictly_above_floor _ _ _ block allocated 0 nonempty).2.1
  exact Nat.lt_of_le_of_lt (covered bounds 0 member) (by simpa using lt)

structure Attempt where
  incarnation : Nat
  coordinator : Nat
  id : Fin (2 ^ 128)
  space : Keyspace
  primary : Key
  deriving DecidableEq

inductive Receipt where
  | finished (request : Request) (minimum : Nat) (result : ApplyResult)
  | conflict (request : Request) (minimum : Nat)
  | cancelled
  deriving DecidableEq

structure OnePhaseState where
  incarnation : Nat
  records : Database
  unresolved : PhysicalKey → Bool
  receipts : Attempt → Option Receipt
  readFence : Nat
  lastCommit : Nat
  phaseFloor : Nat

inductive OnePhaseReply where
  | definitive (result : ApplyResult)
  | wrongOwner
  | identityConflict
  | staleTimestamp
  | transactionConflict
  | cancelled
  deriving DecidableEq

def storeReceipt (s : OnePhaseState) (attempt : Attempt) (receipt : Receipt) : OnePhaseState :=
  { s with receipts := fun saved => if saved = attempt then some receipt else s.receipts saved }

theorem attempt_receipt_isolated_by_keyspace (s : OnePhaseState) (attempt other : Attempt)
    (receipt : Receipt) (different : other.space ≠ attempt.space) :
    (storeReceipt s attempt receipt).receipts other = s.receipts other := by
  have unequal : other ≠ attempt := fun equal => different (congrArg Attempt.space equal)
  simp [storeReceipt, unequal]

def onePhase (s : OnePhaseState) (owner : PhysicalKey → Nat) (shard : Nat)
    (attempt : Attempt) (request : Request) (minimum timestamp : Nat) :
    OnePhaseReply × OnePhaseState :=
  if attempt.incarnation ≠ s.incarnation || attempt.space ≠ request.space ||
      !request.keys.contains attempt.primary then
    (.identityConflict, s)
  else if !(request.keys.all fun key => owner (physical request.space key) == shard) then
    (.wrongOwner, s)
  else
    match s.receipts attempt with
    | some (.finished saved floor result) =>
      if saved = request ∧ floor = minimum then (.definitive result, s) else (.identityConflict, s)
    | some (.conflict saved floor) =>
      if saved = request ∧ floor = minimum then (.cancelled, s) else (.identityConflict, s)
    | some .cancelled => (.cancelled, s)
    | none =>
      if timestamp ≤ max (max s.readFence s.lastCommit) (max s.phaseFloor minimum) then
        (.staleTimestamp, s)
      else if request.keys.any (fun key => s.unresolved (physical request.space key)) then
        (.transactionConflict, storeReceipt s attempt (.conflict request minimum))
      else
        let (reply, data) := applyChecked s.records request ⟨attempt.incarnation, timestamp⟩
        let persisted := storeReceipt s attempt (.finished request minimum reply)
        match reply with
        | .failed _ => (.definitive reply, persisted)
        | .applied _ =>
          let mutates := request.writes.any fun write =>
            match write.mutation with
            | .put _ => true
            | .delete => (s.records (physical request.space write.key)).isSome
          let lastCommit := if mutates then timestamp else s.lastCommit
          (.definitive reply, {persisted with records := data, lastCommit := lastCommit})

def OnePhaseState.raiseFence (s : OnePhaseState) (timestamp : Nat) : OnePhaseState :=
  {s with readFence := max s.readFence timestamp}

theorem one_phase_stale_command_has_no_effect (s : OnePhaseState) (owner : PhysicalKey → Nat)
    (shard : Nat) (attempt : Attempt) (request : Request) (minimum timestamp : Nat)
    (noReceipt : s.receipts attempt = none) (belowFence : timestamp ≤ s.readFence) :
    (onePhase s owner shard attempt request minimum timestamp).2 = s := by
  have below : timestamp ≤ max (max s.readFence s.lastCommit) (max s.phaseFloor minimum) :=
    Nat.le_trans belowFence (Nat.le_trans (Nat.le_max_left _ _) (Nat.le_max_left _ _))
  unfold onePhase
  split
  · rfl
  · split
    · rfl
    · simp [noReceipt]

theorem one_phase_duplicate_returns_exact_receipt (s : OnePhaseState) (owner : PhysicalKey → Nat)
    (shard : Nat) (attempt : Attempt) (request : Request) (minimum timestamp : Nat)
    (incarnation : attempt.incarnation = s.incarnation)
    (boundSpace : attempt.space = request.space) (primary : attempt.primary ∈ request.keys)
    (owned : ∀ key ∈ request.keys, owner (physical request.space key) = shard)
    (reply : ApplyResult) (receipt : s.receipts attempt = some (.finished request minimum reply)) :
    onePhase s owner shard attempt request minimum timestamp = (.definitive reply, s) := by
  have sameShard : (request.keys.all fun key => owner (physical request.space key) == shard) = true :=
    List.all_eq_true.mpr (by simpa using owned)
  simp [onePhase, incarnation, boundSpace, primary, sameShard, receipt]

def cancelOnePhase (s : OnePhaseState) (attempt : Attempt) : OnePhaseState :=
  match s.receipts attempt with
  | none => storeReceipt s attempt .cancelled
  | some _ => s

theorem cancellation_fences_delayed_one_phase (s : OnePhaseState) (owner : PhysicalKey → Nat)
    (shard : Nat) (attempt : Attempt) (request : Request) (minimum timestamp : Nat)
    (noReceipt : s.receipts attempt = none) :
    (onePhase (cancelOnePhase s attempt) owner shard attempt request minimum timestamp).2 =
      cancelOnePhase s attempt := by
  simp only [cancelOnePhase, noReceipt]
  unfold onePhase
  split
  · rfl
  · split
    · rfl
    · simp [storeReceipt]

def leaderPrecheck (s : OnePhaseState) (owner : PhysicalKey → Nat) (shard : Nat)
    (attempt : Attempt) (request : Request) (enabled : Bool) (confirmedIndex appliedIndex floor : Nat) :
    Option (ApplyResult × OnePhaseState) :=
  if !enabled || appliedIndex < confirmedIndex || attempt.incarnation ≠ s.incarnation ||
      attempt.space ≠ request.space || !(request.keys.all fun key => owner (physical request.space key) == shard) ||
      (0 < floor && (s.lastCommit < floor || s.readFence < floor)) ||
      (s.receipts attempt).isSome || request.keys.any (fun key => s.unresolved (physical request.space key)) then
    none
  else
    match firstFailure request.checks (checksKey request s.records) with
    | some index => some (.failed index, s)
    | none =>
      if !request.writes.isEmpty && request.writes.all (fun write =>
        write.mutation == .delete && (s.records (physical request.space write.key)).isNone) then
        some (.applied none, s)
      else none

theorem leader_precheck_never_changes_state (s after : OnePhaseState) (owner : PhysicalKey → Nat)
    (shard : Nat) (attempt : Attempt) (request : Request) (enabled : Bool)
    (confirmedIndex appliedIndex floor : Nat) (reply : ApplyResult)
    (precheck : leaderPrecheck s owner shard attempt request enabled confirmedIndex appliedIndex floor =
      some (reply, after)) :
    after = s ∧ (reply = .applied none ∨
      ∃ index check, reply = .failed index ∧ request.checks[index]? = some check ∧
        checksKey request s.records check = false) := by
  unfold leaderPrecheck at precheck
  split at precheck
  · simp at precheck
  · split at precheck
    · rename_i index failure
      have equality := Option.some.inj precheck
      cases equality
      obtain ⟨check, atIndex, declines⟩ := condition_failure_index _ _ _ failure
      exact ⟨rfl, .inr ⟨index, check, rfl, atIndex, declines⟩⟩
    · split at precheck
      · cases Option.some.inj precheck
        exact ⟨rfl, .inl rfl⟩
      · simp at precheck

inductive ApplyEvidence where
  | confirmed (result : ApplyResult)
  | durableNoEffect
  | rejectedBeforeAnyEffect
  | rejectedDispatch
  | cannotResolve
  deriving DecidableEq

inductive ApplyRecovery where
  | returnResult (result : ApplyResult)
  | freshAttempt
  | unknownCommit
  deriving DecidableEq

def recoverApply (previousDispatchAmbiguous : Bool) (evidence : ApplyEvidence) : ApplyRecovery :=
  match evidence with
  | .confirmed result => .returnResult result
  | .durableNoEffect => .freshAttempt
  | .rejectedBeforeAnyEffect => if previousDispatchAmbiguous then .unknownCommit else .freshAttempt
  | .rejectedDispatch | .cannotResolve => .unknownCommit

theorem ambiguous_apply_only_retries_after_durable_no_effect (evidence : ApplyEvidence)
    (retrying : recoverApply true evidence = .freshAttempt) : evidence = .durableNoEffect := by
  cases evidence <;> simp_all [recoverApply]

inductive PublicReply (result : Type) where
  | received (value : result)
  | lost
  | redirect

def invokeRemoteApply (dispatch : Unit → PublicReply ApplyResult) : ApplyRecovery :=
  match dispatch () with
  | .received result => .returnResult result
  | .lost | .redirect => .unknownCommit

theorem remote_apply_lost_or_redirect_is_unknown (dispatch : Unit → PublicReply ApplyResult)
    (lost : dispatch () = .lost ∨ dispatch () = .redirect) :
    invokeRemoteApply dispatch = .unknownCommit := by
  rcases lost with lost | redirect <;> simp [invokeRemoteApply, *]

inductive IngressError where
  | unauthorized
  | malformed
  | overflow
  deriving DecidableEq

instance (w : Write) : Decidable w.validValue := by
  unfold Write.validValue
  cases w.mutation <;> simp only [validValue] <;> infer_instance

instance (r : Request) : Decidable r.validOperations := by
  unfold Request.validOperations validKey
  infer_instance

/-- After checking the selector, the coordinator checks the logical message
    and operation count before individual fields (including Put values). -/
def coordinatorApply {response : Type} (execute : Request → response)
    (request : Request) (encodedSize : Nat) : Except IngressError response :=
  if encodedSize > 4194304 ∨ request.keys.length > 128 then .error .overflow
  else if request.validOperations then .ok (execute request) else .error .malformed

/-- Both ingress paths use the decoded, canonical logical size here. -/
def gatewayApply {response : Type} (execute : Request → response)
    (authenticated ingressAvailable : Bool) (request : Request) (encodedSize : Nat) :
    Except IngressError response :=
  if authenticated && ingressAvailable then coordinatorApply execute request encodedSize
  else .error .unauthorized

/-- The transport cap applies to the whole envelope. For a verified prepared
    Apply, the ID grows from 64 to 96 bytes with the same one-byte length.
    Invalid tags are rejected before entering this authenticated path. -/
def gatewayEnvelope {response : Type} (execute : Request → response)
    (request : Request) (size : Nat) (tagged : Bool) : Except IngressError response :=
  if size > 4194304 + 1024 then .error .overflow
  else if tagged && size < 96 then .error .malformed
  else gatewayApply execute true true request (if tagged then size - 32 else size)

theorem prepared_gateway_budget {response : Type} (execute : Request → response)
    (request : Request) (logical : Nat) (hasID : 64 ≤ logical) :
    gatewayEnvelope execute request (logical + 32) true = coordinatorApply execute request logical := by
  by_cases cap : logical + 32 > 4194304 + 1024
  · have excess : logical > 4194304 := by omega
    simp [gatewayEnvelope, coordinatorApply, cap, excess]
  · have len : ¬logical + 32 < 96 := by omega
    simp [gatewayEnvelope, gatewayApply, cap, len]

theorem apply_count_overflow {response : Type} (execute : Request → response)
    (r : Request) (size : Nat) (many : 128 < r.keys.length) :
    coordinatorApply execute r size = .error .overflow := by
  simp [coordinatorApply, many]

theorem sdk_gateway_share_kv_semantics {response : Type} (execute : Request → response)
    (request : Request) (encodedSize : Nat) :
    gatewayApply execute true true request encodedSize = coordinatorApply execute request encodedSize := rfl

theorem oversized_apply_rejected_at_both_entry_points {response : Type} (execute : Request → response)
    (request : Request) (encodedSize : Nat) (excess : 4194304 < encodedSize) :
    coordinatorApply execute request encodedSize = .error .overflow ∧
      gatewayApply execute true true request encodedSize = .error .overflow := by
  simp [gatewayApply, coordinatorApply, excess]

theorem admitted_apply_satisfies_contract {response : Type} (execute : Request → response)
    (request : Request) (encodedSize : Nat) (reply : response)
    (admitted : coordinatorApply execute request encodedSize = .ok reply) :
    request.valid encodedSize := by
  unfold coordinatorApply at admitted
  split at admitted
  · contradiction
  next fits =>
    split at admitted
    next valid => exact ⟨Nat.le_of_not_lt (not_or.mp fits).1, valid⟩
    · contradiction

structure PreparedKey where
  key : Key
  lowerBound : Nat
  onPrimaryShard : Bool
  deriving DecidableEq

inductive RollbackReason where
  | unspecified
  | conditionFailed (index : Nat)
  | transactionConflict
  deriving DecidableEq

inductive Terminal where
  | committed (timestamp : Nat)
  | rolledBack (reason : RollbackReason)
  deriving DecidableEq

structure TwoPhaseState where
  request : Request
  attempt : Attempt
  start : Nat
  prepared : List PreparedKey
  decision : Option Terminal

/-- A Messaging policy protects private source progress even when the public
    key version is unchanged. Without a policy only the read fence applies. -/
def effectivePrewriteFence (readFence : Nat) (sourceFence : Option Nat) : Nat :=
  match sourceFence with
  | none => readFence
  | some lastCommit => max readFence lastCommit

@[simp] theorem no_source_fence (readFence : Nat) :
    effectivePrewriteFence readFence none = readFence := rfl

def TwoPhaseState.prewrite (s : TwoPhaseState) (db : Database) (key : Key)
    (latestKeyVersion readFence : Nat) (occupiedByOther onPrimaryShard : Bool)
    (sourceFence : Option Nat := none) : TwoPhaseState :=
  if s.decision.isSome || s.attempt.space ≠ s.request.space || !(s.request.keys.contains key) ||
      (s.prepared.any fun item => item.key == key) || occupiedByOther ||
      s.start < latestKeyVersion || 18446744073709551615 ≤ max s.start (effectivePrewriteFence readFence sourceFence) then
    s
  else if (s.request.checks.filter fun check => check.key == key).all (checksKey s.request db) then
    {s with prepared := ⟨key, max s.start (effectivePrewriteFence readFence sourceFence) + 1, onPrimaryShard⟩ :: s.prepared}
  else s

theorem prewrite_preserves_existing_bound (s : TwoPhaseState) (db : Database)
    (key : Key) (latest readFence : Nat) (occupied primary : Bool) (source : Option Nat)
    (prepared : (s.prepared.any fun item => item.key == key) = true) :
    s.prewrite db key latest readFence occupied primary source = s := by
  simp [TwoPhaseState.prewrite, prepared]

theorem prewrite_exhaustion (s : TwoPhaseState) (db : Database)
    (key : Key) (latest readFence : Nat) (occupied primary : Bool) (source : Option Nat)
    (full : 18446744073709551615 ≤ max s.start (effectivePrewriteFence readFence source)) :
    s.prewrite db key latest readFence occupied primary source = s := by
  simp [TwoPhaseState.prewrite, full]

theorem new_prewrite_bound (s : TwoPhaseState) (db : Database)
    (key : Key) (latest readFence : Nat) (occupied primary : Bool) (source : Option Nat)
    (item : PreparedKey) (fresh : item ∉ s.prepared)
    (added : item ∈ (s.prewrite db key latest readFence occupied primary source).prepared) :
    item.lowerBound = max s.start (effectivePrewriteFence readFence source) + 1 ∧
    item.lowerBound ≤ 18446744073709551615 ∧
    s.start < item.lowerBound ∧ readFence < item.lowerBound ∧
    ∀ ts ∈ source, ts < item.lowerBound := by
  unfold TwoPhaseState.prewrite at added
  split at added
  · contradiction
  next valid =>
    split at added
    · rcases List.mem_cons.mp added with rfl | old
      · simp only [Bool.or_eq_true, decide_eq_true_eq, not_or] at valid
        cases source <;> simp [effectivePrewriteFence] at * <;> omega
      · contradiction
    · contradiction

def TwoPhaseState.ready (s : TwoPhaseState) (timestamp : Nat) : Bool :=
  s.start < timestamp &&
    s.request.keys.all (fun key => s.prepared.any fun item => item.key == key) &&
    s.prepared.all (fun item => item.lowerBound ≤ timestamp)

/-- The primary knows its own prepare record, not remote prepare acknowledgements. -/
def TwoPhaseState.primaryReady (s : TwoPhaseState) (timestamp : Nat) : Bool :=
  s.start < timestamp &&
    s.prepared.any (fun item => item.key == s.attempt.primary && item.onPrimaryShard) &&
    s.prepared.all (fun item => !item.onPrimaryShard || item.lowerBound ≤ timestamp)

inductive Finish where
  | commit (coordinator timestamp : Nat)
  | rollback (coordinator : Nat) (reason : RollbackReason)
  | expire (proposalTerm entryTerm firstObserved now timeout : Nat)

def TwoPhaseState.finish (s : TwoPhaseState) (proposal : Finish) : TwoPhaseState :=
  match s.decision with
  | some _ => s
  | none =>
    match proposal with
    | .commit coordinator timestamp =>
      if coordinator = s.attempt.coordinator && s.primaryReady timestamp then
        {s with decision := some (.committed timestamp)}
      else s
    | .rollback coordinator reason =>
      if coordinator = s.attempt.coordinator then {s with decision := some (.rolledBack reason)} else s
    | .expire proposed entry observed now timeout =>
      if proposed = entry ∧ observed + timeout ≤ now then {s with decision := some (.rolledBack .unspecified)} else s

/-- The SDK sends FinishPrimary only after independent durable prepare evidence. -/
def TwoPhaseState.coordinatorCommit (s : TwoPhaseState) (coordinator timestamp : Nat) : TwoPhaseState :=
  if s.ready timestamp then s.finish (.commit coordinator timestamp) else s

theorem coordinator_ready_implies_primary_ready (s : TwoPhaseState) (timestamp : Nat)
    (ready : s.ready timestamp = true)
    (localPrimary : ∃ item ∈ s.prepared, item.key = s.attempt.primary ∧ item.onPrimaryShard = true) :
    s.primaryReady timestamp = true := by
  unfold TwoPhaseState.ready at ready
  obtain ⟨startAndKeys, bounds⟩ := Bool.and_eq_true_iff.mp ready
  obtain ⟨startLt, _⟩ := Bool.and_eq_true_iff.mp startAndKeys
  obtain ⟨primary, included, equal, primarySide⟩ := localPrimary
  unfold TwoPhaseState.primaryReady
  have found : (s.prepared.any fun item => item.key == s.attempt.primary && item.onPrimaryShard) = true :=
    List.any_eq_true.mpr ⟨primary, included, by simp [equal, primarySide]⟩
  have localBounds : (s.prepared.all fun item => !item.onPrimaryShard || decide (item.lowerBound ≤ timestamp)) = true :=
    List.all_eq_true.mpr (fun item member => by simp [(List.all_eq_true.mp bounds) item member])
  simp [startLt, found, localBounds]

theorem trusted_coordinator_commit_is_accepted (s : TwoPhaseState) (timestamp : Nat)
    (pending : s.decision = none) (ready : s.ready timestamp = true)
    (localPrimary : ∃ item ∈ s.prepared, item.key = s.attempt.primary ∧ item.onPrimaryShard = true) :
    (s.coordinatorCommit s.attempt.coordinator timestamp).decision = some (.committed timestamp) := by
  simp [TwoPhaseState.coordinatorCommit, TwoPhaseState.finish, pending, ready,
    coordinator_ready_implies_primary_ready s timestamp ready localPrimary]

theorem primary_cannot_verify_remote_prepare (s : TwoPhaseState) (remoteKey : Key) (timestamp : Nat)
    (pending : s.decision = none) (localReady : s.primaryReady timestamp = true)
    (participant : remoteKey ∈ s.request.keys)
    (notPrepared : (s.prepared.any fun item => item.key == remoteKey) = false) :
    (s.finish (.commit s.attempt.coordinator timestamp)).decision = some (.committed timestamp) ∧
      (s.coordinatorCommit s.attempt.coordinator timestamp).decision = none := by
  have coverage : (s.request.keys.all fun key => s.prepared.any fun item => item.key == key) = false := by
    cases h : (s.request.keys.all fun key => s.prepared.any fun item => item.key == key) with
    | false => rfl
    | true =>
      have counter := List.all_eq_true.mp h remoteKey participant
      simp [notPrepared] at counter
  simp [TwoPhaseState.finish, TwoPhaseState.coordinatorCommit, TwoPhaseState.ready,
    coverage, localReady, pending]

theorem phase_prewrite_reserves_check_only_key (s : TwoPhaseState) (db : Database)
    (check : Check) (readFence latest : Nat) (onPrimaryShard : Bool) (source : Option Nat)
    (checkIncluded : check ∈ s.request.checks) (pending : s.decision = none)
    (spaceBound : s.attempt.space = s.request.space)
    (validBound : max s.start (effectivePrewriteFence readFence source) < 18446744073709551615)
    (newKey : (s.prepared.any fun item => item.key == check.key) = false)
    (unchanged : latest ≤ s.start)
    (passing : ∀ guard ∈ s.request.checks, guard.key = check.key →
      checksKey s.request db guard = true) :
    ⟨check.key, max s.start (effectivePrewriteFence readFence source) + 1, onPrimaryShard⟩ ∈
      (s.prewrite db check.key latest readFence false onPrimaryShard source).prepared := by
  have applies : check.key ∈ s.request.keys := by
    simp [Request.keys, List.mem_map.mpr ⟨check, checkIncluded, rfl⟩]
  have allChecks : ((s.request.checks.filter fun guard => guard.key == check.key).all
      (checksKey s.request db)) = true := by
    rw [List.all_eq_true]
    intro guard inside
    have detail := List.mem_filter.mp inside
    exact passing guard detail.1 (beq_iff_eq.mp detail.2)
  simp [TwoPhaseState.prewrite, pending, spaceBound, applies, newKey, Nat.not_lt.mpr unchanged,
    Nat.not_le.mpr validBound, allChecks]

theorem phase_finishes_at_most_once (s : TwoPhaseState) (decision : Terminal) (proposal : Finish)
    (recorded : s.decision = some decision) : s.finish proposal = s := by
  simp [TwoPhaseState.finish, recorded]

def TwoPhaseState.preparedAt (s : TwoPhaseState) (atKey : PhysicalKey) : Option PreparedKey :=
  s.prepared.find? (fun item => physical s.request.space item.key == atKey)

def TwoPhaseState.provisional (s : TwoPhaseState) (atKey : PhysicalKey) : Option Mutation :=
  if (s.preparedAt atKey).isSome then lookupWrite s.request.space atKey s.request.writes else none

theorem prepared_intent_isolated_by_keyspace (s : TwoPhaseState) (other : Keyspace)
    (key : Key) (different : s.request.space ≠ other) :
    s.preparedAt (physical other key) = none := by
  apply List.find?_eq_none.mpr
  intro item _
  simp only [beq_iff_eq]
  exact fun equal => different (Keyspace.physical_inj equal).1

theorem coverage_exposes_every_provisional_write (s : TwoPhaseState) (atKey : PhysicalKey)
    (coverage : ∀ key ∈ s.request.keys, ∃ item ∈ s.prepared, item.key = key) :
    s.provisional atKey = lookupWrite s.request.space atKey s.request.writes := by
  unfold TwoPhaseState.provisional
  cases found : lookupWrite s.request.space atKey s.request.writes with
  | none => split <;> rfl
  | some mutation =>
    obtain ⟨key, participant, equal⟩ := matched_write_is_participant s.request atKey mutation found
    obtain ⟨item, member, itemKey⟩ := coverage key participant
    have durable : (s.preparedAt atKey).isSome = true :=
      List.find?_isSome.mpr ⟨item, member, by simp [itemKey, equal]⟩
    simp [durable]

theorem phase_commit_requires_every_participant (s : TwoPhaseState) (coordinator timestamp : Nat)
    (pending : s.decision = none)
    (committed : (s.coordinatorCommit coordinator timestamp).decision = some (.committed timestamp)) :
    s.start < timestamp ∧ coordinator = s.attempt.coordinator ∧
    (∀ key ∈ s.request.keys, ∃ item ∈ s.prepared, item.key = key) ∧
    ∀ item ∈ s.prepared, item.lowerBound ≤ timestamp := by
  unfold TwoPhaseState.coordinatorCommit at committed
  split at committed
  · rename_i ready
    have authorized : coordinator = s.attempt.coordinator := by
      by_cases h : coordinator = s.attempt.coordinator
      · exact h
      ·
        simp [TwoPhaseState.finish, pending, h] at committed
    unfold TwoPhaseState.ready at ready
    obtain ⟨startAndKeys, bounds⟩ := Bool.and_eq_true_iff.mp ready
    obtain ⟨startLt, keys⟩ := Bool.and_eq_true_iff.mp startAndKeys
    refine ⟨by simpa using startLt, authorized, ?_, by simpa [List.all_eq_true] using bounds⟩
    intro key involved
    have included := List.all_eq_true.mp keys key involved
    simpa [List.any_eq_true] using included
  · simp [pending] at committed

theorem expiry_uses_proposal_term_after_election (s : TwoPhaseState) (proposalTerm observed elapsed : Nat)
    (pending : s.decision = none) :
    (s.finish (.expire proposalTerm proposalTerm observed (observed + elapsed) elapsed)).decision =
      some (.rolledBack .unspecified) := by
  simp [TwoPhaseState.finish, pending]

inductive PrimaryStatus where
  | pending
  | missing
  | unreachable
  | terminal (decision : Terminal)
  deriving DecidableEq

def visibleIntent (previous : Option Record) (incarnation start readTime : Nat)
    (provisional : Option Mutation) (status : PrimaryStatus) : Except Unit (Option Record) :=
  if readTime ≤ start then .ok previous
  else
    match status with
    | .pending | .missing | .unreachable => .error ()
    | .terminal (.rolledBack _) => .ok previous
    | .terminal (.committed ts) =>
      if ts ≤ readTime then
        match provisional with
        | none => .ok previous
        | some mutation => .ok (mutation.record ⟨incarnation, ts⟩)
      else .ok previous

theorem pending_intent_read_does_not_skip_absent_key (incarnation start readTime : Nat)
    (mutation : Mutation) (oldEnough : start < readTime) :
    visibleIntent none incarnation start readTime (some mutation) .pending = .error () := by
  simp [visibleIntent, Nat.not_le.mpr oldEnough]

theorem primary_commit_visible_before_secondary_cleanup (previous : Option Record)
    (incarnation start commit readTime : Nat) (mutation : Mutation)
    (afterStart : start < commit) (afterCommit : commit ≤ readTime) :
    visibleIntent previous incarnation start readTime (some mutation) (.terminal (.committed commit)) =
      .ok (mutation.record ⟨incarnation, commit⟩) := by
  simp [visibleIntent, Nat.not_le.mpr (Nat.lt_of_lt_of_le afterStart afterCommit), afterCommit]

theorem rolled_back_intent_keeps_previous (reason : RollbackReason) (previous : Option Record)
    (incarnation start readTime : Nat) (mutation : Mutation) :
    visibleIntent previous incarnation start readTime (some mutation) (.terminal (.rolledBack reason)) =
      .ok previous := by
  unfold visibleIntent
  split <;> rfl

theorem committed_transaction_reads_as_atomic_write_set (s : TwoPhaseState) (db : Database)
    (coordinator commit readTime : Nat) (pending : s.decision = none)
    (committed : (s.coordinatorCommit coordinator commit).decision = some (.committed commit))
    (afterCommit : commit ≤ readTime) (key : PhysicalKey) :
    visibleIntent (db key) s.attempt.incarnation s.start readTime
      (s.provisional key) (.terminal (.committed commit)) =
      .ok (applyAll db s.request ⟨s.attempt.incarnation, commit⟩ key) := by
  obtain ⟨afterStart, _, coverage, _⟩ := phase_commit_requires_every_participant s coordinator commit pending committed
  rw [coverage_exposes_every_provisional_write s key coverage]
  cases write : lookupWrite s.request.space key s.request.writes with
  | none =>
    simp [visibleIntent, Nat.not_le.mpr (Nat.lt_of_lt_of_le afterStart afterCommit),
      afterCommit, write, applyAll]
  | some mutation =>
    simpa [write, applyAll] using
      primary_commit_visible_before_secondary_cleanup (db key) s.attempt.incarnation s.start
        commit readTime mutation afterStart afterCommit

structure ReadView where
  incarnation : Nat
  space : Keyspace
  shard : Nat
  epoch : Nat
  generation : Nat
  deriving DecidableEq

structure ReadState where
  binding : ReadView
  latestUserMutation : Nat
  unresolvedIntents : Bool
  readFence : Nat
  readFloor : Nat

def certifyView (s : ReadState) (timestamp : Option Nat) : Option ReadView :=
  if s.unresolvedIntents then none
  else
    match timestamp with
    | none => some s.binding
    | some read =>
      if s.readFloor ≤ read ∧ s.latestUserMutation ≤ read then some s.binding else none

def acceptView (s : ReadState) (timestamp : Option Nat) (view : ReadView) : Bool :=
  certifyView s timestamp == some view

def acceptReadViewV2 (version : Byte) (s : ReadState) (timestamp : Option Nat) (view : ReadView) : Bool :=
  version == 2 && acceptView s timestamp view

theorem legacy_read_view_rejected (s : ReadState) (timestamp : Option Nat) (view : ReadView) :
    acceptReadViewV2 1 s timestamp view = false := by simp [acceptReadViewV2]

theorem read_view_matches_keyspace (s : ReadState) (timestamp : Option Nat) (view : ReadView)
    (accepted : acceptView s timestamp view = true) :
    view.space = s.binding.space := by
  have certified : certifyView s timestamp = some view := beq_iff_eq.mp accepted
  unfold certifyView at certified
  split at certified
  · simp at certified
  · cases timestamp with
    | none =>
      exact congrArg ReadView.space (Option.some.inj certified).symm
    | some read =>
      simp only at certified
      split at certified
      · exact congrArg ReadView.space (Option.some.inj certified).symm
      · simp at certified

theorem read_view_rejected_across_keyspaces (s : ReadState) (timestamp : Option Nat)
    (view : ReadView) (different : view.space ≠ s.binding.space) :
    acceptView s timestamp view = false := by
  cases b : acceptView s timestamp view with
  | false => rfl
  | true => exact False.elim (different (read_view_matches_keyspace s timestamp view b))

theorem stale_view_cannot_certify_timestamp (s : ReadState) (read : Nat)
    (newerMutation : read < s.latestUserMutation) :
    certifyView s (some read) = none := by
  by_cases unresolved : s.unresolvedIntents <;>
    simp [certifyView, unresolved, Nat.not_le.mpr newerMutation]

theorem unresolved_intent_prevents_certification (s : ReadState) (timestamp : Option Nat)
    (unresolved : s.unresolvedIntents = true) : certifyView s timestamp = none := by
  simp [certifyView, unresolved]

theorem read_fence_alone_preserves_guard (s : ReadState) (view : ReadView) (read fence : Nat)
    (accepted : acceptView s (some read) view = true) :
    acceptView {s with readFence := max s.readFence fence} (some read) view = true := by
  exact accepted

def ReadState.bumpGeneration (s : ReadState) : ReadState :=
  {s with binding := {s.binding with generation := s.binding.generation + 1}}

theorem mutation_generation_invalidates_old_view (s : ReadState) (timestamp : Option Nat) :
    acceptView s.bumpGeneration timestamp s.binding = false := by
  let updated := s.bumpGeneration
  change acceptView updated timestamp s.binding = false
  have different : updated.binding ≠ s.binding := by
    intro equal
    have generation := congrArg ReadView.generation equal
    dsimp [updated, ReadState.bumpGeneration] at generation
    omega
  cases unresolved : updated.unresolvedIntents with
  | true => simp [acceptView, certifyView, unresolved]
  | false =>
    cases timestamp with
    | none => simp [acceptView, certifyView, unresolved, different]
    | some read =>
      by_cases eligible : updated.readFloor ≤ read ∧ updated.latestUserMutation ≤ read
      · simp [acceptView, certifyView, unresolved, eligible, different]
      · simp [acceptView, certifyView, unresolved, eligible]

theorem scan_token_rejected_across_keyspaces (incarnation : Nat) (space : Keyspace)
    (bounds : ScanBounds) (token : ScanToken) (different : token.space ≠ space) :
    resumeScan incarnation space bounds token = none := by
  simp [resumeScan, different]

theorem phase_decision_survives_follow_up (s : TwoPhaseState) (decision : Terminal)
    (recorded : s.decision = some decision) (entries : List Finish) :
    entries.foldl TwoPhaseState.finish s = s := by
  induction entries with
  | nil => rfl
  | cons next rest ih =>
    simp [List.foldl_cons, phase_finishes_at_most_once s decision next recorded, ih]

theorem phase_conflict_never_prepares_key (s : TwoPhaseState) (db : Database) (key : Key)
    (latestKeyVersion readFence : Nat) (onPrimaryShard : Bool) :
    s.prewrite db key latestKeyVersion readFence true onPrimaryShard = s := by
  simp [TwoPhaseState.prewrite]

theorem phase_rollback_fences_delayed_prewrite (s : TwoPhaseState) (db : Database) (key : Key)
    (latestKeyVersion readFence : Nat) (onPrimaryShard : Bool) (reason : RollbackReason)
    (rollback : s.decision = some (.rolledBack reason)) :
    s.prewrite db key latestKeyVersion readFence false onPrimaryShard = s := by
  simp [TwoPhaseState.prewrite, rollback]

theorem acknowledged_commit_precedes_later_read (high commit : Nat) (readBlock : TimestampBlock)
    (durable : commit ≤ high) (readAt : reserveTimestamps high 0 1 = some readBlock)
    (notEmpty : 0 < readBlock.count) :
    commit < readBlock.first := by
  have later := (allocation_strictly_above_floor high 0 1 readBlock readAt 0 notEmpty).1
  exact Nat.lt_of_le_of_lt durable (by simpa using later)

def scanBoundsValid (b : ScanBounds) : Prop :=
  (∀ lo, b.start = some lo → validKey lo) ∧
    (∀ hi, b.stop = some hi → validKey hi) ∧
    (∀ lo hi, b.start = some lo → b.stop = some hi → ByteLex lo hi)

def scanContains (bounds : ScanBounds) (key : Key) : Prop :=
  (∀ start, bounds.start = some start → start = key ∨ ByteLex start key) ∧
    (∀ stop, bounds.stop = some stop → ByteLex key stop)

def positionKey : ScanPosition → Key
  | .afterRecord k | .atBoundary k => k

/-- Exclusive positions name records. Inclusive shard boundaries may be
    the bare prefix, but must still fit the logical key byte budget. -/
def validScanPosition : ScanPosition → Bool
  | .afterRecord key => by
    letI : Decidable (validKey key) := by unfold validKey; infer_instance
    exact decide (validKey key)
  | .atBoundary key => decide (key.length ≤ 16384)

instance (b : ScanBounds) : Decidable (scanBoundsValid b) := by
  obtain ⟨lo, hi⟩ := b
  cases lo <;> cases hi <;> simp [scanBoundsValid, validKey, ByteLex] <;> infer_instance

instance (b : ScanBounds) (key : Key) : Decidable (scanContains b key) := by
  obtain ⟨lo, hi⟩ := b
  cases lo <;> cases hi <;> simp [scanContains, ByteLex] <;> infer_instance

def checkScanToken (incarnation : Nat) (space : Keyspace) (bounds : ScanBounds)
    (token : ScanToken) : Option ScanPosition :=
  (resumeScan incarnation space bounds token).filter fun pos =>
    validScanPosition pos && decide (scanBoundsValid bounds ∧ scanContains bounds (positionKey pos))

theorem validated_scan_position_stays_in_range (incarnation : Nat) (space : Keyspace)
    (bounds : ScanBounds) (token : ScanToken) (pos : ScanPosition)
    (valid : checkScanToken incarnation space bounds token = some pos) :
    scanContains bounds (positionKey pos) := by
  simp only [checkScanToken, Option.filter_eq_some_iff, Bool.and_eq_true, decide_eq_true_eq] at valid
  exact valid.2.2.2

theorem validated_scan_record_requires_key (incarnation : Nat) (space : Keyspace)
    (bounds : ScanBounds) (token : ScanToken) (key : Key)
    (valid : checkScanToken incarnation space bounds token = some (.afterRecord key)) :
    validKey key := by
  simp only [checkScanToken, Option.filter_eq_some_iff, Bool.and_eq_true, validScanPosition,
    decide_eq_true_eq] at valid
  exact valid.2.1

theorem unbounded_scan_position_exact (incarnation : Nat) (space : Keyspace) (pos : ScanPosition) :
    checkScanToken incarnation space ⟨none,none⟩ ⟨incarnation,space,⟨none,none⟩,pos⟩ = some pos ↔
      match pos with
      | .afterRecord key => validKey key
      | .atBoundary key => key.length ≤ 16384 := by
  cases pos <;> simp [checkScanToken, Option.filter_eq_some_iff, resumeScan, validScanPosition,
    scanBoundsValid, scanContains]

inductive ReadPath where
  | snapshot
  | timestamped
  deriving DecidableEq

def selectReadPath (guarded : Bool) (intentKeys : List PhysicalKey)
    (requested : PhysicalKey → Bool) : ReadPath :=
  if (guarded && !intentKeys.isEmpty) || intentKeys.any requested then .timestamped
  else .snapshot

theorem absent_overlapping_intent_selects_timestamped_read (intents : List PhysicalKey)
    (key : PhysicalKey) (requested : PhysicalKey → Bool)
    (locked : key ∈ intents) (inRequest : requested key = true) :
    selectReadPath false intents requested = .timestamped := by
  have any := List.any_eq_true.mpr ⟨key, locked, inRequest⟩
  simp [selectReadPath, any]

theorem guarded_read_checks_all_shard_intents (key : PhysicalKey) (intents : List PhysicalKey)
    (requested : PhysicalKey → Bool) :
    selectReadPath true (key :: intents) requested = .timestamped := by
  simp [selectReadPath]

structure ScanEntry where
  key : Key
  read : Except Unit (Option Record)

def readScanEntries : List ScanEntry → Except Unit (List (Key × Record))
  | [] => .ok []
  | entry :: rest => do
    let observed ← entry.read
    let remaining ← readScanEntries rest
    match observed with
    | none => pure remaining
    | some record => pure ((entry.key, record) :: remaining)

theorem unresolved_scan_entry_prevents_success (entries : List ScanEntry) (entry : ScanEntry)
    (member : entry ∈ entries) (unknown : entry.read = .error ()) :
    readScanEntries entries = .error () := by
  induction entries with
  | nil => simp at member
  | cons first rest ih =>
    rcases List.mem_cons.mp member with firstIsEntry | later
    · subst first
      simp [readScanEntries, unknown, Bind.bind, Except.bind]
    · cases observed : first.read with
      | error empty => cases empty; simp [readScanEntries, observed, Bind.bind, Except.bind]
      | ok record =>
        simp [readScanEntries, observed, ih later, Bind.bind, Except.bind]

structure Version where
  timestamp : Nat
  record : Option Record

def newestVersionAt (versions : List Version) (read : Nat) : Option Version :=
  versions.find? (fun version => version.timestamp ≤ read)

theorem timestamped_read_is_latest_eligible (versions : List Version) (read : Nat) (found : Version)
    (ordered : versions.Pairwise (fun prior newer => newer.timestamp < prior.timestamp))
    (selected : newestVersionAt versions read = some found) :
    found ∈ versions ∧ found.timestamp ≤ read ∧
      ∀ version ∈ versions, version.timestamp ≤ read → version.timestamp ≤ found.timestamp := by
  change List.find? (fun version => decide (version.timestamp ≤ read)) versions = some found at selected
  refine ⟨List.mem_of_find?_eq_some selected, ?_, ?_⟩
  · have yes := List.find?_some (p := fun (version : Version) => decide (version.timestamp ≤ read)) selected
    exact of_decide_eq_true yes
  · induction versions with
    | nil => simp at selected
    | cons top rest ih =>
      obtain ⟨before, restOrdered⟩ := List.pairwise_cons.mp ordered
      by_cases visible : top.timestamp ≤ read
      · have exactTop : top = found := by simpa [List.find?, visible] using selected
        intro version member _
        rcases List.mem_cons.mp member with isTop | later
        · simp [isTop, exactTop]
        · rw [← exactTop]
          exact Nat.le_of_lt (before version later)
      · have selectedRest : newestVersionAt rest read = some found := by
          simpa [newestVersionAt, List.find?, visible] using selected
        intro version member eligible
        rcases List.mem_cons.mp member with isTop | later
        · subst version
          exact False.elim (visible eligible)
        · exact ih restOrdered selectedRest version later eligible

structure PrepareInput where
  key : Key
  newestVersion : Nat
  readFence : Nat
  sourceFence : Option Nat := none

def TwoPhaseState.prewriteGroup (s : TwoPhaseState) (db : Database) (input : List PrepareInput)
    (lockedByAnother : Key → Bool) (primaryShard : Bool) : Option TwoPhaseState :=
  let tentative := input.foldl (fun state entry =>
    state.prewrite db entry.key entry.newestVersion entry.readFence (lockedByAnother entry.key)
      primaryShard entry.sourceFence) s
  if input.all (fun entry => tentative.prepared.any (fun item => item.key == entry.key)) then
    some tentative
  else none

theorem grouped_prewrite_success_covers_every_key (s : TwoPhaseState) (db : Database)
    (input : List PrepareInput) (lockedByAnother : Key → Bool) (primaryShard : Bool)
    (prepared : TwoPhaseState) (accepted : s.prewriteGroup db input lockedByAnother primaryShard = some prepared) :
    ∀ entry ∈ input, ∃ item ∈ prepared.prepared, item.key = entry.key := by
  dsimp only [TwoPhaseState.prewriteGroup] at accepted
  split at accepted
  · rename_i covered
    cases Option.some.inj accepted
    intro entry included
    have found := List.all_eq_true.mp covered entry included
    simpa [List.any_eq_true] using found
  · simp at accepted

theorem scan_records_preserve_candidate_order (entries : List ScanEntry) (records : List (Key × Record))
    (result : readScanEntries entries = .ok records) :
    (records.map Prod.fst).Sublist (entries.map ScanEntry.key) := by
  induction entries generalizing records with
  | nil =>
    simp [readScanEntries] at result
    subst records
    exact .slnil
  | cons first rest ih =>
    cases observation : first.read with
    | error empty =>
      cases empty
      simp [readScanEntries, observation, Bind.bind, Except.bind] at result
    | ok entry =>
      cases remain : readScanEntries rest with
      | error empty =>
        cases empty
        simp [readScanEntries, observation, remain, Bind.bind, Except.bind] at result
      | ok tail =>
        have preserved := ih tail remain
        cases entry with
        | none =>
          simp [readScanEntries, observation, remain, Bind.bind, Except.bind, Pure.pure, Except.pure] at result
          subst records
          exact .cons first.key preserved
        | some record =>
          simp [readScanEntries, observation, remain, Bind.bind, Except.bind, Pure.pure, Except.pure] at result
          subst records
          exact .cons_cons first.key preserved

theorem scan_returns_ascending_keys (entries : List ScanEntry) (records : List (Key × Record))
    (ordered : (entries.map ScanEntry.key).Pairwise ByteLex)
    (result : readScanEntries entries = .ok records) :
    (records.map Prod.fst).Pairwise ByteLex :=
  ordered.sublist (scan_records_preserve_candidate_order entries records result)

example :
    let space : Keyspace := ⟨[48], by decide⟩
    let primary : Key := [1]
    let secondary : Key := [2]
    let attempt : Attempt := ⟨1, 5, 1, space, primary⟩
    let request : Request := ⟨space, [], [⟨primary, .put []⟩, ⟨secondary, .put []⟩]⟩
    let s : TwoPhaseState := ⟨request, attempt, 19, [⟨primary, 20, true⟩], none⟩
    (s.finish (.commit 5 20)).decision = some (.committed 20) ∧
      (s.coordinatorCommit 5 20).decision = none := by
  exact primary_cannot_verify_remote_prepare _ [2] 20 rfl (by decide) (by decide) (by decide)

/-! ### Pillar 5: `sdk.ReadSet` Write-Skew Prevention, Batched `AllocateTimestamp`, and Primary-Pushed Lock Resolution -/

/-- Translate an observed point-key read into an `ApplyRequest.Check` guard:
    `EXISTENCE_ABSENT` when absent, `Check_Revision` when present. -/
def readSetGuard (key : Key) : Option Record → Check
  | none => ⟨key, .absent⟩
  | some record => ⟨key, .revision record.revision⟩

theorem read_set_guard_holds_on_observed_snapshot (request : Request) (db : Database)
    (key : Key) :
    checksKey request db (readSetGuard key (db (physical request.space key))) = true := by
  cases h : db (physical request.space key) with
  | none => simp [readSetGuard, checksKey, h, Condition.holds]
  | some rec => simp [readSetGuard, checksKey, h, Condition.holds]

theorem read_set_guard_rejects_changed_observation_on_prewrite
    (s : TwoPhaseState) (db : Database) (key : Key) (observed : Option Record)
    (latestKeyVersion readFence : Nat) (occupiedByOther onPrimaryShard : Bool)
    (guarded : readSetGuard key observed ∈ s.request.checks)
    (changed : (observed = none ∧ (db (physical s.request.space key)).isSome = true) ∨
      ∃ obsRec, observed = some obsRec ∧
        (db (physical s.request.space key) = none ∨
          ∃ curRec, db (physical s.request.space key) = some curRec ∧
            curRec.revision ≠ obsRec.revision)) :
    s.prewrite db key latestKeyVersion readFence occupiedByOther onPrimaryShard = s := by
  have checkFails : checksKey s.request db (readSetGuard key observed) = false := by
    rcases changed with ⟨obsNone, curSome⟩ | ⟨obsRec, obsEq, goneOrChanged⟩
    · subst obsNone
      obtain ⟨curRec, curEq⟩ := Option.isSome_iff_exists.mp curSome
      simp [readSetGuard, checksKey, curEq, Condition.holds]
    · subst obsEq
      rcases goneOrChanged with curNone | ⟨curRec, curEq, neRev⟩
      · simp [readSetGuard, checksKey, curNone, Condition.holds]
      · simp [readSetGuard, checksKey, curEq, Condition.holds, neRev]
  have inFilter : readSetGuard key observed ∈
      s.request.checks.filter (fun check => check.key == key) := by
    apply List.mem_filter.mpr
    refine ⟨guarded, ?_⟩
    cases observed <;> simp [readSetGuard]
  have notAll : ((s.request.checks.filter fun check => check.key == key).all
      (checksKey s.request db)) = false := by
    apply Bool.eq_false_iff.mpr
    intro allTrue
    have ok := List.all_eq_true.mp allTrue _ inFilter
    simp [checkFails] at ok
  unfold TwoPhaseState.prewrite
  split
  · rfl
  · simp [notAll]

theorem prewrite_rejects_snapshot_older_than_committed_version
    (s : TwoPhaseState) (db : Database) (key : Key)
    (latestKeyVersion readFence : Nat) (occupiedByOther onPrimaryShard : Bool)
    (freshOnKey : (s.prepared.any fun item => item.key == key) = false)
    (staleSnapshot : s.start < latestKeyVersion) :
    ((s.prewrite db key latestKeyVersion readFence occupiedByOther onPrimaryShard).prepared.any
      fun item => item.key == key) = false := by
  have unchanged :
      s.prewrite db key latestKeyVersion readFence occupiedByOther onPrimaryShard = s := by
    simp [TwoPhaseState.prewrite, staleSnapshot]
  rw [unchanged]
  exact freshOnKey

/-- Execution schedule of two cross-shard `2PC` transactions `T1` and `T2`
    respecting per-key exclusive Percolator intent intervals and MVCC commit
    version monotonicity on written keys. -/
structure CrossShardSkewSchedule (s1 s2 : TwoPhaseState) (kA kB : Key)
    (commit1 commit2 : Nat) where
  prewrite1A : Nat
  release1A : Nat
  prewrite1B : Nat
  release1B : Nat
  commitStep1 : Nat
  prewrite2A : Nat
  release2A : Nat
  prewrite2B : Nat
  release2B : Nat
  commitStep2 : Nat
  latestAtPrewrite1A : Nat
  latestAtPrewrite2B : Nat
  order1A : prewrite1A < commitStep1 ∧ commitStep1 ≤ release1A
  order1B : prewrite1B < commitStep1 ∧ commitStep1 ≤ release1B
  order2A : prewrite2A < commitStep2 ∧ commitStep2 ≤ release2A
  order2B : prewrite2B < commitStep2 ∧ commitStep2 ≤ release2B
  exclusiveOnA : release1A < prewrite2A ∨ release2A < prewrite1A
  exclusiveOnB : release1B < prewrite2B ∨ release2B < prewrite1B
  versionVisibleAfterRelease1B : release1B < prewrite2B → commit1 ≤ latestAtPrewrite2B
  versionVisibleAfterRelease2A : release2A < prewrite1A → commit2 ≤ latestAtPrewrite1A

/-- Cross-shard `ReadSet` Write-Skew Impossibility (Snapshot Ordering):
    If `T1` guards `kA` via `readSetGuard` and writes `kB`, while `T2` guards `kB`
    via `readSetGuard` and writes `kA`, they cannot both prepare their participant
    keys and commit from snapshots prior to each other's commits
    (`s1.start < commit2` and `s2.start < commit1`). -/
theorem read_set_prevents_cross_shard_write_skew
    (s1 init1 s2 init2 : TwoPhaseState)
    (db1 db2 : Database) (kA kB : Key) (obsA obsB : Option Record)
    (fence1 fence2 coord1 coord2 commit1 commit2 : Nat)
    (occ1 occ2 prim1 prim2 : Bool)
    (sched : CrossShardSkewSchedule s1 s2 kA kB commit1 commit2)
    (guard1 : readSetGuard kA obsA ∈ s1.request.checks)
    (guard2 : readSetGuard kB obsB ∈ s2.request.checks)
    (sameStart1 : init1.start = s1.start)
    (sameStart2 : init2.start = s2.start)
    (fresh1A : (init1.prepared.any fun item => item.key == kA) = false)
    (fresh2B : (init2.prepared.any fun item => item.key == kB) = false)
    (step1A : (s1.prepared.any fun item => item.key == kA) =
      ((init1.prewrite db1 kA sched.latestAtPrewrite1A fence1 occ1 prim1).prepared.any
        fun item => item.key == kA))
    (step2B : (s2.prepared.any fun item => item.key == kB) =
      ((init2.prewrite db2 kB sched.latestAtPrewrite2B fence2 occ2 prim2).prepared.any
        fun item => item.key == kB))
    (pending1 : s1.decision = none)
    (pending2 : s2.decision = none)
    (committed1 : (s1.coordinatorCommit coord1 commit1).decision = some (.committed commit1))
    (committed2 : (s2.coordinatorCommit coord2 commit2).decision = some (.committed commit2))
    (skew1 : s1.start < commit2)
    (skew2 : s2.start < commit1) : False := by
  have kAIn1 : kA ∈ s1.request.keys := by
    have keyEq : (readSetGuard kA obsA).key = kA := by cases obsA <;> rfl
    exact List.mem_append_left _ (keyEq ▸ List.mem_map_of_mem guard1)
  have kBIn2 : kB ∈ s2.request.keys := by
    have keyEq : (readSetGuard kB obsB).key = kB := by cases obsB <;> rfl
    exact List.mem_append_left _ (keyEq ▸ List.mem_map_of_mem guard2)
  obtain ⟨_, _, cov1, _⟩ := phase_commit_requires_every_participant s1 coord1 commit1 pending1 committed1
  obtain ⟨_, _, cov2, _⟩ := phase_commit_requires_every_participant s2 coord2 commit2 pending2 committed2
  by_cases firstCommitsEarlier : sched.commitStep1 ≤ sched.commitStep2
  · have rel1BeforePre2 : sched.release1B < sched.prewrite2B := by
      rcases sched.exclusiveOnB with ok | rev
      · exact ok
      · have h2 := sched.order2B.2
        have h1 := sched.order1B.1
        omega
    have latestGeCommit1 : commit1 ≤ sched.latestAtPrewrite2B :=
      sched.versionVisibleAfterRelease1B rel1BeforePre2
    have staleInit2 : init2.start < sched.latestAtPrewrite2B := by
      rw [sameStart2]
      exact Nat.lt_of_lt_of_le skew2 latestGeCommit1
    have rejected2B := prewrite_rejects_snapshot_older_than_committed_version
      init2 db2 kB sched.latestAtPrewrite2B fence2 occ2 prim2 fresh2B staleInit2
    obtain ⟨item2B, mem2B, key2B⟩ := cov2 kB kBIn2
    have has2B : (s2.prepared.any fun item => item.key == kB) = true :=
      List.any_eq_true.mpr ⟨item2B, mem2B, beq_iff_eq.mpr key2B⟩
    rw [step2B, rejected2B] at has2B
    cases has2B
  · have secondCommitsEarlier : sched.commitStep2 < sched.commitStep1 :=
      Nat.lt_of_not_ge firstCommitsEarlier
    have rel2BeforePre1 : sched.release2A < sched.prewrite1A := by
      rcases sched.exclusiveOnA with rev | ok
      · have h1 := sched.order1A.2
        have h2 := sched.order2A.1
        omega
      · exact ok
    have latestGeCommit2 : commit2 ≤ sched.latestAtPrewrite1A :=
      sched.versionVisibleAfterRelease2A rel2BeforePre1
    have staleInit1 : init1.start < sched.latestAtPrewrite1A := by
      rw [sameStart1]
      exact Nat.lt_of_lt_of_le skew1 latestGeCommit2
    have rejected1A := prewrite_rejects_snapshot_older_than_committed_version
      init1 db1 kA sched.latestAtPrewrite1A fence1 occ1 prim1 fresh1A staleInit1
    obtain ⟨item1A, mem1A, key1A⟩ := cov1 kA kAIn1
    have has1A : (s1.prepared.any fun item => item.key == kA) = true :=
      List.any_eq_true.mpr ⟨item1A, mem1A, beq_iff_eq.mpr key1A⟩
    rw [step1A, rejected1A] at has1A
    cases has1A

/-! ### Batched `AllocateTimestamp(count, min_after_ts)` -/

structure TimestampAllocator where
  highWater : Nat
  deriving DecidableEq, Repr

def TimestampBlock.last (block : TimestampBlock) : Nat :=
  block.first + block.count - 1

def TimestampBlock.atOffset (block : TimestampBlock) (offset : Nat) : Nat :=
  block.first + offset

def allocateTimestampBatch (allocator : TimestampAllocator) (count minAfterTs : Nat) :
    Option (TimestampAllocator × TimestampBlock) :=
  match reserveTimestamps allocator.highWater minAfterTs count with
  | some block => some (⟨block.last⟩, block)
  | none => none

theorem batched_timestamp_allocation_monotone_and_within_u64
    (allocator next : TimestampAllocator) (count minAfterTs : Nat) (block : TimestampBlock)
    (allocated : allocateTimestampBatch allocator count minAfterTs = some (next, block)) :
    1 ≤ count ∧
      block.count = count ∧
      allocator.highWater < next.highWater ∧
      next.highWater = block.last ∧
      next.highWater < 18446744073709551616 ∧
      (∀ i < count,
        max allocator.highWater minAfterTs < block.atOffset i ∧
        block.atOffset i ≤ next.highWater ∧
        block.atOffset i < 18446744073709551616) ∧
      (∀ i j, i < j → j < count → block.atOffset i < block.atOffset j) := by
  unfold allocateTimestampBatch at allocated
  cases hRes : reserveTimestamps allocator.highWater minAfterTs count with
  | none => simp [hRes] at allocated
  | some blk =>
    rw [hRes] at allocated
    simp only [Option.some.injEq, Prod.mk.injEq] at allocated
    rcases allocated with ⟨rfl, rfl⟩
    unfold reserveTimestamps at hRes
    split at hRes
    · rename_i bounds
      cases Option.some.inj hRes
      have posCount : 1 ≤ count := bounds.1
      have fitsU64 : max allocator.highWater minAfterTs + count < 18446744073709551616 := bounds.2
      have highLeMax : allocator.highWater ≤ max allocator.highWater minAfterTs :=
        Nat.le_max_left _ _
      refine ⟨posCount, rfl, ?_, rfl, ?_, ?_, ?_⟩
      · dsimp [TimestampBlock.last]
        omega
      · dsimp [TimestampBlock.last]
        omega
      · intro i hi
        dsimp [TimestampBlock.atOffset, TimestampBlock.last]
        omega
      · intro i j hij _
        dsimp [TimestampBlock.atOffset]
        omega
    · simp at hRes

theorem sequential_timestamp_batches_never_overlap
    (a0 a1 a2 : TimestampAllocator) (c1 m1 c2 m2 : Nat)
    (b1 b2 : TimestampBlock)
    (alloc1 : allocateTimestampBatch a0 c1 m1 = some (a1, b1))
    (alloc2 : allocateTimestampBatch a1 c2 m2 = some (a2, b2))
    (i j : Nat) (hi : i < c1) (hj : j < c2) :
    b1.atOffset i < b2.atOffset j := by
  have firstProps := batched_timestamp_allocation_monotone_and_within_u64 a0 a1 c1 m1 b1 alloc1
  have secondProps := batched_timestamp_allocation_monotone_and_within_u64 a1 a2 c2 m2 b2 alloc2
  have iLeHigh1 : b1.atOffset i ≤ a1.highWater := (firstProps.2.2.2.2.2.1 i hi).2.1
  have high1LtJ : max a1.highWater m2 < b2.atOffset j := (secondProps.2.2.2.2.2.1 j hj).1
  have high1LeMax : a1.highWater ≤ max a1.highWater m2 := Nat.le_max_left _ _
  omega

theorem single_step_commit_timestamp_satisfies_two_phase_bounds
    (allocator next : TimestampAllocator) (startTs minCommitTimestamp count : Nat)
    (block : TimestampBlock)
    (allocated : allocateTimestampBatch allocator count
      (max startTs (minCommitTimestamp - 1)) = some (next, block)) :
    let commitTs := block.first
    startTs < commitTs ∧
      minCommitTimestamp ≤ commitTs ∧
      allocator.highWater < commitTs ∧
      commitTs < 18446744073709551616 := by
  have props := batched_timestamp_allocation_monotone_and_within_u64
    allocator next count (max startTs (minCommitTimestamp - 1)) block allocated
  have zeroLt : 0 < count := props.1
  obtain ⟨aboveFloor, _, u64⟩ := props.2.2.2.2.2.1 0 zeroLt
  have firstEq : block.atOffset 0 = block.first := by simp [TimestampBlock.atOffset]
  rw [firstEq] at aboveFloor u64
  have highLe : allocator.highWater ≤
      max allocator.highWater (max startTs (minCommitTimestamp - 1)) := Nat.le_max_left _ _
  have floorLe : max startTs (minCommitTimestamp - 1) ≤
      max allocator.highWater (max startTs (minCommitTimestamp - 1)) := Nat.le_max_right _ _
  have startLe : startTs ≤ max startTs (minCommitTimestamp - 1) := Nat.le_max_left _ _
  have minSubLe : minCommitTimestamp - 1 ≤ max startTs (minCommitTimestamp - 1) :=
    Nat.le_max_right _ _
  dsimp only
  omega

/-! ### Authoritative Primary `PrimaryStatus` Push in Async `BatchResolveLocks` -/

structure SecondaryIntent where
  attempt : Attempt
  startTs : Nat
  lowerBound : Nat
  mutation : Option Mutation
  deriving DecidableEq

structure SecondaryKeyState where
  prior : Option Record
  intent : Option SecondaryIntent
  deriving DecidableEq

structure PushedPrimaryProof where
  attempt : Attempt
  startTs : Nat
  decision : Terminal
  deriving DecidableEq

def SecondaryIntent.validTerminal (intent : SecondaryIntent) (decision : Terminal) : Bool :=
  match decision with
  | .rolledBack _ => true
  | .committed commitTs => decide (intent.startTs < commitTs ∧ intent.lowerBound ≤ commitTs)

def validPushedPrimaryProof (shardIncarnation : Nat) (intent : SecondaryIntent)
    (proof : PushedPrimaryProof) : Bool :=
  proof.attempt == intent.attempt &&
    proof.attempt.incarnation == shardIncarnation &&
    proof.startTs == intent.startTs &&
    intent.validTerminal proof.decision

def applyTerminalResolution (prior : Option Record) (intent : SecondaryIntent)
    (decision : Terminal) : SecondaryKeyState :=
  match decision with
  | .rolledBack _ => ⟨prior, none⟩
  | .committed commitTs =>
    let nextRecord := match intent.mutation with
      | none => prior
      | some mutVal => mutVal.record ⟨intent.attempt.incarnation, commitTs⟩
    ⟨nextRecord, none⟩

def resolveSecondaryPull (shardIncarnation : Nat) (state : SecondaryKeyState)
    (primaryLookup : Attempt → Nat → PrimaryStatus) : SecondaryKeyState :=
  match state.intent with
  | none => state
  | some intent =>
    if intent.attempt.incarnation != shardIncarnation then state
    else
      match primaryLookup intent.attempt intent.startTs with
      | .terminal decision =>
        if intent.validTerminal decision then
          applyTerminalResolution state.prior intent decision
        else
          state
      | .missing | .pending | .unreachable => state

theorem missing_primary_keeps_intent (incarnation : Nat) (s : SecondaryKeyState) :
    resolveSecondaryPull incarnation s (fun _ _ => .missing) = s := by
  cases h : s.intent <;> simp [resolveSecondaryPull, h]

def resolveSecondaryPushOrPull (shardIncarnation : Nat) (state : SecondaryKeyState)
    (pushed : Option PushedPrimaryProof)
    (primaryLookup : Attempt → Nat → PrimaryStatus) : SecondaryKeyState :=
  match pushed with
  | none => resolveSecondaryPull shardIncarnation state primaryLookup
  | some proof =>
    match state.intent with
    | none => state
    | some intent =>
      if validPushedPrimaryProof shardIncarnation intent proof then
        applyTerminalResolution state.prior intent proof.decision
      else
        state

theorem resolved_secondary_stays_resolved (incarnation : Nat) (prior : Option Record)
    (intent : SecondaryIntent) (decision : Terminal) (pushed : Option PushedPrimaryProof)
    (lookup : Attempt → Nat → PrimaryStatus) :
    let done := applyTerminalResolution prior intent decision
    resolveSecondaryPushOrPull incarnation done pushed lookup = done := by
  cases decision <;> cases pushed <;> rfl

theorem invalid_pushed_primary_status_rejected (shardIncarnation : Nat)
    (state : SecondaryKeyState) (intent : SecondaryIntent)
    (proof : PushedPrimaryProof) (primaryLookup : Attempt → Nat → PrimaryStatus)
    (locked : state.intent = some intent)
    (invalid : proof.attempt ≠ intent.attempt ∨
      proof.attempt.incarnation ≠ shardIncarnation ∨
      proof.startTs ≠ intent.startTs ∨
      (∃ commitTs, proof.decision = .committed commitTs ∧
        (commitTs ≤ intent.startTs ∨ commitTs < intent.lowerBound))) :
    resolveSecondaryPushOrPull shardIncarnation state (some proof) primaryLookup = state := by
  have notValid : validPushedPrimaryProof shardIncarnation intent proof = false := by
    unfold validPushedPrimaryProof
    rcases invalid with badAtt | badInc | badStart | ⟨commitTs, decEq, badCommit⟩
    · simp [badAtt]
    · simp [badInc]
    · simp [badStart]
    · have badTerm : intent.validTerminal proof.decision = false := by
        rw [decEq]
        unfold SecondaryIntent.validTerminal
        exact decide_eq_false (fun both => by omega)
      simp [badTerm]
  simp [resolveSecondaryPushOrPull, locked, notValid]

theorem pushed_primary_resolution_matches_pull_and_preserves_immutability
    (shardIncarnation : Nat) (primaryState : TwoPhaseState) (followUp : Finish)
    (state : SecondaryKeyState) (intent : SecondaryIntent)
    (decision : Terminal) (pushed : Option PushedPrimaryProof)
    (primaryLookup : Attempt → Nat → PrimaryStatus)
    (locked : state.intent = some intent)
    (sameIncarnation : intent.attempt.incarnation = shardIncarnation)
    (primarySettled : primaryState.decision = some decision)
    (validDecision : intent.validTerminal decision = true)
    (lookupReflectsPrimary : primaryLookup intent.attempt intent.startTs = .terminal decision)
    (authenticPush : ∀ proof, pushed = some proof →
      proof = ⟨intent.attempt, intent.startTs, decision⟩) :
    (primaryState.finish followUp).decision = some decision ∧
      resolveSecondaryPushOrPull shardIncarnation state pushed primaryLookup =
        resolveSecondaryPull shardIncarnation state primaryLookup ∧
      (resolveSecondaryPushOrPull shardIncarnation state pushed primaryLookup).intent = none := by
  have immutable : (primaryState.finish followUp).decision = some decision := by
    rw [phase_finishes_at_most_once primaryState decision followUp primarySettled]
    exact primarySettled
  have pullResult :
      resolveSecondaryPull shardIncarnation state primaryLookup =
        applyTerminalResolution state.prior intent decision := by
    simp [resolveSecondaryPull, locked, sameIncarnation, lookupReflectsPrimary, validDecision]
  cases pushed with
  | none =>
    rw [show resolveSecondaryPushOrPull shardIncarnation state none primaryLookup =
      resolveSecondaryPull shardIncarnation state primaryLookup from rfl]
    refine ⟨immutable, rfl, ?_⟩
    rw [pullResult]
    cases decision <;> rfl
  | some proof =>
    have eqProof := authenticPush proof rfl
    subst eqProof
    have validProof :
        validPushedPrimaryProof shardIncarnation intent ⟨intent.attempt, intent.startTs, decision⟩ =
          true := by
      simp [validPushedPrimaryProof, sameIncarnation, validDecision]
    have pushResult :
        resolveSecondaryPushOrPull shardIncarnation state
            (some ⟨intent.attempt, intent.startTs, decision⟩) primaryLookup =
          applyTerminalResolution state.prior intent decision := by
      simp [resolveSecondaryPushOrPull, locked, validProof]
    refine ⟨immutable, pushResult.trans pullResult.symm, ?_⟩
    rw [pushResult]
    cases decision <;> rfl

/-- Version chain yielded by Secondary lock resolution: rolled-back or check-only
    commits preserve `priorVersions`, while committed mutations prepend
    `⟨commitTs, mutVal.record ⟨incarnation, commitTs⟩⟩`. -/
def resolvedSecondaryVersions (priorVersions : List Version) (intent : SecondaryIntent)
    (decision : Terminal) : List Version :=
  match decision with
  | .rolledBack _ => priorVersions
  | .committed commitTs =>
    match intent.mutation with
    | none => priorVersions
    | some mutVal => ⟨commitTs, mutVal.record ⟨intent.attempt.incarnation, commitTs⟩⟩ :: priorVersions

theorem pushed_resolution_preserves_point_in_time_visibility
    (priorVersions : List Version) (intent : SecondaryIntent) (decision : Terminal)
    (readTime : Nat)
    (validDecision : intent.validTerminal decision = true) :
    let priorAtRead := (newestVersionAt priorVersions readTime).bind Version.record
    let afterAtRead :=
      (newestVersionAt (resolvedSecondaryVersions priorVersions intent decision) readTime).bind
        Version.record
    visibleIntent priorAtRead intent.attempt.incarnation intent.startTs readTime
      intent.mutation (.terminal decision) = .ok afterAtRead := by
  dsimp only
  cases decision with
  | rolledBack =>
    unfold visibleIntent resolvedSecondaryVersions
    split <;> rfl
  | committed commitTs =>
    have bounds : intent.startTs < commitTs ∧ intent.lowerBound ≤ commitTs :=
      of_decide_eq_true (by simpa [SecondaryIntent.validTerminal] using validDecision)
    by_cases hReadLeStart : readTime ≤ intent.startTs
    · have notCommitLe : ¬ (commitTs ≤ readTime) := by omega
      cases hMut : intent.mutation with
      | none => simp [visibleIntent, resolvedSecondaryVersions, hReadLeStart, hMut]
      | some mutVal =>
        simp [visibleIntent, resolvedSecondaryVersions, hReadLeStart, hMut, newestVersionAt,
          notCommitLe]
    · by_cases hCommitLeRead : commitTs ≤ readTime
      · cases hMut : intent.mutation with
        | none =>
          simp [visibleIntent, resolvedSecondaryVersions, hReadLeStart, hCommitLeRead, hMut]
        | some mutVal =>
          simp [visibleIntent, resolvedSecondaryVersions, hReadLeStart, hCommitLeRead, hMut,
            newestVersionAt]
      · cases hMut : intent.mutation with
        | none =>
          simp [visibleIntent, resolvedSecondaryVersions, hReadLeStart, hCommitLeRead, hMut]
        | some mutVal =>
          simp [visibleIntent, resolvedSecondaryVersions, hReadLeStart, hCommitLeRead, hMut,
            newestVersionAt]

end Hitch.KV

