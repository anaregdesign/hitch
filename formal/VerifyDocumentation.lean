import Verify

open Lean Elab Command System

private def git (args : Array String) : IO String := do
  let result ← IO.Process.output { cmd := "git", args := args }
  unless result.exitCode == 0 do
    throw (IO.userError s!"git {args.toList}: {result.stderr.trimAscii}")
  return result.stdout

private def isDocumentation (path : String) : Bool :=
  let file := FilePath.mk path
  let name := (file.fileName.getD "").toLower
  let extension := (file.extension.getD "").toLower
  name == "readme" || name.startsWith "readme." ||
    #["md", "markdown", "mdx"].contains extension

private def proseLines (lines : List String) : List String := Id.run do
  let mut fence : Option (Char × Nat) := none
  let mut inComment := false
  let mut body := []
  for line in lines do
    let chars := line.toList
    let unindented := chars.dropWhile (· == ' ')
    let indent := chars.length - unindented.length
    if let some (marker, width) := fence then
      let markers := (unindented.takeWhile (· == marker)).length
      if indent ≤ 3 && width ≤ markers && (unindented.drop markers).all Char.isWhitespace then
        fence := none
    else if inComment || line.trimAscii.toString.startsWith "<!--" then
      inComment := (line.splitOn "-->").length == 1
    else if indent ≤ 3 then
      match unindented.head? with
      | some marker =>
        let width := (unindented.takeWhile (· == marker)).length
        if (marker == '`' || marker == '~') && 3 ≤ width then
          fence := some (marker, width)
        else
          body := line :: body
      | none => body := line :: body
    else if line.contains "`Hitch." then
      -- Retain indented continuations, but never count them as a heading
      -- or as the required start of a verification bullet.
      body := line :: body
  return body.reverse

private def verificationNames (content : String) : Except String (List Name) := do
  let lines := proseLines ((content.replace "\r\n" "\n").splitOn "\n")
  unless (lines.filter (· == "## Verification")).length == 1 do
    throw "expected exactly one '## Verification' heading"
  let proofLines := ((lines.dropWhile (· != "## Verification")).drop 1).takeWhile
    (fun line => !line.startsWith "# " && !line.startsWith "## ")
  let bullets := proofLines.filter (·.startsWith "- `")
  if bullets.isEmpty then
    throw "expected a verification bullet beginning with a backticked Hitch theorem name"
  let mut names := []
  for line in proofLines do
    if line.contains "Hitch." && line.contains "``" then
      throw s!"use single backticks for theorem references: {line}"
    let parts := line.splitOn "`"
    if line.startsWith "- `" then
      match parts with
      | _ :: qualified :: detail :: _ =>
        unless qualified.startsWith "Hitch." && !(detail.trimAscii.toString.isEmpty) do
          throw s!"invalid theorem reference: {line}"
      | _ => throw s!"invalid theorem reference: {line}"
    -- Odd components are inline code, including later names on the same
    -- bullet and names in wrapped explanations. Ignore ordinary code spans.
    if parts.length % 2 == 0 && line.contains "`Hitch." then
      throw s!"unterminated theorem reference: {line}"
    for (span, i) in parts.zipIdx do
      if i % 2 == 1 && span.startsWith "Hitch." then
        names := (span.splitOn ".").foldl Name.str .anonymous :: names
  names := names.reverse
  unless names.eraseDups == names do
    throw "duplicate theorem reference"
  return names

private def checkedNames (env : Environment) (content : String) : Except String (List Name) := do
  let names ← verificationNames content
  for name in names do
    let some index := env.getModuleIdxFor? name
      | throw s!"unknown Hitch theorem {name}"
    let moduleName := env.allImportedModuleNames[index.toNat]!
    unless Name.isPrefixOf `Hitch moduleName do
      throw s!"theorem {name} is outside the audited Hitch models"
    match env.find? name with
    | some (.thmInfo _) => pure ()
    | _ => throw s!"{name} is not a theorem"
  return names

-- Exercise name validation independently of the document hash gate.
run_cmd do
  let env ← getEnv
  let line := "## Verification\n- `Hitch.KV.admitted_apply_satisfies_contract` and `Apply` use "
  let good := line ++ "`Hitch.KV.apply_count_overflow` here."
  unless (checkedNames env good).toOption.map List.length == some 2 do
    throwError "expected both theorems on a single bullet"
  for extra in ["\n    `Hitch.KV.missing_theorem`.", " and ``Hitch.KV.missing_theorem``."] do
    if (checkedNames env (good ++ extra)).isOk then
      throwError "missed an indented or ambiguously delimited theorem"
  for bad in ["Hitch.KV.missing_theorem", "Hitch.KV.gatewayApply",
              "Hitch.KV.admitted_apply_satisfies_contract"] do
    if (checkedNames env (line ++ "`" ++ bad ++ "` here.")).isOk then
      throwError "accepted invalid second reference {bad}"

private def loadSnapshot (file : FilePath) : IO (List (String × String)) := do
  let content ← IO.FS.readFile file
  let parsed : Except String (List (String × String)) := do
    let object ← (← Json.parse content).getObj?
    object.toList.mapM fun (path, value) => do
      return (path, ← Json.getStr? value)
  match parsed with
  | .ok entries => return entries
  | .error err => throw (IO.userError s!"Invalid {file}: {err}")

run_cmd do
  let root := (← liftIO (git #["rev-parse", "--show-toplevel"])).dropEnd 1 |>.toString
  let file := FilePath.mk root / "formal" / "documentation.json"
  let snapshot ← liftIO (loadSnapshot file)
  let listed ← liftIO (git #["-C", root, "ls-files", "--cached", "-z"])
  let documents := (listed.splitOn "\x00").filter isDocumentation |>.eraseDups
  unless !documents.isEmpty do
    throwError "No tracked README or documentation files found"
  for (path, _) in snapshot do
    unless documents.contains path do
      throwError "Documentation snapshot has a stale path: {path}"
  let env ← getEnv
  let mut checked : Nat := 0
  for path in documents do
    let some expected := snapshot.lookup path
      | throwError "Missing documentation snapshot: {path}"
    let content ← liftIO (IO.FS.readFile (FilePath.mk root / path))
    match checkedNames env content with
    | .ok names => checked := checked + names.length
    | .error reason => throwError "{path}: {reason}"
    let hash ← liftIO (git #["-C", root, "hash-object", "--", path])
    let actual := hash.trimAscii.toString
    unless expected == actual do
      throwError "{path}: changed since its Lean coverage was reviewed. Review its verification references and update formal/documentation.json to {actual}."
  logInfo m!"Checked {documents.length} documentation files with {checked} Lean theorem references."
