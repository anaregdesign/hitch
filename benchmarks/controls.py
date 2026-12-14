#!/usr/bin/env python3
"""Generate a one-mechanism Go build overlay for a disposable benchmark arm."""

import argparse
import hashlib
import json
from pathlib import Path


# Only remove dispatch to an optimization. Never relax a durability, validation,
# admission or replay fence. Require each edit to match once, even in CI.
EDITS = {
    "replication": {
        "store/internal/consensus/replica.go": [
            ("""\t\t\tif applyMsg == nil && g.tryPipelineAppend(appendMsg, peerMsgs) {
\t\t\t\tappendMsg = nil
\t\t\t}
""", ""),
        ],
    },
    "combined": {
        "sdk/internal/kv/two_phase.go": [
            ("""\tif !primaryFirst && len(input.OperationId) == 0 && len(keys) == 2 {
\t\tif ref, primary, secondary, err := h.beginCachedPair(prewriteCtx, input.Keyspace, remainingKeys); err != nil {
\t\t\treturn nil, false, err
\t\t} else if ref != nil {
\t\t\treturn h.combinedAttempt(ctx, prewriteCtx, input, ref, remainingKeys, manifest, primary, secondary, retry, electionWait, ref.StartTs+1)
\t\t}
\t}
""", ""),
            ("""\tif !primaryFirst {
\t\tif secondary := h.combinedRoute(ref, primaryRoute, remainingKeys); secondary != nil {
\t\t\treturn h.combinedAttempt(ctx, prewriteCtx, input, ref, remainingKeys, manifest, primaryRoute, secondary, retry, electionWait, 0)
\t\t}
\t}
""", ""),
        ],
    },
    "persistence": {
        "store/internal/mvcc/persistence.go": [
            ("targetPersistFrames = 16", "targetPersistFrames = 8"),
            ("maxPersistAge       = 6 * time.Millisecond", "maxPersistAge       = 3 * time.Millisecond"),
            (" || p.entries >= (maxPendingEntries+3)/4", ""),
        ],
        "store/internal/node/maintenance.go": [
            ("slice := maintenanceSlice{debt: machine.PersistenceDebt}", "var slice maintenanceSlice"),
        ],
        "store/internal/node/terminal_history.go": [
            ("slice := maintenanceSlice{debt: machine.PersistenceDebt}", "var slice maintenanceSlice"),
        ],
    },
    "transfer": {
        "store/internal/node/transport.go": [
            ("""\tif base, sums := n.snapshotBase(local, key); len(sums) != 0 {
\t\tresponse.BaseSha256, response.BaseChunkSha256 = base.Sum[:], sums
\t}
""", ""),
        ],
    },
}


def generate(source, out, disable, build_root=None, build_out=None):
    """Materialize only changed files. Optional build paths refer to a container."""
    source, out = source.resolve(), out.resolve()
    build_root, build_out = build_root or source, build_out or out
    if not build_root.is_absolute() or not build_out.is_absolute():
        raise ValueError("Go overlay build paths must be absolute")
    replacements, hashes, changed = {}, {}, {}
    for path, edits in EDITS[disable].items():
        raw = (source / path).read_bytes()
        text = raw.decode()
        for before, after in edits:
            if text.count(before) != 1:
                raise ValueError(f"{path}: {disable} control does not match this source exactly once")
            text = text.replace(before, after)
        changed[path] = text.encode()
        hashes[path] = {"original": hashlib.sha256(raw).hexdigest(),
                        "replacement": hashlib.sha256(changed[path]).hexdigest()}
        replacements[str(build_root / path)] = str(build_out / path)
    out.mkdir(parents=True, exist_ok=False)
    for path, data in changed.items():
        (out / path).parent.mkdir(parents=True, exist_ok=True)
        (out / path).write_bytes(data)
    for file, content in (("overlay.json", {"Replace": replacements}),
                          ("control.json", {"disabled": disable, "sha256": hashes})):
        (out / file).write_text(json.dumps(content, sort_keys=True, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--out", type=Path, required=True, help="fresh directory outside the checkout")
    parser.add_argument("--disable", choices=EDITS, required=True)
    parser.add_argument("--build-root", type=Path)
    parser.add_argument("--build-out", type=Path)
    generate(**vars(parser.parse_args()))
