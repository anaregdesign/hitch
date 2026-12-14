# Durable Raft journal and asynchronous application

[Hitch #119](https://github.com/anaregdesign/hitch/issues/119) separates
the evidence required for a Raft response, the decision visible to a client
and the local state a replica can recover. This contract supersedes the
assumption that an applied application callback has already flushed every
normal entry to Tarp. It preserves the [append and membership
barriers](storewal-stall-mitigation.md).

## Journal ownership

A dedicated sequential journal stores Raft entries, hard state, membership,
the local checkpoint and any pending snapshot installation. A stripe can
coalesce requests from independent groups in one bounded, checksummed
frame. Each group has one ordered publisher. Bind the stripe layout to the
Store, the log to its replica and each segment to its place in the sequence.
An initialized replica requires the original supported layout. Reject
missing stripes, mixed storage formats and unverified bytes.

Append immutable payloads, select a complete prefix and sync before
releasing dependent Raft responses. A term or vote change cannot be
deferred. Only a response-free commit advance inside the durable log may
wait for another write. Protect that commit when replacing an uncommitted
suffix. A failed publication stops the writer. Reopen checks the selected
boundary, framing, checksums, entry order, identity, membership and index
bounds before serving. Discard only provably unselected bytes. Reject
ambiguous damage and recover the replica from its peers.

A group can trim its covered prefix or replace a conflicting uncommitted
suffix with one range operation. On reclaiming a shared segment, first copy
all rows still needed by **any** group, including other groups' metadata
and uncommitted entries. Make the replacement recoverable before retiring
the old file. A crash must leave a verifiable path through the old files or
through the replacement. Do not accumulate a tombstone per removed entry.

## Positions in one storage generation

| Position | Meaning |
|---|---|
| C | Verified local checkpoint, including Raft index, term and configuration |
| P | Last contiguous prefix published atomically with the Tarp state |
| A | Last contiguous prefix visible in the application, including RAM |
| K | Confirmed Raft commit position |
| L | Last available log position, including any uncommitted suffix |

Maintain `C ≤ P ≤ A ≤ K ≤ L` in the active generation. While receiving a
replacement image, keep its pending installation separate from the active
generation. Stop the old worker before changing generations. The local
journal's application marker can lag P. Every marker advanced by an
ordinary append must be bounded by a verified P. Record configuration
changes only after all earlier work and the corresponding application
index are durable. A shutdown flushes the stable prefix or reports failure.

A successful proposal requires both quorum evidence and a determined
outcome at the appropriate transaction boundary. The callback may return
after atomic publication of the complete in-memory state. Include effects,
revision, intents, decisions, replay results, fences, ownership, Outbox and
its delivery progress in deterministic recovery. Preserve the outcomes of
commands with no data changes. Subsequent strong reads wait for a covering
applied prefix and obey the same decision rule. An asynchronous persistence
failure stops further publication until the selected state is reconciled.

The persistence worker consumes a bounded contiguous prefix after P.
Persist its effects and new P together. Keep earlier versions protected for
pinned readers. Notifications can coalesce. Recheck the actual positions
after registering to wait. A positive budget and fair scheduling allow a
worker to catch up to a fixed cut when storage is healthy. Enforce byte,
age and replay limits on the affected group, reserving capacity for
recovery and checkpoint work.

## Reopen and checkpoint

Verify P in the same replica and generation. A prior response-free commit
can be reconstructed from a verified P covering committed entries. Check
the available suffix and reapply any outstanding Raft membership effects.
Skip application effects already represented at P. Obtain authoritative
commit evidence before publishing a further suffix. If `C = 80`,
`P = 100`, `A = 102` and `K = 105`, replay 101 through 105 from P.
Replaying from C instead requires all entries 81 through 105. A persisted
marker of 102 with state at 100 would silently lose two commands. Refuse
such a mismatch. A selected incoming snapshot with incomplete installation
must finish publishing its verified image and configuration first.

For a local cut, reuse the durable application image, including unchanged
storage chunks, and persist its Raft boundary before trimming. Protect all
paths promised as recovery bases. An older cut that requires discarded
bytes must cease to be a recovery option. A local boundary alone cannot
serve as a peer snapshot. Capture an immutable transfer image on demand
and return temporary unavailability until the matching artifact is ready.
A logical backup uses its own consistent cut. Neither subscriptions nor
backup consumers can pin the Raft log indefinitely.

## Verification

- `Hitch.Journal.step_preserves_order` preserves the five positions and monotone recovery floors across individual transitions.
- `Hitch.Journal.reopen_bounds` bounds either complete outcome of an uncertain state publication.
- `Hitch.Journal.journal_cannot_skip_ram` distinguishes a verified marker from an unsafe RAM watermark.
- `Hitch.Journal.replay_from_verified_image` reconstructs a deterministic prefix from an image of the same history.
- `Hitch.Journal.recovery_paths_agree` compares replay from two cuts with an uncommitted suffix.
- `Hitch.Journal.reject_gap` fails replay on insufficient coverage.
- `Hitch.Journal.incremental_checkpoint` permits reusing the old state and folding a delta.
- `Hitch.Journal.shared_segment_retirement` characterizes the exact copy obligation across recovery routes.
- `Hitch.Journal.trim_preserves_other_routes` protects entries required by other groups and retained cuts.
- `Hitch.Journal.save_makes_progress` strictly reduces a fixed backlog on each successful positive-budget save.

These models assume an authoritative committed prefix, deterministic
evaluation and atomic selection of a verified disk image. Test the actual
I/O boundaries with interrupted writes and selection, checksum corruption,
uncertain sync, missing files, repeated restart, delayed application,
membership changes and shared-segment retirement. Test transfer separately
with a lagging voter. Measure storage cost and recovery time under sustained
writes and concurrent reclamation.
