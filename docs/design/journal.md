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

## Storage layout and operating limits

The Store opens one writer per stripe. The shared path is
`raft-store-wal`. Its single writer owns the directory directly. Two
through eight writers use a fixed `STRIPES` manifest and `stripe-N`
subdirectories. A dedicated replica instead uses its own `log` directory.
The writer holds an exclusive directory lock. Keep the mode and stripe
count with the data. This layout replaces the Tarp-based Raft journal.
Migrate incompatible stores by logical backup and restore to fresh volumes.
Do not rename a Tarp directory or remove a selector to force a new log.

* `SEGMENTS` selects an inclusive range of numbered files and a directory
  nonce. Its replacement is written to a temporary file, synced, renamed
  and followed by a directory sync. Rotation syncs the new file and its
  directory entry before it expands this range.
* A segment's first 4 KiB reserves space for its checksummed identity and
  selected end. The writer appends a complete length-prefixed frame,
  updates that end and issues a single file sync covering both writes.
  SHA-256 protects the selector, the end record and each frame body
  separately. The end update is in place. A torn end or a selected
  incomplete frame can make the entire stripe unavailable. Repair affected
  replicas from healthy voters. Never guess an earlier end from the last
  readable record. These guarantees assume the filesystem honors file and
  directory syncs and atomic same-directory rename.
* Reopen checks every selected frame and rebuilds the key-to-location
  index. Only the active file can have bytes beyond its verified end.
  Sync the recovered file and directory before removing obsolete files.
  A failed append, sync or retirement stops the writer. An interrupted
  checkpoint publication can leave an extra staged image. Preserve it
  until the selected journal identifies the authoritative snapshot.
* Per frame the maximum is 64 MiB, with up to 8 MiB per encoded value.
  The target segment payload is 16 MiB. A larger frame occupies its own
  segment. A group coalesces up to 32 MiB of entry payload across separate
  append requests, keeping each individual Raft Ready intact. The shared
  writer carries the first request that does not fit to the next frame.
  This is independent of the client request limit.
* When dead bytes including framing reach both 16 MiB and the total size
  of live rows, a successful append can reclaim one sealed segment.
  Relocation scans that segment alone and copies just the current offsets,
  retaining every group's live rows. An empty segment needs only a
  boundary check. The new selector becomes durable before unlink. This
  work runs on the stripe writer and can raise tail latency. Leave space
  for replacement data and selector updates even at the retention limit.

The index retains keys, offsets, lengths and digests for live rows. Raft
also keeps each group's retained entries in memory. Reopen scans selected
bytes and reconstructs those entries. These costs scale with the retained
suffix and group count. The Tarp cache budget excludes this memory. A
relocation may hold one selected segment and one replacement frame at the
same time, in addition to the current write and queued work. The frame
limit is therefore only a bound on a single buffer's logical length.

The normal local checkpoint trigger is 64 MiB of applied payload or
`4096 + (replicaID % 4) * 512` entries. The replica checks for pressure at
512 MiB or 16,384 scheduled entries and limits further proposals and new
follower appends while catch-up proceeds. These are per-group admission
thresholds. In-flight work, uncommitted entries and storage overhead also
need headroom. Data shards flush through the actual applied position
before publishing a local cut. The Catalog keeps its synchronous state
and byte snapshot path. A transfer request can materialize a local cut at
the same Raft index. A local cut by itself is unusable as a backup image.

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

The consensus tests kill a child process after a single-voter ACK with
the commit-only update still pending. They exercise both a durable Tarp
position and an entirely volatile application. In the latter case the
reopened replica exposes the write only after fresh quorum confirmation.
Other tests reopen on both sides of retirement publication, reject damaged
selectors and selected frames, and verify that a lagging application
position cannot use a local cut ahead of its state. These tests exercise
process crashes and explicit file faults. Power-loss testing on the target
storage and multi-voter fault qualification remain separate checks.
