# Overlapping Journal writes and incremental checkpoint transfer

[Hitch #121](https://github.com/anaregdesign/hitch/issues/121) refines the
[Journal contract](journal.md). The two changes share one recovery rule.
Only a verified, selected prefix can justify subsequent progress. Starting
a disk write or possessing a chunk manifest supplies no such evidence.

## Scheduling one Ready

With asynchronous storage, Raft already separates immediately sendable
messages from responses dependent on the local append thread. In a stable
leader term, overlap the local append with copying and submitting the
outbound append messages. This removes work from the path to the local
sync even when transport enqueue is delayed.

1. Classify the immutable Ready on the RawNode owner. Require current
   leadership with the same durable term and durable self-vote, normal
   entries in that term, and peer replication in the same term. A supplied
   HardState must retain the durable term and vote. Exclude snapshots,
   membership barriers, follower responses and concurrent apply work.
2. Offer the storage task once, without blocking, to the existing ordered
   append queue. On success only the peer payload copies and sends remain.
   On a full queue or an ineligible Ready use the ordinary dispatch order.
   Never hold up already sendable messages waiting for queue space.
3. A peer message can arrive before local sync. The append worker releases
   dependent responses only after the Journal write succeeds. Count the
   leader's copy only after local sync. Count remote copies only through
   Raft responses that follow the corresponding peer sync. A failed write
   stops publication even if a peer has received the entry.
4. Keep apply ordered behind stable storage and Raft commitment. A quorum
   of followers alone can commit an entry while the local copy is unstable.
   Local visibility and a successful client reply still wait for the local
   durable prefix and the existing application and transaction checks.

For fixed message construction and submission cost C, remote latency R
after submission and local write latency J, dispatching the write first
changes ideal critical path length from `C + max(R, J)` to `max(C + R, J)`.
The gain is strictly positive when C is positive and J exceeds R. Contention,
batching, scheduling and Raft retries can change all three measurements.

## Checkpoint bases and transport

A local cut reuses durable Tarp state and covers the remaining committed
delta by Journal replay. Preserve the selected boundary before trimming.
Materialize a self-contained immutable shard image on demand for a peer.
The receiver may have installed an earlier image. Reuse matching chunks
across different Raft indices in addition to resuming the verified prefix
of an interrupted transfer at the same index.

* After a successful shard install retain the SHA-256 of each consecutive
  1 MiB chunk, with a possibly short last chunk. Cache at most eight such
  manifests per Store. Each has at most 65,536 digests or 2 MiB for a
  64 GiB image. A partial transfer can retain one more bounded manifest
  per resume session. Eviction or restart drops hints without affecting
  recovery. No idle hint holds an artifact open.
* QuerySnapshotProgress returns a verified prefix only for the exact
  destination image. Separately it can advertise the digest and ordered
  chunk hashes of a still selected, older image for the same incarnation,
  shard, range epoch, membership version, recipient and format. Missing
  hints, a local cut without an image, a Catalog transfer or an unavailable
  query use literal data. The sender still reads the complete unsent suffix.
* Name the base by its digest in SnapshotHeader. Send the first chunk as
  literal metadata. For each further position send a REFERENCE with empty
  data only when the target chunk hash matches the advertised hash at
  that position. Keep the target digest, total length, ordered offsets
  and chunk count independent of encoding. The ordinary transfer and the
  incremental transfer use the same staging and pacing budgets.
* Recheck the selected base and its binding, then pin one immutable file
  handle for the transfer. Reject references without that base, malformed
  lengths or positions, and references outside the base. Read the exact
  bytes at the specified position and verify their SHA-256 against the
  target chunk. A stale or corrupt base cannot justify an install. Invalidate
  unusable hints so a fresh attempt can resume with literals.
* Verify the full target size and digest. During shard restore hash the
  staged data again, including any resumed prefix. Recheck membership,
  recipient and Raft admission before selection. Publish a self-contained
  artifact and prepared generation through the existing install barrier.
  Later recovery needs neither the old image nor the manifest.

The saving is in transmitted data. Full staging space, receiver writes,
verification and source materialization remain necessary. With fixed
positions an insertion can shift all later bytes. The transfer saves total
bytes only when omitted data exceeds the additional manifest and framing
cost. Measure transferred payload and logical install size separately.

## Verification

- `Hitch.Replication.traceSound` proves preservation over arbitrary schedules in a fixed three-voter round.
- `Hitch.Replication.acknowledged` derives the term fence, visibility, durable local copy and durable majority for a successful reply.
- `Hitch.Replication.overlapped` constructs a complete successful execution in which a remote sync finishes first.
- `Hitch.Replication.prematureVote` exhibits the missing majority when enqueue is mistaken for durability.
- `Hitch.Replication.followerMajority` rules out local application with only the two remote copies durable.
- `Hitch.Replication.pipelineBound` characterizes the ideal time saving.
- `Hitch.Replication.unchanged` reconstructs the exact target from the pinned base and literal chunks.
- `Hitch.Replication.staleReference` shows why same-position reuse alone is unsafe.
- `Hitch.Replication.absentReference` rejects missing backing bytes.
- `Hitch.Replication.acceptedImage` binds a verified reconstruction, including resumed data, to the expected image.
- `Hitch.Replication.installResumed` proves resume and incremental transfer compose at any verified prefix.
- `Hitch.Replication.installRejectsDamage` rejects corruption in the resumed prefix or expanded suffix.
- `Hitch.Replication.smallerTransfer` characterizes the byte saving.

The model assumes Raft's term, quorum and stable-prefix contracts, a
verified initial state, and digest binding on compared data. It does not
prove Raft elections, collision resistance, real-time bounds or hardware
durability. Check the implementation with delayed transport, stalled or
failed storage, interrupted streams, base rotation and damaged chunks.
