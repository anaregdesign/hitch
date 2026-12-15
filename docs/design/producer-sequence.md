# Producer progress for Relay

[Hitch #147](https://github.com/anaregdesign/hitch/issues/147) changes how
a committed Outbox prefix moves to a Topic partition. A stalled retirement
of key A must leave key B free to append on the same partition while space
is available. Every accepted prefix has one immutable interval of offsets.
Subscriber delivery remains at least once. Retention, deliberate skips,
external effects and a client writing a new transaction are separate contracts.

## Identity and ordering

Use the Keyspace and exact source key as Producer ID. Keep one FIFO across
all Topics for this producer. Explicit publications and CDC share the same
rules. At a destination the Keyspace is implicit in the Topic anchor.
A sequence is the lexicographic pair (generation, first). Generation is
the commit timestamp that created a nonempty queue. First is the absolute
ordinal of the current head in that generation. A suffix extends the live
interval. A retirement advances first by the confirmed count. After drain
the next creation must have a strictly higher generation and starts at zero.
Reservations cannot pass unresolved intents. Fence new commit timestamps
above previously committed state, including after transfer and restore.
Reject counter overflow. Never derive identity from a Shard, Leader, term,
transport request or event payload.

Route each event to exactly one immutable Topic partition using its source
key. Its sequence can skip ordinals addressed to other Topics. Prove that
the offered interval is the live head instead of inferring continuity from
a destination counter. Freeze Topic routing through drain as required by
[subscription migration](subscriptions.md#routing-and-migration).

## Transition rules

1. The current source Leader reads under quorum and offers a nonempty
   same-Topic prefix of up to 128 events. Include its target, term and
   sequence. Authenticate Store peers. Keep at most eight jobs per Store.
   Use one local reservation per key and destination for dispatch fairness.
   These reservations are scheduling hints and disappear on restart.
2. At the destination, confirm quorum and read the partition reclamation
   fence **before** verifying the source. Verify target, term, sequence,
   count and digest of the entire offered prefix at the source. Release
   all snapshot handles and writer gates before remote calls. Multiple
   Stores may verify concurrently.
3. Under the partition writer gate recheck owner, target, term and fence.
   Read the latest revision, including any intervening ACKs, trims and
   appends. Look up only this Producer ID for deduplication.
   * Equal sequence requires at least the accepted count and an identical
     digest of that many source events. Return the stored offset and count,
     even with a longer offer, a later tail or an empty history. A shorter
     or conflicting retry fails without changing the partition.
   * An older generation or overlap with the last interval in the same
     generation fails. For a new sequence require an absent or preceding
     record and the authoritative verification from step 2.
   * Fit the largest admissible nonempty prefix without dropping protected
     rows. Atomically assign consecutive offsets, advance the exclusive
     tail and store key, generation, first, count, digest and starting
     offset. Replicate only the changed record and any verified removals
     in the delta. Compare the entire destination revision at apply.
4. Retire exactly that prefix under the original source target, term,
   generation, first, first Event ID, count and ordered digest. Preserve
   any appended suffix. A definitive timestamp conflict with an otherwise
   valid retirement permits one immediate source-only retry with a new
   timestamp and the same preconditions. A changed head, outstanding
   intent, lost reply or change of authority requires recovery from durable
   state. A retry never advances the head by a guessed count.

## Bounded progress and reclamation

Keep records in increasing offset order. Bound each partition to 128
records and 48 KiB, charging key length plus 96 bytes per record for
worst-case protobuf framing and numeric values. The existing total partition
image limit still applies. Store the progress table as one immutable row
referenced by the partition revision. Group updates and trims reuse it.
Retain versions while any supported read or backup can reach them.

Only a new producer needing room may evict. Check candidates in offset
order. A quorum read at the current owner must show an empty source, a
later generation or a head at or beyond the end of the candidate interval.
Unavailability cannot prove retirement. Recheck the exact candidate under
the destination revision. Never discard evidence just because time passed,
a Group committed, a queue is slow or a process restarted. If capacity
cannot be secured, reject the new append and preserve the source.
Existing producers can still resolve a pending receipt without a free slot.

An eviction commits only with an append and sets `reclaimed_at` to the new
exclusive tail. This strictly advances the fence. Otherwise preserve it.
Consider an old verifier that saw no record, read a valid head and stopped.
A second verifier can append, retire and allow collection before the first
resumes. Absence now looks identical. The changed fence forces a new
verification. With an unchanged fence, a concurrent append of the same
prefix leaves an equal or newer record. Advancing a different producer
without eviction leaves the proof usable.

## Ownership and recovery

| Interruption | Required state and next action |
| --- | --- |
| Source Split or Merge | Move the queue head, immutable events and reservations with the logical key. Retain generation, first and the commit floor. The new owner reoffers the live head. Reject retirements for the old target. |
| Destination Split or Merge | Route the anchor, progress versions, fence, log and Group rows together by the anchor address, including equality at the split key. Never merge progress by source Shard ID. Preserve offsets and use the maximum inherited timestamp floor. |
| Leader change or restart | Fence old proposals by target and Raft term. Restore applied state and replay the committed suffix. Rescan Outboxes. A proof acquired before source movement can only cover the same immutable head or encounter a recorded append or changed fence. |
| Lost append reply or trim before retry | Retain the source until receipt confirmation. Replay the original interval using progress even after every retained event has been removed. |
| Lost retirement reply | Read the current FIFO. A committed retirement exposes the suffix or an empty queue. Otherwise the recorded interval is still recoverable. |
| Certified backup and restore | Export both sides at the same certified cut, including sequence and progress. Restore without renumbering into a fresh incarnation. Reject old targets, mixed cuts and incompatible formats. Resume only after isolated verification. Post-cut writes and external effects require separate reconciliation. |

## Verification

- `Hitch.Messaging.Producer.trace_sound` preserves the queue invariant and monotone fence across finite runs.
- `Hitch.Messaging.Producer.exact_accounting` partitions admitted events into retired, accepted but still pending, and unseen at the destination.
- `Hitch.Messaging.Producer.no_loss_or_double_append` proves exact order, pending coverage and uniqueness for distinct admitted identities.
- `Hitch.Messaging.Producer.drained_exact` equates the actual append history with the admitted history on drain.
- `Hitch.Messaging.Producer.concurrent_verification` justifies reusing an earlier head proof after rechecking the fence and producer slot.
- `Hitch.Messaging.Producer.pending_prevents_reappend` excludes a second fresh append even across destinations.
- `Hitch.Messaging.Producer.collected_sound` permits removal only after the queue has advanced past the confirmed prefix.
- `Hitch.Messaging.Producer.sampled_before_quorum` binds the first fence sample to the later proof.
- `Hitch.Messaging.Producer.checked_eviction` keeps a retirement proof valid only for the checked victim.
- `Hitch.Messaging.Producer.bounded_progress` bounds admission and strictly advances the fence on eviction.
- `Hitch.Messaging.Producer.at_capacity` preserves retry at a full table.
- `Hitch.Messaging.Producer.absent_slot_aba` exhibits duplicate append if an absent slot is checked twice without a fence.
- `Hitch.Messaging.Producer.stale_after_gc` rejects the original sample after reclamation.
- `Hitch.Messaging.Producer.generation_reuse_loses` gives a counterexample to restarting a used sequence.
- `Hitch.Messaging.Producer.mixed_cut_loses` rejects combining unrelated source and destination cuts.
- `Hitch.Messaging.Producer.lost_reply` recovers the exact accepted prefix with a longer offer.
- `Hitch.Messaging.Producer.release_once` prevents a delayed second retirement.
- `Hitch.Messaging.Producer.independent_producers` separates the validity of different keys.
- `Hitch.Messaging.Producer.split_preserves_row` gives each addressed row exactly one child.
- `Hitch.Messaging.Producer.merge_preserves_row` preserves ownership in an adjacent union.
- `Hitch.Messaging.Producer.stale_authority` rejects an obsolete term, target or incarnation.
- `Hitch.Messaging.Producer.consistent_restore` preserves accounting from a certified cut under a new incarnation.
- `Hitch.Messaging.Producer.service_enabled` provides a service step for a nonempty queue under the admission assumptions.
- `Hitch.Messaging.Producer.service_progress` shows that successful append or retirement advances the producer.
- `Hitch.Messaging.Producer.fair_delivery` proves delivery of every finite admitted prefix given fair successful service.
- `Hitch.Messaging.Producer.verified_subprefix` permits accepting a shorter fitting prefix of a verified offer.
- `Hitch.Messaging.Producer.receipt_until_release` preserves exact replay evidence until the source advances.
- `Hitch.Messaging.Producer.offset_intervals_disjoint` excludes overlap between distinct committed intervals.

The history in the proof counts committed appends including expired events.
The proof assumes authenticated non-Byzantine Stores, collision-resistant
digests, ordered quorum decisions, correct placement, nonwrapping counters
and a consistent restore cut. It covers logical transitions. Runtime tests
must check encoding, storage, routing, consensus and recovery against that
model. Eventual drain additionally requires stable authority, eventual
resolution of intents, enough capacity, fair retries and successful quorum
operations. A permanently unavailable source or a full protected partition
can stop progress. Measure successful transfers and failed attempts
separately, including the time between append and retirement.
