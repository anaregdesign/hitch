# Relay with bounded producer lanes

[Hitch #153](https://github.com/anaregdesign/hitch/issues/153) retains the
logical FIFO guarantee of [#147](https://github.com/anaregdesign/hitch/issues/147).
Pipeline independent transfers to the same partition, transfer ready keys
together and use a fixed set of physical producers. No durable registration
is required per distinct source key. A stalled retirement may pin a lane
but cannot by itself reserve the partition. Subscriber delivery remains at
least once. Retention, deliberate skips, external effects and a client
writing a new transaction are separate contracts.

## Two kinds of identity

Use (Keyspace, key, generation, first) to identify a FIFO prefix. Keep one
FIFO per key across Topics, including CDC and explicit publications. The
generation is the commit timestamp that created a nonempty queue. First is
the absolute ordinal of its head. A suffix extends the live interval.
Retirement advances first by exactly the confirmed count. After drain a
strictly newer generation starts at zero. Preserve the timestamp floor on
transfer and restore. Reject wraparound. Each event routes to one immutable
partition by source key. Ordinals for other Topics may be absent at this
destination. Freeze [routing](subscriptions.md#routing-and-migration)
through drain. A Shard ID, term or RPC cannot identify a prefix.

Use (Topic partition, slot, sequence) to identify a physical producer
incarnation. There are sixteen slots per partition. Choose a free bit of
the slot mask after verified collection. Set sequence to the **existing
exclusive partition tail** under the writer gate. Zero is valid. A fresh
append of m events occupies [sequence, sequence + m), with m positive.
One contiguous subinterval belongs to each accepted key. Sequence strictly
increases even when reusing a different slot. Empty offers, pure retries,
failed CAS and ACKs cannot spend a sequence. There are no grants to
recover, no global counter, no gap to fill, and no additional lock, quorum
round, timestamp or RPC for sequence assignment. Independent partitions
have separate tails. This is a structural claim. It places no time bound
on the existing partition gate or consensus.

## Dispatch and proof

1. A Store scans pages of 32 ready heads, rotating the Shard and key
   cursors. Group available keys of a single source target, Keyspace and
   destination partition without waiting to fill the batch. Exclude
   unresolved intents and locally reserved keys. Admit eight jobs per
   Store and at most two per destination. This lets a new transfer
   proceed while the previous job awaits its reply or retirement.
   Limit contention with ACK and delivery at the shared writer gate.
   The limit applies to all workloads, including CDC. Other Stores may
   admit jobs independently. Release reservations on completion.
   A crash discards only these scheduling hints. Advance the
   cursor to the **first** newly dispatched key in the whole scan. Later
   pages and wraparound cannot overwrite it. With a stable set of N
   eligible heads and idle workers at the start of each pass, each head
   gets first use of the source budget within N passes. Under ongoing
   contention progress still requires fair scheduling.
2. Read one quorum-confirmed cut of the source. Offer up to 32 distinct
   nonempty prefixes and 128 events in total within the 1536 KiB queue
   budget. Keep each FIFO prefix intact up to its Topic boundary and
   event limit. Defer a later key if it would overflow the aggregate
   budget. A retry must be able to include its original accepted count.
3. Authenticate Store peers. Confirm the destination Leader and sample
   its durable tail N and receipt set **before** verifying the source.
   Send one VerifySource to that owner for the entire offer, including
   metadata queries for other retained keys. Match target, term, key
   order, generation, first, exact length and digest of ordered events.
   A positive count requires ownership. Only an explicit owned response
   with generation and first zero proves absence. A key outside a split
   source is unknown. A metadata query to another current owner is
   needed only under collection pressure. Release snapshot handles and
   writer gates before waiting for remote proof.
4. Recheck replica, target and term under partition admission. Read the
   latest revision, preserving intervening appends, trims and ACKs.
   Reject if the maximum collected end now exceeds N. A prefix seen at
   sample time may only be replayed or rejected. A prefix absent then
   but present now also replays. Require matching generation and first,
   at least the accepted count and the same digest for that count.
   Return its immutable offset and count even if the offer grew or
   retention removed the entire history. Reject overlaps, conflicts,
   duplicate keys and shorter retries. Only a head missing from both
   observations may be newly appended.
5. Plan one new lane with the fitting fresh prefixes in request order.
   A final prefix may fit only in part. Preserve protected history.
   Return all valid replay receipts even at capacity. If nothing fresh
   fits, preserve all lanes and leave unconfirmed queues pending. A
   successful delta atomically persists the new tail, log changes,
   receipts and exact removals under the previous revision CAS. Store
   the table in an immutable row shared by Group updates and trims.
6. Check every returned receipt against a distinct offered prefix before
   retiring. In one source decision check target, term, ownership, no
   conflicting intent, generation, first, count and ordered digest
   including Event IDs for every confirmed key. Apply all head changes
   together or none. Preserve suffixes. Retry a definitive timestamp
   conflict once locally with identical preconditions. After a lost
   reply, changed authority or other failure rebuild work from durable
   heads. New owners may regroup prefixes independently.

## Collection and delayed proof

Keep lanes sorted by sequence, with at most 128 receipts and 48 KiB per
partition. Charge 32 bytes per lane and key length plus 96 bytes per
receipt. Validate the encoded bound too. Independent of past cardinality,
at most 16 jobs can occupy durable slots without collection. A single
job can span multiple keys. Backpressure is required when all slots are
pinned. An accepted prefix always remains replayable without a free slot.

A lane can hold older receipts even after a key advances. Collect it
only with a fresh append, after checking **every** member has an owned
quorum observation of an empty FIFO, a newer generation, or a first
ordinal at or beyond the confirmed end. Recheck slot and sequence against
the current table. Discard stale collection candidates. Never infer
retirement from a timeout, Group ACK, trim, another key or missing owner.

Set `reclaimed_at` to the maximum of its old value and the exclusive ends
of collected lanes. Consider a verifier that saw no receipt at tail N.
Any subsequent acceptance starts at or above N. It either leaves a
receipt at the gate or its removal raises the watermark above N. A
receipt present initially can disappear with end at most N, which is
why the sampled match check is also necessary. Collection of unrelated
older intervals need not invalidate concurrent proofs. Removal and
reinstallation in one slot cannot reuse the same sequence.

## Ownership and recovery

| Interruption | Required state and next action |
| --- | --- |
| Source Split or Merge | Move the queue head, immutable events and reservations with the logical key. Retain generation, first and the commit floor. Each new owner may replay just its part of a batch or combine it with other live heads. One child cannot collect the other child’s pending evidence. Reject retirements for the old target. |
| Destination Split or Merge | Route the anchor, all lane versions, collection watermark, log and Group rows together by the anchor address, including equality at the split key. Never merge progress by source Shard ID. Preserve offsets and use the maximum inherited timestamp floor. |
| Leader change or restart | Fence old proposals by target and Raft term. Restore applied state and replay the committed suffix. Rescan Outboxes. A proof acquired before source movement can only cover the same immutable head or encounter a recorded append or changed fence. |
| Lost append reply or trim before retry | Retain the source until receipt confirmation. Replay the original interval using progress even after every retained event has been removed. |
| Lost retirement reply | Read the current FIFO. A committed retirement exposes the suffix or an empty queue. Otherwise the recorded interval is still recoverable. |
| Certified backup and restore | Export both sides at the same certified cut, including sequence and progress. Restore without renumbering into a fresh incarnation. Reject old targets, mixed cuts and incompatible formats. Resume only after isolated verification. Post-cut writes and external effects require separate reconciliation. |

## Verification

- `Hitch.Messaging.Lanes.last_dispatch_starves` exhibits a wrapped scan that can keep retrying two full offers forever.
- `Hitch.Messaging.Lanes.idle_scan_bound` gives each stable eligible key first priority within one rotation of idle passes.
- `Hitch.Messaging.Lanes.idle_replay` shows why a pinned receipt becomes replayable even with the table full.
- `Hitch.Messaging.Lanes.accounting` partitions every FIFO into retired, appended but pending, and unappended rows, preserving order and uniqueness.
- `Hitch.Messaging.Lanes.linked` establishes physical receipt coverage for every unreleased logical prefix.
- `Hitch.Messaging.Lanes.delayed_quorum` permits a new append after intervening steps only under both absence checks and the watermark test.
- `Hitch.Messaging.Lanes.sampled_match_blocks_fresh` excludes fresh treatment of a sampled receipt even after collection.
- `Hitch.Messaging.Lanes.disjoint` separates subintervals in one multi-key append.
- `Hitch.Messaging.Lanes.verified_batch` lifts the independent head checks to one append decision.
- `Hitch.Messaging.Lanes.regrouped_retry` recovers each unretired member under arbitrary regrouping.
- `Hitch.Messaging.Lanes.ack_one` advances only the matching queue. Distinct retirements can be composed within a source decision.
- `Hitch.Messaging.Lanes.checked_collection` validates delayed retirement checks against exact lane identity.
- `Hitch.Messaging.Lanes.member_blocks_gc` preserves a pinned lane even when all other members retire.
- `Hitch.Messaging.Lanes.allocation_equivalence` derives the unique sequence from ordinary offset allocation.
- `Hitch.Messaging.Lanes.independent_partitions` keeps allocation local to the destination.
- `Hitch.Messaging.Lanes.sequences_never_reused` separates all successive intervals even on slot reuse.
- `Hitch.Messaging.Lanes.split_partition` assigns the table and tail to one child.
- `Hitch.Messaging.Lanes.merge_partition` transports the table through a range union.
- `Hitch.Messaging.Lanes.fenced_recovery` excludes a stale target, term or incarnation after recovery.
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
- `Hitch.Messaging.Producer.fair_delivery` proves conditional delivery given fair successful service of each key.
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
