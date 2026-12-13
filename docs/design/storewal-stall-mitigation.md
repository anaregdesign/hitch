# Shared StoreWAL scheduling and recovery

[Issue #102](https://github.com/anaregdesign/hitch/issues/102) tracks
measurements, fixtures and the acceptance decision. The [storage
specification](../specification.md#shared-raft-journal-and-recovery) defines
the contract. [Issue #110](https://github.com/anaregdesign/hitch/issues/110)
collects the [decision boundaries](../specification.md#storewal-decision-boundaries)
in [one Lean module](../../formal/Hitch/StoreWALBoundaries.lean).

## Separate replication, persistence and apply

A slow shared writer delays the decisive voter and other groups waiting
for the next batch. Waiting again for an unrelated append after a local
commit can amplify that delay. The Raft driver uses the stable committed
prefix supplied by async storage writes and tracks the last durable local
index. It sends a normal committed batch directly to the apply queue if
the shared journal has a recoverable application marker and the ordered
append worker has no older apply to forward. Increment the handoff count
before enqueueing an indirect apply and release it after dispatch or
rejection. Snapshot and configuration barriers drain prior work.

An unchanged term and vote alone are insufficient grounds for deferral.
A response on any append in a merged batch requires persistence. The
ordered writer stages only a response-free commit advance, folds it into
the next durable write and protects the committed prefix against replacement.
On restart the recovered state index can certify an advance past the
persisted hard state. A configuration entry in the gap still needs its Raft
membership effect. The application marker filters out duplicate user effects.

Keep the disk watermark separate from the replay cursor. For example, if
the disk has `Applied=0, Commit=Last=1` and the application has index 1,
the cursor can skip a normal entry at 1. A clean close must still persist
`Applied=1`. Use the observed cursor, bounded by the effective commit, as
the flush target. An incoming snapshot drains earlier apply work and
publishes at its index before saving membership. Its suffix cannot have
published while that save is outstanding.

## Bound intentional waits

Each writer drains immediately available requests in order. It may wait
once for up to the moving average of successful batch persistence time,
clamped to 250 µs–2.5 ms. The target is the number of recently streaming
groups clamped to 1–24. The estimator uses a 25 ms horizon and a gap limit of
six times that average clamped to 4–15 ms. The initial estimate is 500 µs.
A sampled slot needs a nonzero last batchable submission within the horizon
and a positive interarrival gap no larger than the limit. Sample the open
group count once. Stop after finding the smaller of that count and 24
**matching** slots. Groups outside the sample still use the same queue.

A single request can wait only with recent evidence of contention on its
own stripe. An initial drain of at least two requests or queued work at
sync completion supplies that evidence for 25 ms. Requests arriving during
a timer cannot renew the observation by joining that batch. A timeout with
a single request clears it. Queued work at the following sync completion
can establish a fresh observation. This prevents a sequential stream that
alternates groups from continually paying for a batch it cannot fill.

An urgent write ends the wait through queue admission. A second notification
can outlive that batch and end the next wait. Reserve the separate wake
channel for a first read awaiting a barrier or a read awaiting apply with
pending append-to-apply handoffs. A read wake may race with the queue.
Keep the first request that would overflow the batch for the next iteration
before accepting more work. When observation is enabled, expose exactly one
sample slot per admitted request, up to the batch limit of 128.

A timer is an option to combine writes, not a prediction of the next arrival.
The two-request comparison assumes an idle writer, two fitting requests,
recent contention, target two and no competing wake. With an ideal timer, an arrival before
expiry joins, one after expiry misses, and an exact tie can go either way.
If joint service costs `j` instead of `s`, a lower mean requires
`2d + 2j < 2s + max(s,d)`. Measure joint cost and tail latency independently.

A single shared DB maximizes opportunities for group commit. Multiple
writers can isolate independent queues while increasing syncs and sharing
the same device. Fresh striped layouts record their width. A replica maps
to FNV-1a of its Raft directory basename modulo that width. Count-based
discovery alone can silently remap groups if the last directory disappears.
Startup and stopped inspection validate the same layout.

## Verification

- `Hitch.StoreWALBoundaries.deferral_iff` includes the response, election and commit bounds for a validated merged append.
- `Hitch.StoreWALBoundaries.response_write_iff` distinguishes a barrier from a new write.
- `Hitch.StoreWALBoundaries.accepted_fold_preserves_floors` proves the admitted metadata fold never clips a watermark.
- `Hitch.StoreWALBoundaries.cursor_alias_hides_progress_iff` isolates the missed flush on restart.
- `Hitch.StoreWALBoundaries.capped_scan_preserves_target` proves early exit preserves the threshold.
- `Hitch.StoreWALBoundaries.streaming_iff` specifies the inclusive timestamp and gap tests.
- `Hitch.StoreWALBoundaries.timer_alone_cannot_refresh` prevents a timer from renewing its own contention evidence.
- `Hitch.StoreWALBoundaries.single_miss_resets` clears a failed wait until new queueing occurs.
- `Hitch.StoreWALBoundaries.timer_limits_iff` includes the initial estimate and both clamps.
- `Hitch.StoreWALBoundaries.redundant_wake_iff` isolates the leftover token when no other wake is consumed.
- `Hitch.StoreWALBoundaries.variable_cost_iff` allows the joint sync to have a different cost.
- `Hitch.StoreWALBoundaries.bounded_manifest_iff` proves one extra byte suffices to reject trailing data on a successful read.
- `Hitch.StoreWALMitigation.responses_require_durability` excludes response-bearing appends from deferral.
- `Hitch.StoreWALMitigation.response_barrier_covers_pending_commit` flushes the staged commit without changing term or vote.
- `Hitch.StoreWALMitigation.piggyback_write_preserves_disk_well_formed` preserves durable and staged commit floors on admitted writes.
- `Hitch.StoreWALMitigation.dispatch_preserves_entire_fifo` and `Hitch.StoreWALMitigation.handoff_preserves_entire_fifo` model both queues.
- `Hitch.StoreWALMitigation.reopen_reconciles_deferred_commit_safely` assumes the recovered application marker belongs to the same replicated state and covers committed entries only.
- `Hitch.StoreWALMitigation.missing_stripe_fails_closed` rejects a missing stripe.
- `Hitch.StoreWALMitigation.adaptive_coalesce_window_bounded` bounds the configured timer.

Run consensus and Node tests with the race detector, then the
[qualification gates](../release-qualification.md). Include a real
journal sync stall, voter failure and restart, membership replay and
matched workloads with stable leadership. Use the [benchmark reporting
workflow](../../benchmarks/README.md#recording-benchmark-results) to record
observations and their limitations.
