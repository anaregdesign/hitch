# Shared StoreWAL scheduling and recovery

[Issue #102](https://github.com/anaregdesign/hitch/issues/102) tracks
measurements, fixtures and the acceptance decision. The [storage
specification](../specification.md#shared-raft-journal-and-recovery) defines
the contract. These decisions explain how the Store implements it.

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

## Bound intentional waits

Each writer drains immediately available requests in order. It may wait
once for up to the moving average of successful batch persistence time,
clamped to 250 µs–2.5 ms. The target is the number of recently streaming
groups clamped to 1–24. The estimator uses a 25 ms horizon and a gap limit of
six times that average clamped to 4–15 ms. Sampling space is bounded.
Groups outside the sample still submit on the same queue. Urgent requests
and capacity boundaries end the wait. Keep the first request that would
overflow the batch for the next iteration before accepting more work.

A single shared DB maximizes opportunities for group commit. Multiple
writers can isolate independent queues while increasing syncs and sharing
the same device. Fresh striped layouts record their width. A replica maps
to FNV-1a of its Raft directory basename modulo that width. Count-based
discovery alone can silently remap groups if the last directory disappears.
Startup and stopped inspection validate the same layout.

## Verification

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
