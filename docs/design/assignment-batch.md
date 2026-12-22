# Inspect and release across positions

[Issue #211](https://github.com/anaregdesign/hitch/issues/211) extends
[conditional handoff](assignment-release.md) and [subscription sets](subscribe-many.md).
Use the matching SDK, Gateway and Store.

## Vocabulary

| ID | Term | Definition | Contract |
| --- | --- | --- | --- |
| HB1 | position | Keyspace, Topic, partition and Group, independent of Consumer | H-BATCH-01 |
| HB2 | pin | The original incarnation, routing revision, Group generation, Consumer and positive lease epoch under one principal | H-BATCH-02 |
| HB3 | chunk | One RPC to one destination within both request limits | H-BATCH-03 |
| HB4 | outcome | One result at the original input index, including evidence of dispatch and confirmation | H-BATCH-01, H-BATCH-02 |

### H-BATCH-01

Call `Client.InspectMany` or `Client.ReleaseAssignments` with a nonempty
slice of `AssignmentPosition`. Supply each Keyspace and Subscription.
For release set `ExpectedAssignmentEpoch` to a copy of the epoch observed
before the call, even when the caller uses another epoch for a later open.
Join outstanding receives and callbacks before releasing. Each position
has the authority and effects of the corresponding single call. There is
no cross-position snapshot or rollback. Preserve caller order even when
Stores finish in reverse order. Reject malformed inputs and duplicate
positions across all chunks before routing. A repeated position with a
different Consumer is still invalid. The Gateway checks grants before
forwarding each chunk. An unauthorized request cannot read or release
that position. Other chunks may already have completed.

### H-BATCH-02

A top-level error reports invalid input or failure of the whole call.
For valid inputs examine every outcome, including on cancellation.
An unattempted position carries an error and no confirmation. An attempted
operation with an error may be a definitive rejection or an uncertain
dispatch. Only a successful response with explicit confirmation and no
error counts as success. A successful Inspect carries the state. A release
never advances the Group cursor and never acknowledges a delivery.

After a transient failure, refresh the route and Inspect again before
retrying a release. Retry at most once in the Direct SDK, using only
the original pin, only while the same owner and live lease are observed.
The Store checks the authenticated principal and the authoritative clock.
A lost successful reply followed by a new epoch is unconfirmed. Never
adopt that epoch or turn an observed lack of ownership into success.
The Gateway client leaves ambiguous downstream transport failures visible.

### H-BATCH-03

A chunk fits up to 256 items and 256 KiB of encoded request including
embedded field overhead. Split before the next item would exceed either
limit. An exact fit is valid. Keep the reply within 8 MiB and enforce
per-position limits at the Store. Each incoming chunk uses at most
16 concurrent position operations. Use at most four concurrent chunk calls
per SDK invocation and one caller deadline through planning, resubmission
and join. A cancelled call stops admitting chunks and joins issued calls.
A missing Leader hint can require a separate read barrier per shard.

## Evidence

The Lean [model](../../formal/Hitch/AssignmentBatch.lean) proves refinement
to the single release, cursor preservation, identity of an allowed retry,
response indexing and capacity guards. The executable decisions are checked
by `TestLeanAssignmentBatch`. Transport tests exercise regrouping, rejection,
partial failure, ambiguous outcomes, cancellation and count and byte limits.
Live tests cover Direct and Gateway authorization and delivery. Proofs
assume authenticated, well-formed observations and atomic single-position
transitions. Quorum availability, scheduler latency and actual Go and wire
execution lie outside the proof.

### Local wire comparison

Run `go test ./sdk -run '^$' -bench AssignmentBatch -benchtime=1x -count=1`
in the development workspace. Compare sequential unary Inspect against
the chunk scheduler using Connect over loopback, one destination and
identical Group data. The responder supplies deterministic positions
without Raft, TLS or a real storage engine. Bytes include encoded request
and reply bodies before compression, excluding HTTP framing. Peak counts
concurrent handler invocations. One local run on an Apple M3 Max with
four Go processors gave these observations.

| Positions | Mode | Calls | Bytes | Elapsed ms | Peak |
| --- | --- | --- | --- | --- | --- |
| 1 | single | 1 | 55 | 0.97 | 1 |
| 1 | batch | 1 | 65 | 0.50 | 1 |
| 256 | single | 256 | 15474 | 50.56 | 1 |
| 256 | batch | 1 | 18034 | 0.53 | 1 |
| 8192 | single | 8192 | 505770 | 1457.03 | 1 |
| 8192 | batch | 32 | 587690 | 6.69 | 3 |

The envelopes increase encoded bytes. The comparison measures RPC
amortization under a controlled responder. It does not predict Store
processing time or cross-host throughput.

| Requirement | Proven | Tested | Assumed | Unverified |
| --- | --- | --- | --- | --- |
| H-BATCH-01 | `index_exact`, `independent`, `refines` | `TestAssignmentBatchWire` and `TestSubscribeManyConformance` with duplicate rejection and mixed release | Per-position authorization | A simultaneous cluster snapshot |
| H-BATCH-02 | `stale`, `no_ack`, `lost`, `only_original` | `TestAssignmentBatchFaults` injects an ambiguous commit with changed epoch and an unchanged peer. `TestLeanAssignmentBatch` checks all five pin fields | Truthful authoritative read and Store fencing | Availability during sustained loss |
| H-BATCH-03 | `bounded` | `TestAssignmentBatchEncoding` and `TestAssignmentBatchFaults` check exact fit, overflow, expiry and cancellation | Transports honor context | Deployment latency and RSS |

## Verification

- `Hitch.AssignmentBatch.index_exact` and `Hitch.AssignmentBatch.independent` cover stable result placement.
- `Hitch.AssignmentBatch.refines` and `Hitch.AssignmentBatch.no_ack` refine one conditional operation and preserve the ACK prefix.
- `Hitch.AssignmentBatch.only_original` and `Hitch.AssignmentBatch.stale` fence a repeated release.
- `Hitch.AssignmentBatch.bounded` checks the chunk limits.
- `Hitch.AssignmentBatch.lost` excludes confirmation after a lost reply.
