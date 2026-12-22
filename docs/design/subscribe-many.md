# SubscribeMany

[Issue #199](https://github.com/anaregdesign/hitch/issues/199) extends
[Subscribe](messaging.md) with one bidirectional HTTP/2 RPC. Use
`SubscriptionSetService.SubscribeMany` to receive actual events and
readiness frames for multiple independent assignments. The single
assignment API remains available. Use matching Store, SDK and Gateway
versions for this extension.

## HM-01. Open and route

A subscription set is an ordered list of 1 to 8,192 members. A member
is a Subscribe request identified by a zero-based index. Specify its
Keyspace, Topic, partition, Group, Consumer, generation and pinned
cluster incarnation. No two members may name the same Keyspace, Topic,
partition and Group, even with different Consumers. Keep all existing
Subscribe bounds and Group policy checks. Use no start offset and
a single outstanding range per member (zero or one for its
`max_in_flight`). All members use one authenticated
client and cluster incarnation. Cross-Keyspace opens require every relevant
grant. The request starts with one Open and may then carry Credit, Resume
and Refresh commands. Reject malformed commands, repeated opens, duplicate
parked indexes and out-of-range indexes.

The Direct SDK routes members by destination Store. When the Catalog has
no leader hint, the SDK resolves ownership once per affected shard during
planning with a read-only Inspect barrier. Its public indexes remain
stable across regrouping. A physical open carries the current
target of each member. The Gateway authenticates the client, checks
Keyspace grants and delegates the set to the Direct SDK. Its wire format
omits the Store targets. No server-side application Namespace convention
is required.

## HM-02. Assignment and cursor

A successful response carries the member index and the ordinary Subscribe
frame with its incarnation and assignment epoch. Within a member use the
existing delivery order, window, filtering, renewal, retention, fencing
and [handoff](assignment-release.md). No order exists across members.
Ack, Nack, Inspect and ReleaseAssignment still address one Group position.
An ACK uses the token from that member. Credit, transport progress,
reconnect, parking and cancellation cannot acknowledge an event.

Each stream can hold one frame per member awaiting Credit. A returned
Credit can allow another range within that member's durable window.
A full window waits for ACK or expiry. A competing lease can be waited
on using `wait_for_assignment`. A late opening can be fenced using
`expected_assignment_epoch`, including zero. During the stream, changes
applied to the partition and lease deadlines trigger a fresh authoritative
check. On expiry, the current Consumer can reacquire if the epoch still
matches. A revoked lease cannot reappear on that epoch.

A member error has a nonzero numeric Connect code and no delivery.
ABORTED suspends that member. After Inspect, Refresh that member with
the observed assignment epoch. Its generation, Consumer and incarnation
remain fixed. A changed generation requires a fresh subscription.
An expired offset is a final Subscribe frame with `offset_expired`.
Neither member errors nor expired offsets require Credit. They use
frame ID zero. Route loss or transport failure requires the SDK to
refresh routes as needed and reopen from the durable cursor. Temporary
failures must not discard charges for callbacks still in progress.
Outstanding ranges can repeat. Retain parked members across reconnect.
Keep the original `wait_for_assignment` setting when a frame updates the
epoch and when Refresh supplies a new pin. Check the pin before waiting.
After a change of owner, reject the stale pin. With an explicitly refreshed
pin a waiting member can await handoff, while a nonwaiting member still
gets a fence. Never turn a successful delivery into a change of wait policy.

## HM-03. Backpressure

Open specifies these aggregate limits.

| Field | Allowed values | Charge |
| --- | --- | --- |
| `max_in_flight` | 1 to 4,096 | One per successful delivery, including empty frames |
| `max_events` | 1 to 4,096 | Number of events |
| `max_bytes` | 1 to 268,435,456 | Sum of encoded TopicEvent sizes in `outstanding_bytes` |

The SDK partitions credit across physical Stores without increasing the
logical limits. Each physical stream requires at least one frame and
enough events and bytes for its largest configured member window in each
dimension. Reject a plan that cannot fit. For each dimension, the Direct
SDK first reserves these floors. In ascending order of remaining demand
(sum of member windows minus the floor), increase each floor by the
smaller of its remaining demand and its share of the spare capacity
(integer division by the remaining route count). Divide any surplus
among the routes. This covers all member windows when enough total credit
is available. For example, three unit windows on two Stores with two
members on the first need a split of two and one. Giving two slots to
the single-member Store instead would delay independent work on the first.

Before issuing a read, reserve
one frame and the member's maximum event and byte cost. Return unused
credit on completion. A status or a read without a frame releases the
whole reservation. Count credit through callback completion. The limits
bound application payload, separate from transport buffers, Protobuf
metadata and persisted event history.

Each credit-bearing frame increments a uint64 sequence starting at one
per member and physical connection. Never wrap. Credit must name the
held index and exact frame ID. Returning it once refunds that frame's
charge. A repeated return or a late return naming a previous frame is
invalid. For example, releasing frame 4 twice cannot free frame 5.

Credit with `park` refunds the same charge and suppresses further reads
and lease renewals for that member. Open can declare initially parked
members. Resume only a parked member, reopening at the durable prefix
with the last observed epoch when available. Replay any unacknowledged
range even on the same lease. A park is a client flow-control decision.
It neither changes the persisted Group nor releases its lease. Explicitly
release a live lease for prompt takeover.

## HM-04. Scheduling and cancellation

Store member metadata grows with the bounded list. Share the registration,
control reader, scheduler, a fixed number of concurrent authoritative
checks and a single wake timer per physical stream. An idle member owns
no dedicated stream, worker, goroutine or timer. Register before checking
and preserve pending signals across arming. The scheduler rotates among
ready members, skipping parked, held, busy or unaffordable members. Waiting
on a lease holds no worker or snapshot. A blocked callback consumes its
own frame credit. To continue other deliveries, provision spare credit
or return Credit with park.

A continuously ready and affordable member cannot be skipped for a full
rotation. This assumes bounded checks, an advancing clock, quorum progress,
a draining transport and eventual release of sufficient credit. A stalled
socket can block the entire physical stream until its deadline. The SDK
and Gateway must also bound active transport loops and callbacks and stop
them on cancellation. Callbacks must honor their context.

## HM-05. Evidence boundary

Use executable Lean predictions for credit arithmetic, sequencing and
scheduling. Check actual stream limits, order, stalled members, reconnect,
cleanup, routing and authorization against Go and live Direct and Gateway
fixtures. The model assumes well-scoped, serialized transitions. It does
not prove Go execution, TLS, storage, progress of a quorum, OS scheduling,
network delivery or fairness for permanently unaffordable requests.

## Verification

- `Hitch.SubscriptionSet.reopen_wait` preserves waiting across deliveries and Refresh.
- `Hitch.SubscriptionSet.changed_fenced` rejects a changed epoch before waiting.
- `Hitch.SubscriptionSet.conservation` proves that refund restores the admitted budget.
- `Hitch.SubscriptionSet.Split.splitSafe` and `Hitch.SubscriptionSet.Split.splitPossible` check per-Store floors and the aggregate limit.
- `Hitch.SubscriptionSet.Split.withinSpare` and `Hitch.SubscriptionSet.Split.fullCoverage` check the adjustment for routes with unequal demand.
- `Hitch.SubscriptionSet.shrink` replaces a reservation with its actual cost.
- `Hitch.SubscriptionSet.credit_preserves_cursor` keeps the durable cursor and epoch unchanged.
- `Hitch.SubscriptionSet.stale_credit_rejected` and `Hitch.SubscriptionSet.credit_once` distinguish delayed and repeated returns.
- `Hitch.SubscriptionSet.parked_silent` excludes issuance while parked.
- `Hitch.SubscriptionSet.no_wrap` excludes issuing a wrapped sequence number.
- `Hitch.SubscriptionSet.fair_step` decreases the distance to a continuously eligible member whenever an earlier member wins the cyclic scan.
