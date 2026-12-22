# Subscription admission

[Issue #207](https://github.com/anaregdesign/hitch/issues/207) applies to
[Subscribe](subscriptions.md) and [SubscribeMany](subscribe-many.md).
The Store and Gateway each own a local budget. A client opening through a
Gateway must fit there and on each destination Store.

## Glossary

| ID | Term | Meaning | Used by |
| --- | --- | --- | --- |
| AB01 | stream | One physical subscription RPC from admission through cleanup, including an incomplete Open. | H-ADM-01, H-ADM-02 |
| AB02 | attached member | One local member record in an Open page, including a staged, parked or waiting member. The same identity on two replicas costs two records. | H-ADM-01, H-ADM-02 |
| AB03 | byte reservation | Accounting allowance for stream state, member metadata and the complete advertised delivery window in bytes. | H-ADM-01, H-ADM-02 |
| AB04 | check | One authoritative Store transition or a Gateway authorization and opening decision. Waiting for an event or writing a response holds no check. | H-ADM-03 |
| AB05 | admission | A successful local charge. It grants no data access, assignment or ACK. | H-ADM-01, H-ADM-02, H-ADM-03 |

Use the [common glossary](../glossary.md) for Store, Gateway, Group and Keyspace.
A logical set can span streams. One Open page can carry up to 8,192 members.
An ordinary Subscribe has a stream reservation and its own delivery window.
It uses no additional attached member.

## H-ADM-01. Budget

Configure each process independently with these environment variables.
Use positive canonical decimal integers. Omit a setting to select the default.

| Variable | Default | Unit |
| --- | --- | --- |
| HITCH_SUBSCRIPTION_STREAMS | 256 | physical RPCs across both APIs |
| HITCH_SUBSCRIPTION_MEMBERS | 65536 | attached members |
| HITCH_SUBSCRIPTION_BYTES | 1073741824 | reserved bytes |
| HITCH_SUBSCRIPTION_CHECKS | 64 | concurrent checks |

Charge 4,096 bytes for each stream and 2,048 bytes for each attached
member, including a coalesced control slot. Reserve the advertised maximum
payload bytes once per physical RPC. These are planning units. Protobuf
decoding, socket buffers, runtime overhead and durable history have
separate bounds. In particular the first bounded transport page is decoded
before its member count can be charged. Charge before retaining a page or
allocating the member table. Check the Keyspace grant for every member.

For example, raise the stream budget to 257 to admit 256 ordinary calls
and one set with sufficient bytes. Independently, 65,537 attached members
can occupy eight pages of 8,192 and one more member. Each replica pays for
its own registrations.

## H-ADM-02. Boundaries

Accept exact fit. Reject a higher request with RESOURCE_EXHAUSTED without
evicting a prior stream. A malformed request is INVALID_ARGUMENT. An
unauthorized Keyspace fails authorization. Check availability by subtraction
before addition. Return the entire reservation on cancellation, malformed
pages, failed authorization, timeout and normal shutdown after joining
workers. A completed cleanup permits another admission. Keep ACK, release
and cancellation outside the subscription limits.

## H-ADM-03. Work

Keep up to four Store helpers per physical set. The shared check gate
limits simultaneous authoritative work across sets and ordinary Subscribe.
Waiters queue for returned slots and can cancel. Progress assumes a fair
runtime, bounded operations and a draining transport. Expose current use,
limits and refusals per resource using a fixed vocabulary, without identity
labels. Test a stalled consumer alongside a second stream and disconnect
during an incomplete Open. After join all charges must return to zero.

The default of 64 limits expensive reads even when all 256 default
streams are busy. To reproduce the scheduling tradeoff, run
`go test -run '^$' -bench BenchmarkSubscriptionReaders -benchtime=50000x -count=3`
in `store/internal/node`. The synthetic benchmark holds 64 sets of four
helpers, each sleeping 200 microseconds per check, on four Go processors.
The independent limit reduces simulated concurrency from 256 to 64.
Compare fixed workload throughput and heap, not broker latency. The
pre-change and post-change measurements are recorded in the pull request.

## Verification

- `Hitch.SubscriptionBudget.exact` checks both directions of admission.
- `Hitch.SubscriptionBudget.reachable_safe` bounds accumulated charges including failed attempts.
- `Hitch.SubscriptionBudget.release_restores` proves that a single matching refund restores prior use.
- `Hitch.SubscriptionBudget.check_bound` covers a shared gate under the same accounting rule.

The model assumes one refund per successful charge, serialized accounting,
and bounded input decoding. Go tests check those assumptions, including
concurrency and cancellation. The model establishes no RSS or latency bound.
