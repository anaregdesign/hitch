# Local workload benchmark

## Method

The public Go SDK drove two Gateway instances and three Store instances over
Connect RPC with mTLS. Each Store hosted replicas of the two shard Raft groups
and the catalog Raft group. Prometheus 3.5.0 scraped each instance every second
using an operator certificate. The
SDK and Docker CLI ran on an Apple M3 Max with macOS 26.7.3. Docker Desktop ran
native Linux arm64 containers in a VM with 16 CPUs and 16.7 GB of memory.

The fixture held 6,144 seeded keys across 16 tenants, with 96 each of document,
projection, index, and stock records per tenant. Document values were 1,024
bytes and projections were 64 bytes. Index queries consumed two pages of 16
records each. Workers used closed-loop load and the client waited for in-flight
requests before ending each window. The fixture maintained the same data,
leaders, and recovery workers across profiles in a run. The second repetition
reversed the order. A three-second quiet interval stopped new SDK requests
between profiles. Background processing continued through the quiet interval.

Throughput is successful SDK operations per second. SDK latency uses exact
quantiles from successful operations in each window. Prometheus timings in
this report are means calculated from histogram sum and count deltas, pooled
across instances within each window. The report compares the window results
without pooling their SDK quantiles. Record and payload sizes are logical
values. This fixture uses document-store request shapes and does not run the
Flashlight service. [Reproduce the benchmark](../benchmarks/README.md)

## Workload results

The main run used commit `256a927` and two eight-second windows per profile.
Values separated by `/` are the first and second repetitions. The throughput
column counts a two-page index query as one operation. The mixed p95 column
shows Get because a combined latency would mix four different operations.

| Profile | Successes/s | Successful p95 (ms) | Other outcomes across both windows |
| --- | ---: | ---: | --- |
| Point, 1 worker | 63.4 / 53.8 | 20.6 / 26.2 | 0 |
| Point, 8 workers | 50.4 / 82.2 | 324.8 / 119.4 | 0 |
| Point, 32 workers | 56.6 / 53.1 | 940.6 / 1,852.3 | 0 |
| Batch, 8 documents | 81.4 / 78.8 | 125.1 / 126.6 | 0 |
| Batch, 32 documents | 78.9 / 76.1 | 120.9 / 130.1 | 0 |
| Batch, 32 small projections | 49.2 / 81.9 | 337.6 / 118.6 | 0 |
| Ordered index list | 44.5 / 15.2 | 209.2 / 742.9 | 0 |
| Ordered index and guarded hydration | 21.5 / 16.0 | 414.3 / 463.1 | 133 missing read views, all in the second window |
| Same-shard reservation | 55.1 / 35.4 | 179.7 / 212.7 | 95 transaction conflicts, all in the second window |
| Cross-shard reservation | 15.4 / 32.0 | 807.6 / 281.6 | 16 transaction conflicts |
| Mixed, uniform | 41.8 / 44.7 | 152.4 / 367.9 | 1 transaction conflict and 1 unknown commit |
| Mixed, skewed | 65.8 / 64.4 | 129.3 / 152.8 | 16 transaction conflicts |

The unknown commit came from a cross-shard reservation. Its first receipt
lookup returned unavailable. The benchmark left that outcome unresolved.

A fresh cluster at `bb931aa` repeated all 12 profiles for ten seconds each
with per-operation timestamp metrics. At 1 and 32 workers, Get sustained
65.3 and 92.1/s. Successful p95 rose from 19.3 to 481.1 ms. At 32 workers
the new Store metric recorded a mean 222.9 ms for allocation, 115.1 ms for
the read fence and 0.07 ms for snapshot processing, with 947 samples in each
stage. Both mixed windows also showed a higher mean for allocation than
for the fence across successful Gets (60.3 versus 36.1 ms in uniform load,
92.9 versus 56.1 ms under skew). The smaller and full-width 32-record batches
sustained 79.6 and 79.4 requests/s. All 113 guarded index queries succeeded
before the reservation workload. In that run, 1PC and 2PC reached 46.2 and
31.3 successful transactions/s, and a Store sampled 281 unresolved intents
during 2PC. Mixed throughput was higher under uniform load in this run.

## Bottlenecks

### Catalog timestamp commits bound point-read throughput

In the 32-worker Get windows, local timestamp allocation averaged 488.6 and
470.2 ms. Catalog Raft commit averaged 443.7 and 437.5 ms. Catalog proposal
queueing averaged 25.1 and 16.6 ms, and apply averaged 19.7 and 17.1 ms. The
data read fence averaged 41.1 and 33.8 ms, and snapshot lookup averaged 0.04
and 0.06 ms. There were 479 catalog proposal observations in each window for
475 and 451 successful Gets. Peer forwarding and retries account for why
these are separate counts. At one worker, the same timestamp allocation and
fence each averaged 6.8–8.6 ms. Store process CPU averaged 0.14–0.16 cores per
instance in the 32-worker windows. Tarp catalog journal append sync averaged
1.10–1.16 ms per observation and runs on all replicas. The measurements locate
the main wait in the catalog commit path.

BatchGet amortized this per-request cost. Moving from 8 to 32 full documents
raised delivered records from 631–651 to 2,435–2,524 per second while request
p95 stayed near 121–130 ms. Fetching smaller 64-byte stored records at the
same batch size had p95 of 337.6 and 118.6 ms. The two repetitions give no
consistent evidence of a response-width bottleneck. In the first index run,
hydration increased the number of public reads from two to four per query.
Successful throughput fell from 44.5 to 21.5 queries/s while Store snapshot
phase means for individual reads stayed below 0.13 ms.

### Cross-shard transaction cleanup carries load into later requests

The reservation profiles use the same checks, writes and worker counts. The
cross-shard profile fixes the primary on the lower range through key order,
while the single-shard path distributes operations across both ranges. Mean
Gateway primary finalization took 161.7 and 81.8 ms in the 2PC windows. This
includes routing, retry and recovery work inside the phase when needed.

Per-Store unresolved intents peaked at 120 and 226 in the two 2PC windows.
In the reversed run they peaked at 170 during the immediately following 1PC
window and at 53 during the index hydration window. The 1PC window returned
95 conflicts. In the following index hydration window, 133 of 264 queries
could not obtain a read view. The first hydration window ran before writes
and all 176 queries completed. Hitch withholds a view when a shard snapshot
contains unresolved intents. This limits guarded reads until cleanup catches
up, even when individual transaction primaries have already committed.

The uniform and skewed mixes had one and sixteen transaction conflicts,
respectively, in the main run. The skewed mix still had higher total throughput
in both repetitions. This observed conflict tradeoff is insufficient to assign
an overall throughput loss to skew.

### Raft messages wait in a shared peer queue

Commit `c17c708` added outbound peer metrics. A fresh fixture ran the point
staircase twice with ten-second windows. All SDK Gets completed. The two
32-worker runs sustained 91.0 and 40.3/s with p95 of 504.5 and 3,132.4 ms.

| Workers | Catalog queue mean (ms) | Data queue mean (ms) | Mixed SendMessages mean (ms) | Catalog commit mean (ms) |
| --- | ---: | ---: | ---: | ---: |
| 1 | 0.22 / 0.26 | 0.23 / 0.25 | 0.42 / 0.59 | 3.77 / 4.10 |
| 8 | 30.68 / 27.43 | 32.80 / 29.68 | 20.69 / 20.21 | 47.17 / 47.23 |
| 32 | 59.52 / 106.80 | 50.09 / 93.02 | 30.06 / 49.11 | 209.59 / 343.92 |

At 32 workers, the queue samples represented 6,035 and 5,061 catalog messages.
The mixed RPC samples represented 852 and 607 successful batches. Catalog-only
RPCs averaged 2.36 and 4.59 ms. The queue metrics recorded no capacity
rejections, and no Store counted a leader loss in these two windows. A single
sender per destination waits for each batch across groups. The receiving
handler steps messages individually before replying. This is a path for slow
batches to delay unrelated groups. Queue residence and RPC time have distinct
denominators, and the RPC includes peer processing. The measurements leave
part of the Raft commit interval unattributed.

## Prometheus checks

Each measured window had five healthy targets, including a scrape finishing
before traffic started and another starting after the SDK drained. A direct
probe on each endpoint verified HTTP 200 with the operator certificate,
HTTP 403 with the client certificate, and rejection without a client
certificate. `promtool` accepted the scrape configuration. The text exporter
reported the existing lint advisory for series that omit `HELP` metadata.

The collector checked that every recorded histogram count equaled its `+Inf`
bucket. Gateway public RPC totals agreed with their duration sample counts,
as did Store RPC attempts recorded at the Gateway. The main run sent 11,916
SDK calls. The Gateway counted three extra Get requests across two windows,
consistent with the SDK retry policy. The independent ten-second run sent
7,954 SDK calls and the counts matched across every window and method.
Successful reservation counts matched the Gateway's 1PC and 2PC counters.
The new read timestamp series recorded Get, BatchGet, Scan and primary-status
processing in live traffic.

The final point-read run sent 4,197 SDK calls. Gateway totals included 27
additional Get requests in the slower 32-worker window. The peer metrics
recorded the separate `catalog`, `data`, and `mixed` series. In total, the three
runs verified 42 windows and 24,067 SDK calls. Capacity rejection counters stayed at
zero during the live peer follow-up. The focused Go test exercised both
capacity rejection reasons.

Short local windows show where the time went in this deployment. Layout,
leader placement and Docker Desktop can change absolute rates. The fixture
has two ranges, a small seeded data set, and one host. Production capacity,
large cold data sets and multi-host network behavior require separate runs.

## Follow-up Issues

- [#32 Remove catalog round trips from eligible point reads](https://github.com/anaregdesign/hitch/issues/32)
- [#33 Drain terminal transaction intents promptly under load](https://github.com/anaregdesign/hitch/issues/33)
- [#34 Reduce head-of-line waiting in Raft peer dispatch](https://github.com/anaregdesign/hitch/issues/34)
