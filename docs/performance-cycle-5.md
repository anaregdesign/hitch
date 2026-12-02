# Reads scoped to transaction locks

A Get, BatchGet, or Scan without a requested read view can use its
quorum-confirmed snapshot while unrelated keys in the shard have intents.
The Store verifies the exact requested keys or the remaining Scan interval
on the snapshot it returns. The lock check is outside the replica and MVCC
apply locks. An overlapping intent takes the timestamped fence path. The
read-view token still requires a shard snapshot with zero intents.

The two-shard Compose run used eight-second windows with 96 offered
operations/s and two repetitions per build. `mixed-index-skew` reads document
and index keys and writes reservation stock and receipts in the same shards.
`mixed-index-overlap` also updates the document and its index entry in each
cross-shard reservation. This exercises overlap with both prepared locks and
committed secondaries that recovery has yet to materialize. The quiet Get and
index-list profiles provide controls. Prometheus records `ok_scoped` for a
certified snapshot with unrelated intents and `overlapping_intents` when an
unguarded read needs a fence.

The baseline at `08c9aa9` and the scoped build at `a0f2563` gave 20 valid
windows across five Prometheus targets. Each offered 768 operations. The
baseline leader counts on Stores 1, 2, and 3 were `0/2/1`. The scoped build
recorded `0/1/2`. The read path counters identify which requests avoided
fences even with that placement difference. Placement and the number of
accepted operations can also contribute to SDK latency and throughput.

| Profile and measurement | Shard-wide fence check | Scoped snapshot |
| --- | ---: | ---: |
| Disjoint mixed index, read fences per window | 319–382 | 0 |
| Disjoint mixed index, local catalog allocations per window | 553–654 | 436–437 |
| Disjoint mixed index, successful operations/s | 45.2–57.2 | 88.3–94.2 |
| Disjoint mixed index, index query p95 | 401.2–786.8 ms | 42.3–159.4 ms |
| Disjoint mixed index, index query p99 | 446.7–928.0 ms | 55.0–233.6 ms |
| Overlapping mixed index, read fences per window | 225–342 | 63–103 |
| Overlapping mixed index, successful operations/s | 29.4–49.9 | 44.6–75.7 |
| Overlapping mixed index, index query p95 | 544.1–1,255.5 ms | 284.8–662.1 ms |
| Write-heavy skew, successful operations/s | 33.8–41.2 | 44.2–54.2 |
| Quiet Get p95 | 2.20–3.11 ms | 2.44–2.96 ms |
| Quiet index query p95 | 3.96–4.88 ms | 4.84–4.90 ms |

The disjoint mix counted 931 scoped reads and zero overlapping locks across
its two windows. The overlap mix recorded 60 Get, 78 BatchGet, and 28 Scan
fallbacks, matching its 166 fences. Neither build returned an unknown
commit or a data mismatch. The first overlap window had a higher 2PC p95
on the scoped build, at 1.69 seconds versus 1.23 seconds. It also attempted
420 operations versus 257 on the old build at the same offered rate.

Store tests exercise an intent on a missing record, an unresolved delete,
Keyspace separation, the exclusive continuation position and range end, and an
intent applied after snapshot capture. A guarded read with unrelated shard
intents still uses the read fence and rejects an uncertifiable read view.
