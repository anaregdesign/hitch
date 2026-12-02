# 1PC timestamp reservation

This comparison used the same three-Store, two-Gateway local Docker Compose
fixture as the [first performance round](performance-cycle-1.md). The
candidate at `2317c57` repeated ten eight-second windows. Prometheus validated
all ten windows over mTLS.

| Single-record 1PC overwrite | Scalar baseline | Pair reservation |
| --- | ---: | ---: |
| Catalog proposals per successful request | 2 | 1 |
| Successful writes/s | 27.4–30.8 | 53.6–58.4 |
| SDK p50 | 25.3–30.3 ms | 16.5–18.0 ms |
| SDK p95 | 50.6–104.5 ms | 22.5–26.1 ms |
| SDK p99 | 155.4–203.8 ms | 32.8–35.4 ms |

The overwrite used one worker, one existing 1 KiB value per Apply, and one
mutation without a condition. The two candidate windows completed 429 and
467 writes. Gateway pair allocation and durable catalog proposal counts
each matched those counts. The mixed-index windows put fenced scans on the
same hot tenant ranges as writes and completed 57.9 and 64.4 operations/s.
The write-heavy skew windows completed 45.7 and 49.9 operations/s.
Across both mixes, no SDK call returned an unknown commit. The measured
write conflict counts remain part of the workload outcomes.

The Store unit tests separately cover a read fence crossing a delayed write,
pair exhaustion, persisted high-water replay, and snapshot recovery. The
Gateway tests cover alternate catalog seeds and reply loss before and after
dispatching the transaction. Upgrade every Store hosting a catalog voter before
deploying a Gateway that reserves pairs.
