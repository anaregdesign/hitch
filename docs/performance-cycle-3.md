# Shard-local Scan

The Scan operator uses a quorum-confirmed snapshot when the shard has no
unresolved intents. A known intent chooses the fenced path before a read
barrier, and the Store still checks the exact snapshot after every barrier.
The Gateway's scan continuation, read view, and response budget rules are unchanged.

## Intent-free queries

A fresh checkout at `90f0905` ran two six-second repetitions of each read-only
profile in the three-Store, two-Gateway Compose fixture. Each logical query
read two pages of 16 records. Hydration added a guarded BatchGet after each
page.

| Profile | Queries/s | SDK p95 |
| --- | ---: | ---: |
| Index list | 2,046.9–2,111.5 | 4.79–4.93 ms |
| Index and guarded hydration | 805.1–817.7 | 11.97–12.14 ms |

The two index-list windows counted 49,934 successful Scan barriers and zero
Scan fences. The hydration windows counted another 19,502 Scan barriers and
zero Scan fences. The presented rates are closed-loop and reflect saturation
of the local test host.

## Matched offered load

The shared-sender baseline at `28f75da` and Scan candidate at `c323601`
ran ten windows each at 96 offered logical operations/s. Each six-second
window offered 576 operations. A busy worker dropped its slot, and the
workload scheduled no backlog. Prometheus validated all 20 windows.

| Profile | Baseline SDK p95 | Current-snapshot SDK p95 |
| --- | ---: | ---: |
| Index list | 252.4–297.6 ms | 3.80–3.86 ms |
| Index and guarded hydration | 260.7–283.3 ms | 9.95–10.16 ms |

The baseline skipped 297–326 offered index queries and 322–345 offered
hydration queries per window because the workers were busy. The candidate
completed all 576 queries in each of the two index and four hydration
windows. In the mixed-index windows, Scan still took the timestamp and fence
path for 266 pages with intents and completed eight pages via the current
snapshot. Mixed-index throughput changed from 39.5–52.6 to 46.9–57.0
successful operations/s. The write-heavy control varied from 19.2–39.4 to
27.7–38.8 operations/s. Both variants recorded zero unknown commits.

These runs use warm data on one Docker Desktop host. The uncontrolled
earlier candidate produced write errors after some saturated read windows.
The matched offered schedule keeps read capacity changes from raising the
work sent in the next profile. [Benchmark runner](../benchmarks/README.md)
