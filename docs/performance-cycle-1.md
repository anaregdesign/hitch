# Point reads, recovery, and Raft peer work

This round follows the [local workload benchmark](workload-benchmark.md). It
compares the three-Store, two-Gateway Docker Desktop fixture before and after
changes to current point reads, terminal-intent recovery and Raft dispatch.
Each window ran for eight seconds with three quiet seconds between windows.
The reused Go SDK fixture holds 16 tenants across two shards. The runner
captures Prometheus counters and histograms over mTLS on all five instances.
Rates below count successful application operations and include client drain.
Latency quantiles are per window, from the public SDK.

## First comparison

The baseline used the production tree at `c26e3bb` with the new benchmark
profiles. Of 26 windows, 25 passed Prometheus validation. One write-heavy
window had a 905 ms scrape from Store 1, exceeding the configured 900 ms
scrape timeout. The collector retained the other windows and recorded the
invalid window separately. The first combined candidate at `b527542`
validated all 26 windows. A cross-shard BatchGet checks the public typed
rejection and is excluded from read throughput comparisons.

| Metric | Baseline | First combined candidate |
| --- | ---: | ---: |
| One Get worker, successful SDK p95 | 20.89–25.14 ms | 1.50–1.92 ms |
| 32 Get workers, successes/s | 49.6–94.3 | 8,812–9,655 |
| 32 Get workers, successful SDK p95 | 477–1,920 ms | 5.01–5.75 ms |
| Peak unresolved intents on one Store during a 2PC burst | 192 in each run | 115–127 |
| All Stores confirmed zero after 2PC client drain | Unconfirmed at 13.9–14.7 s | 3.33–3.45 s |
| Hydration queries missing a read view after the 2PC burst | 164 of 298 | 0 of 411 |

At 32 workers the candidate collected 147,898 successful read barrier
samples and recorded no catalog allocations or durable data-fence samples
for the two pure Get windows. The post-burst recovery path recorded 256
immutable primary status reads over the two reservation windows. The same
windows completed 254 recovery manifests under sustained load.

The isolated sender change reduced queue time for shard Raft messages at 32
workers from 51–69 ms to 1.5–4.1 ms. In one repetition it also recorded 30
unavailable SDK reads out of 84, with a 206 ms mean catalog message queue. The slow window
placed all three leaders on one Store and had journal append sync around
5.3–5.6 ms, compared with 0.8–1.0 ms in the faster repetition. The receiver
still waited on repeated admissions into the catalog Raft group. The first
combined run also recorded 20 unknown commits in the slower write-heavy
window. Those outcomes remained unresolved after its first receipt lookup.
These runs motivated the bounded receiver admission turns and closer
measurement of persistence time.

## Shared sender qualification

A focused repeat used identical ordered profiles on the baseline and the
shared-sender candidate at `f4a667b`. Both captured 14 validated windows. The
candidate kept the prior shared outbound queue, added bounded receiver
processing, and avoided a redundant ReadIndex when the Store already had
applied intents. The dedicated-sender experiment remains separate from this
revision. Fault histories, lost Apply replies, transaction recovery across
split, and online topology were also exercised on the preceding candidate.

| Metric | Baseline | Shared sender candidate |
| --- | ---: | ---: |
| One Get worker, successful SDK p95 | 21.29–67.91 ms | 1.66–1.79 ms |
| 32 Get workers, successes/s | 37.9–90.2 | 9,646–9,699 |
| 32 Get workers, successful SDK p95 | 455–2,691 ms | 4.86–4.88 ms |
| All Stores confirmed zero after 2PC client drain | 12.50 s in one window, unconfirmed at 13.55 s in the other | 3.14–3.51 s |
| Hydration queries missing a read view immediately after 2PC | 291 of 538 | 0 of 576 |
| Write-heavy skew, successes/s | 33.0–33.8 | 15.0–34.7 |
| One-record 1PC write, successful SDK p95 | 50.58–104.46 ms | 39.46–340.97 ms |

The shared-sender run reported zero unknown commits. The one-record write
and sustained skew remained variable, including when no intents were present
at any Store. With the dedicated sender, the slowest skew window had 363 ms
mean catalog proposal commit, 113 ms mean receiver admission on the catalog
leader and 3.6 ms mean catalog journal append sync across instances. That
window recorded no catalog checkpoint. The comparable faster repetition had
108 ms commit and approximately 0.8–1.0 ms append sync. These measurements
justify further catalog investigation. They do not attribute all wait to a
single Raft or storage mechanism.

The next Issues track the [transport holdout](https://github.com/anaregdesign/hitch/issues/34),
[intent-free Scan pages](https://github.com/anaregdesign/hitch/issues/37), and
[a single catalog proposal for each 1PC timestamp pair](https://github.com/anaregdesign/hitch/issues/38).

## Recovery route hints

The final recovery candidate at `21e4c09` validated all eight independent
transaction and write-heavy windows. Store routing recorded 918 successful
hints that avoided a catalog lookup, 158 authoritative fallbacks, and 12
failed hint attempts. A failed hint may also contribute a fallback sample.
The two 2PC bursts drained in 2.89 and 6.99 seconds. In the immediately
following hydration windows, 25 of 395 queries could not obtain a read view.
The two write-heavy windows completed 26.9 and 36.9 operations/s with zero
unknown commits. The dedicated-sender and Ready-deferral experiments remain
outside the release candidate.
