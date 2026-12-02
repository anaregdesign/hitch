# Hitch workload benchmarks

Run the suite from the repository root with Go, Docker Compose, Python 3.9+
and `curl` on the development workstation. The fixture starts three Stores,
two Gateways and Prometheus. It uses the Compose fixture's local Store and
Gateway ports, so run one fixture at a time. Each run builds from the checkout,
creates its own volumes and deletes those volumes when it exits. Prometheus
exposes a temporary port on loopback.

```sh
HITCH_WORKLOAD_DURATION=8s HITCH_WORKLOAD_REPEATS=2 HITCH_WORKLOAD_PAUSE=3s \
  ./benchmarks/run.sh /tmp/hitch-workloads
```

Use a new or empty results directory. The default workload runs every profile.
Set `HITCH_WORKLOAD_PROFILES` to a comma-separated sequence for a focused run.
Explicit sequences keep their order on each repetition. The
Go test has a 15-minute overall timeout. Limit the product of profile count,
duration and repetitions for longer investigations. If the Docker daemon's
default address pool is full, `HITCH_BENCHMARK_SUBNET` accepts an unused Docker
network CIDR.

The SDK seeds two key ranges with 16 tenants, document values, smaller
summary values, ordered index entries and reservation stock. Workers use the
public Connect API over mTLS. By default each idle worker immediately starts
another operation. Per-operation rates use the drained window, which includes
in-flight completions after the end of the offer interval. The run alternates
the default profile order between repetitions.

Set `HITCH_WORKLOAD_OFFER_RATE` to a positive integer to cap the number of
logical operations offered per second across all workers. For example, compare
index workloads at the same offered load with:

```sh
HITCH_WORKLOAD_PROFILES=index-list,index-hydrate HITCH_WORKLOAD_OFFER_RATE=20 \
  HITCH_WORKLOAD_DURATION=10s ./benchmarks/run.sh /tmp/hitch-paced-index
```

The offer schedule spaces slots evenly over the window. Each slot can start
one operation on an idle worker, including multi-RPC operations such as index
hydration. A busy slot is counted and discarded. Delayed or expired slots
never accumulate in a request queue. Each window reports its offered count,
actual attempts, and aggregate `attempted_per_sec` over the offer interval.
The `skipped_busy`, `skipped_late`, and `skipped_limited` counts distinguish
worker saturation, elapsed slots, and the per-worker write cap. In the default
closed-loop workload every attempted operation counts as offered.

| Profiles | Workload |
| --- | --- |
| `point-1`, `point-8`, `point-32` | Uniform document reads at 1, 8 and 32 concurrent workers |
| `batch-8`, `batch-32`, `batch-32-projection`, `batch-32-cross-shard` | Same-tenant batches of 8 or 32 records. The projection control fetches smaller stored values. The cross-shard control interleaves two shards and verifies the typed rejection. |
| `index-list`, `index-hydrate` | Two ordered index pages per query, with a guarded document BatchGet for each page in the hydration case |
| `put-1` | One worker overwrites one existing 1 KiB document per Apply, with one mutation and no condition |
| `reservation-1pc`, `reservation-2pc` | Two existence checks and two writes to a stock key and a receipt key, routed to one or two ranges |
| `reservation-2pc-primary-group` | A cross-shard reservation that also writes a document and index entry on the primary shard |
| `mixed-uniform`, `mixed-skew` | 70% point reads, 15% batches, 10% same-shard reservations and 5% cross-shard reservations. The skewed profile draws 90% of its starting keys from 16 hot records. |
| `write-heavy-skew` | Sixteen workers with skewed keys and 30% point reads, 10% batches, 25% same-shard reservations, and 35% cross-shard reservations. |
| `mixed-index-skew` | Sixteen workers interleaving two-page ordered index reads, point reads, batches and both commit paths on hot tenants. |
| `mixed-index-overlap` | The same operation mix, with cross-shard reservations also updating the requested document and its index entry. |

Run `HITCH_WORKLOAD_PROFILES=reservation-2pc,index-hydrate` to measure guarded
reads after a transaction burst. The collector reports observed time from the
last SDK completion to the first pair of consecutive zero intent samples on
every Store, with one-second scrape resolution. A missing result means the
capture could not confirm that all Stores drained before the next write
profile or the end of the run.

The runner checks operator access and verifies that client and anonymous
requests cannot scrape the endpoints. Prometheus then scrapes all Stores and
Gateways over mTLS every second. It preserves the raw sample matrix in
`prometheus-samples.json.gz` and writes aligned counter deltas and gauge
summaries to `windows.json`. The collector checks scrape health, histogram
counts, and Gateway request accounting against the SDK. `workloads.log`
contains per-operation outcomes, throughput and exact SDK latency quantiles.
`resources.ndjson` contains separate Docker resource samples.

To verify and rebuild the summaries from an existing capture, run
`python3 benchmarks/analyze.py summarize /tmp/hitch-workloads`.
An unhealthy scrape or failed accounting check fails the run and lists the
affected windows in `invalid-windows.json`. Use `summarize --allow-partial`
to inspect the validated windows separately before rerunning the affected
profiles.

Use matching profiles and deployment settings when comparing revisions. For
write mixes, compare the per-Store `hitch_store_raft_local_leaders` gauges and
local versus forwarded timestamp counts before attributing latency changes
to code. Keep the SDK outcomes and throughput alongside latency. The SDK counts
logical value bytes. Prometheus stage histograms can describe nested work, and
background Raft or recovery work can appear inside a workload window. The
data-rules and scope for each signal are in the [operations guide](../docs/operations.md#metrics-and-physical-ordering).

Use this PromQL expression to compare mean Raft phase latency on a running
cluster. The result is in seconds per completed local proposal.

```promql
sum by (group, phase) (rate(hitch_store_raft_proposal_duration_seconds_sum[5m]))
/
sum by (group, phase) (rate(hitch_store_raft_proposal_duration_seconds_count[5m]))
```

The [benchmark report](../docs/workload-benchmark.md) records the initial
measurements and follow-up Issues. Follow-up reports cover
[point reads and transaction recovery](../docs/performance-cycle-1.md),
[1PC timestamp reservation](../docs/performance-cycle-2.md),
[ordered Scan](../docs/performance-cycle-3.md),
[Raft peer dispatch](../docs/performance-cycle-4.md),
[reads scoped to transaction locks](../docs/performance-cycle-5.md), and
[grouped primary-shard prewrite and single-record latency](../docs/performance-cycle-6.md).
