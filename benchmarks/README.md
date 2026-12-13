# Hitch workload benchmarks

## Choose a benchmark

| Question | Suite |
| --- | --- |
| How do point reads, batches, scans and transactions behave on this checkout? | Start with the [local fixture](#running-the-benchmarks) and its [baseline profiles](#baseline-profiles). |
| What changed between revisions or between Direct and Gateway at the same load? | Use the [paced capacity comparison](#paced-capacity-comparison) with a fresh fixture for each run. |
| How do throughput, latency and errors change under mixed load or overload? | Use the [CRUD suite](#basic-crud-benchmark-suite-hitch_workload_suitecrud) or an [extended suite](#extended-operational-suites-crud-mixed-crud-openloop--simulated-latency). |
| How do split and relocation affect a common dataset? | Use a [same-data topology comparison](#same-data-topology-comparison) or the [scale-out and recovery campaigns](#scale-out-sustained-soak-and-recovery-rto-qualification-benchmarksrun-tier3sh). |
| What can we claim about independent-host capacity and recovery? | Plan an [independently provisioned experiment](#independently-provisioned-test-cluster) against the [Tier 3 criteria](../docs/release-qualification.md#tier-3-independent-domain-production-capacity-and-execute). |

Use [Recording benchmark results](#recording-benchmark-results) to track the
question, review the comparison and retain its evidence.

## Recording benchmark results

1. **Open or reuse a GitHub Issue.** Describe the question, the baseline and
   candidate, the workload, and the metric or acceptance criteria. Link the
   Issue from any implementation PR.
2. **Run the benchmark and record the conditions.** Use a fresh output
   directory outside the checkout for each arm. Record the date, source commit
   and any local patch, the exact command and settings, runner and storage,
   dataset and workload, offered load or concurrency, and repetitions. For
   Direct versus Gateway or topology comparisons, record the actual Store
   count and Catalog and shard leader placement. Keep the comparison at
   matched conditions and report any differences.
3. **Post the conclusion to the Issue.** Include the baseline and candidate
   revisions, successful throughput, latency percentiles, outcome counts
   such as `busy`, `timeout` and `unknown`, and variability across valid
   windows. Identify excluded windows and the reason for exclusion. State the
   decision and what the fixture supports, and link any available output.
   Put a short before/after comparison and the Issue link in the PR.
4. **Save the output according to its use.** Keep generated reports, logs,
   and captures outside Git. If the benchmark runs in GitHub Actions, publish
   the Markdown summary (for example, `crud-summary.md`) as a job summary
   and upload the JSON and raw captures as workflow artifacts. Record the
   run link in the Issue and keep the conclusion there because artifacts
   expire. For a benchmark used as a published release baseline, summarize it
   in the Release notes and attach a package containing the report, structured
   results, and run configuration to the associated GitHub Release. Include
   the measured revision even if it differs from the release tag's revision.

See the [historical results index](https://github.com/anaregdesign/hitch/issues/95)
and the [release qualification criteria](../docs/release-qualification.md).

## Running the benchmarks

Run the suite from the repository root with Go, Docker Compose, Python 3.9+
and `curl` on the development workstation. The fixture starts three Stores
and Prometheus, plus two Gateways for the default `gateway` path. Set
`HITCH_WORKLOAD_PATH=direct` to use the coordinator SDK without either Gateway.
It uses the Compose fixture's local Store and
Gateway ports, so run one fixture at a time. Each run builds from the checkout,
creates its own volumes and deletes those volumes when it exits. Prometheus
exposes a temporary port on loopback.

```sh
HITCH_WORKLOAD_DURATION=8s HITCH_WORKLOAD_REPEATS=2 HITCH_WORKLOAD_PAUSE=3s \
  ./benchmarks/run.sh /tmp/hitch-workloads
```

Use a new or empty results directory. The default workload runs the baseline
profiles. Set `HITCH_WORKLOAD_PROFILES` to a comma-separated sequence for a focused run.
Explicit sequences keep their order on each repetition. The
Go test has a 15-minute overall timeout by default. Override it with
`HITCH_WORKLOAD_TEST_TIMEOUT` for longer investigations. If the Docker daemon's
default address pool is full, `HITCH_BENCHMARK_SUBNET` accepts an unused Docker
network CIDR.

### Baseline profiles

The SDK seeds two key ranges with 16 tenants, document values, smaller
summary values, ordered index entries and reservation stock. Workers use the
public API over mTLS or reach the Stores directly over coordinator mTLS. Both
drivers run on the same Compose network in a two-CPU, 2 GiB container.
By default each idle worker immediately starts another operation. The run
alternates the default profile order between repetitions.

Set `HITCH_WORKLOAD_OFFER_RATE` to a positive integer to cap the number of
logical operations offered per second across all workers. For example, compare
index workloads at the same offered load with:

```sh
HITCH_WORKLOAD_PROFILES=index-list,index-hydrate HITCH_WORKLOAD_OFFER_RATE=20 \
  HITCH_WORKLOAD_DURATION=10s ./benchmarks/run.sh /tmp/hitch-paced-index
```

The offer schedule spaces slots evenly over the window. Each slot can start
one operation on an idle worker, including multi-RPC operations such as index
hydration. Its PCG seed is `(repetition, slot + 1)` so two client paths make
the same operation, tenant, document, and payload draws regardless of worker
scheduling or skipped slots. Queue heads and unique receipt identities
depend on each run. A busy, delayed, or expired slot is counted and discarded.
Each operation reports offered, attempted, and successful rates over the
offer interval; outcomes and latency include completions during the drain.
The default closed-loop workload counts each attempt as an offer and retains
its per-worker write cap. Windows over one minute require pacing; there is
an overall budget of one million paced offers per window.

For queue claims and reservations whose unique receipt could not be confirmed
within the original call deadline, the driver checks the same receipt once
more after all timed windows and the final quiet interval. It records
`HITCH_WORKLOAD_RECEIPT` observations separately in `workloads.log`, with a
shared 15-second budget for up to 128 receipts. A matching receipt confirms
the effect, not an acknowledged response; missing or unavailable receipts
remain unknown. Blind overwrites have no unique receipt. The driver neither
retries the writes nor adds readback successes to the timed rates. The
collector stops counting passive intent drain when these follow-up reads start.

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

### Paced capacity comparison

For capacity regression, select all eight profiles explicitly and use a
fresh fixture for each client path:

```sh
export HITCH_WORKLOAD_PROFILES=update-uniform,update-skew,overwrite-fixed,ordered-queue,reservation-1pc,reservation-2pc,scan-under-write,held-out-mix
export HITCH_WORKLOAD_DURATION=8s HITCH_WORKLOAD_REPEATS=2
export HITCH_WORKLOAD_OFFER_RATE=60 HITCH_WORKLOAD_PAUSE=4s
HITCH_WORKLOAD_PATH=direct ./benchmarks/run.sh /tmp/hitch-capacity-direct
HITCH_WORKLOAD_PATH=gateway ./benchmarks/run.sh /tmp/hitch-capacity-gateway
```

The update profiles overwrite existing 1 KiB records, uniformly or with 90%
of draws on 16 hot records. `overwrite-fixed` repeatedly writes 64 KiB to
eight keys. `ordered-queue` scans the first ready job, then uses a revision
check to claim it, keep a receipt, and append another ready job on one shard.
`scan-under-write` mixes 25% ordered document scans with 75% updates to the
same documents. `held-out-mix` uses 65% hot draws with 8 KiB documents,
60% overwrites, 25% scans, and 15% cross-shard reservations.

The workload warms connections and seeds the same dataset before the first
quiet interval. It captures the actual Catalog and shard layout at the
start and end; compare those placements and per-window election counters
before comparing latencies. The Catalog can omit a data-shard leader hint,
including after moving its local replica. The recorded membership still
applies, but a missing hint is not evidence that the leader stayed the
same. Confirm actual leaders separately for matched comparisons. Do not
combine different placements, clock domains or changed layouts into a
single envelope. The runner captures
source, service image IDs, Docker host resources, and the actual offer counts.
The Compose result is a local regression, not a production SLO. For hour-long
windows use one paced profile at a time (for example
`HITCH_WORKLOAD_DURATION=1h HITCH_WORKLOAD_REPEATS=1` with
`HITCH_WORKLOAD_TEST_TIMEOUT=65m`). That only changes the duration; measuring
a production-like envelope still requires a separately provisioned multi-host
Linux cluster with durable storage and advertised origins reachable by the
driver. The Go driver accepts `HITCH_WORKLOAD_STORE_ORIGINS` (three Catalog
origins in ID order) and `HITCH_WORKLOAD_GATEWAY_ORIGINS` for such a fixture.

### Independently provisioned test cluster

For an independently provisioned experiment, do not use `run.sh`: it creates
the local Compose cluster. Run only on a dedicated test cluster; the Go
driver seeds and writes Keyspace `"default"`. Set `HITCH_COMPOSE_WORKLOAD_ENV` to a
fixture marker path beside `ca.pem` and the `operator`, `coordinator`
(Direct) or `client` (Gateway) credential directories. Supply the actual
reachable origins and keep the three Catalog voters in Store ID order.
The advertised replica origins must also be reachable from the driver.

Configure a dedicated, one-second Prometheus scrape for the selected Stores
(including the fourth when testing relocation) and any Gateways used by the
driver. Keep job labels `hitch-store` and `hitch-gateway`, and write their exact
`instance` labels in `targets.json` in the results directory. For example, a
Direct run after relocation can use:

```json
{"hitch-store":["store1.lab:8443","store2.lab:8443","store3.lab:8443","store4.lab:8443"]}
```

For Gateway runs also include `"hitch-gateway": ["gateway1.lab:8443"]`
with the actual endpoints. Run the driver and collector in the same clock
domain, leave `HITCH_WORKLOAD_CLOCK` unset outside the local Compose runner,
and keep the same target inventory with the raw capture. In a shell with
`pipefail` enabled, `results` pointing to that directory, and `prometheus`
pointing to the collector endpoint, the run sequence is:

```sh
python3 benchmarks/analyze.py ready --path "$HITCH_WORKLOAD_PATH" "$prometheus" "$results"
GOWORK=off GOTOOLCHAIN=go1.26.11 go -C sdk test -count=1 -v -timeout 65m \
  -run '^TestComposeWorkloads$' ./integration | tee "$results/workloads.log"
python3 benchmarks/analyze.py collect "$prometheus" "$results"
```

Set the paced offer rate, one representative profile, and the window
duration before running the test. Record the machine and durable device
configuration, resource limits, source and image IDs, and starting data and
leader placement separately from the workload artifacts. Fault drills need
separate results: this collector intentionally rejects scrape outages and
counter resets in regular workload windows.

### Same-data topology comparison

The driver normally seeds on every invocation. To compare three Stores
against the same data after split and relocation, prepare separate arms
from one settled [online backup cut](../docs/operations.md#online-backup-and-isolated-restore):

1. On a clean dedicated source, run the Go command above with
   `HITCH_WORKLOAD_DATA_MODE=seed-only` and the superset of profiles to be
   measured. It seeds Keyspace `"default"` and exits before timed windows; keep its
   config log and omit the collector for this invocation. Any additional
   size-fixture data must not replace the seeded workload keys.
2. Settle the source, take the cut, and restore each arm in fresh directories
   and a new incarnation. Keep ingress isolated until live verification of
   the cut succeeds. For the four-Store arm, split and move a voter using
   the [operator runbook](../docs/operations.md#online-shard-placement).
   Look up the actual source first. With the default layout, physical
   boundary `64656661756c7400a4` (`default\x00\xa4`) keeps the driver's `0xa4` key band together in the
   new child. Keep both workload bands intact. Verify the moved membership
   and that the ordered workload keys and values still match the cut.
   Compare exact revisions before and after the topology change within
   that arm, not across different incarnations.
3. Use `HITCH_WORKLOAD_DATA_MODE=preseeded` for both measurement arms with
   the same profile, pacing, warm-up and drain. This mode checks an initial
   document in both bands but does not reseed or certify the entire dataset.
   Record the cut, verified contents, actual leader placements and scrape
   inventory per arm. Start fresh arms for another comparison rather than
   treating the data left by a timed write window as the common baseline.

### Capture and inspect results

Run `HITCH_WORKLOAD_PROFILES=reservation-2pc,index-hydrate` to measure guarded
reads after a transaction burst. The collector reports observed time from the
last SDK completion to the first pair of consecutive zero intent samples on
every Store, with one-second scrape resolution. A missing result means the
capture could not confirm that all Stores drained before the next write
profile or the end of the run.

The runner checks operator access and verifies that client and anonymous
requests cannot scrape the endpoints. Prometheus then scrapes all Stores and
any running Gateways over mTLS every second. It preserves the raw sample matrix in
`prometheus-samples.json.gz` and writes aligned counter deltas and gauge
summaries to `windows.json`. The collector checks scrape health, histogram
counts, and commit path accounting. For Direct it uses SDK observation events
and does not require Gateway metrics. `workloads.log`
contains per-operation outcomes, throughput and exact SDK latency quantiles.
`resources.ndjson` contains separate Docker resource samples.

To verify and rebuild the summaries from an existing capture, run
`python3 benchmarks/analyze.py summarize /tmp/hitch-workloads`.
An unhealthy scrape or failed accounting check fails the run and lists the
affected windows in `invalid-windows.json`. Use `summarize --allow-partial`
to inspect the validated windows separately before rerunning the affected
profiles.

### Basic CRUD benchmark suite (`HITCH_WORKLOAD_SUITE=crud`)

To measure foundational Create, Read, Update, and Delete throughput, latency
(`p50`, `p95`, `p99`, `mean` ms), outcome rates, and internal Store stages
across both shards in Keyspace `"default"`, run either `benchmarks/run.sh` with
`HITCH_WORKLOAD_SUITE=crud` or the convenience wrapper `benchmarks/run-crud.sh`:

```sh
# Run all 30 CRUD profiles on the Gateway path (default: 5s windows, 2 repeats, 3s quiet):
HITCH_WORKLOAD_SUITE=crud ./benchmarks/run.sh /tmp/hitch-crud-gateway

# Or run via benchmarks/run-crud.sh (supports gateway, direct, or both):
HITCH_WORKLOAD_PATH=both HITCH_WORKLOAD_DURATION=5s HITCH_WORKLOAD_REPEATS=2 \
  ./benchmarks/run-crud.sh /tmp/hitch-crud-both

# Run a focused subset or paced offer rate:
HITCH_WORKLOAD_SUITE=crud HITCH_WORKLOAD_PROFILES=create-8,read-hit-8,update-8,delete-8 \
  HITCH_WORKLOAD_OFFER_RATE=200 HITCH_WORKLOAD_DURATION=6s \
  ./benchmarks/run.sh /tmp/hitch-crud-paced
```

Key environment variables:
- `HITCH_WORKLOAD_SUITE`: `baseline` (default), `capacity`, `crud` (30 core single-operation profiles), `crud-mixed` (5 concurrent `Read + 1PC/2PC Write` profiles), or `crud-openloop` (12 open-loop arrival-rate sweep & recovery profiles).
- `HITCH_WORKLOAD_PATH`: `gateway` (2 Gateways + 3 Stores + Prometheus) or `direct` (Coordinator `sdk.Client` + 3 Stores + Prometheus); `benchmarks/run-crud.sh` also accepts `both` to execute each path in its own fresh Compose fixture and emit a cross-path comparison.
- `HITCH_WORKLOAD_DURATION`: per-window offer duration (defaults to `5s` in `run-crud.sh`, `6s` in `run.sh`).
- `HITCH_WORKLOAD_REPEATS`: repetitions per profile (`1`–`10`, default `2`).
- `HITCH_WORKLOAD_PAUSE`: quiet interval around measured windows (`>= 3s`, default `3s`).
- `HITCH_WORKLOAD_OFFER_RATE`: optional positive integer ops/s cap; `0` (default) uses closed-loop workers (or each profile's configured `offerRate` in `crud-openloop`).
- `HITCH_WORKLOAD_SWEEP_RATES`: optional 4-entry `subknee,nearknee,overload,recovery` integer rate override for `HITCH_WORKLOAD_SUITE=crud-openloop`.
- `HITCH_WORKLOAD_PROFILES`: optional comma-separated profile subset across any registered suite.
- `HITCH_WORKLOAD_BALANCE_LEADERS`: defaults to `true` when `HITCH_WORKLOAD_SUITE` is `crud`, `crud-mixed`, or `crud-openloop`, invoking `POST /operator/topology/balance-leaders` so Catalog and Data Shard leaders converge to joint `1 / 1 / 1` placement before Prometheus starts scraping (`leader-layout.json` records `before`, `after`, and `joint_leaders_balanced`).
- `HITCH_BENCHMARK_NETWORK_RTT` & `HITCH_BENCHMARK_WAL_SYNC_DELAY`: optional simulated Store-to-Store network RTT (e.g. `2ms`) and durable WAL sync floor (e.g. `1ms`) forwarded only by `deploy/compose/benchmark.yaml` (`0` overhead when unset).
- Service runtime tuning (`docs/configuration.md`): Stores enable shared Raft journaling (`HITCH_STORE_SHARED_STORE_JOURNAL`), windowed Catalog timestamp allocation (`HITCH_STORE_CATALOG_TIMESTAMP_WINDOW=8192`, `0` to disable), linearizable pre-proposal precondition/absent-delete filtering (`HITCH_STORE_CHECK_BEFORE_PROPOSE=true`), foreground-paced transaction history reclamation (`HITCH_STORE_RECLAIM_TRANSACTIONS=true`), read-triggered terminal intent resolution (`HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ=true`), and batched terminal resolution (`HITCH_STORE_BATCH_TERMINAL_RESOLUTION=true`) by default; Gateway and Direct SDK enable concurrent 2PC shard prewrites (`HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT=8`) and cached primary finish routing (`HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE=true`) by default, with explicit `false` / `0` / `1` overrides retained for tests.

#### CRUD profiles (30 total)

| Category | Profiles | Description |
| --- | --- | --- |
| Create | `create-1`, `create-8`, `create-32` | Unconditional `Put` (`1 KiB`) to brand-new unique keys across 2 shards (`1`/`8`/`32` workers, `1PC`) |
| Create | `create-if-absent-8` | Conditional `Check{EXISTENCE_ABSENT}` + `Put` (`1 KiB`) on unique new keys (`8` workers, `1PC`) |
| Create | `create-if-absent-hot-8` | Contended `Check{EXISTENCE_ABSENT}` + `Put` (`1 KiB`) across 16-key epoch pools (`8` workers, `1PC`), separating `Applied` (`ACK`), `ApplyResponse.ConditionFailed`, and MVCC `TransactionConflict` |
| Create | `create-2pc-8` | Atomic cross-shard 2-key new `Put` (`1 KiB` per key, `8` workers, `2PC`) |
| Read | `read-hit-1`, `read-hit-8`, `read-hit-32` | Single-key `Get` hit on existing `1 KiB` records across 2 shards (`1`/`8`/`32` workers) |
| Read | `read-miss-8` | Single-key `Get` miss on non-existent keys across 2 shards (`8` workers) |
| Read | `read-view-8` | Consistency-pinned single-shard `Get` (`1 KiB`) supplying a certified `read_view` obtained from an initial `Get` on that shard (`8` workers) |
| Read | `read-batch-8`, `read-batch-32` | Same-shard `BatchGet` of `8` or `32` existing `1 KiB` keys (`8` workers) |
| Read | `read-scan-32` | Single-page ordered range `Scan` (`limit=32`, `1 KiB` records, `8` workers) |
| Update | `update-1`, `update-8`, `update-32` | Uniform unconditional overwrite `Put` (`1 KiB`) on existing keys across 2 shards (`1`/`8`/`32` workers, `1PC`) |
| Update | `update-hot-8` | Skewed unconditional overwrite `Put` (`1 KiB`, 90% of draws targeting 16 hot keys, `8` workers, `1PC`) |
| Update | `update-cas-uniform-8`, `update-cas-hot-8` | Read-modify-write CAS (`Get` current `revision` + `Check{Revision}` + `Put`, `1 KiB`) across uniform keys vs 16 hot keys (`8` workers, `1PC`) |
| Update | `update-payload-128b-8`, `update-payload-64k-8` | Payload-size comparison (`128 B` and `64 KiB` uniform unconditional overwrite `Put`, `8` workers, `1PC`; compare against `1 KiB` `update-8`) |
| Update | `update-2pc-8` | Atomic cross-shard 2-key overwrite `Put` (`1 KiB` per key, disjoint worker lanes, `8` workers, `2PC`) |
| Delete | `delete-1`, `delete-8`, `delete-32` | Unconditional `Delete` of real pre-seeded `1 KiB` records (seeded before every measured window with quiet boundaries, `1`/`8`/`32` workers, `1PC`) |
| Delete | `delete-absent-8` | Idempotent unconditional `Delete` of non-existent keys (`8` workers, `1PC`) |
| Delete | `delete-if-present-8`, `delete-if-present-hot-8` | Conditional `Check{EXISTENCE_PRESENT}` + `Delete` on unique pre-seeded `1 KiB` keys vs contested 16-key epoch pools (`8` workers, `1PC`) |
| Delete | `delete-2pc-8` | Atomic cross-shard 2-key `Delete` of real pre-seeded `1 KiB` records (`8` workers, `2PC`) |

#### Extended operational suites (`crud-mixed`, `crud-openloop`, & simulated latency)

To preserve 100% apples-to-apples comparisons across core `HITCH_WORKLOAD_SUITE=crud` runs while measuring mixed read/write contention, open-loop saturation, and non-zero network/storage latency, run the extended suites:

```sh
# Concurrent mixed Read + 1PC/2PC Write profiles (both Gateway and Direct):
HITCH_WORKLOAD_SUITE=crud-mixed HITCH_WORKLOAD_PATH=both \
  ./benchmarks/run-crud.sh /tmp/hitch-crud-mixed

# Open-loop arrival-rate sweep (sub-knee -> near-knee -> 2x+ overload -> recovery):
HITCH_WORKLOAD_SUITE=crud-openloop HITCH_WORKLOAD_REPEATS=1 \
  ./benchmarks/run-crud.sh /tmp/hitch-crud-openloop

# Non-zero multi-zone RTT + disk WAL sync floor simulation:
HITCH_WORKLOAD_SUITE=crud-mixed HITCH_BENCHMARK_NETWORK_RTT=2ms \
  HITCH_BENCHMARK_WAL_SYNC_DELAY=1ms ./benchmarks/run-crud.sh /tmp/hitch-crud-latency
```

| Suite | Profiles | Description |
| --- | --- | --- |
| `crud-mixed` | `mixed-80r-20w-1pc-8`, `mixed-50r-50w-1pc-8` | Concurrent `Get` + ordered `Scan` (`limit=16`) + `1PC` `Put` (`80/20` and `50/50`, `8` workers) |
| `crud-mixed` | `mixed-80r-20w-2pc-8`, `mixed-50r-50w-2pc-8` | Concurrent `Get` + ordered `Scan` (`limit=16`) + cross-shard `2PC` `Put` (`80/20` and `50/50`, `8` workers) |
| `crud-mixed` | `mixed-read-2pc-hot-8` | Skewed (`90%` hot) concurrent `Get` (`50%`) + `Scan` (`20%`) + `2PC` `Put` (`30%`) across 16 hot records, exercising active `2PC` intent-wait and inline terminal intent drain |
| `crud-openloop` | `openloop-1pc-{subknee,nearknee,overload-2x,recovery}` | Open-loop `1PC` `Put` sweep at `300`, `950`, `2400`, and `300` ops/s (`64` workers) |
| `crud-openloop` | `openloop-2pc-{subknee,nearknee,overload-2x,recovery}` | Open-loop cross-shard `2PC` `Put` sweep at `120`, `380`, `1100`, and `120` ops/s (`64` workers) |
| `crud-openloop` | `openloop-mixed-2pc-{subknee,nearknee,overload-2x,recovery}` | Open-loop `80/20` `Read + 2PC Write` sweep at `500`, `1500`, `3600`, and `500` ops/s (`64` workers) |

#### CRUD output artifacts

Alongside `workloads.log`, `windows.json`, `prometheus-samples.json.gz`, and
`leader-layout.json`, `benchmarks/analyze.py` automatically generates:
- `crud-summary.json`: machine-readable summary containing cluster config, before/after Raft leader placement, per-window election deltas, per-profile aggregated metrics, and individual window entries:
  - `counts`: `offered`, `attempted`, `ack` (committed write / succeeded read), `normal_completed` (`ack + condition_failed`), `condition_failed` (`ApplyResponse.ConditionFailed`), `conflict` (`ERROR_REASON_TRANSACTION_CONFLICT`), `busy` (`ResourceExhausted` / `Unavailable`), `timeout` (`DeadlineExceeded`), `unknown` (`ERROR_REASON_UNKNOWN_COMMIT`), `other_error`.
  - `throughput`: `ack_ops_s`, `completed_ops_s`, `attempted_ops_s`, `offered_ops_s`, `records_s`, `logical_mib_s`.
  - `rates_pct`: `ack_rate_pct` (`ack / attempted`), `normal_rpc_rate_pct` (`(ack + condition_failed) / attempted`), and per-outcome percentages.
  - `ack_latency_ms` & `all_latency_ms`: `p50`, `p95`, `p99`, and `mean` (ms).
  - `prometheus_stages`: `catalog_tso_commit`, `data_raft_commit`, `tso_allocate`, `read_fence`, `read_barrier`, `read_fallbacks`, `store_wal_data_sync` (`journal_mean_ms`, `state_mean_ms`, `total_mean_ms`, plus per-Store `per_store.<instance>.syncs_per_sec` across `store-1..store-6`), `unresolved_intents`, `raft_elections_delta`, and `raft_leader_losses_delta`.
- `crud-summary.md`: Markdown tables summarizing throughput, outcome rates, latency (`p50`/`p95`/`p99`/`mean`), and Prometheus stage timings per profile.
- Rebuild or compare existing captures offline with:
  ```sh
  python3 benchmarks/analyze.py crud-report /tmp/hitch-crud-gateway
  python3 benchmarks/analyze.py crud-compare \
    --gateway /tmp/hitch-crud-gateway \
    --direct /tmp/hitch-crud-direct \
    --output-json /tmp/hitch-crud-comparison.json \
    --output-md /tmp/hitch-crud-comparison.md
  ```

### Scale-out, sustained soak, and recovery RTO qualification (`benchmarks/run-tier3.sh`)

`benchmarks/run-tier3.sh` orchestrates the standardized `#57` qualification
campaigns on top of `benchmarks/run.sh`, `benchmarks/analyze.py`,
`benchmarks/tier3_driver.py`, and `benchmarks/tier3_rto.py` without changing
default 3-Store `run.sh` or `run-crud.sh` behavior (`HITCH_BENCHMARK_STORES`
defaults to `3` and `HITCH_STORE_TRAFFIC_SPLIT_MODE` defaults to `off`):

```sh
set -eu
out=$(mktemp -d)
cut="$out/preseed"

# Save the same 2,560 one-KiB documents for every scale-out and catch-up arm.
# The lower shard contains 80% of the seed across four separable prefixes.
bash benchmarks/run-tier3.sh preseed "$cut"

for lat in 0ms 2ms_1ms; do
  for path in direct gateway; do
    for arm in recommend-3s split-only-3s split-move-4s split-move-6s; do
      bash benchmarks/run-tier3.sh scaleout-arm "$cut" \
        "$out/scaleout/${lat}_${path}_${arm}" "$lat" "$path" "$arm"
    done
    bash benchmarks/run-tier3.sh soak "$out/soak/${lat}_${path}" "$lat" "$path"
    for mode in log-tail snapshot; do
      bash benchmarks/run-tier3.sh catchup-rto "$cut" \
        "$out/rto/catchup_${mode}_${lat}_${path}" "$mode" "$lat" "$path"
    done
  done
  bash benchmarks/run-tier3.sh backup-restore-rto "$out/rto/backup_restore_${lat}" "$lat"
done

python3 benchmarks/tier3_rto.py summarize-soak --work-dir "$out/soak" --dest-dir "$out/soak-report"
python3 benchmarks/tier3_rto.py summarize-rto --work-dir "$out/rto" --dest-dir "$out/rto-report"
bash benchmarks/run-tier3.sh cleanup-preseed "$cut"
```

Use a fresh directory for each arm. Retain the named backup volume for
retries and run `cleanup-preseed` once it is no longer needed. These
single-host Compose runs cannot establish physical failure-domain
independence. See the [Tier 3 criteria](../docs/release-qualification.md#tier-3-independent-domain-production-capacity-and-execute).

- `HITCH_BENCHMARK_STORES` starts 3, 4 or 6 Stores. The driver registers additional Stores, records target endpoints and measures joint Catalog and Data Shard leader placement. Extra Stores need voters before they can lead.
- The scale-out arms use `scaleout-live-transition` (16 workers at 400 offers/s), followed by `scaleout-write-1pc`, `scaleout-read-scan` and `scaleout-mixed-80r-20w` (64 workers each by default). The mixed and transition profiles use 65% Get, 15% Scan, 15% 1PC and 5% 2PC. The read profile uses 75% Get and 25% Scan. Inspect each arm's `scaleout-transition-summary.json` alongside `crud-summary.json`.
- The soak arm records `soak-attribution.ndjson` and `soak-attribution-summary.json`. Inspect `soak-summary.md` and its JSON counterpart for GC, compaction and remaining data. Bytes unlinked measure physical file retirement and can include live bytes rewritten into the replacement generation.
- Each RTO arm writes `catchup-rto.json` or `backup-restore-rto.json`. Use `rto-summary.md` and `rto-summary.json` for the observed subset of arms. The catch-up report checks both workload windows against the run-wide ordered Scan, retaining the original unknown outcomes.

**Catch-up timing.** Time starts immediately before restarting Store 3.
Metrics readiness, catch-up and leader balance are observed separately.
A catch-up poll requires zero local apply lag and no leaderless groups.
The operator plan must include the target in the eligible Stores for
every group it hosted before the outage. Under traffic, the eligibility
check for a follower uses the leader's baseline commit. These observations
can occur at different instants within a poll and do not certify an atomic
cut. The first matching observation bounds the time to reach the condition.
The finite sidecar fails the arm on timeout (120 s), incomplete evidence
or a mismatch between the requested mode and successful data snapshot
installs since restart. A snapshot size reports only the last transfer.
`log-tail` requires zero data snapshot installs, while `snapshot` requires
at least one.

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

## Verification

- `Hitch.Documentation.Evidence.acknowledgedLeAttemptedLeOffered` bounds acknowledged operations by attempts and attempts by offers.
- `Hitch.Documentation.Evidence.followUpPreservesTimedOutcomes` preserves the timed outcome stream when follow-up receipts are collected.
- `Hitch.Documentation.Evidence.matchedRevisionComparisonUsesObservedCommonConditions` requires a shared fixture, data cut, clock domain and observed stable leader layout for matched revision comparisons.
- `Hitch.Documentation.Evidence.missingInitialLeaderObservationCannotEstablishStability` requires an observed starting layout.
- `Hitch.Documentation.Evidence.electionInvalidatesStableLayout` rules out comparison windows with an observed election.

Use the workload logs, Prometheus captures, outcome accounting and actual
leader placements to establish the conditions and metrics of a run. The
runtime campaigns provide the timing, storage and host-failure evidence.
