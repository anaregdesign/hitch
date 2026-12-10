# Hitch release qualification

## Qualification tiers

Every tier preserves the same safety contract: **zero lost acknowledged
writes and zero partial 2PC commits**. Record `offered` and `attempted`
separately. Count each completed attempt as `ACK`, `busy`, `conflict`,
`timeout`, `unknown`, or an explicitly reported unexpected error. Unsent
offers are not attempts; a timed-out write with no definitive outcome is
`unknown`, not an abort. Keep the original classification even after
reconciling ambiguity against exact receipts and settled durable state.
Release evidence must match the Git revisions, public Go checksums and OCI
digests in [#65](https://github.com/anaregdesign/hitch/issues/65).

### Tier 1: `main` integration and causal performance

Run normal and `-race` Go suites across the workspace modules and pinned
Tarp, plus three-voter mTLS fault and restore tests. For a performance
candidate, use bounded, guarded `TransferLeader` retries to place Catalog and
data leaders on caught-up voters, and verify placement and terms around
order-balanced `ABAB` comparisons. Show a reproducible reduction in the
targeted stage or physical cost (for example, StoreWAL syncs, Raft proposals
or coordination RPCs). Before making a candidate the default, establish
end-to-end latency and tail benefit without regressions in outcomes or
non-target controls. A fixed 2PC-to-1PC throughput ratio is not a gate.
See [#72](https://github.com/anaregdesign/hitch/issues/72),
[#73](https://github.com/anaregdesign/hitch/issues/73),
[#74](https://github.com/anaregdesign/hitch/issues/74), and
[#76](https://github.com/anaregdesign/hitch/issues/76).

For a shipping-default decision, use a Linux block filesystem, not RAM or
a host bind mount. Exclude warmup and collect at least 24 writes in each
write window and 24 samples per read operation in each read window. Include
same-primary concurrent 2PC followed by exact multi-intent reads, steady
mixed read/write overlap on the same Store, and pure 1PC and read controls.
For batching candidates, confirm both resolution and recovery-completion
batch applies; a run with no batches does not qualify the mechanism.
Sample storage footprint outside the timed windows. Compare the actual
parsed Store and SDK defaults against explicit All-OFF overrides in the
same binary. Verify all-voter stopped cuts and a majority restore for each
accepted window. Rerun the Tier 2 gates and the full regressions on the
resulting shipping configuration, and check storage and mixed-version
compatibility separately from equal-version performance.

### Tier 2: distributed-KVS safety and v0.5.0 release

After Tier 1, run these five gates on the exact `main` revision in a
disposable, real multi-voter mTLS fixture:

1. Check concurrent single-key Linearizability and cross-shard 2PC Snapshot
   Isolation using timed histories during leader kill/isolation, `Split`
   and `MoveReplica`. Require no dirty or fractured reads, valid ordered
   scans and no snapshot regression. Reconcile induced `unknown` outcomes
   against exact receipts after convergence.
2. Isolate a client-reachable former leader from the Raft majority, delay a
   follower, and stall a leader's StoreWAL I/O for 200–500 ms. Verify bounded
   step-down or failover, bounded RPC completion or explicit errors, no
   split-brain, and no indefinite hang.
3. Offer 2–4× saturation with hot-key 1PC, cross-shard 2PC and Scan. Check
   pressure responses, attempted 2PC progress, bounded tails and ambiguity,
   then measure throughput and p95 recovery at the original offered load.
4. Run multiple MVCC reclamation and compaction cycles over a fixed live
   keyset with overwrites, deletes, 2PC, expired intents and post-split
   history. Verify sustained bounds on retained bytes, safe retirement below
   the certified `phaseFloor`, and recovery after a stalled or abandoned
   `Read View`. A `Read View` is an opaque validation token, not a lease
   holding an MVCC snapshot open.
5. Gracefully restart three Stores and two Gateways one at a time at the
   same version under continuous Direct and Gateway reads, 1PC and 2PC.
   Measure tail latency and successful progress throughout; verify all
   acknowledged writes and complete pairs after convergence.

Run the local gates from a checkout of the source under qualification:

```sh
bash deploy/compose/qualify-tier2.sh ./tier2-evidence
```

The output directory must not exist. The runner needs Go and Python 3. It
builds the current Store, Gateway and SDK, creates a disposable mTLS trust
root and uses ephemeral loopback listeners. Pass `-race` before the output
directory to instrument the Go test driver; the Store and Gateway binaries
still use normal builds. Use normal-run results for timing. Gate 2 builds a separate
Store binary with a fault at the actual Raft journal data sync, without a
production fault switch. Gate 4 uses the normal maintenance interval with
transaction retirement explicitly enabled. It establishes a small frozen
split seed before the two measured churn cycles. Selected MVCC Tarp `DATA`
bytes include that seed and exact transaction replay records. The byte
budget is for this finite fixture, not a bound on all Store disk usage or
transaction history over an unbounded run. Keep the per-gate `summary.json`
files, run log and exact source revision or patch. The workload budgets
apply to this fixture only; no local result claims independent-host HA.

`BatchGet` and a Scan page are single-shard reads. The history fixture
checks cross-shard 2PC with a committed-pair ledger, observations bracketed
by reads on one participant, and a real two-shard revision guard. It does
not assume a public cross-shard snapshot token or order opaque Read Views.

After these gates pass and publication is approved, stage matching v0.5.0
artifacts and qualify the exact artifacts below before announcing a GitHub
Release. State that automatic split and voter relocation default to `off`,
require explicit operator opt-in, and are not yet Tier 3 qualified.
See [#51](https://github.com/anaregdesign/hitch/issues/51),
[#65](https://github.com/anaregdesign/hitch/issues/65), and
[#88](https://github.com/anaregdesign/hitch/issues/88).

### Tier 3: independent-domain production capacity and `execute`

Do not require this campaign for the v0.5.0 tag or release announcement.
Require four approved independent host and durable-storage failure domains
before claiming one-host HA during the temporary four-voter `MoveReplica`
transition. Run each representative mix for at least one hour, observe real
host loss and verified restore with RTO, and compare `recommend`, `split-only`
and `split-plus-move` at matched cuts, placements and offered load. Report
residual state and the measured production envelope. Do not claim that
envelope or production `execute` support from single-host evidence. On the
standardized single-host Compose harness (`benchmarks/run-tier3.sh`),
[#57](https://github.com/anaregdesign/hitch/issues/57) qualified the 16-arm
matched `recommend` / `split-only` (`3` Stores) / `split-plus-move` (`3 -> 4`
and `3 -> 4 -> 6` Stores) scale-out matrix, multi-cycle MVCC/terminal GC and
`16 MiB` `Tarp` compaction soak, and live-load `log-tail` / `snapshot` catch-up
plus quiesced multi-shard backup/verify/restore RTO ([`docs/capacity-regression.md`](capacity-regression.md#standardized-harness-qualification-57)),
while keeping `HITCH_STORE_TRAFFIC_SPLIT_MODE="off"` as the shipping default.
Reuse an approved four-domain multi-host fixture for physical hardware
qualification under [#66](https://github.com/anaregdesign/hitch/issues/66),
with separate verdicts.

## Published-artifact gate

Before announcing qualification for a published service release, run
[Qualify published artifacts](../.github/workflows/qualify-published-artifacts.yml)
on the reviewed harness revision with its `release` input set to the service
tag (not the SDK version). For example, once the workflow and release record
are on `main`:

```sh
gh workflow run qualify-published-artifacts.yml --ref main -f release=v0.5.0
```

The workflow can also be called from another workflow in this repository
with `release: v0.5.0` (or `release: v0.4.0` / `release: v0.3.0`). It runs only when dispatched or called; it cannot
publish images, change tags, or create a release. Use the same input and
harness revision to reproduce a result. Require a green **entire run** with
the recorded commit and digests before marking the release qualified. A
failed step identifies the gate that failed; an artifact that no longer
resolves or matches is a failure, not a reason to build or pull a substitute.

The checked-in [v0.3.0](../.github/qualification/releases/v0.3.0.json) and
[v0.4.0](../.github/qualification/releases/v0.4.0.json) records pin the
service and module tag revisions, SDK and PB archive and `go.mod` checksums,
and the Store and Gateway OCI indexes and Linux `amd64` and `arm64` manifests.
The verifier hashes the raw index, manifest and config bytes from public GHCR
and checks each platform's service revision. It builds the shared client probe
with `GOWORK=off` and fresh public Go module and build caches, with no
source-module replacement.

The isolated Linux `amd64` job exercises Compose writes and restart/readback
over both ingress paths, the Store-only and two-Gateway Kind profiles, and
quiesced migration from the pinned source release (`v0.4.0 -> v0.5.0` for
`v0.5.0`, `v0.3.0 -> v0.4.0` for `v0.4.0`, and `v0.2.0 -> v0.3.0` for
`v0.3.0`). The migration uses the source release's Store backup tool on copies
of stopped source volumes and checks the original files remain unchanged. For
`v0.5.0`, it also verifies that `v0.5.0` rejects the untranslated format-1 cut,
translates the format-1 cut into a format-2 cut offline with the `v0.5.0` Store
image's `hitch-migrate-backup`, and verifies that the format-1 source cut
remains untouched. The new Store verifier must match all live ranges before the
guarded write and reopening ingress. The published SDK and Gateway then read
the migrated values after Stores restart without the cut mounted. The runner
needs Docker Compose with `!reset` and `!override` support, free fixture ports,
and at least 8 GiB of free space on the runner and Docker filesystems. This is
a fixture requirement, not a production PVC or availability target.

Once the matching artifacts are staged, but **before** the GitHub Release
announcement, add a reviewed record named for the exact service tag with
its tag revision, actual Store/Gateway index and platform
digests, and actual SDK/PB versions, revisions and checksums. Set
`"migration": {"tag": "v0.4.0"}` for `v0.5.0` (which selects the existing
`v0.4.0` record's service revision and image pins; `v0.4.0` used
`"migration": {"tag": "v0.3.0"}`). Inline overrides, older source versions and
self-migrations are rejected. Require fresh public cache verification of the
SDK and PB archives and `go.mod` files, and exact revision and digest matches
for both Linux platforms. The workflow binds the fixture to those verified
pins. Do not edit historical release records or add a placeholder target
record.

Each source uses the Compose layout and PKI generator archived from its exact
revision. The legacy v0.2.0 Store accepts the Gateway identity for coordinator
RPCs; v0.3.0 uses the separate coordinator identity. The old Store tool produces
a format-1 cut in both cases. Restore into new directories with a new
incarnation; neither volume reuse nor a mixed-version rolling upgrade is
qualified. A source-built destination can test compatibility but does not pass
the published gate. These jobs do not qualify physical-host HA or production
capacity.

To check the registry and Go pins without touching Docker, use installed Go,
Git, `jq`, `curl` and OpenSSL and provide a new private scratch directory.
Use a Go toolchain that satisfies the selected SDK's `go.mod`:

```sh
bash .github/qualification/test-release-record.sh
bash .github/qualification/verify-published.sh \
  .github/qualification/releases/v0.3.0.json /path/to/new-private-scratch
```

The [hosted v0.3.0 run](https://github.com/anaregdesign/hitch/actions/runs/47146359920)
passed the full gate on Linux `amd64` at harness wrapper revision
`19408f8974038c622130be7184a9f4ca45832793`. See the
[job log](https://github.com/anaregdesign/hitch/actions/runs/47146359920/job/144395340040)
for the exact pins and results, including the three live migration digests.
This is evidence for that revision and release pair, not a rerun of later
harness changes. The earlier [verification-only run](https://github.com/anaregdesign/hitch/actions/runs/47066511461)
at `81cf4d1ea8143a5d5b2cb99c3cc337981be32b20` remains separate evidence.

## Hitch v0.4.0 qualification

### Release surface and shipping defaults

- Service release **`v0.4.0`** (`ghcr.io/anaregdesign/hitch-store:v0.4.0` and `ghcr.io/anaregdesign/hitch-gateway:v0.4.0`, `linux/amd64` + `linux/arm64`) pairs with Go SDK **`github.com/anaregdesign/hitch/sdk@v0.3.0`** and Protobuf contract **`github.com/anaregdesign/hitch/pb@v0.5.0`** (`cecf4f04c7681910e2c18e652d707ca3c7ab82d7`), built on `Tarp v0.18.0` and `go.etcd.io/raft/v3 v3.7.0`.
- Qualified `v0.4.0` runtime defaults ([`docs/configuration.md`](configuration.md)):
  - `HITCH_STORE_SHARED_STORE_JOURNAL`: auto-`true` on new Stores (multi-group `raft-wal` group-commit; preserves legacy layout on existing directories).
  - `HITCH_STORE_CATALOG_TIMESTAMP_WINDOW=8192`: durable contiguous `Catalog` timestamp windows with proactive background refill (`<= 25%` remaining) and singleflight quorum leader confirmation, paired with Shard-Leader batch-ordered `1PC` timestamping.
  - `HITCH_STORE_CHECK_BEFORE_PROPOSE=true`: linearizable quorum `ReadIndex` pre-proposal check for `1PC` `Apply` preconditions and absent unconditional deletes (`0` TSO/Raft/WAL writes on violated checks or absent deletes).
  - `HITCH_STORE_RECLAIM_TRANSACTIONS=true`: foreground-paced terminal transaction metadata retirement below the Catalog-certified `phaseFloor` alongside MVCC version history pruning (`4` pages/tick with `5 ms` pacing under active foreground load) and `512 KiB` paced snapshot/seed streaming.
  - `HITCH_STORE_RESOLVE_TERMINAL_INTENTS_ON_READ=true` and `HITCH_STORE_BATCH_TERMINAL_RESOLUTION=true`: inline read-triggered secondary resolution and batched recovery RPCs.
  - `HITCH_GATEWAY_PARALLEL_SECONDARY_PREWRITE_LIMIT=8` and `HITCH_GATEWAY_CACHED_PRIMARY_FINISH_ROUTE=true`: 2-RTT concurrent Primary + Secondary `2PC` prewrites, cached primary finish routing, and zero-re-marshal binary-Protobuf `Gateway` `GetRaw`/`BatchGetRaw`/`ScanRaw` forwarding.
  - Joint `1 / 1 / 1` `Catalog + Data Shard` min-cost max-flow leadership balancer (`GET/POST /operator/topology/balance-leaders`).
  - **`HITCH_STORE_TRAFFIC_SPLIT_MODE="off"`** (default `off`): traffic sampling (`recommend`) and candidate automatic splitting/relocation (`execute`) remain disabled by default, require explicit operator opt-in, and are not Tier 3 qualified in `v0.4.0`.

### Tier 2 safety and resilience gates (`5/5` plain and `-race`)

On `main` (`a8de3eb3c27487659429d444ba9420cfdf0560c5`, [#78](https://github.com/anaregdesign/hitch/issues/78) / [#85](https://github.com/anaregdesign/hitch/pull/85)), `deploy/compose/qualify-tier2.sh` passed all five Tier 2 gates in both normal (`410.61s`) and `-race` (`422.12s`) modes with **zero lost acknowledged writes and zero partial `2PC` commits**:

1. **`History`:** Concurrent single-key `Linearizability` and cross-shard `2PC` `Snapshot Isolation` across leader kill/isolation, online `SplitShard`, and `MoveReplica`, with exact receipt reconciliation for induced `unknown` outcomes and valid ordered `Scan` continuations.
2. **`GrayFailure`:** Client-reachable minority former leader isolation, delayed follower replication, and `200–500 ms` `StoreJournal` data-sync stalls verified bounded step-down/failover, bounded RPC errors, and zero split-brain.
3. **`Overload`:** `2–4×` hot-key `1PC`, cross-shard `2PC`, and `Scan` saturation verified bounded `busy` backpressure, continued `2PC` progress without livelock, and throughput/`p95` recovery when offered load returned to baseline.
4. **`Retention`:** Multi-cycle MVCC version and terminal metadata reclamation (`HITCH_STORE_RECLAIM_TRANSACTIONS=true`) over overwrites, deletes, `2PC`, expired intents, and post-split frozen seed state verified bounded retained bytes, safe retirement below certified `phaseFloor`, and immunity to stalled/abandoned `ReadView` tokens.
5. **`RollingRestart`:** Sequential graceful rolling restart of all three `Store`s (with `BeginShutdown` leader evacuation) and two `Gateway`s under continuous `Direct` and `Gateway` reads, `1PC`, and `2PC` verified continuous availability and complete post-convergence readback.

### Single-host Docker Compose CRUD and extended operational baselines (`174/174` windows)

Measured on `main` (`a8de3eb3c27487659429d444ba9420cfdf0560c5`) in an isolated **single-host Docker Compose topology** (3 `Store`s + 2 `Gateway`s + Prometheus, `joint_leaders_balanced = true` `1 / 1 / 1` `Catalog + Data Shard` leader placement, `0` spurious Raft elections across all `174` windows). These single-host Compose measurements quantify causal architectural gains across Phases 0–5 ([#79](https://github.com/anaregdesign/hitch/pull/79)–[#85](https://github.com/anaregdesign/hitch/pull/85)); they do **not** establish independent multi-host physical HA or a production SLO envelope ([#57](https://github.com/anaregdesign/hitch/issues/57), [#66](https://github.com/anaregdesign/hitch/issues/66), [#51](https://github.com/anaregdesign/hitch/issues/51)).

#### Core 30-profile CRUD suite (`120/120` valid windows, `0` `busy` / `timeout` / `unknown`)

| Profile | Path (`gateway` / `direct`) | Phase 0 ACK ops/s (`p50` ms) | `v0.4.0` (Phase 5) ACK ops/s (`p50` ms) | Speedup | WAL syncs/op (`P0 → P5`) | Catalog TSO commits/op (`P0 → P5`) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `create-1` | `gateway` / `direct` | `56.6` (`16.83`) / `54.6` (`17.38`) | `119.9` (`8.40`) / `149.3` (`6.94`) | `2.12x` / `2.73x` | `24.02 → 5.86 / 5.69` | `1.000 → 0.0000` |
| `create-32` | `gateway` / `direct` | `94.2` (`352.62`) / `80.8` (`331.86`) | `1,071.2` (`29.41`) / `1,000.7` (`30.23`) | `11.37x` / `12.38x` | `21.59 → 0.61` / `21.93 → 0.58` | `1.000 → 0.0001` |
| `update-32` | `gateway` / `direct` | `96.7` (`324.80`) / `84.2` (`371.85`) | `1,063.3` (`29.41`) / `1,084.9` (`28.08`) | `11.00x` / `12.88x` | `21.66 → 0.59` / `21.54 → 0.57` | `1.000 → 0.0001` |
| `delete-32` | `gateway` / `direct` | `82.2` (`365.62`) / `81.7` (`389.60`) | `1,176.9` (`25.82`) / `1,234.2` (`24.76`) | `14.32x` / `15.11x` | `21.79 → 0.81` / `21.70 → 0.71` | `1.004 → 0.0002` |
| `update-hot-8` | `gateway` / `direct` | `73.4` (`102.54`) / `82.7` (`90.53`) | `311.3` (`25.04`) / `311.7` (`25.47`) | `4.24x` / `3.77x` | `24.02 → 2.28 / 2.25` | `1.000 → 0.0003` |
| `create-if-absent-hot-8` (completed) | `gateway` / `direct` | `79.4` / `74.3` | `805.6` / `831.5` | `10.15x` / `11.19x` | `24.03 → 1.07 / 1.05` | `1.000 → 0.0001` |
| `delete-absent-8` | `gateway` / `direct` | `68.0` (`97.65`) / `75.9` (`99.80`) | `9,201.7` (`0.84`) / `13,457.2` (`0.58`) | `135.3x` / `177.3x` | `24.02 → 0.00` | `1.000 → 0.0000` |
| `create-2pc-8` | `gateway` / `direct` | `27.8` (`292.11`) / `31.7` (`251.39`) | `143.7` (`54.55`) / `143.4` (`54.72`) | `5.17x` / `4.52x` | `77.03 → 4.99` / `75.30 → 5.11` | `2.000 → 0.0000` |
| `update-2pc-8` | `gateway` / `direct` | `26.3` (`292.94`) / `27.2` (`283.31`) | `133.0` (`57.79`) / `137.8` (`56.13`) | `5.06x` / `5.07x` | `74.66 → 5.57` / `73.84 → 5.35` | `1.978 → 0.0007` |
| `delete-2pc-8` | `gateway` / `direct` | `27.2` (`296.50`) / `27.8` (`286.63`) | `136.2` (`57.21`) / `131.2` (`59.61`) | `5.01x` / `4.72x` | `75.82 → 4.91` / `63.00 → 4.79` | `2.000 → 0.0008` |
| `read-hit-32` | `gateway` / `direct` | `15,930.5` (`1.88`) / `25,243.0` (`1.16`) | `21,644.8` (`1.36`) / `32,088.8` (`0.91`) | `1.36x` / `1.27x` | `0.00 → 0.00` | `0.000 → 0.0000` |
| `read-scan-32` | `gateway` / `direct` | `3,010.1` (`2.52`) / `5,222.0` (`1.42`) | `6,940.7` (`1.09`) / `9,774.4` (`0.77`) | `2.31x` / `1.87x` | `0.00 → 0.00` | `0.000 → 0.0000` |

#### Extended operational suites (`54/54` valid windows, `0` `timeout` / `0` `unknown`)

- **`crud-mixed` (`20` windows, `100.00%` `ACK`):** `mixed-80r-20w-1pc-8` achieved `1,357.7` Gateway / `1,643.7` Direct ops/s (`p50` `1.37 / 1.11 ms`); `mixed-80r-20w-2pc-8` achieved `641.0` Gateway / `695.2` Direct ops/s (`p50` `5.06 / 4.24 ms`); `mixed-read-2pc-hot-8` achieved `193.7` Gateway / `221.9` Direct ops/s (`100.00%` `ACK`).
- **`crud-openloop` (`24` windows):** Clean `SkipBusy`/`SkipLate` admission pacing above the knee (`2x+` overload sustained `1,094.2 / 1,066.8` ops/s on `1PC`, `450.0 / 466.0` ops/s on `2PC`, and `1,271.4 / 1,415.0` ops/s on `mixed-2pc` with `0` livelock, `0` `timeout`, and `0` `unknown`), followed by immediate post-overload recovery (`100.00%` `ACK` on `1PC` and `2PC`, `99.84% / 99.96%` on `mixed-2pc`).
- **Simulated multi-zone RTT + disk WAL latency (`10` windows, `HITCH_BENCHMARK_NETWORK_RTT=2ms` + `HITCH_BENCHMARK_WAL_SYNC_DELAY=1ms`, `100.00%` `ACK`):** `mixed-80r-20w-1pc-8` achieved `984.0` Gateway / `1,005.6` Direct ops/s (`p50` `4.68 / 4.45 ms`); `mixed-80r-20w-2pc-8` achieved `474.8` Gateway / `491.8` Direct ops/s (`p50` `6.90 / 6.54 ms`).

### `v0.3.0 -> v0.4.0` migration procedure

Upgrading from published `v0.3.0` (`5453d2e524dcd0bd750ce8a8bffc799e6a42b8ec`) to `v0.4.0` requires a [quiesced format-1 cluster backup and isolated restore](operations.md#move-from-v030-to-v040) into fresh `v0.4.0` Store directories under a new `HITCH_CLUSTER_INCARNATION`. Mixed-version rolling upgrades and reusing `v0.3.0` data directories in place are not supported. On hosted Linux `amd64`, `.github/workflows/qualify-published-artifacts.yml` (`release=v0.4.0`, `.github/qualification/releases/v0.4.0.json` with `"migration": {"tag": "v0.3.0"}`) verifies digest-pinned Compose write/restart/readback, both Kind `v1.37.0` profiles (`store-only` and `gateway`), and isolated stopped-volume `v0.3.0 -> v0.4.0` migration (`TestPublishedClusterMigrationCompose`) before publishing the GitHub Release ([#65](https://github.com/anaregdesign/hitch/issues/65)).

## Hitch v0.1.0 qualification

### Release surface

- The Go SDK release is `github.com/anaregdesign/hitch/sdk@v0.1.0` and uses `github.com/anaregdesign/hitch/pb@v0.1.0`.
- Gateway and Store use Connect and mTLS. Ship the matching `v0.1.0` service images with those module versions. v0 releases can change the wire contract and persisted formats, including between patch releases.
- The [v0.1.0 release](https://github.com/anaregdesign/hitch/releases/tag/v0.1.0) records the source commit, tag-triggered workflow and image digests for `linux/amd64` and `linux/arm64`.
- Deploy using the [Kubernetes reference](../deploy/kubernetes/README.md) or use the same [environment-only configuration](configuration.md) on other hosts.

### Functional and fault tests

The one-Gateway Compose profile exercised `StoreKVService` on fixed ranges, maximum-size Apply, binary keys, namespace-qualified values, durability after a Store hosting a shard leader failed and restarted, and rejection of prior-incarnation and incomplete snapshots. The two-Gateway profile exercised SDK reads and failover, ordered pagination, empty values, batch ordering, stale views and Keyspace isolation. The Flashlight fixture separately covered one-time grant consumption, unique account reservation, recovery, and a guarded index lookup. The topology tests split a key range under reads, restarted a Store that missed replica bootstrap, and moved a voter and leadership to a fourth Store. The transaction tests resolved a prepared primary after its range split, exercised a concurrent reservation, and rolled back an abandoned cross-shard transaction.

The SDK fault suite ran on three Stores and two Gateways. Recovery time starts at fault injection and ends after three consecutive successful cross-shard writes and receipt readbacks. The repetitions below ran in one Compose fixture with independent keys.

| Fault | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: |
| Isolate the minority Store | 1.547 s | 4.525 s | 4.505 s |
| Rejoin the minority and catch up | 1.807 s | 5.161 s | 4.295 s |
| Stop a Store | 1.256 s | 1.510 s | 1.319 s |
| Stop a Gateway | 1.717 s | 0.747 s | 0.676 s |

All 38 acknowledged fault-period writes reconciled with their exact receipt and revision. The three unknown outcomes had absent receipts at reconciliation. Nine pre-fault acknowledgements also survived. The tests observed zero partially committed batches or lost acknowledgements. In 12 deterministic cases, 1PC and 2PC requests lost the reply before forwarding or after confirmed commit. The SDK dispatched each Apply once. Confirmed operations were found by receipt and the deliberately unforwarded operations had no receipt. Use the [SDK receipt pattern](../sdk/README.md) to handle a real unknown outcome.

The isolated kind smoke ran Kubernetes v1.37.0 with Linux arm64 images. Two Gateway Deployments served through one Service. One Gateway went offline while reads continued through the other ready endpoint. A Store Pod came back ready with its original PVC and all acknowledged data. The drill covered process and Pod faults on one node.

### Operations and restore

On the operations fixture, Store metrics recorded a pending secondary, a leader election and transaction recovery. One Store and one Gateway rotated their leaf and trust bundle without restart. The test discarded a successful reply and recovered the active generation by repeating the same request. The TLS tests verified credential changes on new handshakes and disabled session resumption.

Under foreground traffic the physical ordering worker reported deferral after 420 acknowledged point reads in 30.772 seconds. When idle it unlinked 1,200,632 bytes with zero sampled Raft apply lag. All 256 values remained visible in ascending key order. The focused test also checked repeated ordering and cancellation.

The three-Store, one-Gateway recovery drill began with an outstanding two-phase transaction and a shard split. The cluster backup cut had three shards. The last acknowledged source write was 10.520 seconds old at shutdown. The restored cluster served its first read 1.008 seconds after starting Compose and verified a conditional write and the Raft transport incarnation check after 1.178 seconds. The public scans matched the cut's ordered SHA-256 `aba5a698e7ee5d9539fea95c62277b9ef750705ef23a2722f2be7341db3e1865`. The same key bytes retained distinct values in two Keyspaces. Old revisions, read views and scan continuations were rejected. The restored Stores reopened without the artifact mount.

The drill rejected a backup without a quorum and a repeat capture into a completed destination. With separate copies it rejected a manifest declaring format 49 and a catalog image with a changed byte length. The completed source cut remained usable. The Raft storage check verifies that an unsupported format marker is preserved after startup rejects it. See the [operations guide](operations.md) and [Compose recovery drill](../deploy/compose/README.md#operations-and-recovery).

### Performance

Qualify on an Apple M3 Max with macOS 26.7.3, Docker Engine 29.9.3, Compose v5.7.1 and a Linux arm64 VM reporting 16 CPUs and 15.59 GiB of memory. No per-container CPU or memory limits were applied. The three Stores used independent local Docker volumes. Both Gateways ran and the SDK used its preferred healthy endpoint. The fixture contains 512 nine-byte keys, 256 in each of the two initial ranges. A worker issues one request at a time. A 1PC request writes one key and a 2PC request writes the paired keys in opposite ranges. Uniform tests select all 256 key positions uniformly. Skew tests select 90% of operations from 16 hot positions and the remainder from the full range.

Baseline mixes are 85/10/5 for read-heavy, 10/60/30 for write-heavy and 55/30/15 for mixed, in read/1PC/2PC order. They use eight workers and 256-byte values. The held-out write mix uses 30/25/45, 16 workers, uniform keys and 1 KiB values. The held-out read mix uses 70/15/15, four workers, skewed keys and 1 KiB values. Use a four-second submission window and drain outstanding requests before the next repetition. Run each mix three times with seeded requests.

#### Initial baseline

The table shows the median of the three repetition rates and percentiles. Latency is in milliseconds for successful operations. Each latency cell contains p50/p95/p99. `TSO` is the median of per-window means from remote `AllocateTimestamp` RPCs. It omits co-located timestamp allocations on the catalog leader.

| Scenario | Attempts/s | Successes/s read/1PC/2PC | Read | 1PC | 2PC | TSO mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Read-heavy uniform | 75.6 | 63.5 / 6.9 / 3.2 | 90 / 140 / 162 | 140 / 179 / 209 | 266 / 330 / 330 | 45.5 |
| Write-heavy uniform | 18.7 | 2.2 / 12.2 / 3.2 | 188 / 213 / 213 | 359 / 556 / 667 | 651 / 769 / 769 | 124.7 |
| Mixed uniform | 18.1 | 10.9 / 4.1 / 0.9 | 272 / 769 / 769 | 330 / 626 / 626 | 776 / 812 / 812 | 181.1 |
| Read-heavy skew | 59.1 | 51.9 / 3.4 / 0.2 | 93 / 226 / 289 | 139 / 158 / 158 | 245 / 301 / 301 | 57.3 |
| Write-heavy skew | 50.3 | 4.9 / 15.9 / 1.5 | 188 / 262 / 262 | 139 / 185 / 202 | 234 / 258 / 258 | 56.2 |
| Mixed skew | 26.5 | 12.9 / 5.4 / 0.2 | 219 / 751 / 806 | 173 / 481 / 503 | 232 / 234 / 234 | 108.1 |
| Held-out write mix | 28.9 | 9.3 / 6.1 / 8.8 | 216 / 640 / 2,287 | 283 / 495 / 531 | 557 / 757 / 779 | 127.5 |
| Held-out read mix | 40.9 | 28.3 / 3.4 / 1.0 | 73 / 149 / 187 | 78 / 98 / 104 | 148 / 160 / 160 | 29.1 |

The initial benchmark reported 3,602 successes, 815 transaction conflicts, 16 unavailable responses and 12 unknown commit outcomes. No conditions were supplied in this workload. One mixed-skew repetition had no successful 2PC, so its 2PC latency percentiles are absent. The largest sampled Store used 92.8 MiB and 27.4% of one CPU. The largest sampled Gateway used 41.3 MiB and 4.8% of one CPU. Two physical ordering runs unlinked 1.15 MB. The largest sampled apply lag was four entries. Window-to-window variability on Docker Desktop limits conclusions about production capacity.

#### Candidate targets

Evaluate bounded coalescing of concurrent timestamp allocations in one Raft proposal. The offer to batch applies only to overlapping arrivals. Every returned timestamp must be covered by a committed catalog entry. Keep the same transaction and read ordering, and rerun the fault suites. The target for this experiment is at least 15% higher successful throughput in two of the six baseline mixes, with no more than 20% regression in median 2PC p99 for either held-out mix. Compare outcome counts too. Treat small differences as inconclusive when the observed run ranges overlap.

The fault qualification targets zero lost acknowledgements and zero partial commits. Use six seconds from fault injection to sustained read/write service and ten seconds from restore start to a verified read/write in these local fixtures. The recorded fault and restore runs met those limits.

#### Timestamp batching experiment

The candidate shared a catalog Raft proposal among up to 64 concurrent requests with a 225 µs maximum collection window for the first arrival. It returned timestamps only after apply. The comparison below uses median successful throughput summed across operation classes within each repetition, 2PC p99, and mean successful allocation batch size. Both sides used the same Compose deployment and six baseline and two held-out scenarios.

| Scenario | Successes/s before → candidate | Change | 2PC p99 before → candidate | Mean batch size |
| --- | ---: | ---: | ---: | ---: |
| Read-heavy uniform | 75.4 → 108.9 | +44% | 330 → 195 ms | 2.8 |
| Write-heavy uniform | 17.0 → 31.7 | +86% | 769 → 756 ms | 2.9 |
| Mixed uniform | 15.7 → 49.2 | +213% | 812 → 241 ms | 2.8 |
| Read-heavy skew | 55.5 → 24.6 | −56% | 301 → 680 ms | 2.7 |
| Write-heavy skew | 21.8 → 23.9 | +10% | 258 → 233 ms | 2.9 |
| Mixed skew | 18.8 → 19.3 | +3% | 234 → 548 ms | 2.8 |
| Held-out write mix | 25.0 → 12.5 | −50% | 779 → 723 ms | 5.1 |
| Held-out read mix | 32.9 → 8.0 | −76% | 160 → 147 ms | 1.4 |

The candidate met the uniform throughput target and the selected 2PC tail thresholds, but two held-out read-mix repetitions had no successful 2PC and therefore contributed no latency sample. It returned 88 unknown commit outcomes, compared with 12 in the initial baseline. Store memory peaked at 168.3 MiB and 32.9% of one CPU in the candidate run. The held-out throughput and outcome regressions rule out shipping the candidate. The release keeps one scalar timestamp allocation per catalog proposal and adds local allocation metrics. Clock-model changes remain a separate evaluation with real-time read ordering as a requirement.

#### Release rerun

The final code reran all eight mixes and all 24 windows. TSO now reports the median local allocation rate and mean latency, including calls from shard leaders on the same Store as the catalog leader. Other units match the initial baseline.

| Scenario | Attempts/s | Successes/s read/1PC/2PC | Read | 1PC | 2PC | Local TSO ops/s / mean ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Read-heavy uniform | 77.2 | 65.6 / 7.9 / 3.2 | 85 / 125 / 141 | 137 / 198 / 222 | 239 / 283 / 283 | 92.8 / 53.7 |
| Write-heavy uniform | 44.0 | 4.6 / 21.8 / 10.5 | 98 / 175 / 221 | 154 / 222 / 267 | 258 / 332 / 351 | 85.4 / 58.8 |
| Mixed uniform | 54.1 | 30.1 / 13.7 / 2.8 | 90 / 246 / 286 | 143 / 230 / 261 | 255 / 386 / 386 | 80.6 / 59.4 |
| Read-heavy skew | 27.8 | 24.9 / 1.9 / 0.7 | 138 / 2,066 / 2,367 | 188 / 293 / 293 | 274 / 396 / 396 | 40.0 / 88.7 |
| Write-heavy skew | 40.9 | 4.1 / 13.1 / 1.7 | 113 / 290 / 290 | 165 / 295 / 350 | 249 / 351 / 351 | 74.2 / 74.8 |
| Mixed skew | 45.2 | 23.3 / 7.7 / 0.0 | 196 / 288 / 336 | 162 / 212 / 223 | 281 / 281 / 281 | 76.9 / 70.7 |
| Held-out write mix | 44.7 | 13.6 / 8.8 / 9.8 | 181 / 508 / 576 | 298 / 375 / 393 | 505 / 662 / 683 | 72.8 / 133.3 |
| Held-out read mix | 12.6 | 8.2 / 1.4 / 0.5 | 254 / 506 / 511 | 281 / 345 / 345 | 481 / 532 / 532 | 22.0 / 103.5 |

The release rerun recorded 3,651 successes and 849 transaction conflicts. It returned zero unavailable or unknown outcomes in these windows. Two mixed-skew repetitions had no successful 2PC. The largest sampled Store used 110.8 MiB and 28.0% of one CPU. The largest sampled Gateway used 47.0 MiB and 5.3% of one CPU. One observed ordering run unlinked 812,942 bytes, and sampled apply lag peaked at three entries. The high skew tails and scarce 2PC progress identify work for later releases.

### Reproduce

Use the `v0.1.0` checkout with Go 1.26.11 and Docker Compose on the development host. Each test suite starts from a fresh [Compose fixture](../deploy/compose/README.md). Start the three Stores and the listed Gateways before running the corresponding command. Stop each fixture before starting another one on the same ports.

| Suite | Environment variable pointing to the fixture `.env` | Command after `go -C <module> test -count=1 -v ./integration` |
| --- | --- | --- |
| One Gateway, Store protocol | `HITCH_COMPOSE_FIXTURE_ENV` | `-run '^TestFixedRangeStore$'` in `store` |
| Two Gateways, public SDK and Flashlight | `HITCH_COMPOSE_FIXTURE_ENV` | `-run '^Test(Gateway\|Flashlight)Compose$'` in `sdk` |
| Online topology on a fresh fixture | `HITCH_COMPOSE_TOPOLOGY_ENV` | `-run '^TestOnlineTopology$'` in `store` |
| Transaction recovery on a fresh fixture | `HITCH_COMPOSE_TXN_ENV` | `-run '^TestPercolatorCompose$'` in `store` |
| Two-Gateway fault histories and receipt reconciliation | `HITCH_COMPOSE_RELEASE_ENV` | `-run '^TestRelease(FaultHistories\|ReconcilesLostApplyReceipts)$'` in `sdk` |
| Performance baseline and held-out workloads | `HITCH_COMPOSE_BENCH_ENV` | `-run '^TestComposeBaseline$'` in `sdk` |

Use `GOWORK=off GOTOOLCHAIN=go1.26.11` for module-specific tests. For Kubernetes, run `./deploy/kubernetes/kind-smoke.sh` with Docker, kind, kubectl, Go and OpenSSL. To smoke-test the published artifacts, export the Store and Gateway digest references from the release as `HITCH_RELEASE_STORE_IMAGE` and `HITCH_RELEASE_GATEWAY_IMAGE`, then run `./deploy/compose/release-smoke.sh`. It pulls the OCI images using a fresh Docker client configuration, checks both platforms, fetches the tagged SDK in a clean Go module, writes and reads over mTLS, and verifies all values after restart.

### Local phase retirement and automatic topology candidate

These are source-candidate checks, not part of the published v0.3.0 gate. Run
from the candidate checkout with Go 1.26.11 and record the commit and verbose
results. The native tests use independent temporary Store directories,
ephemeral loopback listeners and disposable fixture certificates. Leave at
least two maximum checkpoints plus the staging reserve free on each test
filesystem for the automatic move preflight. Do not use a deployed cluster
or reuse the fixture's trust root.

```sh
export GOTOOLCHAIN=go1.26.11
go -C store test -count=1 -v -run 'Test(PhaseFloorRequires|CertifiedTerminalHistory|TransactionPhaseFloor|BackupRetains)' ./internal/catalog ./internal/mvcc
fixture_env=$(GOWORK=off go run ./deploy/compose/pki.go)
HITCH_NATIVE_PKI_DIR="$(dirname "$fixture_env")" \
  go -C store test -race -count=1 -timeout 4m -v -run 'Test(TerminalHistoryWorkerWaits|TerminalHistoryPreservesPinnedRead|AutomaticSplitControllerPublishes)' ./internal/node
go -C store test -count=1 -v -run 'Test(TrafficSplitRecommendation|SplitChecksAllVoters|RecoveryTerminalStatus|TxnRouteHint)' ./internal/node
```

In the first group, check all current-generation acknowledgements, distinguish
the MVCC read floor from the transaction phase floor across storage boundaries,
and compare exact 1PC and 2PC outcomes including the pinned cross-shard read.
The native suites add real Store/Catalog RPCs, certification before retirement,
and a read pinned before secondary resolution that uses the peer to recover
the compacted primary decision. They also cover controller authentication,
stale evidence, staging pressure and conflicting manual work, a discarded
admission reply, leadership change and reopen, disable before relocation and
while a learner is disconnected, the applied child voter set, and ordered
Scan continuation and ACKs.
Demand windows are injected in the native controller test; they are not a
workload measurement.

Follow with the [disposable Compose topology and recovery suites](../deploy/compose/README.md)
and `deploy/compose/qualify-faults.sh both <new-evidence-dir>`. Use a new
fixture for each suite.
For local capacity comparisons, start both paths and each topology-treatment
arm from matching data and record topology, offered rate, terminal and
ambiguous outcomes, and receipt readback. A single Docker VM or loopback
cluster is not evidence for the independent-host, one-hour or near-limit
restore requirements in [capacity regression](capacity-regression.md).
