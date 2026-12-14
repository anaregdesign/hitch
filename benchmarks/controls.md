# Isolating a change on one Hitch revision

Use these development controls for [#122](https://github.com/anaregdesign/hitch/issues/122).
Keep the exact default binary as a separate comparison. On a fixed candidate,
replace one mechanism per arm. Record the fixture, toolchain, source revision,
build flags, control manifest, executable hashes, plan, operation mix and
actual exposure together. Replicate in both orders on fresh clusters. Never
ship an overlay build or add its timing to the release baseline.

| Mechanism | Change in the control | Evidence required |
|---|---|---|
| Timestamp authority | Start a fresh cluster without `HITCH_STORE_CLOCK_UNCERTAINTY_US` on any Store. | Record grants, Catalog traffic, 1PC completions and clock policy. |
| Journal submission | Use the `replication` overlay on the Store. | Return to peer send before normal local append dispatch. Peer and local I/O may still overlap. Check the proposal quorum and WAL time per completed operation. |
| Two-shard coordinator | Use the `combined` overlay on the SDK caller. | Skip both tentative pair allocation and combined primary dispatch. Verify zero combined calls and count separate commit timestamp allocations. |
| Persistence scheduling | Use the `persistence` overlay on the Store. | Restore 8 frames and 3 ms, omit the quarter-entry trigger and unbind maintenance debt callbacks. The producer limits and foreground pressure gate stay in force. Record backlog, flush, maintenance and rejection counters. |
| Snapshot transfer | Use the `transfer` overlay on the receiving Store or the controlled absent-base experiment below. | Omit the previous-image advertisement. Retain interrupted same-image resume and complete validation. Compare literal bytes, base hints, verified content and CPU. |
| Tarp publication | Leave `TARP_SINGLE_SYNC_MEDIA` unset on all Stores in the same tagged build, using fresh volumes. | Record actual media contract, build tags, synchronization count and latency. |

The clock and Tarp experiments require the respective assumptions in
[concurrent execution](../docs/design/concurrent-pipeline.md). Environment
values alone cannot establish those assumptions. Keep a control with both
settings unset. Show the effect of changing each one separately. Do not
attribute a difference between versions to any one mechanism.

## Creating the overlays

Run from the checkout root with a fresh external results directory. Use the
same flags in the paired builds, including any experimental build tags.

```sh
D=$(mktemp -d)
for mode in replication combined persistence transfer; do
  python3 benchmarks/controls.py --disable "$mode" --out "$D/$mode"
done
go build -o "$D/store" ./store/cmd/store
for mode in replication persistence transfer; do
  go build -overlay "$D/$mode/overlay.json" -o "$D/store-$mode" ./store/cmd/store
done
go test -c -o "$D/driver" ./sdk/integration
go test -c -overlay "$D/combined/overlay.json" -o "$D/driver-combined" ./sdk/integration
```

Each overlay targets one revision. Regenerate it after any source change.
`control.json` records both hashes of each source file. For a container build,
use `--source` for the snapshot on the host, and `--build-root` and
`--build-out` for the absolute container paths of that snapshot and its
overlay. Mount both at exactly those locations. Compare the direct SDK
drivers above. For a Gateway path, build the Gateway with the same SDK
overlay too. Running ordinary Compose builds without those executables
would silently test the same arm twice.

## Isolated controls

On Linux or macOS the following Go tests exercise the real local asynchronous
writer and the three-Store mTLS transfer fixture. The maintenance test uses
simulated time to count eligible pages. None changes service defaults.

```sh
go test -tags benchmarkcontrols -c -o "$D/on.test" ./store/internal/mvcc
go test -tags benchmarkcontrols -c -overlay "$D/persistence/overlay.json" -o "$D/off.test" ./store/internal/mvcc
for arm in on off off on on off; do
  "$D/$arm.test" -test.run '^TestPersistenceControls$' -test.v
done
go test -tags benchmarkcontrols -count=1 -run '^TestMaintenanceAdmissionControls$' -v ./store/internal/node
go test -tags benchmarkcontrols -count=3 -run '^TestSnapshotTransferControls$' -v ./store/internal/node
```

* Persistence submits 512 independent 1 KiB overwrite frames at 500 µs
  intervals or as a burst, then 128 64 KiB frames as a burst. Each case
  includes the final flush in elapsed time and checks the reopened value,
  revision and applied index. Tarp calls are batch submissions. Physical
  sync counts require separate instrumentation. The ApplyBatch p99 excludes
  the final drain, Raft and network. Sampled age and peak occupancy can
  miss events between observations.
* Maintenance counts foreground page admissions at 31 frames, 32 frames
  and after debt clears. This isolates the fairness rule. Measure real GC
  bytes and backlog separately during the sustained campaign.
* Transfer times only the second checkpoint after an interrupted and
  resumed install. The full case drops only the recipient's cached base
  hint. Keep the production binary unchanged for both cases. The changed
  case adds a record that invalidates the tail as a negative control. Count
  the manifest and root from the response separately from literal bytes.
  Wire framing, echoed root and TLS overhead require transport accounting.
  The CPU sample covers all in-process endpoints and concurrent work.
  Require equal installed digest and verified contents within each transfer.
  Independent fixtures can have slightly different image sizes.

A lower command count, smaller transfer or a reduced backlog can coexist
with a worse tail. Keep all of these observations and report controls with
no mechanism exposure as inconclusive.

## Verification

- `Hitch.ConcurrentPipeline.fairSlice` bounds maintenance service under pressure.
- `Hitch.ConcurrentPipeline.drains` checks the service condition for reducing debt.
- `Hitch.ConcurrentPipeline.simultaneous` witnesses coexistence of the mechanisms.

Use instrumented trials to determine whether a particular build meets the
assumptions and improves the measured cost.
