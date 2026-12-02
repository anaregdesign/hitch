# Grouped primary-shard prewrite

The Gateway uses the route for the logical primary key to prepare every key
on its current shard along with the full recovery manifest. It waits for that
durable acknowledgement before preparing any other shard. The acknowledged
range, transaction identity, and returned timestamp bound drive regrouping.
A lost reply followed by a split can therefore leave moved keys pending for
an idempotent prewrite through their new owner.

The primary-group control uses two shards. Each transaction reserves stock,
updates the document and its index entry on the lower shard, and inserts a
receipt on the upper shard. The two-key control puts one key on each shard.
The mixed-index overlap and disjoint workloads cover the same shapes among
point, batch, and index reads.

## Paired Compose results

The comparison used eight eight-second windows per build at 96 offered
operations/s. Prometheus validated all 16 windows across five mTLS targets.
The baseline at `c2c8283` allocated leaders as `1/2/0` on Stores 1, 2, and 3.
The grouped build at `92b87ed` allocated them as `1/1/1`. Neither build
recorded an unknown commit or a fixture mismatch.

| Profile and measurement | Primary key alone | Grouped primary shard |
| --- | ---: | ---: |
| Primary-group control, successful secondary prewrites per committed 2PC | 2 | 1 |
| Primary-group control, successful operations/s | 20.09–20.12 | 23.78–24.16 |
| Primary-group control, successful SDK p50 | 344.73–350.10 ms | 273.34–282.13 ms |
| Primary-group control, successful SDK p95 | 413.89–434.19 ms | 376.80–586.15 ms |
| Primary-group control, successful SDK p99 | 565.52–632.00 ms | 619.89–814.68 ms |
| Two-key control, successful secondary prewrites per committed 2PC | 1 | 1 |
| Two-key control, successful operations/s | 26.62–31.71 | 26.75–32.45 |
| Mixed index with overlapping keys, successful operations/s | 44.12–74.03 | 61.42–67.89 |
| Mixed index with disjoint keys, successful operations/s | 57.16–65.23 | 51.73–58.52 |

The primary-group control counted 662 successful secondary prewrites for
331 commits on the baseline and 392 successful prewrites for 392 commits on
the grouped build. The mixed overlap windows recorded 103 and 68 successful
secondary prewrites for 67 and 43 commits on the baseline. The grouped
windows recorded 47 and 61 prewrites for 47 and 61 commits. In the disjoint
mix every transaction already had at most one key per shard, and the two
builds both recorded one successful secondary prewrite per commit.

The prewrite counts measure the RPC eliminated by grouping. The tail varied
between repetitions, including narrower median and wider p99 in the
primary-group control. The mixed disjoint tail also varied despite its
unchanged successful prewrite count. These runs do not establish how much of
the SDK tails came from leader placement, storage, or workload carryover.

## Single-record controls

The development fixture ran Docker Desktop `desktop-linux` on an Apple
M3 Max, with three Stores and two Gateways. The Go SDK used one worker and
existing 1 KiB document values. Each overwrite used one unconditional 1PC
mutation. The interleaved control at `92b87ed` used six-second windows.
The write-only control at `4ae62ef` used three eight-second windows with
five seconds of quiet time between them. Prometheus validated all seven
windows. All calls succeeded.

| Control | SDK p50 | SDK p95 | SDK p99 |
| --- | ---: | ---: | ---: |
| Get, interleaved control | 1.21–1.33 ms | 1.58–1.66 ms | 2.05–2.21 ms |
| 1PC overwrite, interleaved control | 18.47–32.48 ms | 42.02–75.83 ms | 76.38–95.37 ms |
| 1PC overwrite, write-only windows 1 and 2 | 16.55–17.84 ms | 24.63–27.38 ms | 36.07–38.41 ms |
| 1PC overwrite, write-only window 3 | 52.80 ms | 211.69 ms | 260.37 ms |

The slow write-only window raised mean journal sync for catalog and shard Raft
groups from about 0.5 ms to about 2 ms and mean proposal commit time from about
4–5 ms to 16–17 ms. The serial request still used one timestamp-pair allocation
and one Store Apply. The results locate a durability-path tail in the local
fixture. The storage implementation, Docker VM and host storage all
contribute to elapsed sync time, so the Hitch measurement alone cannot assign
the delay to one layer.

A separate control ran four more write-only windows on the same build. A
small Go process in the same Docker VM appended 4 KiB to a separate Docker
volume and called `os.File.Sync` every 50 ms. Hitch SDK p95 was 24.72, 25.24,
37.35, and 30.90 ms. In the third window, Hitch p99 reached 151.86 ms and the
independent file sync p95 and p99 rose to 14.72 ms and 173.85 ms. Across the
other three windows the independent sync p95 was 2.30–3.55 ms. All four
windows passed Prometheus accounting and all SDK calls succeeded. The
independent process reproduced a simultaneous storage tail outside the Hitch
and Tarp execution paths, without locating a particular VM or host subsystem.
