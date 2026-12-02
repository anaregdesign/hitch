# Raft peer dispatch under mixed load

Each destination Store now has reserved capacity and a dedicated sender for
catalog Raft messages. The primary shard dispatcher continues to batch ready
messages across shard Raft groups without waiting to fill a request. A standby
dispatcher can send messages from another group when the primary RPC has been
in flight for at least the default heartbeat interval of 100 ms. Groups already
in that RPC wait for its completion. Queue admission charges pending and
in-flight work against the same limits.

The slow-peer test holds one shard Raft group's RPC open while the catalog
Raft group progresses independently. An unrelated shard Raft group sends
through the standby dispatcher after the heartbeat interval. A later message
within the stalled group waits its turn. A separate HTTPS test checks that a
typed membership rejection lets another group in the batch proceed within the
original send deadline and subject to receiver authentication and membership checks.

## Earlier transport experiments

An earlier sender separated catalog and shard Raft traffic and sent each Raft
group individually. This experiment and its shared-sender baseline included
the 1PC timestamp pair and local recovery hints from the previous rounds.

| Closed-loop workload | Shared sender | Individual group dispatch |
| --- | ---: | ---: |
| Mixed-index data queue mean | 76–88 ms | 2–4 ms |
| Mixed-index successful operations/s | 57.9–64.4 | 44.0–49.7 |
| Write-heavy successful operations/s | 45.7–49.9 | 34.0–41.3 |

The individual-group variant sent more shard Raft RPCs in every mixed-index and
write-heavy repetition. Several windows also recorded higher journal sync
time across the Stores. This measures the cost of more requests and leaves
the share of the throughput difference attributable to storage unresolved.
The standby implementation retains normal batching across shard Raft groups.

## Matched mixed workloads

The shared-sender build at `c323601` and the standby build at `2b4e303`
ran on the same three-Store, two-Gateway Docker Desktop fixture. Each build
ran ten six-second windows at 96 offered operations/s. Prometheus validated all
20 windows through the five mTLS targets. Neither build recorded an unknown
commit, a queue capacity rejection, or a failed peer send in these windows.

| Profile and measurement | Shared sender | Standby sender |
| --- | ---: | ---: |
| Index list p95 | 3.80–3.86 ms | 4.68–4.88 ms |
| Index and guarded hydration p95 | 9.95–10.16 ms | 9.64–10.39 ms |
| Mixed-index successful operations/s | 46.9–57.0 | 49.2–51.0 |
| Mixed-index successful 2PC p95 | 607.6–690.2 ms | 616.6–882.1 ms |
| Mixed-index mean data queue time | 17.4–20.7 ms | 3.9–5.3 ms |
| Mixed-index mean data proposal commit | 69.8–84.4 ms | 16.1–18.6 ms |
| Mixed-index mean catalog proposal commit | 71.2–85.5 ms | 114.3–125.1 ms |
| Mixed-index messages per peer send | 2.94–3.07 | 2.09 |
| Write-heavy successful operations/s | 27.7–38.8 | 43.7–47.0 |
| Write-heavy successful 2PC p95 | 820.2–2,182.1 ms | 584.8–672.6 ms |

Every pure index and hydration window completed all 576 offered queries. The
standby counter increased by nine in one write-heavy window and stayed flat
in all others. Most of the measured dispatch change therefore came from
separating catalog and shard traffic and batching across shards. Mixed-index
windows had similar successful throughput, with a wider SDK tail in the first
standby repetition. Those windows had catalog journal append sync of 1.03–1.12 ms on standby versus
0.72–0.81 ms on the shared sender. The shared run colocated all three
leaders on Store 2. The standby run placed one leader on each Store, with
the catalog leader still on Store 2. In the standby mixed-index windows the
shard leaders forwarded 251 and 260 read timestamp requests over the network.
In the shared windows the shard leaders requested their timestamps locally.
Leader placement and storage variation limit attribution of the catalog
delay to the sender. Follow-up [#42](https://github.com/anaregdesign/hitch/issues/42)
tests whether reads can avoid those catalog requests when their keys do not
overlap a transaction lock.

## Point reads and single-record Apply

A separate closed-loop staircase used the shared sender at `a6e30d1` and the
standby sender at `2b4e303`. Prometheus validated eight six-second windows per
build. The fixtures used existing 1 KiB values, two Gateways, and no
background workload other than normal replica work.

| Operation | Shared p95 | Standby p50 | Standby p95 | Standby p99 |
| --- | ---: | ---: | ---: | ---: |
| Get, 1 worker | 1.76–1.78 ms | 1.29–1.31 ms | 1.63–1.69 ms | 1.94–2.03 ms |
| Get, 8 workers | 2.53–2.67 ms | 1.83–1.96 ms | 2.54–2.86 ms | 3.05–3.79 ms |
| Get, 32 workers | 5.30–5.47 ms | 3.24–3.54 ms | 5.31–6.68 ms | 7.08–10.59 ms |
| Unconditional 1PC overwrite, 1 worker | 22.60–24.89 ms | 15.74–17.19 ms | 20.42–22.81 ms | 25.99–29.56 ms |

The 32-worker standby windows served 8,128 and 9,302 Get requests/s, compared
with 9,278 and 9,351/s in the shared windows. All point and overwrite requests
succeeded, queue rejections were zero, and the standby counter stayed flat.
The tail at saturation varied more than the one-worker
latencies. These figures describe warm reads and writes from the Go SDK on
the development workstation.
