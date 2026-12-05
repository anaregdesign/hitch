# Local capacity regression

This is the single-host portion of [#57](https://github.com/anaregdesign/hitch/issues/57),
not a production capacity or recovery envelope. The main capture collected
16 valid windows per path at 60 offers/s. A separate control collected eight
per path at 20 offers/s. The original paced workload and Store binaries came from
`484793097dcabbebc9f502d8dee2d975b37a5c1c`. The
[integrated scale branch follow-up](#integrated-scale-branch-follow-up)
is a separate source-built regression.

## Fixture

An Apple M3 Max ran Docker Desktop 29.9.3 with a Linux arm64 VM (16 CPUs,
16,744,968,192 bytes of RAM). Each capture started a fresh three-Store
cluster with two shard groups and one Catalog group, all with three voters.
Gateway added two Gateway processes; Direct did not run a Gateway. The
SDK driver ran in the same VM with two CPUs and 2 GiB of RAM. The local
Store images had different Compose project labels but identical filesystem
layers. These were source-built images, not release artifacts.

Each window used eight workers, six seconds of paced offers, a four-second
quiet interval before load, and a six-second per-operation timeout. Rates
use the offer interval; latency and outcomes include completion during the
drain. Within each rate, both paths used the same profile order, seed data,
slot RNG seeds `(repetition, slot + 1)`, and per-operation offer counts.
Skipped writes leave different subsequent histories, so the two paths did
not end with identical data. The main fixture seeded 9,224 application
records, including 1 KiB documents, 64 KiB values on eight overwrite keys,
queue jobs, and a held-out 8 KiB document set. The lower-rate control seeded
the same baseline and overwrite keys but omitted the queue and held-out sets.

| Capture | Catalog leader | Lower shard leader | Upper shard leader |
| --- | ---: | ---: | ---: |
| 60/s Direct | 3 | 3 | 1 |
| 60/s Gateway | 2 | 2 | 1 |
| 20/s Direct | 1 | 3 | 1 |
| 20/s Gateway | 3 | 2 | 2 |

Store IDs above were unchanged at the end of each run, with no election or
leader-loss counter increments within the accepted windows. Different
placements, foreground and background timings, and the smaller control
dataset rule out pooling windows or attributing a difference to the client
path or rate alone.

## Main capture: 60 offers/s

Values separated by `/` are repetitions 1 and 2; a single value applies
to both. Percentiles use successful operations, not dropped offers or
rejections. Rejections are counts: queue revision conditions or reservation
transaction conflicts. There were no unknown outcomes.

| Profile / operation | Path | Offered/s | Attempted/s | Successful/s | p50 ms | p95 ms | p99 ms | Rejections |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `update-uniform` / `put_1pc` | Direct | 60.0 | 60.0 / 59.7 | 60.0 / 59.7 | 14.0 / 26.6 | 36.4 / 111.5 | 84.1 / 138.3 | 0 / 0 |
| `update-skew` / `put_1pc` | Direct | 60.0 | 60.0 / 58.8 | 60.0 / 58.8 | 14.9 / 20.4 | 32.8 / 58.5 | 53.1 / 240.3 | 0 / 0 |
| `overwrite-fixed` / `put_1pc` | Direct | 60.0 | 59.3 / 18.0 | 59.3 / 18.0 | 22.8 / 398.0 | 78.8 / 844.5 | 179.2 / 875.8 | 0 / 0 |
| `ordered-queue` / `queue_claim_1pc` | Direct | 60.0 | 57.2 / 59.0 | 56.3 / 56.0 | 19.3 / 20.2 | 91.3 / 80.5 | 290.7 / 205.2 | 5 / 18 |
| `reservation-1pc` / `reservation_1pc` | Direct | 60.0 | 60.0 / 58.7 | 60.0 / 58.7 | 18.0 / 22.7 | 34.2 / 74.2 | 50.4 / 246.4 | 0 / 0 |
| `reservation-2pc` / `reservation_2pc` | Direct | 60.0 | 32.2 / 26.8 | 32.2 / 26.2 | 238.5 / 279.7 | 296.3 / 419.4 | 314.6 / 449.6 | 0 / 4 |
| `scan-under-write` / `put_1pc` | Direct | 43.0 / 45.2 | 43.0 / 44.5 | 43.0 / 44.5 | 17.6 / 20.4 | 40.2 / 125.2 | 52.2 / 168.7 | 0 / 0 |
| `scan-under-write` / `range_scan` | Direct | 17.0 / 14.8 | 17.0 / 14.8 | 17.0 / 14.8 | 2.0 / 2.3 | 8.4 / 49.9 | 17.7 / 144.1 | 0 / 0 |
| `held-out-mix` / `put_1pc` | Direct | 34.2 / 37.3 | 33.2 / 37.3 | 33.2 / 37.3 | 38.8 / 30.3 | 112.4 / 63.2 | 136.0 / 76.2 | 0 / 0 |
| `held-out-mix` / `range_scan` | Direct | 13.8 / 13.3 | 13.2 / 13.3 | 13.2 / 13.3 | 18.4 / 12.4 | 107.5 / 40.1 | 177.1 / 71.3 | 0 / 0 |
| `held-out-mix` / `reservation_2pc` | Direct | 12.0 / 9.3 | 11.5 / 9.3 | 11.2 / 9.2 | 132.3 / 94.4 | 278.4 / 183.7 | 326.6 / 216.0 | 2 / 1 |
| `update-uniform` / `put_1pc` | Gateway | 60.0 | 60.0 / 32.3 | 60.0 / 32.3 | 16.6 / 266.0 | 30.0 / 375.7 | 66.6 / 441.8 | 0 / 0 |
| `update-skew` / `put_1pc` | Gateway | 60.0 | 29.7 / 60.0 | 29.7 / 60.0 | 273.0 / 21.5 | 434.1 / 52.4 | 493.1 / 69.7 | 0 / 0 |
| `overwrite-fixed` / `put_1pc` | Gateway | 60.0 | 56.3 / 58.5 | 56.3 / 58.5 | 22.4 / 35.3 | 211.8 / 94.5 | 306.8 / 247.3 | 0 / 0 |
| `ordered-queue` / `queue_claim_1pc` | Gateway | 60.0 | 60.0 / 59.0 | 59.5 / 56.3 | 13.6 / 24.0 | 43.2 / 95.4 | 80.1 / 208.5 | 3 / 16 |
| `reservation-1pc` / `reservation_1pc` | Gateway | 60.0 | 60.0 | 60.0 | 19.5 / 22.8 | 52.8 / 52.9 | 77.9 / 65.2 | 0 / 0 |
| `reservation-2pc` / `reservation_2pc` | Gateway | 60.0 | 29.3 / 28.5 | 28.5 / 27.8 | 247.8 / 269.9 | 384.5 / 360.9 | 547.5 / 485.2 | 5 / 4 |
| `scan-under-write` / `put_1pc` | Gateway | 43.0 / 45.2 | 33.3 / 27.2 | 33.3 / 27.2 | 31.5 / 276.8 | 467.0 / 352.1 | 1096.9 / 426.3 | 0 / 0 |
| `scan-under-write` / `range_scan` | Gateway | 17.0 / 14.8 | 12.8 / 7.8 | 12.8 / 7.8 | 4.1 / 20.3 | 33.9 / 85.6 | 212.7 / 252.0 | 0 / 0 |
| `held-out-mix` / `put_1pc` | Gateway | 34.2 / 37.3 | 32.2 / 37.2 | 32.2 / 37.2 | 52.9 / 33.9 | 112.0 / 78.6 | 436.8 / 123.9 | 0 / 0 |
| `held-out-mix` / `range_scan` | Gateway | 13.8 / 13.3 | 11.3 / 13.3 | 11.3 / 13.3 | 31.4 / 19.1 | 148.9 / 60.3 | 388.2 / 103.3 | 0 / 0 |
| `held-out-mix` / `reservation_2pc` | Gateway | 12.0 / 9.3 | 10.7 / 9.3 | 10.2 / 9.2 | 195.6 / 102.4 | 315.8 / 232.0 | 356.3 / 240.8 | 3 / 1 |

Each path offered 5,760 slots. Direct attempted 5,081 and succeeded in
5,051; Gateway attempted 4,733 and succeeded in 4,701. Every missed slot
was busy, not late. Pure 2PC missed 46.4% to 55.3% on Direct and 51.1% to
52.5% on Gateway. Direct fixed-key overwrite missed 1.1% and 70.0% across
its two repeats. Successful latency alone would hide these missed offers.

## Lower-rate control: 20 offers/s

Four profiles ran on fresh fixtures in the same relative order. Every
attempt succeeded, so attempted and successful rates are identical.
The complete p50/p95/p99 and outcome records are in the raw capture.

| Profile / operation | Offered/s | Direct successful/s | Gateway successful/s | Direct p95 ms | Gateway p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `update-skew` / `put_1pc` | 20.0 | 19.0 / 20.0 | 20.0 / 12.2 | 534.6 / 26.6 | 22.9 / 983.1 |
| `overwrite-fixed` / `put_1pc` | 20.0 | 20.0 | 20.0 / 12.5 | 44.3 / 23.7 | 23.8 / 1035.5 |
| `reservation-2pc` / `reservation_2pc` | 20.0 | 20.0 | 14.5 / 8.0 | 207.3 / 137.9 | 1025.5 / 1834.8 |
| `scan-under-write` / `put_1pc` | 14.0 / 15.5 | 14.0 / 15.5 | 14.0 / 15.3 | 23.8 / 25.4 | 67.4 / 480.1 |
| `scan-under-write` / `range_scan` | 6.0 / 4.5 | 6.0 / 4.5 | 6.0 / 4.5 | 7.9 / 3.5 | 5.8 / 142.9 |

Direct completed all offers in both lower-rate 2PC, overwrite, and
scan-under-write repeats. Gateway missed 27.5% and 60.0% of its lower-rate
2PC offers; even 20/s did not establish repeatable headroom across both
layouts. Use a smaller offered rate and verify it on the target topology
rather than sizing from the best repeat. As a local regression trigger,
investigate a window with at least 5% busy offers or unresolved intents
without a confirmed drain before ramping or comparing the next workload.
This is a test trigger, not a production alert threshold.

## Store timings and retained data

At 60/s, the range below is over window means, not percentiles. Local
allocation rate uses each Store's aligned scrape interval (including
drain and scrape padding); forwarded allocations are excluded. Raft
commit waits for quorum and durable commit recording. Tarp journal sync
is the append `data_sync` phase on leaders and followers. These metrics
have different denominators, overlap, and must not be added or subtracted
to estimate a stage's isolated cost.

| Signal | Direct | Gateway |
| --- | ---: | ---: |
| Local successful timestamp allocations/s | 15.43-55.14 | 23.29-51.43 |
| Local allocation latency, ms | 8.13-337.50 | 8.37-200.39 |
| Catalog Raft commit, ms | 4.46-234.59 | 4.53-135.07 |
| Data Raft commit, ms | 4.39-53.56 | 4.46-41.79 |
| Catalog journal sync, ms | 0.45-4.16 | 0.47-2.75 |
| Data journal sync, ms | 0.47-6.49 | 0.47-2.58 |
| Peak sampled apply / replication lag, entries | 6 / 19 | 3 / 23 |

Direct's slower fixed-key overwrite repeat had 234.59 ms mean Catalog
commit versus 4.16 ms mean Catalog journal sync. The lower-rate Gateway
skew repeats showed 4.70 and 283.06 ms Catalog commit means under the
same nominal offer rate. The longer commit means are much larger than
the local sync means, but these runs do not isolate network, peer scheduling,
quorum, or storage contention enough to recommend a durability or
timestamp allocation change.

At 60/s, pure 2PC peaked at 106 unresolved intents on a Direct Store and
88 on a Gateway-backed Store. Direct's post-completion drain was confirmed
in 2.898 and 2.521 s; neither Gateway repeat confirmed two zero samples
on all Stores before the next write window (observed for at least 3.122
and 3.300 s). Held-out drain was confirmed in 0.818-0.863 s Direct and
1.006-1.031 s Gateway. At 20/s, pure 2PC drain was confirmed in
0.853-0.939 s Direct and 1.254 s in one Gateway repeat; the second
Gateway repeat was unconfirmed. Scrape resolution was one second.
Store recovery completions during the 60/s pure 2PC windows were 128 and
99 in the Direct repeats and 96 and 102 in the Gateway repeats.

The 60/s runs observed 73 and 67 successful data checkpoint captures
across the Stores (Direct and Gateway). The largest captured artifacts
were 26,942,490 and 33,416,099 bytes. Peak sampled Store heap was
251,106,744 and 294,388,008 bytes respectively, not memory bounds or
receiver staging peaks. No snapshot transfer or split seed ran under
these timed loads. The minimum reported free space was 10.19 GB and
10.04 GB on the shared VM filesystem. Near the end, physical Tarp live
bytes per Store were about 54.2 MB and 68.3 MB; selected bytes were 54.7-55.9 MB and
69.0-69.9 MB. Neither path recorded history-pruning progress in these
short runs.

The last family samples cover two local shard replicas per Store and lag
by at most 119 entries for Direct and 209 for Gateway. The numbers are
encoded checkpoint bytes per Store, not current live value bytes or
per-family physical disk usage. In particular, the `version` sample
combines current and retained versions.

| Family | Direct rows / bytes | Gateway rows / bytes |
| --- | ---: | ---: |
| `version` | 16,330 / 50,736,767 | 15,969 / 64,306,700 |
| `index` | 11,742 / 315,482 | 11,755 / 315,753 |
| `primary` | 4,822 / 893,456 | 4,459 / 797,085 |
| `decided` | 916 / 87,163 | 840 / 79,899 |
| `resolved` | 454 / 21,495 | 420 / 19,861 |
| `intent` | 2 / 342 | 3 / 557 |
| `recovery_work` | 3 / 135 | 3 / 133 |
| `metadata` | 6 / 259 | 6 / 257 |

## Fault and recovery boundary

The timed load was not a durability drill. On freshly created fault
fixtures at `4847930`, Gateway passed the matched fault suite. Direct's
first run reconciled the write histories and finished the small split and
relocation, but the isolated Store did not report all local groups with
leaders within the 12-second rejoin check. Its retry passed rejoin but
timed out obtaining a shard leader hint from the Catalog after a
successful relocation operation. The Catalog can omit that hint when
its leader no longer hosts the moved shard. The harness correction `a976caf` uses
the authoritative membership and retains the stale-target rejection,
exact revision, cursor and serving-read checks. Both full fault suites
passed on that test-only revision. The isolated Stores caught up in
2.159 s Direct and 0.607 s Gateway in this rerun; the earlier timeout
remains an observed failure, not a measured upper bound.

In the recorded leader-loss and isolation histories, there were zero lost
acknowledged writes and zero partial commits for the tested pairs. The
ambiguous attempts in those histories had durable no-effect decisions.
For injected response loss, Direct recovered the exact receipts through
internal reconciliation. The Gateway SDK sent one public Apply and
returned unknown; the before-forwarding case sent no Store write, and the
post-commit case reconciled both writes from an independent read.
Gateway's small split and move took 1.421 s and 1.143 s to finish the
test's assertions; these timings are not split downtime.

Separate earlier drills are context, not samples of this envelope:

| Revision | Local evidence and limits |
| --- | --- |
| `7b80a49` | A lagging voter installed 1,387,461,806 encoded bytes in 9.784 s from phase start (302,029,144 bytes sampled receiver heap), then an exact receipt replay succeeded with a quorum requiring that voter. The large learner did not complete, and the large split hit the 256 MiB filesystem reserve. The full ordered key/value/revision check did not run in either large trial. |
| `b6c910e` | A fixed eight-key compaction test reduced 192 version rows to eight and retained all 24 primary records. On a small isolated three-range restore, cut age at the first successful live verification was 4.397 s. Last acknowledged write age at shutdown was 10.555 s; restore to verified service, including negative checks, took 4.893 s and the first public read 7.681 s. These are not RPO/RTO commitments. |

### Large checkpoint follow-up

Separate [#54](https://github.com/anaregdesign/hitch/issues/54) trials used
the Store binaries from `7ccee51`, a test-only harness diff, and fresh
native Docker volumes on the same laptop. The VM started with about 31 GiB
free and stayed above 20 GiB in the baseline catch-up and split. Each trial
acknowledged 2,716 values of 512 KiB without Store 3. The tests compared
every ordered key, value, and pre-fault revision and checked the exact
1PC primary result. The caught-up voter was required for quorum; the move
required an authenticated read from the new voter on Store 4, not a Catalog hint.

| Action | Encoded bytes | Trial elapsed | Peak sampled staging directory |
| --- | ---: | ---: | ---: |
| Store 3 snapshot catch-up | 1,387,461,814 | 8.08 s to observed install | 1,354,952 KiB |
| Move to Store 4 | 1,424,167,389 | 19.73 s to verified serving read | 1,390,800 KiB |
| Split with two child voters online | 1,424,168,538 | 18.02 s through the transaction and seed checks | 1,390,800 KiB per online Store |

The split also transferred a pending primary and both intents: the
coordinator committed on the child without prewriting again, and both
values shared one revision. The catch-up and move covered terminal decisions,
not unresolved live intents. Separately, an isolated MVCC test streamed
509-byte and 1,343,271,029-byte checkpoints and verified the pending intents,
read floor, exact prewrite replay, and final revision after restore and
reopen. The earlier learner timeout did not recur; these runs do not
establish its cause or an upper bound on move time.
Staging directory usage was sampled once per second and excludes prepared
Tarp generations. Samples during the topology periods peaked at
414,464,896 bytes of Go heap on the catch-up source (Store 2),
289,741,432 on Store 4, and 735,577,768 on the split's serving Store.
Store 4 reported 5,829 Tarp index keys and the split's serving Store
11,688; these are key counts, not index heap bytes. The one-second samples
recorded at most one entry of apply lag. Elapsed times include local process
and topology work; the split time is not measured client unavailability.

A separate transfer-fault run killed Store 3 with 174,063,616 bytes still
in the staging file. Restart removed that file and installed a complete
1,391,132,933-byte checkpoint. The serving quorum and subsequent Store 4
move matched all 2,716 values and revisions, the exact 1PC receipt, and
the committed two-phase primary and both values. Capture cancellation,
paused-capture foreground apply, and a publication failure after the
journal pointer write were exercised in controlled tests, including
exact retry after the simulated lost install reply. A separate live
Store fixture rejected an old incarnation and truncated, corrupt, and
oversized snapshot frames. These are not measurements of host failure or
an SLO.

### Client availability during a large split

A separate two-online-voter run used the same 2,716 × 512 KiB dataset,
one Gateway, and continuously paced point reads and small 1PC writes in
the future child and in a range unaffected by the split. Each stream paused
200 ms between calls and used a 400 ms deadline. There was no deliberately
held intent in the measured run. The split produced a 1,424,186,527-byte
seed; both online Stores reached 1,390,816 KiB of sampled staging usage,
and shared VM free space stayed above 19 GiB.

| Probe | Failed / attempted during split | Longest gap between successes |
| --- | ---: | ---: |
| Unaffected range Get | 0 / 179 | 0.441 s |
| Child range Get | 30 / 129 | 17.146 s |
| Unaffected range Apply | 13 / 124 | 2.913 s |
| Child range Apply | 29 / 111 | 17.399 s |

These are observed client gaps, not continuous downtime: they include
the configured cadence, latency and any intervening failures. The full
topology check took 37.54 s. The per-Store metrics observed 54 stale
split preflight proofs before admission, consistent with applied-index
changes while sizing under writes. This is separate from the gap after
fencing. Not all failures were confined to the child: control writes
timed out while control reads kept returning.

All 198 acknowledged probe writes matched the exact returned revisions;
the 42 error-returning writes were absent at reconciliation. The original
2,716 records and committed 1PC and 2PC controls also matched. An initial
attempt combined continued traffic with a deliberately pending primary;
it reached a serving child but the primary had expired before the commit
check, so it did not finish receipt reconciliation. The independent,
unloaded pending-intent drill above is separate.

### Quiesced restore at a smaller size

A local backup trial at `8ce7016` stopped during bulk seeding when host
APFS free space fell despite the Docker VM still having room. No cut was
taken at the intended size. A separate recovery phase reused the retained
data without writing more load. Two of three configured source voters
converged with no reported apply lag or unresolved intents and were
stopped for capture.

The larger shard image in the format-1 cut was 752,425,259 bytes. The
live verifier's ordered counts and digests matched an independently
generated dataset: an empty lower range and 1,437 upper-range records
(1,435 values of 512 KiB and both committed 2PC control values). Before
reopening ingress, the isolated destination accepted a guarded insert.
After restart without the cut mounted, a Gateway Get returned that value.

Capture took 9.815 s. From the start of sequential initialization of
three destination Stores, the live verdict took 59.660 s, the guarded
write 61.037 s, and the first Gateway read 67.569 s. Cut age at the
verdict was 69.706 s; the interrupted seeding did not leave a final
acknowledgment timestamp. Docker sampled up to 3.091 GiB of memory use
for capture and 4.526 GiB for an initializing Store, each with an 8 GiB
container limit. These samples are not memory bounds. This predates the
streamed [logical backup and restore path](operations.md#backup-and-restore-resource-limits);
the checkpoint measurements above do not apply to it.

### Workload tooling after relocation

On one Docker VM, an operator replaced the upper range's voter on Store 3
with Store 4. Store 3 remained the Catalog leader and still returned the
upper range's current membership, but without a data-shard leader hint.
The old workload driver rejected that layout. The corrected driver
completed a six-second Direct scan/write window before and after the
move; the collector verified all three and then all four scrape targets.
The driver reseeded the workload on the same cluster, so this is a
tooling check, not a matched latency comparison.

## Integrated scale branch follow-up

The following captures used `a4790210a682953a59eb3418ae6c9c48886bc451`,
which includes the public `v0.3.0` base but uses the unreleased
[streamed Store format and 2 GiB encoded cap](operations.md#checkpoint-budgets-and-format).
They ran on the same laptop and Linux arm64 Docker VM as the earlier
regressions. They do not qualify a mixed-version upgrade.

### Paced load after integration

Both paths ran two six-second windows at 60 offers/s for each of the
eight profiles, with the same initial 9,224 application records, four-second
quiet intervals, and per-operation offer draws. The Catalog/lower/upper
leaders were `3/1/1` for Direct and `3/1/3` for Gateway. The first Gateway
2PC window recorded one election and leader loss despite unchanged
endpoint snapshots. The offered input matches, not the leader placement or
resulting write history. Compare repetitions within each path; do not
pool paths or attribute differences solely to the Gateway.

| Profile | Direct successful ops/s | Gateway successful ops/s | Direct unattempted offers | Gateway unattempted offers |
| --- | ---: | ---: | ---: | ---: |
| `update-uniform` | 53.0 / 57.2 | 51.5 / 60.0 | 42 / 17 | 51 / 0 |
| `update-skew` | 51.5 / 60.0 | 58.8 / 60.0 | 51 / 0 | 7 / 0 |
| `overwrite-fixed` | 57.5 / 59.3 | 24.3 / 60.0 | 15 / 4 | 214 / 0 |
| `ordered-queue` | 57.7 / 21.3 | 58.3 / 56.5 | 9 / 195 | 0 / 7 |
| `reservation-1pc` | 48.5 / 57.3 | 48.5 / 28.8 | 69 / 16 | 69 / 187 |
| `reservation-2pc` | 26.5 / 28.7 | 21.5 / 23.5 | 200 / 186 | 230 / 217 |
| `scan-under-write` | 60.0 / 60.0 | 29.8 / 36.8 | 0 / 0 | 181 / 139 |
| `held-out-mix` | 56.3 / 59.2 | 57.3 / 17.3 | 20 / 4 | 14 / 255 |

Direct attempted 4,932 of 5,760 offers and succeeded on 4,884; Gateway
attempted 4,189 of 5,760 and succeeded on 4,159. Direct had 42 failed
conditions and six transaction conflicts; Gateway had 24 failed conditions,
five conflicts, and one unknown outcome. One Direct slot was late; all
other unattempted offers were busy. Per-operation offered, attempted, and
successful rates and p50/p95/p99 are in the aligned captures. For example,
successful Gateway 2PC p95 in the held-out mix varied from 388 to 1,692 ms
while the second repeat dropped 255 offers. Do not size from successful
latency alone.

The unknown was a Gateway 2PC reservation in held-out repeat 2. Its
inline receipt read exceeded the original deadline. The fixture is gone,
so the effect remains unknown. `cb74c07` adds a bounded read of the original
receipt after the last quiet interval; it neither reissues the write nor
changes timed outcomes. A matching receipt confirms the effect, not an
acknowledged reply. The controlled timeout test exercised that distinction.
A separate Gateway follow-up verified two aligned held-out windows but
produced no unknown outcome; it did not resolve the original one.

| Signal | Direct | Gateway |
| --- | ---: | ---: |
| Local timestamp allocations/s | 23.57-51.45 | 12.50-51.44 |
| Local allocation latency, ms | 10.42-188.04 | 10.52-276.51 |
| Catalog / data Raft commit, ms | 6.30-124.43 / 5.10-48.31 | 6.34-183.19 / 5.28-65.07 |
| Catalog / data journal sync, ms | 0.56-2.37 / 0.57-3.21 | 0.55-5.31 / 0.57-5.59 |
| Peak sampled apply / replication lag, entries | 1 / 38 | 5 / 17 |
| Data captures / largest encoded bytes | 71 / 34,347,963 | 60 / 26,959,117 |
| Peak sampled Store heap, bytes | 235,373,568 | 242,741,656 |

Timing ranges are over aligned window means, using the same denominators
as the earlier capture. Longer quorum commit than local journal sync does
not isolate the bottleneck. All Store intent gauges reached two zero
samples 2.873-2.898 s after the Direct 2PC windows; neither Gateway 2PC
trial confirmed drain before the next write window. The replicated read
floor remained zero and no history pruning was observed in either short
run. Store 1's last-window checkpoint samples contained 15,314-15,480
version rows on Direct and 15,009-15,202 on Gateway, including current and
retained versions. The corresponding primary rows were 4,356-4,522 and
3,932-4,025. The samples lagged applied state and are not physical usage.
Peak sampled Tarp live / selected bytes were 69,390,771 / 71,045,586 on
Direct and 54,949,764 / 56,318,909 on Gateway; peaks need not coincide.

In a separate fixed-key reclamation control, obsolete-version pruning and
compaction reduced 192 version rows to eight and selected Tarp bytes from
3,176,443 to 136,836. All 24 primary records were retained. This proves
obsolete-version reclamation, not a bound on space at a fixed live key
count. It predates the candidate-only transaction retirement path and
provides no evidence for that path. Exact primary outcomes and committed
per-key replay facts can still grow even with retirement enabled.

### Large topology and live recovery

- **Catch-up and move:** a lagging Store 3 installed 1,394,803,466 bytes and
  was required for the serving quorum. Store 4 installed 1,424,167,975 bytes
  and served the moved range. The tested ordered data and revisions matched
  across both states; the exact 1PC receipt and committed 2PC control survived.
  The two receivers sampled heap peaks of 274,384,224 and 307,637,904 bytes
  and apply lag peaks of three and zero entries. Tarp index sizes were
  5,774 and 5,837 keys, not index heap bytes. A separate run killed Store 3
  mid-transfer with 153,092,096 bytes staged. Restart removed the partial
  file and both catch-up and move passed again.
- **Split with pending intents:** the 1,424,168,537-byte seed carried the
  pending primary and both intents. The child committed without another
  prewrite and matched all 2,716 bulk records and their revisions. A
  separate Linux control injected a remote capacity rejection and used
  64 MiB free on the local staging filesystem (below the 256 MiB reserve)
  before and after the fence. It recovered the original ID after a durable
  fence reply was lost and leadership changed.
- **Quiesced restore:** the larger image of a format-1 cut was
  1,424,102,426 bytes and contained 2,719 records; the small range had
  one additional record. Two of three source voters were sealed; three
  isolated destination voters were initialized. Capture took 8.305 s.
  Independent ordered counts and digests agreed with live verification
  at 42.838 s from the start of restore. Cut age at that verdict was
  51.396 s. A guarded insert succeeded while isolated; the first
  successful Gateway read after restart without the cut mounted was at
  48.646 s. The VM had at least 17.10 GiB of sampled free space. This
  run predates [streamed logical backup and restore](operations.md#backup-and-restore-resource-limits);
  its timings do not qualify the new path or bound RTO. The smaller
  Compose restore also rejected extra, missing, and changed records
  before ingress.

In the loaded Gateway split, all assigned voters started online. The
1,424,168,140-byte seed took 12.945 s through the topology checks
against a 150 s wait budget. The metrics recorded one admission and no
stale proof rejects. The peak sampled staging size across any voter was
1,389,776 KiB; the VM free-space minimum was 11.92 GiB. Staging samples
do not include prepared Tarp generations. The 200 ms probes and their
400 ms deadlines were the same in the moving and unaffected ranges:

| Probe | Failed / attempted during split | Longest client success gap |
| --- | ---: | ---: |
| Unaffected Get | 0 / 63 | 0.253 s |
| Unaffected Scan | 0 / 63 | 0.254 s |
| Unaffected Apply | 9 / 35 | 3.504 s |
| Child Get | 22 / 24 | 12.641 s |
| Child Scan | 22 / 24 | 12.636 s |
| Child Apply | 22 / 22 | 12.987 s |

The gaps include cadence and latency and do not measure continuous
downtime. All 30 acknowledged writes and 2,716 bulk values and revisions
matched; the 31 error receipts were absent at reconciliation. A repeat
with competing local work was slower and affected more control writes;
the runs are not a controlled comparison with the older split. The
separate matched Direct and Gateway fault suites passed with zero lost
acknowledged writes and zero partial commits in their checked histories.
In the injected post-commit reply loss case, exact receipts reconciled the
effects; the Gateway API itself can still report unknown.

### Same-data rehearsal

A separate read-only comparison seeded 9,224 records once. Preseeded mode
rejected an empty fixture and did not add writes during the point probes.
After a split at `00000001a4` and relocation of the upper child's voter
from Store 2 to Store 4, independent ordered scans reproduced both bands'
exact key/value/revision digests. Both client paths completed all 30
offered point reads each before and after the move. This checks fixture
reuse and topology on one VM, not a matched write-capacity measurement.

### Remaining qualification

The [same-data procedure](../benchmarks/README.md#same-data-topology-comparison)
avoids reseeding, but the measured write windows above did not compare
the same history after relocation. No approved independent Linux fixture
with durable storage was available for this qualification. It still needs
three initial Store hosts and a fourth independent destination, recorded
devices and filesystem settings, a separate driver and receipt ledger,
and matching starting cuts and layout checks. Run each representative
write/scan mix for at least one hour near the supported size, through
multiple checkpoint and reclamation cycles. Run size-matched split,
catch-up, actual host loss and near-ceiling live restore. Keep free disk
above the [staging admission budget](operations.md#checkpoint-budgets-and-format)
plus space for concurrent generations. Treat scrape gaps, elections,
unsettled intent drain and missed offers as reasons to investigate or
lower the test envelope before ramping. Do not infer a production warning
threshold, placement or backup policy, sustained envelope or SLO from
these local measurements.

## Raw evidence and reproduction

The `capacity-4847930` capture retains `direct`, `gateway`, and `low-rate`
subdirectories. Each workload capture includes `workloads.log`, aligned
`windows.json`, `invalid-windows.json`, `prometheus-samples.json.gz`,
`resources.ndjson`, `images.json`, and `environment.txt`. The workload
records include initial/final layout, fixture inputs, and outcome details.
Raw fault checks are in `faults`, `fault-recheck`, and `fault-hint-fix`;
they are separate from the timed workload directories.

The `stream-checkpoint-native-catchup`, `stream-checkpoint-native-split`,
and `stream-checkpoint-native-interrupt` captures retain source markers,
test-only patches, per-Store metrics, volume samples, image IDs and
complete ordered-data verdicts. Reproduce the baseline and split with
the [large checkpoint drill](../deploy/compose/README.md#online-scale-out).
The `stream-checkpoint-native-wire` capture covers wire rejections.
The `stream-checkpoint-native-engine` capture covers the unresolved
intent restore. To reproduce the large engine control, set
`HITCH_MVCC_LARGE_CHECKPOINT=1` and run `TestLargePrimaryAndIntentRestoreBeforeResolution`
in `store/internal/mvcc` with room for three copies of the large shard.
The `capacity-large-split-probe` and `capacity-large-split-probe-r2` runs retain
attempt times, RPC outcomes, topology counters, and the successful receipt
verdict from the Gateway availability drill. Reproduce with
`HITCH_COMPOSE_LARGE_SPLIT_PROBE=1` in the Compose `split` case.

The `capacity-large-recovery-local` capture retains the interrupted seed
log, session-only harness, cut manifest, live and independent digest
verdicts, resource samples, and restore markers.
The `capacity-relocation-tooling` capture retains the topology operation,
pre- and post-move Catalog responses, the old driver's error, and the
validated Direct windows and raw scrapes for both placements.

Use the [runner commands](../benchmarks/README.md) with
`HITCH_WORKLOAD_DURATION=6s` at the recorded revision. For the control,
set `HITCH_WORKLOAD_OFFER_RATE=20` and
`HITCH_WORKLOAD_PROFILES=update-skew,overwrite-fixed,reservation-2pc,scan-under-write`.
The Prometheus collector verified all windows with three Direct and five
Gateway scrape targets and matched successful commit accounting to the
SDK observer or Gateway counters respectively.

The integrated capture is indexed under `integrated-roadmap/` in the
session evidence. `a479021-capacity-direct` and `a479021-capacity-gateway`
retain the workload and image inputs and all 32 aligned windows; replay
from raw scrapes reproduced both summaries byte-for-byte. The
`a479021-loaded-split-sampled`, `a479021-split`, `a479021-catchup`, and
`a479021-transfer-interrupt` captures preserve source markers, topology
and data verdicts, including staging observations. `a479021-faults`
contains separate fault histories. `a479021-backup` and
`a479021-large-live-restore` cover the isolated restores; the latter
includes the recorded test-only seed patch, cut manifest, live and
independent digest results, timing markers, and retained-volume inventory.
`capacity-readback-go-and-collector.log`,
`cb74c07-capacity-readback-gateway`, and
`cb74c07-linux-low-space-and-lost-reply.log` record the follow-up controls.
`preseeded-3-to-4-r3` and `rehearse-preseeded-workload.sh` retain the
same-data rehearsal, including driver inputs, topology requests, and
the independent digests before and after the move.
