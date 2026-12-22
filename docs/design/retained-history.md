# Retention and record boundaries

[H-RET-01 through H-RET-03](online-topics.md) use distinct byte units.

| ID | Term | Definition | Requirement |
| --- | --- | --- | --- |
| HR1 | retained bytes | Sum of encoded TopicEvent sizes over the live offset interval, excluding repeated-field framing | H-RET-01, H-RET-02 |
| HR2 | history page | Contiguous immutable event rows in a bounded backup record | H-RET-01, H-RET-03 |
| HR3 | protected suffix | Interval from the earliest outstanding protected position or dead letter to Next | H-RET-02, H-RET-03 |

Keep a quota of one byte through 64 MiB per partition. A 4 MiB budget
can admit several smaller transfers. Each source queue and transfer is
still bounded by 1536 KiB. A publication payload remains at most 512 KiB.
Admission reserves all protected obligations first. Unopened protected
Groups pin offset zero. Only replay history below the protected floor can
be reclaimed. An exact fit succeeds. One more byte with no reclaimable
prefix keeps the source obligation pending. A rejected or replayed
transfer cannot spend a second reservation.

Each immutable Topic row stores its starting byte position modulo 2^32.
Subtract it from the tail to find the remaining bytes on a trim. The
live interval is at most 64 MiB, so wrap does not introduce ambiguity.
Only the changed prefix references and newly admitted suffix enter Raft.
Retired rows remain subject to the existing snapshot pin and paged GC.

The Store reads each event separately. Authoritative operations can
materialize one complete partition state. At most two expanded partition
operations per process may enter this stage concurrently, separately from
source reservations and the ordinary stream and check budgets. This
bounds concurrency. Decoding and inspecting history still incur work
proportional to the retained interval. The byte quota does not bound RSS.

Large logical backup values start with a metadata record carrying the
oldest offset and retained byte count. Subsequent pages carry complete
events under the same key and commit timestamp. Consume them in order
with bounded memory, reject gaps, wrong byte positions, duplicate pages
and incomplete series before publication. No single page changes a
cursor. Fresh initialization is required for the new Store format.


## Verification

- `Hitch.TopicLifecycle.admitted_capacity` bounds a successful append by its configured quota.
- `Hitch.TopicLifecycle.protected_preserved` keeps the protected suffix in a successful result.
- `Hitch.TopicLifecycle.rolling_length` recovers the exact byte count across an unsigned wrap.

| ID | Proven in Hitch.TopicLifecycle | Tested in Go |
| --- | --- | --- |
| H-RET-01 | admitted_capacity, rolling_length | TestRetentionPages, TestRetentionTransferLimits |
| H-RET-02 | protected_preserved | TestLeanRetention (72 cases), TestProtectedSaturationAndReceiptReplay, TestRelayRotatesPastFullOffersAtCapacity |
| H-RET-03 | protected_preserved, rolling_length | TestMessagingReclaimAndAppendShareRevision, TestMessagingGroupRowsAndPinnedBackupAcrossPagedGC, TestRetentionPages |

**Tested** on a local macOS process, GOMAXPROCS=4, using
`go test -c ./store/internal/mvcc` then
`/usr/bin/time -l ./mvcc.test -test.run '^TestRetentionPages$' -test.v`.
A single hot key, 4 MiB budget and an unopened protected Group retained
4,096,968 bytes in ten 400 KiB writes in 119 ms. All 32 further offers
were refused in 1.15 ms by the in-memory transition. Reading and ACKing
ten offsets from the decoded restored state took 0.125 ms. Process
peak RSS was 86,540,288 bytes including the test's full input, bad
backups, duplicate records and assertion copies. One observation only.

**Assumed** local durable Tarp commits and a consistent export pin.
**Unverified** production RSS, sustained throughput and catch-up time
over a network under this workload. The replay measurement excludes
quorum, decoding, disk and consumer work.

### Online Topic definitions

An active backup pin excludes new Topic changes and an undecided Topic
change excludes a fresh pin. Each logical shard stream includes the same
committed Registry, when present, in private 256 KiB blocks ahead of
the first Topic row. Blocks carry a byte offset in a separate record
family. They bind the original bootstrap policy digest, entries, deletion
tombstones, serial and operation receipts. Their order and bytes enter
the logical and file digests. Capture and restore reject incomplete,
pending, inconsistent or mixed registries, even on an empty shard.

Validate the Registry on a private policy copy before admitting restored
Group positions. Recreate durable copies in each shard and publish the
Catalog copy with the timestamp floor, keeping the new incarnation.
The original bootstrap policy must still be supplied. See
`TestTopicRegistryCut` and `TestBootstrapTopicDecisions`.
