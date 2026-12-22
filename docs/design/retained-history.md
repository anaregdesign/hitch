## Retention and record boundaries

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

