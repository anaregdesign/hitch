# Explicit SDK snapshots

[Issue #119](https://github.com/anaregdesign/hitch/issues/119) defines an
explicit reader over one Keyspace. The Go SDK exposes this through
`Keyspace.OpenSnapshot(ctx, ttl)`. Choose a whole number of milliseconds
from 1 ms through 60 s. Acquisition consumes part of this budget. Keep the
same handle for every point read, batch and page belonging to one result.

Both constructors use this API. The Catalog records owner, Keyspace,
timestamp and expiry. A Gateway returns an authenticated opaque token to
the SDK. Any authorized replica with the same signing key reconstructs the
read context, validates the Keyspace and asks Store to check the lease.
Changing replicas preserves the original deadline. A closed or expired
snapshot cannot be refreshed in place. Discard partial results and open
a new snapshot if the operation can restart.

```go
func readCatalog(ctx context.Context, space *sdk.Keyspace) (rows []*sdk.Record, err error) {
    view, err := space.OpenSnapshot(ctx, 30*time.Second)
    if err != nil {
        return nil, err
    }
    defer func() {
        release, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
        defer cancel()
        err = errors.Join(err, view.Close(release))
    }()
    request := &sdk.ScanRequest{Limit: 64}
    for {
        page, err := view.Scan(ctx, request)
        if err != nil {
            return nil, err
        }
        rows = append(rows, page.Records...)
        if len(page.NextPageToken) == 0 {
            return rows, nil
        }
        request.PageToken = page.NextPageToken
    }
}
```

The example
collects a small catalog in memory. Stream larger outputs to private staging
and publish only after the last page succeeds. An empty page can still have
a continuation. The continuation authenticates the underlying cursor with
a per-handle secret. Changing handles, bounds or Keyspace invalidates it.

`Snapshot.Get` preserves absence. `Snapshot.BatchGet` accepts up to 128
keys and preserves order, duplicates and missing results across shards.
The 4 MiB logical request and reply limits still apply. Explicit reads reject
ordinary ReadView input and emit no ReadView. The handle has no mutation
or renewal method. No operator privileges or Gateway route are required.

A failed or canceled call produces no page. Retry a transient error on the
same handle while it is valid. On `errors.Is(err, sdk.ErrSnapshotExpired)`,
discard partial results and start the whole operation again if appropriate.
`Close(ctx)` immediately stops local reads and attempts early release. A
failed release can be retried. The Catalog can collect expired holds even
when the client has disappeared.

## Scope and ordering

[Issue #121](https://github.com/anaregdesign/hitch/issues/121) requires a
publication barrier for both `OpenSnapshot` and `BeginOnlineBackup`. A
Catalog pin protects history while the barrier runs. Return success only
after every participating data owner has ordered a durable read fence at
or above the cut. Check the exact shard generation and range, then confirm
the routing cover and live pin through the Catalog quorum. Use bounded
parallelism. An unavailable owner, changed route or expired pin prevents
success. Retrying a live ID repeats the barrier at the original cut.
Partial fences remain safe and a pending hold expires under its own lease.

For example, an already allocated write can pause before its Raft proposal.
If the open returned before fencing that shard, an ordinary Get could
observe the old value after the open and a later Snapshot.Get could include
the delayed write. At ordered apply, reject delayed 1PC timestamps at or below
the fence. A future prepare must also choose a higher minimum. A previously prepared intent can still belong to
the cut. Keep it protected and resolve its exact primary decision before
exposing the affected data. Waiting for a timestamp bucket alone cannot
close this race.

1. The Catalog leader orders a fresh timestamp above the reservation high
   water and replicates a fixed-duration hold in the same command. Unused
   lower allocation slots are drained following the backup cut protocol.
   The hold binds incarnation, authenticated coordinator ID, Keyspace,
   16-byte nonce, timestamp and expiry. Retrying a live open does not
   extend it. Reusing an ID after release produces a distinct timestamp.
2. The Catalog allows up to 256 active readers in addition to the operator
   backup quota. Readers have separate persisted entries and no renewal
   path. The minimum of both families caps history collection across all
   shards. This conservatively retains history outside the selected Keyspace.
   GC allocates its candidate before checking the current hold, so a newer
   open is above the candidate and an older open is included in the check.
3. The shard leader obtains a Catalog quorum check, including the authenticated
   owner. A remote leader uses the registered Store-only internal endpoint.
   It orders a read fence at the same timestamp or uses a quorum read barrier
   if an equal or greater fence has already applied. Pinning rechecks the
   current target, range, floor and fence under the apply lock and drains
   pending state before taking a private Tarp snapshot. Concurrent reads at
   the same timestamp hold independent pins.
4. MVCC selects versions at or before the cut. Existing intents require
   authoritative primary decisions. An unresolved intent cannot be treated
   as an absence. Recheck the Catalog and exact owner before returning.
   A stale route can be refreshed using the original cut. Missing history,
   invalid credentials, an unavailable quorum or a changed incarnation
   cannot trigger a current read or a new timestamp.
5. The SDK bounds reads with a local monotonic deadline measured from
   before the open RPC. A Store also bounds each call by the remaining
   Catalog budget. The replicated expiry uses Catalog Unix milliseconds
   and requires a reliable clock across leadership changes. A clock before
   issuance causes rejection. Clock skew can shorten useful lifetime and
   delayed cleanup can retain data longer. Local expiry never renews.

## Verification

- `Hitch.Snapshot.missingOwnerFence` exhibits delayed admission into an unfenced cut.
- `Hitch.Snapshot.noLateWrite` classifies new writes and protected resolutions.
- `Hitch.Snapshot.barrierStable` freezes the settled history against new admissions.
- `Hitch.Snapshot.changedRoute` prevents publication under stale coverage.

- `Hitch.Snapshot.fixedExpiry` prevents extension past the opening deadline.
- `Hitch.Snapshot.closeStopsReads` excludes a released reader.
- `Hitch.Snapshot.gcBeforeOrAfter` accounts for the reader in the common retention floor.
- `Hitch.Snapshot.crossShard` protects the same historical cut across participants.

[Hitch.Snapshot](../../formal/Hitch/Snapshot.lean) proves fixed expiry,
rejection after close or rebinding, protection by the common floor, and
cross-shard stability when committed history is ordered, older intents
have authoritative decisions and fences exclude later low timestamps.
The model assumes trustworthy time and quorum semantics.

```sh
(cd formal && lake build Hitch.Snapshot)
go test -race -count=1 -run '^TestExplicitSnapshot' ./sdk ./store/internal/catalog ./store/internal/mvcc ./store/internal/node
```

The tests exercise the SDK over mTLS, separate shard leaders, rejection
of an operator and forged scopes, Catalog restore, fixed expiry, GC, split
seed transfer, delete and recreation. The cluster and SDK tests use
separate fixtures. They do not measure production throughput.
