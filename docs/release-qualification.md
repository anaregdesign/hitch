# Hitch v0.1.0 qualification

## Release surface

- The Go SDK release is `github.com/anaregdesign/hitch/sdk@v0.1.0` and uses `github.com/anaregdesign/hitch/pb@v0.1.0`.
- Gateway and Store use Connect and mTLS. Ship the matching `v0.1.0` service images with those module versions. v0 releases can change the wire contract and persisted formats, including between patch releases.
- The [v0.1.0 release](https://github.com/anaregdesign/hitch/releases/tag/v0.1.0) records the source commit, tag-triggered workflow and image digests for `linux/amd64` and `linux/arm64`.
- Deploy using the [Kubernetes reference](../deploy/kubernetes/README.md) or use the same [environment-only configuration](configuration.md) on other hosts.

## Functional and fault tests

The one-Gateway Compose profile exercised the fixed-range Store API, maximum-size Apply, binary keys, namespace-qualified values, durability across a Store leader failure, restart, and rejection of prior-incarnation and incomplete snapshots. The two-Gateway profile exercised SDK reads and failover, ordered pagination, empty values, batch ordering, stale views and Keyspace isolation. The Flashlight fixture separately covered one-time grant consumption, unique account reservation, recovery, and a guarded index lookup. The topology tests split a key range under reads, restarted a missed replica, and moved a voter and leadership to a fourth Store. The transaction tests resolved a prepared primary after its range split, exercised a concurrent reservation, and rolled back an abandoned cross-shard transaction.

The SDK fault suite ran on three Stores and two Gateways. Recovery time starts at fault injection and ends after three consecutive successful cross-shard writes and receipt readbacks. The repetitions below ran in one Compose fixture with independent keys.

| Fault | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: |
| Isolate the minority Store | 1.547 s | 4.525 s | 4.505 s |
| Rejoin the minority and catch up | 1.807 s | 5.161 s | 4.295 s |
| Stop a Store | 1.256 s | 1.510 s | 1.319 s |
| Stop a Gateway | 1.717 s | 0.747 s | 0.676 s |

All 38 acknowledged fault-period writes reconciled with their exact receipt and revision. The three unknown outcomes had absent receipts at reconciliation. Nine pre-fault acknowledgements also survived. The tests observed zero partially committed batches or lost acknowledgements. In 12 deterministic cases, 1PC and 2PC requests lost the reply before forwarding or after confirmed commit. The SDK dispatched each Apply once. Confirmed operations were found by receipt and the deliberately unforwarded operations had no receipt. Use the [SDK receipt pattern](../sdk/README.md) to handle a real unknown outcome.

The isolated kind smoke ran Kubernetes v1.37.0 with Linux arm64 images. Two Gateway Deployments served through one Service. One Gateway went offline while reads continued through the other ready endpoint. A Store Pod came back ready with its original PVC and all acknowledged data. The drill covered process and Pod faults on one node.

## Operations and restore

On the operations fixture, Store metrics recorded a pending secondary, a leader election and transaction recovery. One Store and one Gateway rotated their leaf and trust bundle without restart. The test discarded a successful reply and recovered the active generation by repeating the same request. The TLS tests verified credential changes on new handshakes and disabled session resumption.

Under foreground traffic the physical ordering worker reported deferral after 420 acknowledged point reads in 30.772 seconds. When idle it unlinked 1,200,632 bytes with zero sampled Raft apply lag. All 256 values remained visible in ascending key order. The focused test also checked repeated ordering and cancellation.

The three-Store, one-Gateway recovery drill began with an outstanding two-phase transaction and a split. The final cut had three shards. The last acknowledged source write was 10.520 seconds old at shutdown. The restored cluster served its first read 1.008 seconds after starting Compose and verified a conditional write and the peer-incarnation fence after 1.178 seconds. The public scans matched the cut's ordered SHA-256 `aba5a698e7ee5d9539fea95c62277b9ef750705ef23a2722f2be7341db3e1865`. The same key bytes retained distinct values in two Keyspaces. Old revisions, read views and cursors were rejected. The restored Stores reopened without the artifact mount.

The drill rejected a backup without a quorum and a repeat capture into a completed destination. With separate copies it rejected a manifest declaring format 49 and a catalog image with a changed byte length. The completed source cut remained usable. The Raft storage check verifies that an unsupported format marker is preserved after startup rejects it. See the [operations guide](operations.md) and [Compose recovery drill](../deploy/compose/README.md#operations-and-recovery).

## Reproduce

Use Go 1.26.11 and Docker Compose on the development host. Each test suite starts from a fresh [Compose fixture](../deploy/compose/README.md). Start the three Store services and the listed Gateways before running the corresponding command. Stop each fixture before starting another one on the same ports.

| Suite | Environment variable pointing to the fixture `.env` | Command after `go -C <module> test -count=1 -v ./integration` |
| --- | --- | --- |
| One Gateway, Store protocol | `HITCH_COMPOSE_FIXTURE_ENV` | `-run '^TestFixedRangeStore$'` in `store` |
| Two Gateways, public SDK and Flashlight | `HITCH_COMPOSE_FIXTURE_ENV` | `-run '^Test(Gateway\|Flashlight)Compose$'` in `sdk` |
| Online topology on a fresh fixture | `HITCH_COMPOSE_TOPOLOGY_ENV` | `-run '^TestOnlineTopology$'` in `store` |
| Transaction recovery on a fresh fixture | `HITCH_COMPOSE_TXN_ENV` | `-run '^TestPercolatorCompose$'` in `store` |
| Two-Gateway fault histories and receipt reconciliation | `HITCH_COMPOSE_RELEASE_ENV` | `-run '^TestRelease(FaultHistories\|ReconcilesLostApplyReceipts)$'` in `sdk` |
| Performance baseline and held-out workloads | `HITCH_COMPOSE_BENCH_ENV` | `-run '^TestComposeBaseline$'` in `sdk` |

Use `GOWORK=off GOTOOLCHAIN=go1.26.11` for module-specific tests. For Kubernetes, run `./deploy/kubernetes/kind-smoke.sh` with Docker, kind, kubectl, Go and OpenSSL. To smoke-test the published artifacts, export the Store and Gateway digest references from the release as `HITCH_RELEASE_STORE_IMAGE` and `HITCH_RELEASE_GATEWAY_IMAGE`, then run `./deploy/compose/release-smoke.sh`. It pulls the OCI images using a fresh Docker client configuration, checks both platforms, fetches the tagged SDK in a clean Go module, writes and reads over mTLS, and verifies all values after restart.
