# Local Hitch integration fixture

Generate a fresh fixture for each independent test. Start with the three
Stores, then add Gateways or Stores when the chosen test requires them.

| Task | Procedure |
| --- | --- |
| Verify startup mismatches | [Bootstrap layout](#bootstrap-layout) |
| Compare client paths or inject faults | [Direct SDK and optional Gateway](#direct-sdk-and-optional-gateway) and [matched fault qualification](#matched-fault-qualification) |
| Test splits, relocation, or large checkpoints | [Online scale-out](#online-scale-out) |
| Rehearse physical ordering, backup, or restore | [Operations and recovery](#operations-and-recovery) |

Run these commands from the repository root on a development workstation with Docker Compose and Go 1.26.11.

```sh
fixture_env=$(GOWORK=off GOTOOLCHAIN=go1.26.11 go run ./deploy/compose/pki.go)
sh deploy/compose/hitch-compose.sh "$fixture_env" build store-1
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build
sh deploy/compose/hitch-compose.sh "$fixture_env" ps
```

Each invocation of the PKI generator creates a private temporary directory, a unique Compose project, separate Store credentials, and a test coordinator credential. The three Store containers use independent project-scoped data volumes and share the Store image. The wrapper uses the generated environment file even when the shell already has Compose project or fixture settings.

The fixture also enables [private HTTP probes](../../docs/design/health.md)
on port 8081 of each Store and Gateway. This port stays on the Compose network.
The conformance runner checks the probe responses, rejection of anonymous TLS on
the RPC port and authorized operator access to metrics.

Connect to the Stores at `https://localhost:18441`, `https://localhost:18442` and `https://localhost:18443`. The fixture directory is the parent of `$fixture_env`. Trust its `ca.pem`, use `coordinator/cert.pem` and `coordinator/key.pem` for SDK procedures, and use `store-2/cert.pem` and `store-2/key.pem` to exercise internal procedures as Store 2.

Run the fixed-range integration suite against a freshly generated fixture. It kills one Store and restarts the service containers while retaining their data.

```sh
HITCH_COMPOSE_FIXTURE_ENV="$fixture_env" GOWORK=off GOTOOLCHAIN=go1.26.11 go -C store test -count=1 -v ./integration
```

Use `stop` and `start` with the same environment file to keep the Store volumes during restart or failure tests involving a Store that hosts a leader replica.

```sh
sh deploy/compose/hitch-compose.sh "$fixture_env" stop store-1
sh deploy/compose/hitch-compose.sh "$fixture_env" start store-1
sh deploy/compose/hitch-compose.sh "$fixture_env" down
```

The final command removes the selected project's containers and network and preserves its data volumes.

## Bootstrap layout

Create a fresh fixture and build both images. The test starts one Store with a
different initial split and verifies that it cannot participate in the matching
quorum. It then changes the rejected Store's startup inputs and verifies that
the Store refuses to open its existing directory.

```sh
HITCH_COMPOSE_BOOTSTRAP_ENV="$fixture_env" GOWORK=off GOTOOLCHAIN=go1.26.11 \
  go -C store test -count=1 -v -run TestBootstrapLayoutMismatch ./integration
sh deploy/compose/hitch-compose.sh "$fixture_env" down
```

## Direct SDK and optional Gateway

Run `bash deploy/compose/conformance.sh` from the repository root with
the fixture ports available. It creates a private CA, three voters and
two Gateways. The same client tests run against Direct and Gateway.
The suite exercises transaction conflicts, lost replies, lease expiry,
reassignment and mTLS authorization. It stops the fixture and removes
only its own test volumes on exit.

The direct SDK uses the advertised Store origins `https://store-1:8443`, `https://store-2:8443`, and `https://store-3:8443`. Run it on the fixture network with the coordinator certificate and the fixture CA. The direct integration test exercises the Flashlight workload using three Stores.

```sh
test_dir=$(mktemp -d)
project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$fixture_env")
arch=$(docker version --format '{{.Server.Arch}}')
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" GOWORK=off go -C sdk test -c -o "$test_dir/direct.test" ./integration
docker run --rm --network "${project}_default" \
  -v "$(dirname "$fixture_env")/coordinator:/fixture/coordinator:ro" -v "$(dirname "$fixture_env")/ca.pem:/fixture/ca.pem:ro" -v "$test_dir/direct.test:/direct.test:ro" \
  -e HITCH_COMPOSE_DIRECT_PKI_DIR=/fixture golang:1.26.11-bookworm /direct.test -test.run '^TestFlashlightDirect$' -test.v
```

Start two Gateways to exercise the optional public endpoint and client failover.

```sh
sh deploy/compose/hitch-compose.sh "$fixture_env" build gateway-1
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build gateway-1 gateway-2
```

Call `sdk.NewGatewayClient` with the fixture CA and `client/cert.pem` and
`client/key.pem`. Use `https://localhost:18451` as `Endpoint` and
`https://localhost:18452` in `AdditionalEndpoints`. The Gateway verifies the
client certificate before selecting a matching `HITCH_GATEWAY_PRINCIPALS`
grant. Each Gateway has its own leaf certificate for the same outbound
coordinator ID. The Store checks `HITCH_STORE_KEYSPACE_GRANTS` independently.
The 32-byte `gateway-signing.key` is shared only by Gateways to authorize
resumption of prepared operations and Snapshots across restarts. Keep it
for the lifetime of the cluster and protect it like a private key.

| Credential directory | Role and scope in the fixture |
| --- | --- |
| `coordinator` | Direct SDK as `test-coordinator`. Includes `default` and `secondary`. |
| `client` | Gateway SDK as `test-client`. Both Gateways present `hitch://coordinator/test-client` to Stores. |
| `other-client`, `other-coordinator` | Gateway and Direct SDK as `test-other`. Restricted to `default` and unable to publish to `events`. |
| `operator` | Messaging administration as `test-operator` in `default`. Gateway uses a separate operator key for this principal. |

The `default` Keyspace provides Topic `events`, partition 0. Group
`workers` permits the three data principals. Groups `direct` and `gateway`
allow only `test-coordinator` and `test-client` respectively. The fixture
retains at most 1.5 MiB for up to one hour. For applications mount only
the required caller credential directory. Never mount the fixture root.
The `SubscribeMany` conformance test also uses two partitions of
`default/many-MODE` (Group `main`) and one of `secondary/peer-MODE` (Group
`extra`). Each mode, `direct` or `gateway`, has its own Topics with retention
until ACK. The test holds one delivery, parks and resumes another member,
and compares the unacknowledged event after disconnect and conditional
assignment release. Use a fresh project for each run.

Use `stop gateway-1` and `start gateway-1` with the same fixture to test failover
and recovery.

To verify published artifacts, set `HITCH_RELEASE_SDK_VERSION` to the published SDK tag's version and set `HITCH_RELEASE_STORE_IMAGE` and `HITCH_RELEASE_GATEWAY_IMAGE` to their GHCR digest references. Set `HITCH_RELEASE_PB_VERSION` to the matching Protobuf module version. Run `./deploy/compose/release-smoke.sh` to verify a direct write and restart, then read the acknowledged values through the Gateway, and `./deploy/compose/online-backup-smoke.sh` to verify online `hitch-cluster-backup`, `hitch-verify-restore`, and fresh-incarnation restore readback.

Run the [published-artifact gate](../../docs/release-qualification.md#published-artifact-gate)
to qualify a published release, or run `bash deploy/compose/qualify-tier2.sh ./tier2-evidence`
to execute the five local [Tier 2 safety and resilience gates](../../docs/release-qualification.md#tier-2-distributed-kvs-safety-and-release).
See [`deploy/README.md`](../README.md) for an overview of all deployment fixtures.
The smoke entrypoint works with both GNU and
BSD `mktemp` and removes only its disposable Compose project and volumes.

### Matched fault qualification

With the fixture ports free, run `bash deploy/compose/qualify-faults.sh both NEW_EVIDENCE_DIRECTORY`
from a clean source revision. The runner needs `jq`; use `direct` or `gateway` to
rerun one path without counting it as a matched result. Each path gets fresh
Store volumes and credentials. It runs the same reservation/receipt and
ordered traversal cases and a separate Flashlight compatibility case.

The Direct SDK and the actual Gateway processes run on the test host. A test-only
mTLS bridge maps advertised origins to the Compose Stores without changing
shard placement or simulating Store responses. It can drop a reply before
forwarding or after a durable phase. Store-to-Store Raft traffic stays on the
Compose network. The backup case verifies role separation (`BackupAdminService`
denial to coordinator credentials) and confirms that running online `cluster-backup`
does not interrupt reused coordinator connections or foreground writes.

Keep the evidence directory: it contains the source revision, fixture
incarnations, leader placement, request/decision traces, recovery times and
process logs. The runner fails on a skipped or missing case. This is a local
fault drill, not multi-host qualification or a published-artifact smoke.

## Online scale-out

Once the three seed Stores are serving, add the fourth Store (or up to six
Stores via `store-4`, `store-5`, and `store-6`) to the same project. Default
`up -d` still starts only the three seed Stores (`HITCH_STORE_TRAFFIC_SPLIT_MODE=off`).

```sh
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build store-4
# Or start all three scale-out Stores (https://localhost:18444..18446):
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build store-4 store-5 store-6
```

Additional Stores discover the cluster from the seeds and expose ports
`https://localhost:18444` (`store-4`), `https://localhost:18445` (`store-5`),
and `https://localhost:18446` (`store-6`). Present `operator/cert.pem` and
`operator/key.pem` to the catalog topology RPCs. Register each Store ID (`4`,
`5`, `6`) with its in-cluster origin (`https://store-4:8443`..`https://store-6:8443`)
before requesting a replica move or listing it in `destination_stores`.

`pki.go` also generates a dedicated `split-controller/` client key pair mounted
read-only at `/etc/hitch/split-controller` on `store-1..store-6`. To opt into
traffic-based split recommendations or automatic split execution in local
Compose benchmarking without altering the default `compose.yaml` (`off`), layer
`deploy/compose/split-execute.yaml` (`HITCH_STORE_TRAFFIC_SPLIT_MODE=${HITCH_STORE_TRAFFIC_SPLIT_MODE:-execute}`)
and optionally `deploy/compose/store-cpus.yaml` (`HITCH_BENCHMARK_STORE_CPUS=1.5`,
`HITCH_BENCHMARK_GATEWAY_CPUS=2.0`) for matched single-host CPU envelopes.

Run the online topology suite with a fresh fixture and both Gateways running.
The suite starts Store 4 as needed. It verifies pre-fence deferral with a
voter down, identical-ID reconciliation after restart, the Scan continuation
across a split, and replica relocation while sending public read traffic.

```sh
HITCH_COMPOSE_TOPOLOGY_ENV="$fixture_env" GOWORK=off GOTOOLCHAIN=go1.26.11 go -C store test -count=1 -run TestOnlineTopology ./integration
```

Use a fresh fixture with both Gateways for distributed transactions. This suite
prewrites a transaction, splits its primary shard, and completes the
transaction through the child shard. It also checks recovery of an abandoned
transaction.

```sh
HITCH_COMPOSE_TXN_ENV="$fixture_env" GOWORK=off GOTOOLCHAIN=go1.26.11 go -C store test -count=1 -run TestPercolatorCompose ./integration
```

For a large checkpoint drill, use a fresh, disposable Store-only fixture for
each case. Leave room for several copies of a 1.33 GiB logical dataset in the
Store data and journal volumes. On Docker Desktop check free space inside the
VM, not only on the host. `catchup` stops a voter during fill, verifies data
with a quorum that needs that voter, then replaces a voter with a new Store 4
learner and verifies that Store 4 serves. `split` verifies a seed above 1.25 GiB
with all assigned voters online for admission, then commits a transaction
prepared on the parent without prewriting again. Both cases
compare all ordered data and revisions, verify terminal primary decisions,
and sample per-Store checkpoint metrics.

```sh
HITCH_COMPOSE_LARGE_CHECKPOINT_ENV="$fixture_env" \
  HITCH_COMPOSE_LARGE_CHECKPOINT_CASE=catchup \
  GOWORK=off GOTOOLCHAIN=go1.26.11 go -C store test -count=1 -timeout 13m -v -run '^TestLargeCheckpointCompose$' ./integration
```

Repeat with `HITCH_COMPOSE_LARGE_CHECKPOINT_CASE=split` on the second fixture.
These are local topology drills, not a production capacity claim.

To sample Gateway availability during the large split, also build `gateway-1`
and set `HITCH_COMPOSE_LARGE_SPLIT_PROBE=1` for the split case. The test
starts that Gateway without recreating the Stores. It issues paced point
reads, single-record Scans and uniquely keyed conditional writes against the
child range and an unaffected control range, with a 400 ms deadline per call and a
200 ms pause between calls in each stream. This run measures live traffic
instead of holding a prepared primary open through the split; run plain
`split` separately for the pending-intent drill. Keep the verbose log: it records
each attempt, maximum gaps between successful replies around the split,
and readback of acknowledged and ambiguous writes. The gaps include probe
cadence and client latency; they are not exact continuous downtime.

## Operations and recovery

Use a fresh fixture with the Stores and Gateway 1 running to check operator-only
metrics, live leaf and trust-bundle rotation, election and intent recovery.
The suite replaces the staged fixture files and stops one Store before starting
it again. Use a new fixture for another run.

```sh
HITCH_COMPOSE_OPS_ENV="$fixture_env" GOWORK=off GOTOOLCHAIN=go1.26.11 \
  go -C store test -count=1 -v -run TestOperationalSurfaces ./integration
```

On a separate fresh fixture, check the scheduler while serving foreground
reads, then confirm it completes work when idle and preserves all values in
physical key order. Allow at least two 30-second scheduler intervals.

```sh
HITCH_COMPOSE_SORT_ENV="$fixture_env" GOWORK=off GOTOOLCHAIN=go1.26.11 \
  go -C store test -count=1 -v -run TestPhysicalOrderingCompose ./integration
```

For a recovery drill, create two new fixtures and build their images. The
integration test starts the source, leaves a pending pre-cut 2PC transaction and
splits a shard while foreground writes continue, captures an online consistent cut
over operator mTLS with the backup overlay (`cluster-backup`), and restores the cut
under the second fixture's incarnation. The restore overlay uses an internal-only
network and publishes no Store or Gateway ports. The drill runs `restore-verify`
there, exercises mismatches and issues an isolated conditional write before
explicitly reopening the client paths. Keep the usual fixture ports free before
running it. Both sets of volumes are retained.

```sh
source_env=$(GOWORK=off GOTOOLCHAIN=go1.26.11 go run ./deploy/compose/pki.go)
restore_env=$(GOWORK=off GOTOOLCHAIN=go1.26.11 go run ./deploy/compose/pki.go)
for env_file in "$source_env" "$restore_env"; do
  sh deploy/compose/hitch-compose.sh "$env_file" build store-1 gateway-1
done
HITCH_COMPOSE_BACKUP_SOURCE_ENV="$source_env" HITCH_COMPOSE_BACKUP_RESTORE_ENV="$restore_env" \
  GOWORK=off GOTOOLCHAIN=go1.26.11 go -C store test -count=1 -v -run TestClusterBackupCompose ./integration
sh deploy/compose/hitch-compose.sh "$source_env" down
sh deploy/compose/hitch-compose.sh "$restore_env" down
```

The backup overlay adds the `cluster-backup` service and stores the completed cut
in the project's `backup-data` volume using `operator/` mTLS credentials against
`HITCH_STORE_SEEDS` while all Stores stay online. Set `HITCH_COMPOSE_BACKUP_CUT_ID`
when using that overlay. Set `HITCH_COMPOSE_RESTORE_VOLUME` to the source project's
full `backup-data` volume name when using the restore overlay (`restore.yaml` keeps
`store-1..store-6` on an internal-only network with `HITCH_STORE_TRAFFIC_SPLIT_MODE=off`
until live verification completes).

## Verification

- `Hitch.Health.head_get` gives GET and HEAD equivalent status codes.

- `Hitch.Documentation.Deployment.compose_down_preserves_volume_unless_own_project_requests_removal` scopes modeled volume removal to the selected Compose project when explicitly requested.
- `Hitch.Topology.boot_mismatch_cannot_reopen_or_vote` rejects reopening or voting with a mismatched bootstrap layout.
- `Hitch.Operations.gateway_failure_behavior` describes what each client path requires when one Store and one Gateway are lost.
- `Hitch.Operations.Backup.opening_restore_requires_verified_live_check` gates modeled restore ingress on successful live verification.

The wrapper and Docker Compose perform the actual project and volume operations.
Use the disposable [bootstrap](../../store/integration/bootstrap_test.go),
[topology](../../store/integration/topology_test.go), and
[backup](../../store/integration/backup_test.go) tests for network, persistence,
and restore observations.
