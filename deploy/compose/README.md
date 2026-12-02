# Local Hitch integration fixture

Run these commands from the repository root on a development workstation with Docker Compose and Go 1.26.11.

```sh
fixture_env=$(GOWORK=off GOTOOLCHAIN=go1.26.11 go run ./deploy/compose/pki.go)
sh deploy/compose/hitch-compose.sh "$fixture_env" build store-1
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build
sh deploy/compose/hitch-compose.sh "$fixture_env" ps
```

Each invocation of the PKI generator creates a private temporary directory, a unique Compose project, three independent Store credentials and an outbound test Gateway credential. The three Store containers use independent project-scoped data volumes and share the Store image. The wrapper uses the generated environment file even when the shell already has Compose project or fixture settings.

Connect to the Stores at `https://localhost:18441`, `https://localhost:18442` and `https://localhost:18443`. The fixture directory is the parent of `$fixture_env`. Trust its `ca.pem`, present `gateway/cert.pem` and `gateway/key.pem` for Gateway-authorized procedures, and present `store-2/cert.pem` and `store-2/key.pem` to exercise internal procedures as Store 2.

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

## Gateway and SDK

Start one Gateway for the basic SDK suite. Select both Gateways to exercise client failover.

```sh
sh deploy/compose/hitch-compose.sh "$fixture_env" build gateway-1
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build gateway-1 gateway-2
```

Configure the SDK with the fixture CA and `client/cert.pem` and `client/key.pem`. The Gateway origins are `https://localhost:18451` and `https://localhost:18452`. Each Gateway waits for catalog discovery before accepting connections. Use `stop gateway-1` and `start gateway-1` with the same fixture to test failover and recovery.

## Online scale-out

Once the three seed Stores are serving, add the fourth Store to the same project.

```sh
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build store-4
```

The fourth Store discovers the cluster from the seeds and exposes its port at `https://localhost:18444`. Present `operator/cert.pem` and `operator/key.pem` to the catalog topology RPCs. Register Store ID 4 with its in-cluster origin `https://store-4:8443` before requesting a replica move.

Run the online topology suite with a fresh fixture and both Gateways running.
The suite starts Store 4 as needed. It exercises split recovery after a missed
bootstrap and replica relocation while sending public read traffic.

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
integration test starts the source, fences it with the backup overlay, waits for
an interrupted transaction and a split, captures the stopped Store directories,
and restores the cut under the second fixture's incarnation. Keep the usual
fixture ports free before running it. Both sets of volumes are retained.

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

The backup overlay adds the `cluster-backup` command and stores the completed cut
in the project's `backup-data` volume. Set `HITCH_COMPOSE_BACKUP_CUT_ID` when
using that overlay. For a source with a joined fourth Store, include its stopped
data volume by setting `HITCH_COMPOSE_BACKUP_SOURCES=/sources/1,/sources/2,/sources/3,/sources/4`.
Set `HITCH_COMPOSE_RESTORE_VOLUME` to the source project's full `backup-data`
volume name when using the restore overlay.
