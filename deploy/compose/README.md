# Local Hitch integration fixture

Run these commands from the repository root on a development workstation with Docker Compose and Go 1.26.11.

```sh
fixture_env=$(GOWORK=off GOTOOLCHAIN=go1.26.11 go run ./deploy/compose/pki.go)
sh deploy/compose/hitch-compose.sh "$fixture_env" build store-1
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build
sh deploy/compose/hitch-compose.sh "$fixture_env" ps
```

Each invocation of the PKI generator creates a private temporary directory, a unique Compose project, three independent Store credentials and an outbound test Gateway credential. The three Store containers use independent project-scoped data volumes and share the Store image. The wrapper uses the generated environment file even when the shell already has Compose project or fixture settings.

Connect to the Stores at `https://localhost:18441`, `https://localhost:18442` and `https://localhost:18443`. The fixture directory is the parent of `$fixture_env`. Trust its `ca.pem`, present `gateway/cert.pem` and `gateway/key.pem` for Gateway-authorized procedures, and present `store-2/cert.pem` and `store-2/key.pem` to exercise Store peer authorization as Store 2.

Run the fixed-range integration suite against a freshly generated fixture. It kills one Store and restarts the service containers while retaining their data.

```sh
HITCH_COMPOSE_FIXTURE_ENV="$fixture_env" GOWORK=off GOTOOLCHAIN=go1.26.11 go -C store test -count=1 -v ./integration
```

Use `stop` and `start` with the same environment file to keep the Store volumes during restart or leader failure tests.

```sh
sh deploy/compose/hitch-compose.sh "$fixture_env" stop store-1
sh deploy/compose/hitch-compose.sh "$fixture_env" start store-1
sh deploy/compose/hitch-compose.sh "$fixture_env" down
```

The final command removes the selected project's containers and network and preserves its data volumes.

## Gateway and SDK

Start one Gateway for the basic SDK suite. Select both Gateways to exercise client failover.

```sh
sh deploy/compose/hitch-compose.sh "$fixture_env" build gateway-1
sh deploy/compose/hitch-compose.sh "$fixture_env" up -d --no-build gateway-1 gateway-2
```

Configure the SDK with the fixture CA and `client/cert.pem` and `client/key.pem`. The Gateway origins are `https://localhost:18451` and `https://localhost:18452`. Each Gateway waits for catalog discovery before accepting connections. Use `stop gateway-1` and `start gateway-1` with the same fixture to test failover and recovery.
