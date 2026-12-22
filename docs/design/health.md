# Private HTTP probes

[Issue #219](https://github.com/anaregdesign/hitch/issues/219) defines the contract for Store and Gateway. Each command owns its listener. See the [role definitions](../glossary.md#private-health-probes).

## Glossary

| ID | Term | Meaning | Used by |
|---|---|---|---|
| H1 | probe | One HTTP request for process status | HP-01 |
| H2 | listener | Private TCP address reserved for probes | HP-01 |
| H3 | live | The local process can continue running | HP-02 |
| H4 | active | The process currently accepts work | HP-02 |
| H5 | drain | The permanent transition that stops new work | HP-02, HP-03 |
| H6 | check | One shared evaluation of required dependencies | HP-02, HP-03 |
| H7 | ready | Live, active, outside drain and passing the check | HP-02 |
| H8 | deadline | Exclusive time limit measured from check creation | HP-03 |
| H9 | cache | Last completed check result, reused for less than one second from completion | HP-03 |

## HP-01

Bind a dedicated listener on a private network. Keep its port out of public Services and Ingress.
No credentials are required. Only GET and HEAD on the exact paths `/livez` and `/readyz` are supported.
Other methods on these paths return 405 with `Allow: GET, HEAD`. Unknown paths including encoded alternatives return 404.
Every probe response has an empty body and `Cache-Control: no-store`. The listener has no application, metrics or diagnostic routes.

## HP-02

The live probe returns 204 when live, otherwise 503. The ready probe returns 204 when ready, otherwise 503.
During startup keep the active predicate false. During drain a live process returns 204 and 503 respectively.
After the listener closes, probes fail to connect. Keep any required storage or network access in the check.
Use fast local predicates for live and active. A responding listener is live. The Store needs only local admission and recovery. The Gateway additionally checks the Catalog.

## HP-03

The Gateway applies the following rules to its Catalog check.

Concurrent callers share one check and deadline (two seconds by default). A disconnected caller cannot cancel another caller's check.
A timeout returns 503 even if a late check returns success. Never overlap checks. Reuse success and failure through the cache.
Recheck the local predicates and drain state before accepting a result, including a cache hit. Drain cancels the check.
Call `Shutdown` before releasing dependencies. The check must honor context cancellation. A failed shutdown does not authorize releasing a resource still in use.

## HP-04

| Contract | Implementation comparison | Runtime check |
| --- | --- | --- |
| HP-01 | `TestLeanHealth` in each command’s `internal/health` package | `TestPrivateHealthConformance` uses the [Compose network](../../deploy/compose/README.md) and checks mTLS on the RPC port. |
| HP-02 | `TestLeanStoreHealth` and `TestLeanGatewayHealth` use each command’s handler. | `TestStoreProbesTrackLocalAdmissionWithoutQuorum` and `TestGatewayReadinessFollowsCatalogAvailabilityWhileRPCStaysUp` exercise live HTTP listeners. |
| HP-03 | The abstract scheduler models drain, overlap and expiry in milliseconds. | `TestDeadlineCoalescingCacheExpiryAndDrain` uses a virtual clock and checks the boundary to the nanosecond. |
| HP-04 | [Migrate the listener and success code](../operations.md#migrating-to-v0240) with the image. | The release workflow exercises Store and Gateway Pods in Kind. |

## Verification

- `Hitch.Health.ready_iff` characterizes success at the observation point for HP-02.
- `Hitch.Health.live_independent` excludes dependency checks and drain from liveness.
- `Hitch.Health.drain_sticky` preserves drain across every sequence of transitions.
- `Hitch.Health.no_overlap` rules out starting a second check in the abstract HP-03 scheduler.
- `Hitch.Health.expiry` makes the cache boundary exclusive.

HP-04 is checked by running `sh verify-differential.sh` in `formal` and `go test -race ./...` in each service module.
The comparison covers HP-01 and HP-02 in the Go handlers (60 Store cases and 120 Gateway cases including dependency failure). Timers, cancellation, HTTP transport and goroutine scheduling are tested separately.
The model assumes faithful observations of process state and elapsed time. Deployment isolation is an operator responsibility.
