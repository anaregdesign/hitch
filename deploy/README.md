# Hitch Deployment & Qualification Fixtures (`deploy`)

`deploy/` contains Hitch's local Docker Compose test/smoke fixtures, production-oriented Kubernetes manifest renderer and Kind harness, and the shared public/direct smoke probe (`smoke.go`).

## Subdirectories

| Path | Target environment | Key entrypoints & purpose |
| --- | --- | --- |
| [`deploy/compose/`](compose/README.md) | Local development, integration tests, Tier 2 resilience gates, and published-artifact smoke checks | • `pki.go` + `hitch-compose.sh`: generates a disposable mTLS CA, per-role leaf certificates (`store`, `gateway`, `coordinator`, `client`, `operator`), cluster incarnation, and isolated Compose project.<br>• `compose.yaml`, `backup.yaml`, `restore.yaml`, `benchmark.yaml`, `release.yaml`: 3–4 Store + 2 Gateway overlays for integration, quiesced backup/restore, benchmarks, and digest-pinned release checks.<br>• `qualify-faults.sh`: matched `direct` and `gateway` fault-injection history runner.<br>• `qualify-tier2.sh`: 5-gate Tier 2 safety, gray-failure, overload, MVCC retention, and rolling-restart qualification suite.<br>• `release-smoke.sh`: pulls digest-pinned GHCR images and checksummed public Go modules (`sdk@v0.3.0`, `pb@v0.5.0`), verifies 1PC/2PC writes, restarts all Stores, and reads back via Direct SDK and Gateway. |
| [`deploy/kubernetes/`](kubernetes/README.md) | Kubernetes StatefulSet/Deployment reference manifests & multi-node Kind HA drills | • `render.sh`: renders `HITCH_KUBE_PROFILE=store-only` (default) or `gateway` (2 Gateways + `/readyz` + anti-affinity) manifests with 1-Pod-per-StatefulSet Store voters, `ReadWriteOnce` PVCs, headless Raft peer DNS, and `--seeds` discovery.<br>• `verify.sh`: validates rendered manifest invariants offline.<br>• `kind-smoke.sh`: provisions a disposable 1-control-plane + 3-worker Kind cluster and exercises scheduling anti-affinity, Store leader Pod restart on its PVC, Gateway isolation/readiness failover, and worker-node loss across both profiles. |
| [`deploy/smoke.go`](smoke.go) | Shared Go smoke probe | Standalone binary compiled against `github.com/anaregdesign/hitch/sdk` and `pb` by `release-smoke.sh`, `kind-smoke.sh`, and `.github/workflows/qualify-published-artifacts.yml` to verify 1PC/2PC writes and post-restart Direct/Gateway readback. |

## Choosing a fixture

- **Iterating on `store`, `sdk`, or `gateway` locally:** use [`deploy/compose/README.md`](compose/README.md) (`pki.go` + `hitch-compose.sh`) or run `bash deploy/compose/qualify-tier2.sh ./tier2-evidence`.
- **Preparing a Kubernetes deployment or running Pod/node failover drills:** use [`deploy/kubernetes/README.md`](kubernetes/README.md) (`render.sh` and `kind-smoke.sh`), alongside [`docs/configuration.md`](../docs/configuration.md) and [`docs/operations.md`](../docs/operations.md).
- **Verifying published `v0.4.0` release artifacts:** see [`docs/release-qualification.md`](../docs/release-qualification.md#published-artifact-gate) and [`.github/workflows/qualify-published-artifacts.yml`](../.github/workflows/qualify-published-artifacts.yml).
