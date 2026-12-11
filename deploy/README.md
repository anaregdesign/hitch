# Hitch Deployment & Qualification Fixtures (`deploy`)

Use Compose for disposable integration fixtures and the Kubernetes reference
for manifest generation and Pod or node failover drills.

## Choosing a fixture

| Task | Starting point |
| --- | --- |
| Run local integration tests or rehearse backup and restore | [Compose fixture guide](compose/README.md) |
| Run the five local safety, gray-failure, overload, MVCC retention, and rolling-restart gates | [Tier 2 qualification](../docs/release-qualification.md#tier-2-distributed-kvs-safety-and-v060-release) |
| Render manifests or exercise Pod and node failover | [Kubernetes reference](kubernetes/README.md), [configuration](../docs/configuration.md), and [operations](../docs/operations.md) |
| Verify a published `v0.6.0` release | [Published-artifact gate](../docs/release-qualification.md#published-artifact-gate) and [workflow](../.github/workflows/qualify-published-artifacts.yml) |

## Subdirectories

- [`compose/`](compose/README.md) contains `pki.go` and `hitch-compose.sh` for isolated projects with disposable role-specific credentials and a cluster incarnation. Compose overlays cover local tests, online backup and isolated restore, benchmarks, and release smoke tests. `qualify-faults.sh` records matched Direct and Gateway fault histories. `qualify-tier2.sh` runs the five resilience gates.
- [`kubernetes/`](kubernetes/README.md) contains `render.sh` for the `store-only` and two-Gateway profiles and `--seeds` discovery, `verify.sh` for offline manifest checks, and `kind-smoke.sh` for scheduling, PVC restart, Gateway readiness, and worker-node drills in a disposable cluster.
- [`smoke.go`](smoke.go) is the shared standalone Go probe for 1PC/2PC writes and post-restart Direct and Gateway readback. `release-smoke.sh`, `online-backup-smoke.sh`, and the release workflow use digest-pinned images and checksummed public Go modules (`sdk@v0.5.0` and `pb@v0.7.0` for `v0.6.0`).

## Verification

- `Hitch.Operations.default_profiles_survive_one_store_failure` models client-path availability with one of three Stores lost and any configured Gateways healthy.
- `Hitch.Qualification.qualificationRequiresMatchedEvidence` requires each successful qualification to include a passing report for its planned fixture and artifact set.

The [Compose](compose/README.md) and [Kubernetes](kubernetes/README.md) drills
exercise actual processes, networking, data readback, and failover. The
[published-artifact gate](../docs/release-qualification.md#published-artifact-gate)
checks image and module identities and runs the release smoke probes.
