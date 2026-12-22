# Kubernetes reference deployment

| `HITCH_KUBE_PROFILE` | Use | Resources |
| --- | --- | --- |
| `store-only` (default) | Trusted Direct SDK workloads | Three Store voters with no Gateway Service, Deployment, or credential references. |
| `gateway` | Public Gateway access | The same Store voters plus two Gateway Deployments with distinct TLS Secrets and a shared TCP Service. |

Follow [Render the manifests](#render-the-manifests) to generate a deployment,
or run the [isolated Kind smoke test](#run-the-isolated-kind-smoke-test) to
exercise scheduling and failover in a disposable cluster.

Each Store runs in its own StatefulSet with one Pod, a separate `ReadWriteOnce`
PVC and a TLS Secret.
A shared headless Service advertises Store DNS names for Raft transport before
readiness so the catalog Raft group can form a quorum during startup. Each
Gateway provides a ready endpoint behind the shared TCP Service.
The Gateway certificates share the public Service DNS name and each carries a
different Hitch Gateway URI SAN. Required anti-affinity separates the three
Store voters and, separately, the two Gateway Pods by `kubernetes.io/hostname`.
Plan for at least three eligible schedulable hosts with suitable storage and
resources; a Gateway may share a host with a Store. With fewer hosts the extra
replica remains unscheduled. Choose independent failure domains and durable
storage for HA; three kind nodes on one machine are not three physical hosts.

Each Store and Gateway Pod serves private HTTP probes on port 8081.
The templates set `HITCH_STORE_HEALTH_ADDR` and `HITCH_GATEWAY_HEALTH_ADDR`
respectively. Startup and liveness probes request `/livez`. Readiness probes
request `/readyz` every two seconds with a three-second timeout. The Services
expose only the mTLS RPC port, 8443. Restrict Pod port 8081 to the deployment
network and keep it out of Ingress.

The Store becomes ready after local recovery and RPC admission, including
before quorum. The Gateway checks the Catalog over mTLS on demand and shares
results for less than a second. A failed check withdraws Gateway readiness
without restarting the process or closing the RPC listener. See the
[status codes and migration steps](../../docs/operations.md#gateway-readiness).

## Render the manifests

Set `HITCH_CLUSTER_INCARNATION` to the 32 hexadecimal digits of a new
cluster incarnation. Preserve it for the lifetime of the cluster. Set
`HITCH_KUBE_NAMESPACE` to an existing namespace, or use the default `hitch`.
The Stores' PVCs use the cluster's default StorageClass. Set
`HITCH_KUBE_STORE_SIZE` to replace the default `1Gi` fixture request and
`HITCH_KUBE_CLUSTER_DOMAIN` if DNS uses a suffix other than `cluster.local`.

The PVC request is not a storage budget. Multi-chunk format-13 shard checkpoints
and split/merge streams transfer in bounded verified chunks, separate from disk
capacity. Use the [versioned Store capacity preflight](../../docs/operations.md#store-capacity-preflight)
to size each claim for live and retained records, journal/checkpoint files,
staging and overlapping Tarp generations. Check actual usable space on each
mounted filesystem and its backing storage before topology or recovery work;
changing a render input does not expand an already bound claim. See
[`deploy/README.md`](../README.md) for an overview of the Compose and Kubernetes fixtures.

Prepare the TLS Secrets below. Each Store Secret contains `cert.pem`, `key.pem`
and `ca.pem` and its certificate supports client and server authentication.
Each optional Gateway Secret also contains `coordinator-cert.pem` and
`coordinator-key.pem` for its independent client-auth key pair and
`signing.key` containing the same 32 random bytes in both Gateway Secrets.
Generate the signing key once, keep it separate from TLS keys and preserve
it across replica replacements and TLS rotations. Each Gateway can then
authorize the other replica's operation and Snapshot tokens. Mount all six
files together as one read-only credential revision.
See the [Hitch configuration](../../docs/configuration.md).

| Secret | Instance URI SAN | Server DNS SAN | Outbound URI SAN |
| --- | --- | --- | --- |
| `hitch-store-1-tls` | `hitch://store/1` | `hitch-store-1-0.hitch-store-peer.hitch.svc.cluster.local` | Store leaf |
| `hitch-store-2-tls` | `hitch://store/2` | `hitch-store-2-0.hitch-store-peer.hitch.svc.cluster.local` | Store leaf |
| `hitch-store-3-tls` | `hitch://store/3` | `hitch-store-3-0.hitch-store-peer.hitch.svc.cluster.local` | Store leaf |
| `hitch-gateway-1-tls` | `hitch://gateway/gateway-1` | `hitch-gateway.hitch.svc.cluster.local` | `hitch://coordinator/kind-smoke-public` |
| `hitch-gateway-2-tls` | `hitch://gateway/gateway-2` | `hitch-gateway.hitch.svc.cluster.local` | `hitch://coordinator/kind-smoke-public` |

The renderer grants the `default` and `secondary` Keyspaces. The Store-only
example uses `hitch://coordinator/kind-smoke-sdk`. The Gateway example accepts
`hitch://client/kind-smoke-public` and keeps the corresponding coordinator keys in
the Gateway Secrets. Change both `HITCH_STORE_KEYSPACE_GRANTS` and
`HITCH_GATEWAY_PRINCIPALS` to match the identities and Keyspaces of your
deployment. Group administration requires a separate operator mapping. `render.sh --seeds` prints the three
advertised seed IDs and DNS origins for the same deployment settings. A Direct SDK client
and the Gateway must reach and authenticate all Catalog-advertised Store origins.
A Gateway SDK client only needs the public Gateway endpoint. The Gateway
Service is an in-cluster origin for public `hitch://client/<id>` certificates.
For external Gateway access, use a TCP endpoint that passes client TLS through
and include its DNS name in both Gateway certificates.

For a restore, keep the headless peer Service reachable by the Stores but
isolate every advertised Store origin from ordinary SDK and Gateway
coordinators. Do not rely on Gateway readiness, DNS changes, or Service
removal to close established connections. Follow the
[isolated restore gate](../../docs/operations.md#online-backup-and-isolated-restore)
before exposing either ingress path.

```sh
export HITCH_CLUSTER_INCARNATION="$(openssl rand -hex 16)"
export HITCH_KUBE_PROFILE=store-only   # or gateway
export HITCH_KUBE_STORE_IMAGE="$MATCHING_STORE_IMAGE"
# For gateway only: export HITCH_KUBE_GATEWAY_IMAGE="$MATCHING_GATEWAY_IMAGE"
./deploy/kubernetes/render.sh > hitch.yaml
kubectl --context "$HITCH_KUBE_CONTEXT" apply -f hitch.yaml
```

Run the incarnation generation once for a new cluster and save the value with
its deployment settings.

Build matching images
from the same source revision (`docker build -t "$MATCHING_STORE_IMAGE" store`
and `docker build -t "$MATCHING_GATEWAY_IMAGE" -f gateway/Dockerfile .`), or
select matching published digest references once qualified. Ensure the nodes
can pull or have loaded those images.

## Run the isolated kind smoke test

The script requires Docker, kind, kubectl, Go, OpenSSL and curl. It runs both
profiles by default with fresh PVCs and credentials and builds matching images
unless the required image overrides are set. `HITCH_KUBE_PROFILE` can select
just one. Use a Kubernetes node image compatible with the installed kind
version if setting `HITCH_KIND_NODE_IMAGE`. The script provisions a disposable
control plane and three workers and removes the cluster on exit.

```sh
./deploy/kubernetes/kind-smoke.sh
```

The Store-only job verifies 1PC, cross-shard 2PC and read-back before and after
the current shard leader's Store Pod restarts on its original claim. It also
proves that two eligible workers cannot schedule three Store voters.
The Gateway drill isolates each Gateway from the Stores, checks readiness
removal and recovery without a restart, and commits writes with only one
Gateway ready at a time. Each Gateway uses the same client ID for Store access.
The Store requires that the transaction and mTLS IDs match. The drill then stops
one kind worker and verifies reads and writes through the surviving quorum.

The [published-artifact gate](../../docs/release-qualification.md#published-artifact-gate)
runs both profiles on Linux with the published Store and Gateway digests and
a probe built against the checksummed public SDK and PB modules.

## Verification

- `Hitch.Operations.store_ready_iff` requires local Store admission independently of quorum.
- `Hitch.Operations.probes_during_drain` keeps the process live while refusing readiness during drain.

- `Hitch.Documentation.Deployment.kubernetes_anti_affinity_requires_three_hosts` requires at least three eligible hosts to separate the three Store voters.
- `Hitch.Documentation.Deployment.kubernetes_profiles_can_share_three_eligible_hosts` gives a placement on three eligible hosts when Store and Gateway anti-affinity apply separately.
- `Hitch.Operations.recovered_peer_reachable_before_quorum` allows authenticated, recovered peers to be reachable before the Catalog has a quorum.
- `Hitch.Operations.failed_catalog_probe_withdraws_readiness` removes readiness after a failed probe and preserves the modeled Gateway process and listener state.
- `Hitch.Operations.subsequent_success_restores_readiness` restores readiness for a running Gateway with a listener after a successful probe.

Use [`verify.sh`](verify.sh) to inspect rendered objects and
[`kind-smoke.sh`](kind-smoke.sh) to exercise scheduling, DNS, PVC, TLS, and
readiness behavior. Confirm independent failure domains and durable storage
on the intended deployment.
