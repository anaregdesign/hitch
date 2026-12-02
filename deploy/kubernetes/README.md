# Kubernetes reference deployment

The reference runs three Store instances and two Gateway instances. Each Store
runs in its own StatefulSet with one Pod, a persistent volume and a TLS Secret.
A shared headless Service advertises Store DNS names for Raft transport before
readiness so the catalog Raft group can form a quorum during startup. Each of
the two Gateway Deployments runs one Pod, mounts a distinct TLS Secret and
provides a ready endpoint behind one shared TCP Service.
Their certificates share the public Service DNS name and each carries a
different Hitch Gateway URI SAN.

The Deployments set `HITCH_GATEWAY_READINESS_ADDR=:8080` and kubelet polls
`GET /readyz` every two seconds. The probe reports whether the Gateway made
an authenticated catalog lookup. A failed check removes that
Gateway from the ready endpoints, and a successful check restores it while
the Gateway process and its RPC listener keep running. The Service exposes
only the mTLS RPC port, `8443`. See [Gateway readiness](../../docs/operations.md#gateway-readiness).

## Render the manifests

Set `HITCH_CLUSTER_INCARNATION` to the 32 hexadecimal digits of a new
cluster incarnation. Preserve it for the lifetime of the cluster. Set
`HITCH_KUBE_NAMESPACE` to an existing namespace, or use the default `hitch`.
The Stores' PVCs use the cluster's default StorageClass. Set
`HITCH_KUBE_STORE_SIZE` to change the default 1 GiB request and
`HITCH_KUBE_CLUSTER_DOMAIN` if DNS uses a suffix other than `cluster.local`.

Prepare the TLS Secrets below. Each Secret contains `cert.pem`, `key.pem`
and `ca.pem`. Store and Gateway certificates support both client and server
authentication. A public KV client has its own certificate and client identity.
See the [Hitch configuration](../../docs/configuration.md).

| Secret | Instance URI SAN | Server DNS SAN |
| --- | --- | --- |
| `hitch-store-1-tls` | `hitch://store/1` | `hitch-store-1-0.hitch-store-peer.hitch.svc.cluster.local` |
| `hitch-store-2-tls` | `hitch://store/2` | `hitch-store-2-0.hitch-store-peer.hitch.svc.cluster.local` |
| `hitch-store-3-tls` | `hitch://store/3` | `hitch-store-3-0.hitch-store-peer.hitch.svc.cluster.local` |
| `hitch-gateway-1-tls` | `hitch://gateway/gateway-1` | `hitch-gateway.hitch.svc.cluster.local` |
| `hitch-gateway-2-tls` | `hitch://gateway/gateway-2` | `hitch-gateway.hitch.svc.cluster.local` |

Use the configured namespace and DNS suffix in the certificate names. The
Gateway service is an in-cluster origin. For access from outside the cluster,
provide a TCP endpoint that passes client TLS through and include that
endpoint's DNS name in both Gateway certificates.

```sh
export HITCH_CLUSTER_INCARNATION="$(openssl rand -hex 16)"
./deploy/kubernetes/render.sh > hitch.yaml
kubectl --context "$HITCH_KUBE_CONTEXT" apply -f hitch.yaml
```

Run the incarnation generation once for a new cluster and save the value with
its deployment settings.

`HITCH_KUBE_STORE_IMAGE` and `HITCH_KUBE_GATEWAY_IMAGE` override the default
GHCR release image references. Use pinned digests to deploy the same artifacts
across clusters. For host fault tolerance, place Store Pods on separate nodes
with durable volumes and spread Gateway Pods across nodes. The manifests prefer
separate hosts when available.

## Run the isolated kind smoke test

The script requires Docker, kind, kubectl, Go, OpenSSL and curl. It builds the two
service images from the checkout unless both image variables above are set.
Supply image references that the kind nodes can pull when overriding them. The
script creates a Docker-backed kind cluster, kubeconfig, temporary credentials
and Kubernetes namespace, then removes that cluster on exit.

```sh
./deploy/kubernetes/kind-smoke.sh
```

The smoke uses the Go SDK over mTLS from a Kubernetes Job that connects to the
Gateway Service. It confirms two ready endpoints, commits a conditional Apply
spanning two shards, and writes the same byte key independently in another
Keyspace. It then blocks HTTPS traffic to the Stores inside one running Gateway
Pod's network namespace. It verifies that the affected Gateway still accepts
mTLS, that its sibling is the sole ready endpoint, and that the Service returns
the acknowledged values. After removing the firewall rules, it checks both
endpoints become ready with the same Gateway Pod and container restart count.
It also restarts one Store Pod on its original claim and reads every acknowledged
value again.
