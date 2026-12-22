#!/usr/bin/env bash
set -euo pipefail

namespace="${HITCH_KUBE_NAMESPACE:-hitch}"
domain="${HITCH_KUBE_CLUSTER_DOMAIN:-cluster.local}"
profile="${HITCH_KUBE_PROFILE:-store-only}"
store_image="${HITCH_KUBE_STORE_IMAGE:?set a Store image matching the direct SDK reference}"
gateway_image=""
case "$profile" in
    store-only) principal=kind-smoke-sdk ;;
    gateway) principal=kind-smoke-public; gateway_image="${HITCH_KUBE_GATEWAY_IMAGE:?set the matching Gateway image}" ;;
    *) echo 'HITCH_KUBE_PROFILE must be store-only or gateway' >&2; exit 1 ;;
esac
size="${HITCH_KUBE_STORE_SIZE:-1Gi}"
incarnation="${HITCH_CLUSTER_INCARNATION:?set a nonzero 16-byte cluster incarnation in hexadecimal}"

if [[ ! "$namespace" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ || ${#namespace} -gt 63 ]]; then
    echo 'HITCH_KUBE_NAMESPACE must be a Kubernetes DNS label' >&2
    exit 1
fi
if [[ ! "$domain" =~ ^[a-z0-9][a-z0-9.-]*[a-z0-9]$ || ! "$incarnation" =~ ^[0-9a-fA-F]{32}$ || "$incarnation" =~ ^0+$ ]]; then
    echo 'invalid Kubernetes cluster domain or Hitch cluster incarnation' >&2
    exit 1
fi
if [[ ! "$store_image" =~ ^[a-zA-Z0-9._:/@-]+$ || ( "$profile" == gateway && ! "$gateway_image" =~ ^[a-zA-Z0-9._:/@-]+$ ) ||
        ! "$size" =~ ^[1-9][0-9]*(Mi|Gi|Ti)$ ]]; then
    echo 'invalid image reference or Store volume size' >&2
    exit 1
fi
peer_domain="hitch-store-peer.${namespace}.svc.${domain}"
seeds="1=https://hitch-store-1-0.${peer_domain}:8443,2=https://hitch-store-2-0.${peer_domain}:8443,3=https://hitch-store-3-0.${peer_domain}:8443"

case "$#:$*" in
    0:) ;;
    1:--seeds) printf '%s\n' "$seeds"; exit ;;
    *) echo 'usage: render.sh [--seeds]' >&2; exit 1 ;;
esac

health_probes() {
    cat <<EOF
          startupProbe:
            httpGet: {path: /livez, port: health}
            periodSeconds: 2
            failureThreshold: 30
          livenessProbe:
            httpGet: {path: /livez, port: health}
            periodSeconds: 10
            timeoutSeconds: 2
          readinessProbe:
            httpGet: {path: /readyz, port: health}
            periodSeconds: 2
            timeoutSeconds: 3
            failureThreshold: 1
EOF
}

cat <<EOF
apiVersion: v1
kind: Service
metadata:
  name: hitch-store-peer
  namespace: $namespace
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    app.kubernetes.io/name: hitch
    app.kubernetes.io/component: store
  ports:
    - name: rpc
      port: 8443
      targetPort: rpc
EOF

for id in 1 2 3; do
    cat <<EOF
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: hitch-store-$id
  namespace: $namespace
spec:
  serviceName: hitch-store-peer
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: hitch
      app.kubernetes.io/instance: hitch-store-$id
  template:
    metadata:
      labels:
        app.kubernetes.io/name: hitch
        app.kubernetes.io/component: store
        app.kubernetes.io/instance: hitch-store-$id
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - topologyKey: kubernetes.io/hostname
              labelSelector:
                matchLabels:
                  app.kubernetes.io/name: hitch
                  app.kubernetes.io/component: store
      containers:
        - name: store
          image: $store_image
          imagePullPolicy: IfNotPresent
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          ports:
            - {name: rpc, containerPort: 8443}
            - {name: health, containerPort: 8081}
          env:
            - {name: HITCH_STORE_HEALTH_ADDR, value: ":8081"}
            - {name: HITCH_STORE_ID, value: "$id"}
            - {name: HITCH_STORE_KEYSPACE_GRANTS, value: "coordinator/$principal=default,coordinator/$principal=secondary"}
            - {name: HITCH_STORE_DATA_DIR, value: "/var/lib/hitch"}
            - {name: HITCH_STORE_BOOTSTRAP, value: "true"}
            - {name: HITCH_CLUSTER_INCARNATION, value: "$incarnation"}
            - {name: HITCH_STORE_SEEDS, value: "$seeds"}
            - {name: HITCH_TLS_CERT_FILE, value: "/etc/hitch/pki/cert.pem"}
            - {name: HITCH_TLS_KEY_FILE, value: "/etc/hitch/pki/key.pem"}
            - {name: HITCH_TLS_CA_FILE, value: "/etc/hitch/pki/ca.pem"}
$(health_probes)
          volumeMounts:
            - {name: data, mountPath: /var/lib/hitch}
            - {name: credentials, mountPath: /etc/hitch/pki, readOnly: true}
      volumes:
        - name: credentials
          secret:
            secretName: hitch-store-$id-tls
            defaultMode: 0440
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: [ReadWriteOnce]
        resources:
          requests:
            storage: "$size"
EOF
done

if [[ "$profile" == store-only ]]; then
    exit
fi

cat <<EOF
---
apiVersion: v1
kind: Service
metadata:
  name: hitch-gateway
  namespace: $namespace
spec:
  selector:
    app.kubernetes.io/name: hitch
    app.kubernetes.io/component: gateway
  ports:
    - name: rpc
      port: 8443
      targetPort: rpc
EOF

for id in 1 2; do
    cat <<EOF
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: hitch-gateway-$id
  namespace: $namespace
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app.kubernetes.io/name: hitch
      app.kubernetes.io/instance: hitch-gateway-$id
  template:
    metadata:
      labels:
        app.kubernetes.io/name: hitch
        app.kubernetes.io/component: gateway
        app.kubernetes.io/instance: hitch-gateway-$id
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - topologyKey: kubernetes.io/hostname
              labelSelector:
                matchLabels:
                  app.kubernetes.io/name: hitch
                  app.kubernetes.io/component: gateway
      containers:
        - name: gateway
          image: $gateway_image
          imagePullPolicy: IfNotPresent
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          ports:
            - {name: rpc, containerPort: 8443}
            - {name: health, containerPort: 8081}
          env:
            - {name: HITCH_GATEWAY_ID, value: "gateway-$id"}
            - {name: HITCH_GATEWAY_HEALTH_ADDR, value: ":8081"}
            - {name: HITCH_STORE_SEEDS, value: "$seeds"}
            - {name: HITCH_TLS_CERT_FILE, value: "/etc/hitch/pki/cert.pem"}
            - {name: HITCH_TLS_KEY_FILE, value: "/etc/hitch/pki/key.pem"}
            - {name: HITCH_TLS_CA_FILE, value: "/etc/hitch/pki/ca.pem"}
            - {name: HITCH_GATEWAY_SIGNING_KEY_FILE, value: "/etc/hitch/pki/signing.key"}
            - name: HITCH_GATEWAY_PRINCIPALS
              value: >-
                [{"role":"client","id":"$principal","keyspaces":["default","secondary"],"cert_file":"/etc/hitch/pki/coordinator-cert.pem","key_file":"/etc/hitch/pki/coordinator-key.pem"}]
$(health_probes)
          volumeMounts:
            - {name: credentials, mountPath: /etc/hitch/pki, readOnly: true}
      volumes:
        - name: credentials
          secret:
            secretName: hitch-gateway-$id-tls
            defaultMode: 0440
EOF
done
