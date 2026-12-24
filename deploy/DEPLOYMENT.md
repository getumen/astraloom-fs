# Deploying on Kubernetes

The Helm chart in `deploy/helm/rust-hadoop` deploys a cluster of three Masters. For a local cluster on Rancher Desktop, see [RANCHER_DESKTOP_QUICKSTART.md](RANCHER_DESKTOP_QUICKSTART.md).

## What the chart creates

| Component | Kind | Binary | Ports (gRPC / HTTP) |
|-----------|------|--------|--------------------|
| `configserver` | StatefulSet + headless Service | `config_server` | 50050 / 8080 |
| `metaserver` (three Masters, metadata in ranges) | StatefulSet + headless Service | `master` | 50051 / 8080 |
| `chunkserver` | StatefulSet + Service | `chunkserver` | 50053 / 8080 |
| `s3server` | Deployment + ClusterIP Service | `s3-server` | 9000 |

- Every StatefulSet gets a `ReadWriteOnce` PersistentVolumeClaim per pod, mounted at `/data`.
- The cluster takes requests once all first Masters are up and have a leader.
- Each StatefulSet has a PodDisruptionBudget with `maxUnavailable: 1`.
- Pods of each StatefulSet prefer different nodes (soft anti-affinity).
- When `monitoring.enabled` is true (the default), the chart also creates ServiceMonitors (Masters, ChunkServers, S3 gateway), PrometheusRules and a Grafana dashboard ConfigMap. These need the Prometheus Operator CRDs; without them, install with `--set monitoring.enabled=false`.

Resource names start with the release's full name: the release name, followed by `-rust-hadoop` unless the release name already contains `rust-hadoop`. The commands below use the release name `rust-hadoop`, so the S3 Service is `rust-hadoop-s3server`.

## Install

Requirements: a Kubernetes cluster, `kubectl`, Helm 3, and Docker with BuildKit to build the image.

```bash
docker build -t rust-hadoop:latest .
# make the image visible to the cluster, e.g. `minikube image load rust-hadoop:latest`
# or `kind load docker-image rust-hadoop:latest`; Rancher Desktop with dockerd needs nothing

# certificates for mutual TLS inside the cluster (see "Certificates" below)
S3_SECRET_KEY=$(openssl rand -hex 20) SSE_MASTER_KEY=$(openssl rand -hex 32)   # keep both
helm install rust-hadoop ./deploy/helm/rust-hadoop --set monitoring.enabled=false \
  --set s3server.auth.accessKey=admin --set s3server.auth.secretKey=$S3_SECRET_KEY \
  --set s3server.sse.masterKey=$SSE_MASTER_KEY
kubectl get pods -l app.kubernetes.io/instance=rust-hadoop
```

The image holds all binaries under `/app` (`master`, `config_server`, `chunkserver`, `s3-server`, `dfs_cli`). To use a registry, set `image.repository`, `image.tag` and `image.pullPolicy`.

## Certificates

Every connection inside the cluster uses mutual TLS with certificates of a cluster CA; the servers do not start without them (see [docs/internal_tls.md](../docs/internal_tls.md)). Each role has a Secret with `ca.crt`, `tls.crt` and `tls.key`, mounted at `/certs`: `<fullname>-tls-master`, `-tls-config`, `-tls-chunkserver` and `-tls-client` (the S3 gateway). Either:

- set `tls.certManager.enabled=true`: the chart creates a CA of its own for the release and has cert-manager issue the four certificates from it (`tls.certManager.issuerRef` uses your own Issuer instead; a `ClusterIssuer` is refused unless `tls.certManager.allowClusterIssuer=true`). Restrict who can request certificates from the Issuer, e.g. with cert-manager approver-policy: see [docs/internal_tls.md](../docs/internal_tls.md#who-can-issue); or
- create the Secrets yourself. For a test cluster, from `test_scripts/generate_certs.sh`:

  ```bash
  bash test_scripts/generate_certs.sh
  for role in master config chunkserver client; do
    kubectl create secret generic rust-hadoop-tls-$role \
      --from-file=ca.crt=certs/ca.crt --from-file=tls.crt=certs/$role.crt --from-file=tls.key=certs/$role.key
  done
  ```

`dfs_cli` needs an admin certificate (`admin.dfs.internal`), which the chart does not create: keep it outside the cluster.

## Values

| Value | Default | Notes |
|-------|---------|-------|
| `configserver.replicaCount` | `1` | Config Server Raft group size; use an odd number |
| `metaserver.replicaCount` | `3` | Masters; more than `firstMembers` can be added at any time, and get ranges by themselves |
| `metaserver.firstMembers` | `3` | the Masters that the cluster begins with; all have to be up for that. Never change it |
| `metaserver.newIds` | `{}` | new ids for Masters whose volume was lost, by pod number |
| `metaserver.versionKeepSeconds` | `604800` | how long replaced and deleted versions can be restored |
| `chunkserver.replicaCount` | `3` | blocks get min(3, ChunkServers) copies |
| `metaserver.minWriteReplicas` | `2` | copies a write needs to succeed; needs at least as many ChunkServers |
| `s3server.replicaCount` | `1` | the gateway is stateless |
| `<component>.storage.size` | `1Gi` (`chunkserver`: `2Gi`) | PVC size |
| `<component>.storage.storageClassName` | `""` (cluster default) | e.g. `local-path` on Rancher Desktop |
| `<component>.resources` | 100m CPU / 256Mi requested (S3 gateway: 128Mi) | limits 500m / 512Mi |
| `s3server.sse.masterKey` or `s3server.sse.existingSecret` | none: required | the gateway encrypts every object (SSE-S3) and does not start without a key; see below |
| `s3server.auth.accessKey` and `s3server.auth.secretKey`, or `s3server.auth.existingSecret` | none: required | who may use the S3 API; see below |
| `tls.secrets.<role>` | `<fullname>-tls-<role>` | Secret of the role's certificate |
| `tls.certManager.enabled` | `false` | have cert-manager issue the Secrets; `false`: create them yourself |
| `tls.certManager.issuerRef` | `{}` (the chart's own CA) | your own Issuer, dedicated to this cluster |
| `tls.certManager.allowClusterIssuer` | `false` | accept a `ClusterIssuer` in `issuerRef` |
| `monitoring.enabled` | `true` | needs the Prometheus Operator |
| `monitoring.prometheusRelease` | `prometheus` | `release` label on the ServiceMonitors and rules |

Known limitations of the chart:

- **No cold tier.** ChunkServers run without `--cold-storage-dir`, so blocks are not moved to a cold directory. Files still become eligible for EC conversion, which with the default EC(6,3) needs at least 9 ChunkServers.
- **The Config Servers' Raft membership is fixed at install.** See [MASTER_HA.md](../MASTER_HA.md#membership-changes).

### Masters

- **Adding one:** raise `metaserver.replicaCount`.
- **Taking one away:** `dfs_cli drain <id>` (the id is the pod number plus 1), wait until `dfs_cli nodes` shows 0 ranges on it, and lower `replicaCount`. Only the last pod can go this way, and not below `firstMembers`.
- **One is down:** `dfs_cli nodes` shows it as silent. After five minutes its ranges go to other Masters, if there are more than three.
- **One has lost its volume:** its pod logs `a node that lost its disk needs a new id`, and does not start. Give it one: `--set metaserver.newIds.2=7` for the third pod. It must be higher than every id used before.

## S3 access

```bash
kubectl port-forward svc/rust-hadoop-s3server 9000:9000
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=$S3_SECRET_KEY AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://localhost:9000 s3 mb s3://my-bucket
aws --endpoint-url http://localhost:9000 s3 cp ./README.md s3://my-bucket/
aws --endpoint-url http://localhost:9000 s3 ls s3://my-bucket/
```

Every request has to be signed with a key that the gateway knows. The chart keeps the keys in a Secret (`<release>-s3server-auth`). To manage it yourself, create one with the entries `access-key` and `secret-key` and set `s3server.auth.existingSecret` to its name.

- **Keys for single buckets** ([S3_COMPATIBILITY.md](../S3_COMPATIBILITY.md#access-keys)): `--set-file s3server.auth.keys=keys.json`; or the entry `keys.json` in your own Secret, with `s3server.auth.existingSecretHasKeys=true`. After a change, restart the gateway.
- **OIDC:** `s3server.auth.oidc.issuerUrl`, `oidc.clientId` and `iamConfig` (the roles). It needs `s3server.auth.sts.signingKey` (the entry `sts-signing-key`), which has no default.
- `s3server.auth.requireTls` is `S3_REQUIRE_TLS`. Other gateway settings (the audit log) are not exposed by the chart.
- `s3server.auth.enabled=false` serves everybody who can reach the gateway, without any check.

**Server-side encryption.** The gateway encrypts every object (SSE-S3, `x-amz-server-side-encryption: AES256`) with a data key wrapped by a master key, and does not start without one, so `helm install` fails unless you give one. Generate it once and keep it (a lost or changed key makes the stored objects unreadable; it is not rotated by the chart):

```bash
helm install rust-hadoop deploy/helm/rust-hadoop --set s3server.sse.masterKey=$(openssl rand -hex 32) ...
```

The chart stores it in a Secret (`<release>-s3server-sse`, key `master-key`) and passes it as `SSE_MASTER_KEY`. To manage the Secret yourself (a secrets manager, sealed secrets), create one with a `master-key` entry and set `s3server.sse.existingSecret` to its name. Do not put the key in a values file you commit. [S3_COMPATIBILITY.md](../S3_COMPATIBILITY.md) lists all gateway settings.

## Operating

```bash
# The ranges of a Master, and which it leads
kubectl port-forward pod/rust-hadoop-metaserver-0 8080:8080
curl -s --cacert certs/ca.crt --connect-to master.dfs.internal:8080:localhost:8080 \
  https://master.dfs.internal:8080/raft/state | jq .ranges

# ShardMap as the Config Server sees it
kubectl port-forward pod/rust-hadoop-configserver-0 8081:8080
curl -s --cacert certs/ca.crt --connect-to config.dfs.internal:8081:localhost:8081 \
  https://config.dfs.internal:8081/shards | jq

# copy an admin certificate into a pod, then run the CLI there
for f in ca.crt admin.crt admin.key; do
  kubectl exec -i rust-hadoop-metaserver-0 -- sh -c "cat > /tmp/$f" < certs/$f
done
kubectl exec rust-hadoop-metaserver-0 -- env DFS_CA_CERT=/tmp/ca.crt \
  DFS_TLS_CERT=/tmp/admin.crt DFS_TLS_KEY=/tmp/admin.key \
  /app/dfs_cli --config-servers rust-hadoop-configserver-headless:50050 ls

# Scale ChunkServers or gateways
helm upgrade rust-hadoop ./deploy/helm/rust-hadoop --reuse-values --set chunkserver.replicaCount=4
```

Masters and ChunkServers expose Prometheus metrics at `GET /metrics` on their HTTP port, over HTTPS without a client certificate (the ServiceMonitors verify the server with the role's `ca.crt` and server name); the Config Server has no `/metrics` or `/health`, and its probes are TCP checks.

## Uninstall

```bash
helm uninstall rust-hadoop
kubectl delete pvc -l app.kubernetes.io/instance=rust-hadoop   # deletes all data
```
