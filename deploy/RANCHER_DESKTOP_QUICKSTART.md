# Rancher Desktop quick start

Runs the Helm chart on the single-node Kubernetes cluster of [Rancher Desktop](https://rancherdesktop.io/). [DEPLOYMENT.md](DEPLOYMENT.md) describes the chart, its values and its limitations.

## Prerequisites

- Rancher Desktop with Kubernetes enabled and the **dockerd (moby)** container engine, so that images built with `docker build` are visible to Kubernetes without a registry. With the containerd engine, build with `nerdctl --namespace k8s.io build -t rust-hadoop:latest .` instead.
- `kubectl`, `helm`, and the AWS CLI for the S3 steps.
- Enough VM memory: with the settings below the pods request about 1.7 GiB and are limited to 3.5 GiB in total.

## Deploy

From the repository root:

```bash
docker build -t rust-hadoop:latest .

# certificates for mutual TLS inside the cluster (see DEPLOYMENT.md, Certificates)
bash test_scripts/generate_certs.sh
for role in master config chunkserver client; do
  kubectl create secret generic rust-hadoop-tls-$role \
    --from-file=ca.crt=certs/ca.crt --from-file=tls.crt=certs/$role.crt --from-file=tls.key=certs/$role.key
done

S3_SECRET_KEY=$(openssl rand -hex 20) SSE_MASTER_KEY=$(openssl rand -hex 32)   # keep both
helm install rust-hadoop ./deploy/helm/rust-hadoop \
  --set s3server.auth.accessKey=admin --set s3server.auth.secretKey=$S3_SECRET_KEY \
  --set s3server.sse.masterKey=$SSE_MASTER_KEY \
  --set monitoring.enabled=false \
  --set configserver.storage.storageClassName=local-path \
  --set metaserver.storage.storageClassName=local-path \
  --set chunkserver.storage.storageClassName=local-path \
  --set chunkserver.replicaCount=3

kubectl get pods -l app.kubernetes.io/instance=rust-hadoop -w
```

`monitoring.enabled=false` is needed unless the Prometheus Operator is installed. `local-path` is Rancher Desktop's default StorageClass, so the `storageClassName` settings can also be left empty. Three ChunkServers give each block three copies.

When everything is running:

```
NAME                                  READY   STATUS
rust-hadoop-chunkserver-0             1/1     Running
rust-hadoop-chunkserver-1             1/1     Running
rust-hadoop-chunkserver-2             1/1     Running
rust-hadoop-configserver-0            1/1     Running
rust-hadoop-metaserver-0              1/1     Running
rust-hadoop-metaserver-1              1/1     Running
rust-hadoop-metaserver-2              1/1     Running
rust-hadoop-s3server-<hash>           1/1     Running
```

## Use the S3 API

```bash
kubectl port-forward svc/rust-hadoop-s3server 9000:9000
```

In another terminal, with the `S3_SECRET_KEY` of the installation:

```bash
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=$S3_SECRET_KEY AWS_DEFAULT_REGION=us-east-1
echo "hello" > hello.txt
aws --endpoint-url http://localhost:9000 s3 mb s3://test-bucket
aws --endpoint-url http://localhost:9000 s3 cp hello.txt s3://test-bucket/
aws --endpoint-url http://localhost:9000 s3 ls s3://test-bucket/
aws --endpoint-url http://localhost:9000 s3 cp s3://test-bucket/hello.txt downloaded.txt
```

## Use the CLI

```bash
# copy an admin certificate into a pod, then run the CLI there
for f in ca.crt admin.crt admin.key; do
  kubectl exec -i rust-hadoop-metaserver-0 -- sh -c "cat > /tmp/$f" < certs/$f
done
kubectl exec rust-hadoop-metaserver-0 -- env DFS_CA_CERT=/tmp/ca.crt \
  DFS_TLS_CERT=/tmp/admin.crt DFS_TLS_KEY=/tmp/admin.key \
  /app/dfs_cli --config-servers rust-hadoop-configserver-headless:50050 ls
```

## Inspect

```bash
kubectl port-forward pod/rust-hadoop-metaserver-0 8080:8080 &
curl -s --cacert certs/ca.crt --connect-to master.dfs.internal:8080:localhost:8080 \
  https://master.dfs.internal:8080/raft/state | jq '{role, current_term, commit_index}'

kubectl logs -f rust-hadoop-metaserver-0
kubectl logs rust-hadoop-chunkserver-0 --previous    # after a crash
kubectl get events --sort-by=.lastTimestamp
```

## Rebuild after a code change

```bash
docker build -t rust-hadoop:dev .
helm upgrade rust-hadoop ./deploy/helm/rust-hadoop --reuse-values --set image.tag=dev
kubectl rollout status statefulset/rust-hadoop-metaserver
```

With the default `pullPolicy: IfNotPresent`, rebuilding under the same tag does not restart pods: use a new tag, or delete the pods.

## Troubleshooting

- **`ErrImagePull` or `ImagePullBackOff`**: Kubernetes cannot see the image. Check the container engine (dockerd vs containerd) and that `docker images rust-hadoop` lists the tag.
- **Pods `Pending`**: run `kubectl describe pod <pod>`; usually the VM is out of memory or a PVC is not bound (`kubectl get pvc`).
- **`helm install` fails on `ServiceMonitor` or `PrometheusRule`**: add `--set monitoring.enabled=false`.
- **S3 or CLI requests fail right after startup**: the Config Server serves requests only once both shards have registered, and each Master stays in safe mode until ChunkServers have reported (at most 60 seconds). `GET /shards` on a Master (see Inspect) shows the ranges it has loaded; `owned` is null until then.

## Clean up

```bash
helm uninstall rust-hadoop
kubectl delete pvc -l app.kubernetes.io/instance=rust-hadoop   # deletes all data
docker rmi rust-hadoop:latest
```

Data in PersistentVolumes survives a Rancher Desktop restart but not a Kubernetes reset.
