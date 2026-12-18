# Mutual TLS inside the cluster

Every connection inside the cluster uses TLS, and both ends present a certificate issued by the cluster's CA. A caller without one cannot call any internal interface: Raft between Masters and between Config Servers, the Master, ChunkServer and Config Server gRPC services, or the Raft HTTP endpoints. There is no plaintext mode: `master`, `config_server` and `chunkserver` do not start without a CA, a certificate and its key, and `s3-server` and `dfs_cli` do not connect without them.

The S3 gateway's public port is not part of this: it serves the S3 API to anyone, authenticates requests with SigV4 or OIDC, and uses server TLS only if `TLS_CERT` and `TLS_KEY` are set (see [S3_COMPATIBILITY.md](../S3_COMPATIBILITY.md)). Its own calls into the cluster present its client certificate.

The code is in `dfs/common/src/security.rs`.

## Flags and environment

Every binary takes the same three settings, as flags or (for all binaries) environment variables:

| Flag | Environment | Value |
| :-- | :-- | :-- |
| `--ca-cert` | `DFS_CA_CERT` | PEM file of the cluster CA |
| `--tls-cert` | `DFS_TLS_CERT` | PEM certificate of this process, issued by the CA (a chain may follow it) |
| `--tls-key` | `DFS_TLS_KEY` | PEM private key of the certificate |

`s3-server` reads only the environment variables, like its other settings. A flag overrides its variable.

At start, a process checks that its certificate was issued by the CA; a server also checks that the certificate grants its own role (below) and is a server certificate for it, and refuses to start otherwise.

## Roles

A certificate grants roles by DNS names in its subjectAltName, under `dfs.internal`:

| Role | subjectAltName | Holder | Extended key usage |
| :-- | :-- | :-- | :-- |
| master | `master.dfs.internal` | Masters | serverAuth, clientAuth |
| config | `config.dfs.internal` | Config Servers | serverAuth, clientAuth |
| chunkserver | `chunkserver.dfs.internal` | ChunkServers | serverAuth, clientAuth |
| client | `client.dfs.internal` | the S3 gateway | clientAuth |
| admin | `admin.dfs.internal` | operators (`dfs_cli`) | clientAuth |

The name works both ways:

- **Clients verify servers by role, not by host name.** A process connecting to a Master checks that the server's certificate is valid for `master.dfs.internal`, whatever address it dialled: a pod name, an IP address, `localhost` or a TCP proxy. All the Masters of a cluster can share one certificate, and addresses carry no scheme (`host:port`, or `https://host:port`; `http://` is refused).
- **Servers authorize callers by role.** Each gRPC method lists the roles that may call it (`grpc_allowed_roles`); a method not listed is refused to everyone, and a unit test checks that every RPC in `proto/dfs.proto` is listed. The main rules:
  - file operations (create, read, list, delete, rename, ...) and ChunkServer reads and writes: client, admin (and chunkserver for ChunkServer reads and writes, the write pipeline and EC reconstruction);
  - cluster changes (safe mode, Raft membership, splits, block moves, shuffles): admin;
  - cross-shard transactions and `ReceiveRange`: master;
  - `Heartbeat`, `RegisterChunkServer`, `ReplicateBlock`: chunkserver;
  - Config Server: `FetchShardMap` for every role but config, the rest (registration, shard heartbeats, split decisions) for master.

  A refused call gets `PERMISSION_DENIED`.

A wildcard name (`*.dfs.internal`) grants no role. Several role names in one certificate grant all of them.

## HTTP ports

Masters, Config Servers and ChunkServers serve HTTPS on their `--http-port`. A client certificate is optional in the handshake (one that is presented must be the CA's), and each request is then checked:

- `GET` and `HEAD` of the observability endpoints need no certificate: `/health`, `/metrics`, `/raft/state` and `/shards` on a Master, `/shards` on a Config Server, `/health` and `/metrics` on a ChunkServer.
- Every other request, the Raft RPCs `/raft/vote`, `/raft/append`, `/raft/snapshot` and `/raft/timeout_now` among them, needs a certificate: without one the answer is 401; with one that does not grant the right role, 403. On a Master only the master role may send Raft RPCs; on a Config Server only the config role.
- The Raft RPCs accept bodies of up to 1 GiB (`RAFT_RPC_BODY_LIMIT`), so that an InstallSnapshot can carry the whole state machine. The role check runs before the body is read, so only a peer holding a master (or config) certificate can make a server buffer a body that large.

So a Prometheus scraper or a Kubernetes probe needs no client certificate, but must speak HTTPS and, to verify the server, trust the cluster CA and expect the role name (`tls_config.server_name: master.dfs.internal`). The observability endpoints are readable by anyone who can reach the port: they show Raft state, the ShardMap and file counts, not file data.

Raft peers in `--peers` are `https://` URLs of the peers' HTTP ports (`2=https://host:8080`), and `--raft-url` is the node's own (`https://host:8080`).

## Issuing certificates

For tests and local clusters, `test_scripts/generate_certs.sh` makes a throwaway CA and one certificate per role in `certs/` (gitignored), and deletes the CA key. The Compose files mount `certs/` at `/certs`, give each server its certificate by flag, and point `DFS_*` at the admin certificate, so that `docker exec <container> /app/dfs_cli ...` works. `run_all_tests.sh` generates fresh certificates, and `test_scripts/lib/tls.sh` generates them for a single test if they are missing. Generate them before `docker compose up`:

```bash
bash test_scripts/generate_certs.sh
docker compose up -d --build
```

The Helm chart mounts one Secret per role (`ca.crt`, `tls.crt`, `tls.key`, the layout cert-manager writes) at `/certs`. Create the Secrets yourself (`tls.secrets` names them), or set `tls.certManager.enabled=true` and the chart has cert-manager issue them. Issue admin certificates to operators outside the cluster.

### Who can issue

The cluster trusts every certificate its CA signs, with the roles its names give it. With cert-manager, that means everything the Issuer signs, and everyone who can get the Issuer to sign. So:

- **Use a CA of the cluster's own.** By default the chart creates one per release, in the release namespace: a self-signed Issuer makes a CA certificate (Secret `<fullname>-cluster-ca`, which holds the CA key), and an Issuer of that CA signs the role certificates. `tls.certManager.issuerRef` replaces it with an Issuer of your own; it must be a namespaced `Issuer` whose CA signs for this cluster only. A `ClusterIssuer` is refused unless `tls.certManager.allowClusterIssuer=true`: it usually signs for other workloads, and the cluster would trust each of them with whatever role names they ask for.
- **Limit who can request certificates.** Anyone who can create a `Certificate` or `CertificateRequest` for the Issuer, or read the CA Secret, can mint any role, admin included. Restrict those with RBAC, and install [cert-manager approver-policy](https://cert-manager.io/docs/policy/approval/approver-policy/) with a `CertificateRequestPolicy` that lets the Issuer sign only the chart's requests: the DNS names `master.dfs.internal`, `config.dfs.internal`, `chunkserver.dfs.internal` and `client.dfs.internal` and their usages, from the release's service account or namespace. Without approver-policy, cert-manager's default approver approves every request.
- **Keep admin certificates out of the cluster's Issuer** where possible: issue them from the same CA offline, to named operators, with short lifetimes.

With OpenSSL, a server certificate for the master role:

```bash
openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -keyout master.key -out master.csr -subj "/CN=master.dfs.internal"
printf 'extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:master.dfs.internal\n' > master.ext
openssl x509 -req -in master.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out master.crt -days 365 -sha256 -extfile master.ext
```

## Rotation

Every process reads the three files again every minute, and uses new ones without a restart: cert-manager renewing a certificate in its Secret, or a move to a new CA. Every connection opened or accepted after the reload uses the new files; open connections keep the certificates they were opened with. Session resumption is off, so every connection checks the certificates against the CA in use. Files that fail the start-up checks (a certificate not issued by the CA, a key that does not match it, a server certificate without its server's role) are refused with an error in the log, and the old ones stay in use.

To move to a new CA without an outage, put both CAs in every `ca.crt`, then replace the certificates, then remove the old CA. A process that runs past the expiry of its certificate is refused by its peers, so it must get the renewed files before then; cert-manager renews a third of the way before expiry by default (the chart sets `renewBefore: 360h`).

The S3 gateway's public server certificate (`TLS_CERT`, `TLS_KEY`) is read only at start.

## Not covered

- Certificates are not revoked: there is no CRL or OCSP check. Rotate the CA to cut a leaked certificate off.
- Identity is per role, not per node: any Master certificate can act as any Master. A ChunkServer certificate can send a heartbeat for any ChunkServer address, and a Master certificate can vote in any Master group of the cluster (shards are told apart by their peers' addresses, not their certificates).
- The client role is not scoped to buckets or paths: S3 authorization is the gateway's job, and a client certificate can call every file operation of the Masters.
