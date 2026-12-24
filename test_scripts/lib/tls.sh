# Mutual TLS for the shell tests. Source it before starting a cluster.
#
# Every internal port of the cluster requires a client certificate of the
# cluster CA. This generates the throwaway CA and the role certificates in
# certs/ (test_scripts/generate_certs.sh, gitignored) unless they exist; the
# compose files mount that directory at /certs. It also makes curl trust the
# CA (for the HTTPS observability endpoints: /health, /metrics, /raft/state,
# /shards) and gives dfs_cli run on the host the admin certificate.
TLS_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CERTS_DIR="$TLS_REPO_ROOT/certs"
if [ ! -f "$CERTS_DIR/ca.crt" ] || [ ! -f "$CERTS_DIR/admin.key" ]; then
    bash "$TLS_REPO_ROOT/test_scripts/generate_certs.sh" >/dev/null
fi
source "$TLS_REPO_ROOT/test_scripts/lib/gateway.sh"
export CURL_CA_BUNDLE="$CERTS_DIR/ca.crt"
export DFS_CA_CERT="$CERTS_DIR/ca.crt"
export DFS_TLS_CERT="$CERTS_DIR/admin.crt"
export DFS_TLS_KEY="$CERTS_DIR/admin.key"

# The TLS flags of a process run on the host with the certificate of $1
# (master, config, chunkserver, client or admin).
tls_flags() {
    echo "--ca-cert $CERTS_DIR/ca.crt --tls-cert $CERTS_DIR/$1.crt --tls-key $CERTS_DIR/$1.key"
}
