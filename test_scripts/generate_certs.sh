#!/bin/bash
# Generates a throwaway cluster CA and one certificate per component role in
# certs/ (gitignored), for the tests and local clusters. Never commit them.
#
# Every internal connection uses mutual TLS: each process presents a
# certificate of this CA, and its role is a subjectAltName DNS name under
# dfs.internal (see dfs/common/src/security.rs):
#
#   master.crt       master.dfs.internal       Masters (server and client)
#   config.crt       config.dfs.internal       Config Servers (server and client)
#   chunkserver.crt  chunkserver.dfs.internal  ChunkServers (server and client)
#   client.crt       client.dfs.internal       the S3 gateway (client only)
#   admin.crt        admin.dfs.internal        dfs_cli (client only)
#
# Clients verify a server by its role name, not its host name. The server
# certificates also name localhost and 127.0.0.1, so that curl can verify the
# HTTPS observability endpoints (/health, /metrics, /raft/state, /shards).
set -euo pipefail

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
CERTS_DIR="$DIR/../certs"

rm -rf "$CERTS_DIR"
mkdir -p "$CERTS_DIR"
cd "$CERTS_DIR"

echo "Generating certificates in $CERTS_DIR..."

openssl req -x509 -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
    -keyout ca.key -out ca.crt -days 3650 -sha256 -subj "/CN=DFS Test Cluster CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null

issue() { # name role extendedKeyUsage [extra SANs]
    local name=$1 role=$2 eku=$3 extra=${4:-}
    openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
        -keyout "$name.key" -out "$name.csr" -subj "/CN=$role.dfs.internal" 2>/dev/null
    cat > "$name.ext" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=$eku
subjectAltName=DNS:$role.dfs.internal$extra
EOF
    openssl x509 -req -in "$name.csr" -CA ca.crt -CAkey ca.key -CAcreateserial \
        -out "$name.crt" -days 365 -sha256 -extfile "$name.ext" 2>/dev/null
    rm -f "$name.csr" "$name.ext"
    openssl verify -CAfile ca.crt "$name.crt" >/dev/null
}

SERVER_NAMES=",DNS:localhost,IP:127.0.0.1"
issue master master serverAuth,clientAuth "$SERVER_NAMES"
issue config config serverAuth,clientAuth "$SERVER_NAMES"
issue chunkserver chunkserver serverAuth,clientAuth "$SERVER_NAMES"
issue client client clientAuth
issue admin admin clientAuth

# The CA signs nothing more: its key is not kept, so no container (they all
# mount certs/) can issue certificates. Run this script again for new ones.
rm -f ca.key ca.srl
# Only the owner may read the keys. The containers run as root, which reads
# them anyway (with rootless Docker, container root is the owner); so do the
# binaries the tests run on the host as this user. Docker with userns-remap
# maps container root to another user, which cannot read them.
chmod 600 ./*.key

echo "Certificates generated:"
ls -l "$CERTS_DIR"
