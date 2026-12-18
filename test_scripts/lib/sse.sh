# The gateway's SSE master key for the shell tests. Source it before starting a
# cluster: the compose file requires SSE_MASTER_KEY and the S3 gateway does not
# start without it. The key is generated here, fresh for each run, and never
# stored; objects of an earlier run are gone with its volumes.
if [ -z "${SSE_MASTER_KEY:-}" ]; then
    SSE_MASTER_KEY="$(openssl rand -hex 32)"
fi
export SSE_MASTER_KEY
