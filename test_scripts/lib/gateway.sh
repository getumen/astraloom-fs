# The secrets of the S3 gateway, for the shell tests and start_cluster.sh.
# Source it before starting a cluster: the compose files require them, and the
# gateway does not start without them. They are generated here, fresh for each
# run, and never stored; objects of an earlier run are gone with its volumes.
#
# SSE_MASTER_KEY encrypts the objects. AUDIT_HMAC_SECRET is the key of the
# audit log. S3_ACCESS_KEY and S3_SECRET_KEY are the key pair that may do
# everything; the AWS CLI and boto3 use it from here on.
export SSE_MASTER_KEY="${SSE_MASTER_KEY:-$(openssl rand -hex 32)}"
export AUDIT_HMAC_SECRET="${AUDIT_HMAC_SECRET:-$(openssl rand -hex 32)}"
export S3_ACCESS_KEY="${S3_ACCESS_KEY:-test$(openssl rand -hex 8)}"
export S3_SECRET_KEY="${S3_SECRET_KEY:-$(openssl rand -hex 20)}"
export AWS_ACCESS_KEY_ID="$S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$S3_SECRET_KEY"
export AWS_DEFAULT_REGION=us-east-1
unset AWS_SESSION_TOKEN AWS_PROFILE
