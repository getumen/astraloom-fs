//! The keys the gateway keeps for itself in a bucket.

/// Keys the gateway keeps for itself at the top of a bucket: the bucket
/// marker, the bucket policy and the bucket CORS configuration. Object
/// requests cannot name them, so the object API cannot read, replace or
/// delete them; listings leave them out.
pub const RESERVED_KEYS: [&str; 3] = [".s3keep", ".s3_bucket_policy", ".s3_bucket_cors"];

pub fn is_reserved(key: &str) -> bool {
    RESERVED_KEYS.contains(&key)
}
