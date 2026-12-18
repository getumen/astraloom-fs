//! The formats of the identifiers that name files on a ChunkServer.
//!
//! A ChunkServer stores block `<id>` as a file named after the id, so an id
//! from a request must never be a path: only the one format the Master
//! generates is accepted, and every other id is refused.

/// A new block id, as the Master allocates one: a UUID in its canonical
/// lowercase hyphenated form. Every shard of an EC block has its block's id.
pub fn new_block_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Whether `id` is a block id in the format `new_block_id` generates:
/// 8-4-4-4-12 lowercase hex digits. Nothing else, so it is a plain file name
/// with no separator, dot, or path component.
pub fn is_block_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    bytes.len() == 36
        && bytes.iter().enumerate().all(|(i, &b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_digit() || (b'a'..=b'f').contains(&b),
        })
}

/// Whether `id` is a shard id: 1 to 64 ASCII letters, digits, `-` or `_`.
pub fn is_shard_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// `id` if it is a block id, else why not (for an INVALID_ARGUMENT).
pub fn check_block_id(id: &str) -> Result<&str, String> {
    if is_block_id(id) {
        Ok(id)
    } else {
        Err(format!(
            "invalid block id {:?}: expected a lowercase UUID",
            id
        ))
    }
}

/// `id` if it is a shard id, else why not (for an INVALID_ARGUMENT).
pub fn check_shard_id(id: &str) -> Result<&str, String> {
    if is_shard_id(id) {
        Ok(id)
    } else {
        Err(format!(
            "invalid shard id {:?}: expected 1 to 64 letters, digits, '-' or '_'",
            id
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_block_ids_are_valid() {
        for _ in 0..1000 {
            assert!(is_block_id(&new_block_id()));
        }
    }

    #[test]
    fn paths_and_other_forms_are_not_block_ids() {
        for id in [
            "",
            "..",
            "../etc/passwd",
            "/etc/passwd",
            "a/b",
            "0123456789abcdef0123456789abcdef0123",
            "01234567-89ab-cdef-0123-456789abcdef.b3",
            "01234567-89AB-CDEF-0123-456789ABCDEF",
            "01234567-89ab-cdef-0123-456789abcde/",
            "01234567-89ab-cdef-0123-456789abcdeg",
            "{01234567-89ab-cdef-0123-456789abcdef}",
            "fence-test",
        ] {
            assert!(!is_block_id(id), "{:?}", id);
        }
        assert!(is_block_id("01234567-89ab-cdef-0123-456789abcdef"));
    }

    #[test]
    fn shard_ids() {
        for id in ["shard-1", "shard_2", "S3", "a"] {
            assert!(is_shard_id(id), "{:?}", id);
        }
        for id in ["", "..", "../x", "a/b", "a.b", "a b", &"x".repeat(65)] {
            assert!(!is_shard_id(id), "{:?}", id);
        }
    }
}
