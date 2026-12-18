/// Compute the number of bytes available for a block read.
/// An offset at or past EOF is invalid, matching the read RPC's behavior.
pub(crate) fn read_length(total_size: u64, offset: u64, length: u64) -> Option<u64> {
    if offset >= total_size {
        return None;
    }
    let remaining = total_size - offset;
    let result = if length < remaining {
        length
    } else {
        remaining
    };
    // These assertions are verified for every u64 input by formal/check.sh.
    assert!(result <= length);
    assert!(result <= remaining);
    assert!(result == length || result == remaining);
    assert!(offset + result <= total_size);
    Some(result)
}
