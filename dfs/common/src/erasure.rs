use anyhow::{bail, Result};
use reed_solomon_erasure::galois_8::{self, ReedSolomon};
use reed_solomon_erasure::Field;

/// The most shards that the code over bytes can tell apart.
const MAX_SHARDS: usize = galois_8::Field::ORDER;

fn check(data_shards: usize, parity_shards: usize) -> Result<()> {
    if data_shards == 0 || parity_shards == 0 {
        bail!("data_shards and parity_shards must both be > 0");
    }
    match data_shards.checked_add(parity_shards) {
        Some(all) if all <= MAX_SHARDS => Ok(()),
        _ => bail!(
            "data_shards and parity_shards must be {MAX_SHARDS} at most together, not \
             {data_shards} and {parity_shards}"
        ),
    }
}

/// Whether a request may ask for these numbers. Both are 0 for copies.
pub fn check_requested(data_shards: i32, parity_shards: i32) -> Result<()> {
    if (data_shards, parity_shards) == (0, 0) {
        return Ok(());
    }
    // A negative number is refused as 0 is.
    let count = |n: i32| usize::try_from(n).unwrap_or(0);
    check(count(data_shards), count(parity_shards))
}

/// Encodes `data` into `data_shards + parity_shards` equal-sized shards.
/// Returns Vec of (data_shards + parity_shards) byte vectors.
/// The last `parity_shards` entries are parity.
pub fn encode(data: &[u8], data_shards: usize, parity_shards: usize) -> Result<Vec<Vec<u8>>> {
    check(data_shards, parity_shards)?;
    if data.is_empty() {
        bail!("data must not be empty");
    }
    let r = ReedSolomon::new(data_shards, parity_shards)
        .map_err(|e| anyhow::anyhow!("RS init error: {:?}", e))?;
    let shard_size = shard_len(data.len(), data_shards);
    let mut padded = data.to_vec();
    padded.resize(shard_size * data_shards, 0);
    let mut shards: Vec<Vec<u8>> = padded.chunks(shard_size).map(|c| c.to_vec()).collect();
    shards.resize(data_shards + parity_shards, vec![0u8; shard_size]);
    r.encode(&mut shards)
        .map_err(|e| anyhow::anyhow!("RS encode error: {:?}", e))?;
    Ok(shards)
}

/// Reconstructs original data from available shards.
/// `shards` has length `data_shards + parity_shards`.
/// Missing shards are represented as `None`.
/// Returns the original data (without padding), truncated to `original_len`.
pub fn decode(
    shards: &mut [Option<Vec<u8>>],
    data_shards: usize,
    parity_shards: usize,
    original_len: usize,
) -> Result<Vec<u8>> {
    check(data_shards, parity_shards)?;
    let r = ReedSolomon::new(data_shards, parity_shards)
        .map_err(|e| anyhow::anyhow!("RS init error: {:?}", e))?;
    r.reconstruct(shards)
        .map_err(|e| anyhow::anyhow!("RS reconstruct error: {:?}", e))?;
    let mut result = Vec::new();
    for (i, shard_opt) in shards[..data_shards].iter().enumerate() {
        let shard = shard_opt
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("data shard {} missing after reconstruction", i))?;
        result.extend_from_slice(shard);
    }
    result.truncate(original_len);
    Ok(result)
}

/// Returns the byte length of each shard for a given total data length.
/// Pads up to the nearest multiple of data_shards.
///
/// # Panics
/// Panics if `data_shards == 0`.
pub fn shard_len(data_len: usize, data_shards: usize) -> usize {
    assert!(data_shards > 0, "data_shards must be > 0");
    data_len.div_ceil(data_shards)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_decode_roundtrip() {
        let data = b"Hello, Erasure Coding World!";
        let shards = encode(data, 4, 2).unwrap();
        assert_eq!(shards.len(), 6);
        let mut opt_shards: Vec<Option<Vec<u8>>> = shards.iter().map(|s| Some(s.clone())).collect();
        let recovered = decode(&mut opt_shards, 4, 2, data.len()).unwrap();
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_decode_with_missing_shards() {
        let data = b"Hello, Erasure Coding World!";
        let shards = encode(data, 4, 2).unwrap();
        let mut opt_shards: Vec<Option<Vec<u8>>> = shards.iter().map(|s| Some(s.clone())).collect();
        opt_shards[1] = None;
        opt_shards[4] = None;
        let recovered = decode(&mut opt_shards, 4, 2, data.len()).unwrap();
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_encode_large_data() {
        let data: Vec<u8> = (0..10_000).map(|i| (i % 256) as u8).collect();
        let shards = encode(&data, 4, 2).unwrap();
        assert_eq!(shards.len(), 6);
        let mut opt_shards: Vec<Option<Vec<u8>>> = shards.iter().map(|s| Some(s.clone())).collect();
        let recovered = decode(&mut opt_shards, 4, 2, data.len()).unwrap();
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_shard_len() {
        assert_eq!(shard_len(28, 4), 7);
        assert_eq!(shard_len(10_000, 4), 2500);
        assert_eq!(shard_len(1, 4), 1); // ceil(1/4) = 1
    }

    #[test]
    fn test_encode_empty_data_returns_error() {
        // empty shards are rejected by reed-solomon-erasure
        let result = encode(&[], 4, 2);
        assert!(result.is_err());
    }

    #[test]
    fn test_numbers_of_shards() {
        let max = MAX_SHARDS;
        let numbers = [(0, 1), (1, 0), (1, max), (max, 1), (usize::MAX, 1)];
        for (data, parity) in numbers {
            let error = encode(b"x", data, parity).unwrap_err().to_string();
            assert!(error.contains("must b"), "{error}");
            let error = decode(&mut [], data, parity, 1).unwrap_err().to_string();
            assert!(error.contains("must b"), "{error}");
        }
        for (data, parity) in [(0, 0), (6, 3), (1, 255), (255, 1)] {
            assert!(check_requested(data, parity).is_ok());
        }
        for (data, parity) in [
            (6, 0),
            (0, 3),
            (-1, 3),
            (6, -3),
            (-6, -3),
            (i32::MAX, 1),
            (1, 256),
        ] {
            assert!(check_requested(data, parity).is_err(), "{data} {parity}");
        }
    }

    #[test]
    fn test_as_many_shards_as_there_can_be() {
        let shards = encode(b"at the limit", 1, MAX_SHARDS - 1).unwrap();
        assert_eq!(shards.len(), MAX_SHARDS);
        let mut shards: Vec<_> = shards.into_iter().map(Some).collect();
        shards[0] = None;
        let data = decode(&mut shards, 1, MAX_SHARDS - 1, 12).unwrap();
        assert_eq!(data, b"at the limit");
    }
}
