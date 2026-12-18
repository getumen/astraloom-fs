//! BLAKE3 integrity of blocks.
//!
//! A block's identity is the BLAKE3 hash of its bytes, recorded in the
//! Master at CompleteFile. A reader verifies whatever it reads against that
//! hash, including a range of the block: BLAKE3 is a Merkle tree, and the
//! block is cut into groups of `GROUP_LEN` bytes, each a complete subtree of
//! it. The *outboard* of a block is the chaining value of each group, in
//! order. To verify a range, a reader reads the whole groups covering it,
//! computes their chaining values, takes the others from the outboard, and
//! merges them up to the root: if the root equals the recorded hash, the
//! groups it read are the block's (the outboard itself need not be trusted).

use blake3::hazmat::{
    merge_subtrees_non_root, merge_subtrees_root, ChainingValue, HasherExt, Mode,
};

/// Bytes per hash group: a power-of-two multiple of BLAKE3's 1 KiB chunk,
/// so each group is a subtree. A 64 MiB block has a 32 KiB outboard.
pub const GROUP_LEN: u64 = 64 * 1024;

/// Bytes of a hash or chaining value.
pub const HASH_LEN: usize = 32;

pub type Hash = [u8; HASH_LEN];

/// The BLAKE3 hash of `data`.
pub fn hash(data: &[u8]) -> Hash {
    *blake3::hash(data).as_bytes()
}

/// A hash from its bytes, if it has the right length.
pub fn parse(bytes: &[u8]) -> Option<Hash> {
    bytes.try_into().ok()
}

/// Hex of a hash, for messages.
pub fn hex(hash: &[u8]) -> String {
    hash.iter().map(|b| format!("{:02x}", b)).collect()
}

/// Number of groups of a block of `total` bytes (an empty block has one).
pub fn groups(total: u64) -> u64 {
    total.div_ceil(GROUP_LEN).max(1)
}

/// The BLAKE3 hash and the outboard of `data`. The outboard is empty if the
/// block is a single group: the group is then the whole block.
pub fn outboard(data: &[u8]) -> (Hash, Vec<u8>) {
    if data.len() as u64 <= GROUP_LEN {
        return (hash(data), Vec::new());
    }
    let cvs: Vec<ChainingValue> = data
        .chunks(GROUP_LEN as usize)
        .enumerate()
        .map(|(i, group)| group_cv(i as u64 * GROUP_LEN, group))
        .collect();
    (root(&cvs), cvs.concat())
}

/// The range `[start, end)` of whole groups that covers `[offset, offset +
/// len)` of a block of `total` bytes.
pub fn widen(total: u64, offset: u64, len: u64) -> (u64, u64) {
    let start = offset - offset % GROUP_LEN;
    let end = offset.saturating_add(len).min(total);
    let end = end.div_ceil(GROUP_LEN).saturating_mul(GROUP_LEN).min(total);
    (start, end)
}

/// Checks that `data` is the bytes `[data_offset, data_offset + data.len())`
/// of the block of `total` bytes whose BLAKE3 hash is `expected`, given the
/// block's (untrusted) `outboard`. `data` must be whole groups (the last one
/// may end at the end of the block). Data covering the whole block is
/// checked by hashing it, and needs no outboard.
pub fn verify(
    expected: &Hash,
    total: u64,
    data_offset: u64,
    data: &[u8],
    outboard: &[u8],
) -> Result<(), String> {
    let end = data_offset
        .checked_add(data.len() as u64)
        .filter(|end| *end <= total)
        .ok_or_else(|| {
            format!(
                "range at {} of {} bytes exceeds the block's {} bytes",
                data_offset,
                data.len(),
                total
            )
        })?;
    if data_offset == 0 && end == total {
        let actual = hash(data);
        return if &actual == expected {
            Ok(())
        } else {
            Err(format!(
                "BLAKE3 mismatch: expected {}, read {}",
                hex(expected),
                hex(&actual)
            ))
        };
    }
    if data.is_empty()
        || !data_offset.is_multiple_of(GROUP_LEN)
        || (!end.is_multiple_of(GROUP_LEN) && end != total)
    {
        return Err(format!(
            "range [{}, {}) is not whole groups of the block",
            data_offset, end
        ));
    }
    let n = groups(total) as usize;
    if outboard.len() != n * HASH_LEN {
        return Err(format!(
            "outboard has {} bytes, a block of {} bytes needs {}",
            outboard.len(),
            total,
            n * HASH_LEN
        ));
    }
    let mut cvs: Vec<ChainingValue> = outboard
        .chunks(HASH_LEN)
        .map(|cv| cv.try_into().expect("chunks of HASH_LEN"))
        .collect();
    let first = (data_offset / GROUP_LEN) as usize;
    for (i, group) in data.chunks(GROUP_LEN as usize).enumerate() {
        cvs[first + i] = group_cv(data_offset + i as u64 * GROUP_LEN, group);
    }
    let actual = root(&cvs);
    if &actual == expected {
        Ok(())
    } else {
        Err(format!(
            "BLAKE3 mismatch in [{}, {}): expected root {}, read root {}",
            data_offset,
            end,
            hex(expected),
            hex(&actual)
        ))
    }
}

/// The chaining value of the group at `offset`.
fn group_cv(offset: u64, group: &[u8]) -> ChainingValue {
    let mut hasher = blake3::Hasher::new();
    hasher.set_input_offset(offset);
    hasher.update(group);
    hasher.finalize_non_root()
}

/// Number of groups in the left subtree of `n` (> 1) groups: the largest
/// power of two below `n`, as in BLAKE3's tree (groups are subtrees).
fn left_len(n: usize) -> usize {
    n.div_ceil(2).next_power_of_two()
}

fn subtree(cvs: &[ChainingValue]) -> ChainingValue {
    if cvs.len() == 1 {
        return cvs[0];
    }
    let (left, right) = cvs.split_at(left_len(cvs.len()));
    merge_subtrees_non_root(&subtree(left), &subtree(right), Mode::Hash)
}

/// The root hash of two or more groups.
fn root(cvs: &[ChainingValue]) -> Hash {
    let (left, right) = cvs.split_at(left_len(cvs.len()));
    *merge_subtrees_root(&subtree(left), &subtree(right), Mode::Hash).as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    const G: usize = GROUP_LEN as usize;

    #[test]
    fn the_root_of_the_groups_is_the_blake3_hash() {
        for len in [
            0,
            1,
            G - 1,
            G,
            G + 1,
            2 * G,
            3 * G - 5,
            4 * G,
            5 * G + 1,
            7 * G,
            8 * G + 3,
            13 * G,
        ] {
            let data = data(len);
            let (root, outboard) = outboard(&data);
            assert_eq!(root, hash(&data), "len {}", len);
            let n = if len as u64 <= GROUP_LEN {
                0
            } else {
                groups(len as u64)
            };
            assert_eq!(outboard.len(), n as usize * HASH_LEN);
        }
    }

    #[test]
    fn every_range_of_an_intact_block_verifies() {
        for len in [1, G, G + 1, 3 * G - 5, 5 * G + 1, 8 * G] {
            let data = data(len);
            let (root, outboard) = outboard(&data);
            let total = len as u64;
            for (offset, n) in [
                (0, 1),
                (0, total),
                (total - 1, 1),
                (total / 2, total / 3 + 1),
            ] {
                let (start, end) = widen(total, offset, n);
                assert!(start <= offset && end >= (offset + n).min(total));
                let part = &data[start as usize..end as usize];
                verify(&root, total, start, part, &outboard)
                    .unwrap_or_else(|e| panic!("len {} range {}+{}: {}", len, offset, n, e));
            }
        }
    }

    #[test]
    fn a_corrupt_byte_in_a_range_fails_verification() {
        let data = data(5 * G + 1);
        let (root, outboard) = outboard(&data);
        let total = data.len() as u64;
        let (start, end) = widen(total, 2 * GROUP_LEN + 10, 100);
        let mut part = data[start as usize..end as usize].to_vec();
        part[10] ^= 1;
        assert!(verify(&root, total, start, &part, &outboard).is_err());
        // The whole block, too.
        let mut whole = data.clone();
        whole[3 * G] ^= 1;
        assert!(verify(&root, total, 0, &whole, &[]).is_err());
    }

    #[test]
    fn a_forged_outboard_does_not_pass_bad_data() {
        // A server that corrupts a group and serves an outboard matching the
        // corrupt data is still caught: the root differs.
        let data = data(4 * G);
        let (root, _) = outboard(&data);
        let mut bad = data.clone();
        bad[G + 1] ^= 0xff;
        let (_, bad_outboard) = outboard(&bad);
        let total = data.len() as u64;
        let part = &bad[G..2 * G];
        assert!(verify(&root, total, GROUP_LEN, part, &bad_outboard).is_err());
    }

    #[test]
    fn ranges_must_be_whole_groups() {
        let data = data(3 * G);
        let (root, outboard) = outboard(&data);
        let total = data.len() as u64;
        assert!(verify(&root, total, 1, &data[1..G], &outboard).is_err());
        assert!(verify(&root, total, 0, &data[..G - 1], &outboard).is_err());
        assert!(verify(&root, total, 0, &data[..G], &outboard[..HASH_LEN]).is_err());
        assert!(verify(&root, total, 2 * GROUP_LEN, &data[..2 * G], &outboard).is_err());
    }
}
