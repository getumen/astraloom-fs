//! The names of the copies on this server (formal/tla/CopyNames.tla): the
//! Master gives a copy a name when it has it made, and a DELETE is for a name,
//! so that a late one cannot remove a newer copy.
//!
//! A name is in a file beside the block, `<block id>.name`, always in the hot
//! directory. A copy without one has the name 0: the write made it. The order
//! of the writes matters when the power fails:
//!
//! - A copy gets its name, on disk, **before** its data. If the data does not
//!   follow, an older copy has too high a name, or no copy has one. No DELETE
//!   is for that name, so at worst a copy stays that nobody lists.
//! - A block is deleted before its name.

use std::path::{Path, PathBuf};

pub const SUFFIX: &str = ".name";

fn path(dir: &Path, block_id: &str) -> PathBuf {
    dir.join(format!("{block_id}{SUFFIX}"))
}

/// The name of the copy of `block_id`, if there is a copy.
pub fn read(dir: &Path, block_id: &str) -> std::io::Result<u64> {
    match std::fs::read(path(dir, block_id)) {
        Ok(bytes) => {
            let bytes = bytes.try_into();
            bytes.map(u64::from_be_bytes).map_err(|_| {
                std::io::Error::other(format!("the name of block {block_id} is corrupt"))
            })
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e),
    }
}

/// Names the copy of `block_id`. It is on disk when this returns.
pub fn write(dir: &Path, block_id: &str, name: u64) -> std::io::Result<()> {
    let path = path(dir, block_id);
    if read(dir, block_id).is_ok_and(|now| now == name) {
        // It may be there without being synced, if the sync failed or the
        // process was killed before it.
        return match path.exists() {
            true => crate::disk::sync_parent(&path),
            false => Ok(()),
        };
    }
    let tmp = crate::fence::temporary(&path);
    crate::disk::write_synced(&tmp, &name.to_be_bytes())?;
    crate::disk::rename(&tmp, &path)?;
    crate::disk::sync_parent(&path)
}

pub fn remove(dir: &Path, block_id: &str) -> std::io::Result<()> {
    match crate::disk::remove_file(&path(dir, block_id)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
