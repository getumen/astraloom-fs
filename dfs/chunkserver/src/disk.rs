//! Every change that this server makes to its storage directories goes through
//! these functions, so that a test can record the changes and work out what
//! a power failure would leave of them (chunkserver/power_failure.rs).
//!
//! A new or renamed file survives a power failure once its data is synced
//! (`write_synced`) and then the directory that has its name (`sync_dir`).

use std::io::Write;
use std::path::Path;

/// Writes `data` to a new file at `path` and syncs it, but not its name.
pub(crate) fn write_synced(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let mut file = change(path, || std::fs::File::create(path), || Event::Create(path))?;
    change(path, || file.write_all(data), || Event::Write(path, data))?;
    change(path, || file.sync_all(), || Event::SyncFile(path))
}

pub(crate) fn rename(from: &Path, to: &Path) -> std::io::Result<()> {
    change(to, || std::fs::rename(from, to), || Event::Rename(from, to))
}

/// Gives the file `from` the name `to` as well; fails if there is one.
pub(crate) fn hard_link(from: &Path, to: &Path) -> std::io::Result<()> {
    let link = || std::fs::hard_link(from, to);
    change(to, link, || Event::Link(from, to))
}

pub(crate) fn remove_file(path: &Path) -> std::io::Result<()> {
    change(path, || std::fs::remove_file(path), || Event::Remove(path))
}

pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    let sync = || std::fs::File::open(dir)?.sync_all();
    change(dir, sync, || Event::SyncDir(dir))
}

/// Syncs the directory holding `path`, so that a file created or renamed in
/// it survives a power failure.
pub(crate) fn sync_parent(path: &Path) -> std::io::Result<()> {
    match path.parent() {
        Some(dir) if dir != Path::new("") => sync_dir(dir),
        _ => sync_dir(Path::new(".")),
    }
}

/// Creates the directory `dir` and those above it that are missing. When this
/// returns, the names of the new ones are synced. A name is synced before
/// anything is created below it; so of the directories that are there already,
/// only the last one can be new, from a process that was killed before the sync.
pub(crate) fn create_dir_all(dir: &Path) -> std::io::Result<()> {
    if dir.is_dir() {
        return match sync_parent(dir) {
            // Made by somebody else, who has to see to it.
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => Ok(()),
            synced => synced,
        };
    }
    if let Some(parent) = dir.parent().filter(|p| *p != Path::new("")) {
        create_dir_all(parent)?;
    }
    match change(dir, || std::fs::create_dir(dir), || Event::CreateDir(dir)) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => Err(e),
        _ => sync_parent(dir),
    }
}

/// A change that was made.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum Event<'a> {
    CreateDir(&'a Path),
    Create(&'a Path),
    Write(&'a Path, &'a [u8]),
    SyncFile(&'a Path),
    Link(&'a Path, &'a Path),
    Rename(&'a Path, &'a Path),
    Remove(&'a Path),
    SyncDir(&'a Path),
}

#[cfg(not(test))]
fn change<'a, T>(
    _path: &Path,
    run: impl FnOnce() -> std::io::Result<T>,
    _event: impl FnOnce() -> Event<'a>,
) -> std::io::Result<T> {
    run()
}

#[cfg(test)]
use crate::chunkserver::power_failure::change;
