// Project:   dfe-receiver
// File:      src/server/wec/bookmark/file.rs
// Purpose:   Keep the bookmarks of Windows hosts in files
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One small file for each record, for a receiver with one replica.
//!
//! They're in a folder of their own below the configured one, each named by the
//! SHA-256 of its key, which is inside. A file with any other name isn't ours.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Read as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aws_lc_rs::digest::{SHA256, digest};
use data_encoding::HEXLOWER;
use jiff::Timestamp;
use parking_lot::Mutex;
use scalo::io::write_durable;
use tokio::sync::Semaphore;
use tracing::warn;

use super::queue::{Queued, Sink};
use super::{Key, Value, Write, damaged, kept, text};
use crate::config::wec::WecBookmarks;
use crate::server::wec::position::Positions;

/// The most files written at once.
const AT_ONCE: usize = 8;
/// The folder below the configured one.
const FOLDER: &str = "bookmarks";
const LOCK: &str = ".lock";
const RECORD: &str = ".json";
/// One that isn't synced, before it takes its record's place.
const NEW: &str = ".new";
/// Far past what the longest record takes.
const LARGEST: u64 = 1024 * 1024;

/// A directory of records, which one receiver has to itself.
pub struct Files {
    dir: PathBuf,
    deployment: String,
    positions: Arc<Mutex<Positions>>,
    /// The lock on the directory, once everything in it has been read.
    held: tokio::sync::Mutex<Option<File>>,
    at_once: Semaphore,
}

impl Files {
    /// The store `bookmarks` names, whose records go to `positions`.
    pub fn open(bookmarks: &WecBookmarks, positions: Arc<Mutex<Positions>>) -> Queued<Self> {
        Queued::new(Self {
            dir: bookmarks.file.path.join(FOLDER),
            deployment: bookmarks.deployment.clone(),
            positions,
            held: tokio::sync::Mutex::default(),
            at_once: Semaphore::new(AT_ONCE),
        })
    }
}

impl Sink for Files {
    async fn keep(
        &self,
        _: impl Fn() -> Vec<Write> + Send + Sync,
        write: impl Fn(Vec<Write>) + Send + Sync,
    ) -> Result<(), String> {
        // Held over the load, so whoever comes meanwhile waits for it.
        let mut held = self.held.lock().await;
        if held.is_none() {
            let (dir, deployment) = (self.dir.clone(), self.deployment.clone());
            let load = tokio::task::spawn_blocking(move || load(&dir, &deployment));
            let path = self.dir.display();
            let (lock, mut positions) = load
                .await
                .map_err(text)?
                .map_err(|e| format!("bookmarks.file.path {path}: {e}"))?;
            let unseen = positions.unseen(Timestamp::now());
            let mut own = self.positions.lock();
            *own = positions;
            write(unseen);
            *held = Some(lock);
        }
        Ok(())
    }

    async fn put(&self, key: &Key, value: Option<&Value>) -> Result<(), String> {
        if self.held.lock().await.is_none() {
            return Err("the directory isn't open yet".to_owned());
        }
        if self.positions.lock().is_back(key, value) {
            return Ok(());
        }
        let name = serde_json::to_vec(&(&self.deployment, key)).map_err(text)?;
        let name = HEXLOWER.encode(digest(&SHA256, &name).as_ref());
        let record = kept(value).map(|value| serde_json::to_vec(&(&self.deployment, key, value)));
        let record = record.transpose().map_err(text)?;
        let is_heard = matches!(key, Key::Heard(_));
        let dir = self.dir.clone();
        let _one = self.at_once.acquire().await.map_err(text)?;
        let put = move || {
            let path = dir.join(format!("{name}{RECORD}"));
            match record {
                // One that a crash loses costs a repeat, so it isn't worth a sync.
                Some(record) if is_heard => {
                    let new = dir.join(name + NEW);
                    fs::write(&new, record)?;
                    fs::rename(new, path)
                }
                Some(record) => write_durable(&path, &record),
                None => match fs::remove_file(path) {
                    Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
                    // Synced, so a crash can't undo it and keep one that came after.
                    _ => File::open(dir)?.sync_all(),
                },
            }
        };
        let put = tokio::task::spawn_blocking(put).await.map_err(text)?;
        put.map_err(text)?;
        self.positions.lock().read(key, kept(value));
        Ok(())
    }
}

/// A file of ours.
#[derive(Debug, PartialEq, Eq)]
enum Ours {
    Record,
    /// What a crash left of a write.
    Cut,
}

/// What the file `name` is, `None` for one we'd never write.
fn ours(name: &str) -> Option<Ours> {
    let is_hash = |own: &&str| own.len() == 64 && HEXLOWER.decode(own.as_bytes()).is_ok();
    if name.strip_suffix(RECORD).as_ref().is_some_and(is_hash) {
        return Some(Ours::Record);
    }
    let cut = name.strip_suffix(NEW).or_else(|| {
        // `write_durable`'s: a dot, the name, two numbers and `.tmp`.
        let cut = name.strip_prefix('.')?.strip_suffix(".tmp")?;
        cut.split_once(RECORD).map(|(own, _)| own)
    });
    cut.filter(is_hash).map(|_| Ours::Cut)
}

/// The lock on `dir`, and what its records say.
fn load(dir: &Path, deployment: &str) -> io::Result<(File, Positions)> {
    let corrupt = dir.join("corrupt");
    fs::create_dir_all(&corrupt)?;
    let lock = File::create(dir.join(LOCK))?;
    lock.try_lock()?;
    let mut positions = Positions::default();
    let mut strangers = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let (path, name) = (entry.path(), entry.file_name());
        if !entry.file_type()?.is_file() || name == LOCK {
            continue;
        }
        match name.to_str().and_then(ours) {
            Some(Ours::Record) => {}
            Some(Ours::Cut) => {
                fs::remove_file(path)?;
                continue;
            }
            None => {
                strangers.push(name);
                continue;
            }
        }
        let mut record = Vec::new();
        let mut file = File::open(&path)?.take(LARGEST);
        let is_whole = (file.read_to_end(&mut record)? as u64) < LARGEST;
        let record = serde_json::from_slice::<(String, Key, Value)>(&record).ok();
        match record.filter(|_| is_whole) {
            Some((own, key, value)) if own == deployment => positions.read(&key, Some(&value)),
            Some(_) => {}
            None => {
                damaged(&name.display());
                fs::rename(path, corrupt.join(name))?;
            }
        }
    }
    if let Some(first) = strangers.first() {
        let (dir, files) = (dir.display(), strangers.len());
        let first = first.display();
        warn!(%dir, files, %first, "wec: files that aren't bookmarks are left alone");
    }
    Ok((lock, positions))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::tests::{keeps, replica};
    use super::*;
    use crate::config::wec::WecBookmarkFiles;
    use crate::server::wec::bookmark::Store as _;

    fn bookmarks(dir: &Path) -> WecBookmarks {
        WecBookmarks {
            deployment: "acme-prod".to_owned(),
            file: WecBookmarkFiles {
                path: dir.join("wec"),
            },
            ..WecBookmarks::default()
        }
    }

    #[tokio::test]
    async fn files_keep_the_contract() {
        let dir = tempfile::tempdir().unwrap();
        let bookmarks = |deployment: &str| WecBookmarks {
            deployment: deployment.to_owned(),
            ..bookmarks(dir.path())
        };
        keeps(|deployment, positions| Files::open(&bookmarks(deployment), positions)).await;
    }

    /// A second receiver on one directory gets nothing out of it, and has it once
    /// the first has gone.
    #[tokio::test]
    async fn one_receiver_has_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        let bookmarks = bookmarks(dir.path());
        let open = |positions| Files::open(&bookmarks, positions);
        let one = replica(open);
        one.store.read().await.unwrap();
        let two = replica(open);
        assert!(two.store.read().await.is_err());
        drop(one);
        two.reads().await;
    }

    #[test]
    fn a_file_is_ours_by_its_whole_name() {
        let hash = "0a".repeat(32);
        for (name, want) in [
            (format!("{hash}.json"), Some(Ours::Record)),
            (format!("{hash}.new"), Some(Ours::Cut)),
            (format!(".{hash}.json.71.3.tmp"), Some(Ours::Cut)),
            (hash.clone(), None),
            (format!("{hash}.json.gz"), None),
            (format!("{}.json", hash.to_uppercase()), None),
            (format!("{}.json", &hash[1..]), None),
            (format!(".{hash}.tmp"), None),
            ("dlq.ndjson".to_owned(), None),
            ("config.yaml".to_owned(), None),
            (".tmp".to_owned(), None),
        ] {
            assert_eq!(ours(&name), want, "{name}");
        }
    }

    /// Whatever else is in the directory, or in ours below it, stays.
    #[tokio::test]
    async fn a_strangers_file_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let bookmarks = bookmarks(dir.path());
        let ours = bookmarks.file.path.join(FOLDER);
        fs::create_dir_all(&ours).unwrap();
        let theirs = ["dlq.ndjson", "config.yaml", "backup", "a.new", ".b.tmp"];
        let theirs = theirs.map(|name| [bookmarks.file.path.join(name), ours.join(name)]);
        for path in theirs.as_flattened() {
            fs::write(path, path.to_str().unwrap()).unwrap();
        }
        let own = replica(|positions| Files::open(&bookmarks, positions));
        own.reads().await;
        own.stores("srv1", 7).await;
        for path in theirs.as_flattened() {
            assert_eq!(fs::read_to_string(path).unwrap(), path.to_str().unwrap());
        }
    }

    /// A load that fails part way leaves nothing of what it had read.
    #[tokio::test]
    async fn a_load_that_fails_gives_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let bookmarks = bookmarks(dir.path());
        let open = |positions| Files::open(&bookmarks, positions);
        let one = replica(open);
        one.reads().await;
        for host in 0..30 {
            one.stores(&format!("srv{host}"), 7).await;
        }
        drop(one);
        // A damaged one that can't be put aside, because a folder is in its place.
        let folder = bookmarks.file.path.join(FOLDER);
        let hurt = format!("{}.json", "0a".repeat(32));
        fs::write(folder.join(&hurt), "x").unwrap();
        fs::create_dir_all(folder.join("corrupt").join(&hurt)).unwrap();
        let two = replica(open);
        assert!(two.store.read().await.is_err());
        for host in 0..30 {
            assert_eq!(two.number(&format!("srv{host}")), 0);
        }
        fs::remove_dir_all(folder.join("corrupt")).unwrap();
        two.reads().await;
        assert_eq!(two.number("srv1"), 7);
    }

    /// A damaged file costs its own host alone, and what a crash left goes.
    #[tokio::test]
    async fn a_damaged_file_is_put_aside() {
        let dir = tempfile::tempdir().unwrap();
        let bookmarks = bookmarks(dir.path());
        let open = |positions| Files::open(&bookmarks, positions);
        let one = replica(open);
        one.reads().await;
        for host in ["srv1", "srv2"] {
            one.stores(host, 7).await;
        }
        drop(one);
        let is_of = |path: &Path, host: &str| {
            let text = fs::read_to_string(path).unwrap_or_default();
            text.contains(host)
        };
        let folder = bookmarks.file.path.join(FOLDER);
        let files = fs::read_dir(&folder).unwrap();
        let mut paths = files.map(|own| own.unwrap().path());
        let hurt = paths.find(|path| is_of(path, "srv1")).unwrap();
        let too_large = [fs::read(&hurt).unwrap(), vec![b' '; 1024 * 1024]].concat();
        for bad in [&b"[\"acme-prod\",{\"Pos"[..], &too_large] {
            fs::write(&hurt, bad).unwrap();
            fs::write(hurt.with_extension("new"), "x").unwrap();
            let two = replica(open);
            two.reads().await;
            assert_eq!((two.number("srv1"), two.number("srv2")), (0, 7));
            assert!(!hurt.exists() && !hurt.with_extension("new").exists());
            let aside = folder.join("corrupt");
            assert!(aside.join(hurt.file_name().unwrap()).exists());
        }
    }
}
