//! Local-filesystem backend.
//!
//! Layout: a key maps to the nested path `<root>/objects/<key>`, one directory per `/`
//! segment (builder's choice; it makes `List` a directory walk). Keys that cannot be a plain
//! relative path (empty, leading or trailing `/`, empty or `.` segments, NUL) are refused with
//! `Permanent`. As with any hierarchical layout, a key that is a path prefix of another key
//! (`a` and `a/b`) cannot coexist; the engine's keys never do that.
//!
//! Create-only is atomic and durable:
//! 1. write the bytes to a uniquely named file under `<root>/tmp` and fsync it;
//! 2. `link()` it to the final path. `link` fails with `EEXIST` if the target exists, so exactly
//!    one racing creator wins, and the object appears fully written or not at all (unlike a bare
//!    `O_CREAT|O_EXCL`, which would expose a partially written file to readers);
//! 3. unlink the temp name, then fsync the object's directory and every ancestor directory's
//!    entry up to `objects/`, so the new name survives a crash. This runs on every put that
//!    reaches the `link`, including `AlreadyExists` and puts that found a directory made by a
//!    racing writer, so a directory is never trusted to be durable just because it exists. A
//!    process-local set remembers directories whose own entry is already synced.
//!
//! Temp names are unique per attempt (pid, nanosecond clock, counter) and created with
//! `create_new`; a collision with a stale file retries under a new name and never deletes a file
//! we did not create. `new()` clears `<root>/tmp`, so a root must have one live instance.
//!
//! A failure before the `link` did not take effect (`Permanent`, or `Transient` for momentary
//! errors: EINTR, EWOULDBLOCK, EMFILE, ENFILE). A failure after a successful `link` is `Ambiguous`:
//! the object is visible, but we cannot promise durability. A failed sync on the `AlreadyExists`
//! path is `Transient` (our put had no effect; retry is safe).
use crate::Storage;
use bytes::Bytes;
use cambiumdb_core::conformance::slice_range;
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub struct LocalFsStorage {
    objects: Arc<PathBuf>,
    tmp: Arc<PathBuf>,
    /// Directories whose entry in their parent is known to be fsynced.
    synced: Arc<Mutex<HashSet<PathBuf>>>,
}

impl LocalFsStorage {
    pub fn new(root: PathBuf) -> io::Result<Self> {
        let objects = root.join("objects");
        let tmp = root.join("tmp");
        fs::create_dir_all(&objects)?;
        // Stale temp files from a previous run are garbage; start clean.
        match fs::remove_dir_all(&tmp) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        fs::create_dir_all(&tmp)?;
        sync_dir(&root)?;
        Ok(LocalFsStorage {
            objects: Arc::new(objects),
            tmp: Arc::new(tmp),
            synced: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    fn path_of(&self, key: &Key) -> Result<PathBuf, StorageError> {
        let s = key.as_str();
        let bad = s.is_empty()
            || s.contains('\0')
            || s.split('/').any(|seg| seg.is_empty() || seg == ".");
        if bad {
            return Err(StorageError::Permanent(format!(
                "key {s:?} is not representable as a file path"
            )));
        }
        Ok(self.objects.join(s))
    }

    fn put(&self, key: &Key, bytes: &[u8]) -> Result<PutOutcome, StorageError> {
        let dest = self.path_of(key)?;
        let perm = |e: io::Error| io_error(&e);
        let (tmp_path, mut f) = self.create_temp().map_err(perm)?;
        if let Err(e) = f.write_all(bytes).and_then(|()| f.sync_all()) {
            let _ = fs::remove_file(&tmp_path);
            return Err(perm(e));
        }
        drop(f);
        let parent = dest.parent().expect("object paths have a parent");
        if let Err(e) = fs::create_dir_all(parent) {
            let _ = fs::remove_file(&tmp_path);
            return Err(perm(e));
        }
        let linked = fs::hard_link(&tmp_path, &dest);
        let _ = fs::remove_file(&tmp_path);
        match linked {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => self
                .sync_ancestors(parent)
                .map(|()| PutOutcome::AlreadyExists)
                .map_err(|_| StorageError::Transient),
            Err(e) => Err(perm(e)),
            // The object is visible now; failing to make it durable leaves its fate unknown.
            Ok(()) => self
                .sync_ancestors(parent)
                .map(|()| PutOutcome::Created)
                .map_err(|_| StorageError::Ambiguous),
        }
    }

    /// Create a uniquely named temp file, retrying under a new name if one already exists.
    fn create_temp(&self) -> io::Result<(PathBuf, File)> {
        for _ in 0..16 {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos());
            let path = self.tmp.join(format!(
                "{}-{nanos}-{}",
                std::process::id(),
                TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            match File::create_new(&path) {
                Ok(f) => return Ok((path, f)),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not find an unused temp name",
        ))
    }

    /// Make the entries on the path to `parent` durable: the file's own entry (in `parent`),
    /// then each directory's entry in its parent, from `parent` up to `objects/`. Directories
    /// already synced by this process are skipped.
    fn sync_ancestors(&self, parent: &Path) -> io::Result<()> {
        sync_dir(parent)?;
        let mut dir = parent;
        while dir != self.objects.as_path() {
            let up = dir.parent().expect("under objects/");
            if !self.synced.lock().unwrap().contains(dir) {
                sync_dir(up)?;
                self.synced.lock().unwrap().insert(dir.to_path_buf());
            }
            dir = up;
        }
        Ok(())
    }

    fn get(
        &self,
        key: &Key,
        range: &Option<std::ops::Range<u64>>,
    ) -> Result<Option<Bytes>, StorageError> {
        let path = self.path_of(key)?;
        match fs::read(&path) {
            Ok(data) => Ok(Some(Bytes::copy_from_slice(slice_range(&data, range)))),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(io_error(&e)),
        }
    }

    /// Removes the object; a missing one is `Ok`. The parent directory is synced either way, so
    /// a delete that returns `Ok` is durable even when an earlier attempt removed the file and
    /// failed to sync.
    fn delete(&self, key: &Key) -> Result<(), StorageError> {
        let path = self.path_of(key)?;
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) => {}
            Err(e) => return Err(io_error(&e)),
        }
        let Some(parent) = path.parent() else {
            return Ok(());
        };
        match sync_dir(parent) {
            Ok(()) => Ok(()),
            // No directory, so no entry to make durable.
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                Ok(())
            }
            // The file is gone but its removal may not survive a crash.
            Err(_) => Err(StorageError::Ambiguous),
        }
    }

    fn list(&self, prefix: &Key) -> Result<Vec<Key>, StorageError> {
        let p = prefix.as_str();
        // Walk from the deepest whole directory in the prefix, then filter by string prefix.
        let start = match p.rfind('/') {
            Some(i) => self.objects.join(&p[..i]),
            None => (*self.objects).clone(),
        };
        let mut out = Vec::new();
        let mut stack = vec![start];
        while let Some(dir) = stack.pop() {
            let rd = match fs::read_dir(&dir) {
                Ok(rd) => rd,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                    ) =>
                {
                    continue
                }
                Err(e) => return Err(io_error(&e)),
            };
            for entry in rd {
                let entry = entry.map_err(|e| io_error(&e))?;
                let path = entry.path();
                let ft = entry.file_type().map_err(|e| io_error(&e))?;
                if ft.is_dir() {
                    stack.push(path);
                } else if let Ok(rel) = path.strip_prefix(&*self.objects) {
                    let name = rel
                        .to_string_lossy()
                        .replace(std::path::MAIN_SEPARATOR, "/");
                    if name.starts_with(p) {
                        if let Ok(k) = Key::new(name) {
                            out.push(k);
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

/// Maps an I/O error to the storage vocabulary. Interrupted calls, would-block, and running out
/// of file descriptors (EMFILE 24, ENFILE 23) are momentary, so they are `Transient`: the
/// request did not take effect and can be retried. Everything else is `Permanent`.
pub(crate) fn io_error(e: &io::Error) -> StorageError {
    if matches!(
        e.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
    ) || matches!(e.raw_os_error(), Some(23 | 24))
    {
        StorageError::Transient
    } else {
        StorageError::Permanent(e.to_string())
    }
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Which request a blocking task was running, so a panic can be answered in kind.
#[derive(Clone, Copy)]
enum Op {
    Put,
    Get,
    List,
    Delete,
}

impl Op {
    fn of(req: &StorageRequest) -> Op {
        match req {
            StorageRequest::PutIfAbsent { .. } => Op::Put,
            StorageRequest::Get { .. } => Op::Get,
            StorageRequest::List { .. } => Op::List,
            StorageRequest::Delete { .. } => Op::Delete,
        }
    }

    /// The response for a request whose blocking task panicked. A put or delete may or may not
    /// have happened; a read did not change anything.
    fn panicked(self, msg: String) -> StorageResponse {
        let permanent = || StorageError::Permanent(msg.clone());
        match self {
            Op::Put => StorageResponse::Put(Err(StorageError::Ambiguous)),
            Op::Delete => StorageResponse::Delete(Err(StorageError::Ambiguous)),
            Op::Get => StorageResponse::Get(Err(permanent())),
            Op::List => StorageResponse::List(Err(permanent())),
        }
    }
}

#[async_trait::async_trait]
impl Storage for LocalFsStorage {
    async fn execute(&self, req: StorageRequest) -> StorageResponse {
        let this = self.clone();
        let op = Op::of(&req);
        let joined = tokio::task::spawn_blocking(move || match req {
            StorageRequest::PutIfAbsent { key, bytes } => {
                StorageResponse::Put(this.put(&key, &bytes))
            }
            StorageRequest::Get { key, range } => StorageResponse::Get(this.get(&key, &range)),
            StorageRequest::List { prefix } => StorageResponse::List(this.list(&prefix)),
            StorageRequest::Delete { key } => StorageResponse::Delete(this.delete(&key)),
        })
        .await;
        joined.unwrap_or_else(|e| op.panicked(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panicked_task_is_answered_in_kind() {
        let k = Key::new("a".to_string()).unwrap();
        let reqs = [
            StorageRequest::PutIfAbsent {
                key: k.clone(),
                bytes: Bytes::new(),
            },
            StorageRequest::Get {
                key: k.clone(),
                range: None,
            },
            StorageRequest::List { prefix: k.clone() },
            StorageRequest::Delete { key: k },
        ];
        for req in reqs {
            let resp = Op::of(&req).panicked("boom".into());
            let ok = match (&req, &resp) {
                (StorageRequest::PutIfAbsent { .. }, StorageResponse::Put(Err(e)))
                | (StorageRequest::Delete { .. }, StorageResponse::Delete(Err(e))) => {
                    *e == StorageError::Ambiguous
                }
                (StorageRequest::Get { .. }, StorageResponse::Get(Err(e)))
                | (StorageRequest::List { .. }, StorageResponse::List(Err(e))) => {
                    matches!(e, StorageError::Permanent(_))
                }
                _ => false,
            };
            assert!(ok, "{req:?} answered {resp:?}");
        }
    }

    #[test]
    fn momentary_io_errors_are_transient() {
        for e in [
            io::Error::from(io::ErrorKind::Interrupted),
            io::Error::from(io::ErrorKind::WouldBlock),
            io::Error::from_raw_os_error(24), // EMFILE
            io::Error::from_raw_os_error(23), // ENFILE
        ] {
            assert_eq!(io_error(&e), StorageError::Transient, "{e}");
        }
    }

    #[test]
    fn other_io_errors_are_permanent() {
        for e in [
            io::Error::from(io::ErrorKind::PermissionDenied),
            io::Error::from_raw_os_error(28), // ENOSPC
        ] {
            assert!(matches!(io_error(&e), StorageError::Permanent(_)), "{e}");
        }
    }
}
