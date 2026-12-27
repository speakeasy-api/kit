//! A receipt is the task ID only. Keep it separate from model-visible artifacts.
use std::{
    io::Read as _,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use super::{failure, identifier};
use crate::resilient_fs as fs;
use agentkit_tools_core::ToolError;

#[derive(Clone)]
pub(super) struct Receipts {
    pub(super) directory: PathBuf,
    scope: blake3::Hash,
}

impl Receipts {
    pub(super) fn new(root: &Path, session: &str, account: &str) -> Self {
        Self::scoped(
            crate::artifacts::base(root).with_file_name("sound"),
            session,
            account,
        )
    }

    pub(super) fn scoped(base: PathBuf, session: &str, account: &str) -> Self {
        let scope = blake3::Hasher::new()
            .update(blake3::hash(account.as_bytes()).as_bytes())
            .update(session.as_bytes())
            .finalize();
        Self {
            directory: base.join(scope.to_hex().as_str()),
            scope,
        }
    }

    fn digest(&self, task: &str) -> blake3::Hash {
        blake3::keyed_hash(self.scope.as_bytes(), task.as_bytes())
    }

    // One line per recent acknowledgement, newest first. The original
    // single pending handle is a valid one-line index. Recovery is a history,
    // not a claim about which tasks are still in progress on the server.
    const LIMIT: usize = 32;

    pub(super) fn acknowledge(&self, task: &str) -> Result<String, ToolError> {
        let handle = self.save(task)?;
        let path = self.directory.join("last_pending");
        let lock = self.directory.join("recovery.lock");
        let deadline = Instant::now() + Duration::from_secs(5);
        let failed = || failure("Could not index Sound receipt; check Sound history");
        // Only this blocking worker writes the index. Hold the cross-process
        // lease across the read/replace pair; release it on every exit, even
        // if the caller has stopped waiting. A handle already resolves before
        // it is published and readers see either complete index.
        let lease = loop {
            match fs::global().acquire_lease(&lock, &path, fs::LeaseMode::ExistingOrNew) {
                Ok(lease) => break lease,
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => return Err(failed()),
            }
        };
        let mut handles = self.recent()?;
        handles.retain(|old| old != &handle);
        handles.insert(0, handle.clone());
        handles.truncate(Self::LIMIT);
        let guarded = fs::global().guarded(&lease).map_err(|_| failed())?;
        guarded
            .replace_private(&path, handles.join("\n").as_bytes())
            .and_then(|()| guarded.require_disk(path))
            .map_err(|_| failed())?;
        Ok(handle)
    }

    pub(super) fn recent(&self) -> Result<Vec<String>, ToolError> {
        let unreadable = || failure("Cannot read Sound recovery history");
        let path = Path::new("last_pending");
        if !fs::try_exists(self.directory.join(path)).map_err(|_| unreadable())? {
            return Ok(Vec::new());
        }
        // 70-byte handles and one line separator each.
        let mut index = String::new();
        fs::open_beneath(&self.directory, path)
            .map_err(|_| unreadable())?
            .take((71 * Self::LIMIT) as u64)
            .read_to_string(&mut index)
            .map_err(|_| unreadable())?;
        if index.len() >= 71 * Self::LIMIT || index.lines().count() > Self::LIMIT {
            return Err(unreadable());
        }
        // A removed or corrupt receipt must neither expose a forged handle
        // nor prevent the acknowledgement of a different clip.
        Ok(index
            .lines()
            .filter(|handle| self.load(handle).is_ok())
            .map(str::to_owned)
            .collect())
    }

    pub(super) fn save(&self, task: &str) -> Result<String, ToolError> {
        if !identifier(task) {
            return Err(failure("Invalid Sound receipt"));
        }
        fs::create_private_dir_all(&self.directory)
            .map_err(|_| failure("Cannot create private Sound directory"))?;
        let handle = format!("sound_{}", self.digest(task).to_hex());
        fs::replace_private(self.directory.join(&handle), task.as_bytes())
            .map_err(|_| failure("Could not save Sound receipt"))?;
        fs::require_disk(self.directory.join(&handle))
            .map_err(|_| failure("Could not persist Sound receipt"))?;
        Ok(handle)
    }

    pub(super) fn load(&self, handle: &str) -> Result<String, ToolError> {
        let invalid =
            || ToolError::InvalidInput("Expected a Sound handle from this session".into());
        let digest = handle
            .strip_prefix("sound_")
            .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or_else(invalid)?;
        let mut task = String::new();
        fs::open_beneath(&self.directory, Path::new(handle))
            .map_err(|_| invalid())?
            .take(257)
            .read_to_string(&mut task)
            .map_err(|_| invalid())?;
        if !identifier(&task) || self.digest(&task).to_hex().as_str() != digest {
            return Err(invalid());
        }
        Ok(task)
    }
}
