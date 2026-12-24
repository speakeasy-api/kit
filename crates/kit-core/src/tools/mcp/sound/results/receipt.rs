//! A receipt is the task ID only. Keep it separate from model-visible artifacts.
use std::{
    io::Read as _,
    path::{Path, PathBuf},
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

    // This pointer means "last seen pending", not a claim about current
    // status. A cancelled wait can be recovered even after a process restart.
    pub(super) fn remember_pending(&self, handle: &str) -> Result<(), ToolError> {
        let path = self.directory.join("last_pending");
        fs::replace_private(&path, handle.as_bytes())
            .and_then(|()| fs::require_disk(path))
            .map_err(|_| failure("Could not save Sound recovery handle; do not resubmit"))
    }

    pub(super) fn last_pending(&self) -> Result<Option<String>, ToolError> {
        let unreadable = || failure("Cannot read Sound recovery handle");
        let path = Path::new("last_pending");
        if !fs::try_exists(self.directory.join(path)).map_err(|_| unreadable())? {
            return Ok(None);
        }
        let mut handle = String::new();
        fs::open_beneath(&self.directory, path)
            .map_err(|_| unreadable())?
            .take(71)
            .read_to_string(&mut handle)
            .map_err(|_| unreadable())?;
        self.load(&handle)?;
        Ok(Some(handle))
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
