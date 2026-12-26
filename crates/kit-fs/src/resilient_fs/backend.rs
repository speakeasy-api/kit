//! Native filesystem boundary. Ownership never falls back to an in-process lock.
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};

/// Stable native file identity, scoped to a volume. Not a content fingerprint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileIdentity {
    pub volume: u64,
    pub file: u64,
}
#[cfg(unix)]
fn metadata_identity(metadata: &fs::Metadata) -> FileIdentity {
    use std::os::unix::fs::MetadataExt;
    FileIdentity {
        volume: metadata.dev(),
        file: metadata.ino(),
    }
}

#[derive(Default, Clone, Debug)]
pub struct DiskOpenOptions {
    pub read: bool,
    pub write: bool,
    pub append: bool,
    pub truncate: bool,
    pub create: bool,
    pub create_new: bool,
    pub private: bool,
    /// Native open flags. Access, creation and truncation use the fields above.
    pub custom_flags: i32,
}
#[derive(Clone, Debug)]
pub struct DiskEntry {
    pub path: PathBuf,
    pub file_name: OsString,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseMode {
    CreateNew,
    ExistingOrNew,
}
#[derive(Clone, Debug)]
pub struct LeaseRequest {
    pub path: PathBuf,
    pub scope: PathBuf,
    pub mode: LeaseMode,
    pub remove_on_drop: bool,
}
#[derive(Clone, Copy, Debug)]
pub struct DiskStat {
    pub is_file: bool,
    pub is_dir: bool,
    pub len: u64,
    pub modified: std::time::SystemTime,
    pub identity: FileIdentity,
    pub ctime: i64,
    pub ctime_nsec: i64,
    #[cfg(unix)]
    pub mode: u32,
}

#[doc(hidden)]
pub fn open_checked_beneath(root: &Path, relative: &Path) -> io::Result<File> {
    native::open_beneath(root, relative)
}

#[doc(hidden)]
pub fn open_checked_regular(path: &Path) -> io::Result<File> {
    native::open(
        path,
        &DiskOpenOptions {
            read: true,
            ..Default::default()
        },
    )
}

/// Lookup errors reject a mutation. Only a failed open of an existing
/// file may be eligible for buffered fallback.
pub enum WritePreflight {
    Fallback,
    Existing(io::Result<Box<dyn BackendFile>>),
}

/// The first present sidecar, in caller-supplied priority order.
#[doc(hidden)]
pub enum Sidecar {
    Preferred(Vec<u8>),
    Alternate(Vec<u8>),
    Missing,
}

/// One directory walk shared between adjacent sibling lookups. A target
/// lookup can supply the first lease walk; only a fresh post-token walk
/// can supply writable preflight. Never retained by an open file or lease.
#[doc(hidden)]
pub struct AppendParent {
    #[cfg(unix)]
    parent: Option<native::Parent>,
}
impl AppendParent {
    pub(super) fn empty() -> Self {
        Self {
            #[cfg(unix)]
            parent: None,
        }
    }

    pub(super) fn is_canonical_sibling(&self, path: &Path) -> bool {
        #[cfg(unix)]
        {
            self.parent
                .as_ref()
                .is_some_and(|parent| parent.is_canonical_sibling(path))
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            false
        }
    }

    #[cfg(unix)]
    pub(super) fn sibling_identity(&self, path: &Path) -> Option<io::Result<FileIdentity>> {
        self.parent
            .as_ref()
            .and_then(|parent| parent.sibling_identity(path))
    }

    pub(super) fn open_sibling_append(
        &self,
        path: &Path,
        options: &DiskOpenOptions,
    ) -> Option<io::Result<WritePreflight>> {
        #[cfg(unix)]
        {
            self.parent
                .as_ref()
                .and_then(|parent| parent.open_sibling_append(path, options))
        }
        #[cfg(not(unix))]
        {
            let _ = (path, options);
            None
        }
    }
}

pub trait Backend: Send + Sync {
    /// Optional clean-disk read. None leaves the caller on ordinary lookups.
    fn read_sidecar_snapshot(
        &self,
        _source: &Path,
        _preferred: &std::ffi::OsStr,
        _alternate: Option<&std::ffi::OsStr>,
    ) -> Option<(Sidecar, std::time::SystemTime)> {
        None
    }

    /// Clean-disk sidecar + mtime read that runs `verify_lease` AFTER reading
    /// the sidecar and verifies the parent directory was not swapped.
    /// Only `DiskBackend` opts in.
    #[doc(hidden)]
    fn read_sidecar_snapshot_with_lease(
        &self,
        _source: &Path,
        _preferred: &std::ffi::OsStr,
        _alternate: Option<&std::ffi::OsStr>,
        _verify_lease: &mut dyn FnMut(&mut AppendParent) -> io::Result<()>,
    ) -> Option<io::Result<Option<(Sidecar, std::time::SystemTime)>>> {
        None
    }

    /// Whether this backend supports `open_sibling_append` directly under `State`.
    #[doc(hidden)]
    fn supports_sibling_append(&self) -> bool {
        false
    }

    /// A fresh, no-follow name lookup that also yields the directory for
    /// an adjacent lease check. None keeps the ordinary lookup path.
    #[doc(hidden)]
    fn append_identity(&self, _path: &Path) -> Option<io::Result<(FileIdentity, AppendParent)>> {
        None
    }

    /// Validate the parent and leaf and open an existing file without
    /// creating or truncating it. Only used with a clean namespace.
    fn preflight_write(
        &self,
        _path: &Path,
        _options: &DiskOpenOptions,
    ) -> io::Result<WritePreflight> {
        Ok(WritePreflight::Fallback)
    }
    #[doc(hidden)]
    fn preflight_append(
        &self,
        path: &Path,
        options: &DiskOpenOptions,
        _parent: AppendParent,
    ) -> io::Result<WritePreflight> {
        self.preflight_write(path, options)
    }
    /// Open an existing sibling file for append inside a freshly-walked lease
    /// parent without a second full root traversal. Only `DiskBackend` opts in.
    #[doc(hidden)]
    fn open_sibling_append(
        &self,
        _path: &Path,
        _options: &DiskOpenOptions,
        _pin: &AppendParent,
    ) -> Option<io::Result<WritePreflight>> {
        None
    }
    /// Stat a sibling file inside a freshly-walked lease parent without a
    /// second full root traversal. Only `DiskBackend` opts in.
    #[doc(hidden)]
    fn sibling_identity(
        &self,
        _path: &Path,
        _pin: &AppendParent,
    ) -> Option<io::Result<FileIdentity>> {
        None
    }
    fn open(&self, path: &Path, options: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>>;
    fn metadata(&self, path: &Path, follow: bool) -> io::Result<fs::Metadata>;
    fn identity(&self, path: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
        #[cfg(unix)]
        {
            self.metadata(path, follow)
                .map(|m| Some(metadata_identity(&m)))
        }
        #[cfg(not(unix))]
        {
            let _ = (path, follow);
            Ok(None)
        }
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DiskEntry>>;
    fn read_dir_with_types(
        &self,
        path: &Path,
    ) -> io::Result<Vec<(DiskEntry, Option<fs::FileType>)>> {
        Ok(self
            .read_dir(path)?
            .into_iter()
            .map(|entry| (entry, None))
            .collect())
    }
    fn read_link(&self, path: &Path) -> io::Result<PathBuf>;
    fn canonicalize(&self, path: &Path) -> io::Result<PathBuf>;
    /// Can an existing absolute path be resolved without normalizing its parent first?
    #[doc(hidden)]
    fn supports_direct_canonicalize(&self) -> bool {
        false
    }
    fn create_dir(&self, path: &Path, private: bool) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn remove_dir(&self, path: &Path) -> io::Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
        if self.metadata(to, false).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "destination already exists",
            ));
        }
        self.rename(from, to)
    }
    fn set_permissions(&self, path: &Path, p: Permissions) -> io::Result<()>;
    fn sync_directory(&self, path: &Path) -> io::Result<()>;
    fn acquire_lease(&self, request: &LeaseRequest) -> io::Result<Box<dyn BackendLease>>;
    fn open_beneath(&self, root: &Path, relative: &Path) -> io::Result<Box<dyn BackendFile>>;
    fn batch_stat_in_dir(
        &self,
        _dir: &Path,
        _names: &[String],
    ) -> Option<io::Result<Vec<io::Result<DiskStat>>>> {
        None
    }
}
pub trait BackendFile: Read + Write + Seek + Send {
    fn metadata(&self) -> io::Result<fs::Metadata>;
    fn identity(&self) -> io::Result<Option<FileIdentity>> {
        #[cfg(unix)]
        {
            self.metadata().map(|m| Some(metadata_identity(&m)))
        }
        #[cfg(not(unix))]
        {
            Ok(None)
        }
    }
    fn metadata_and_identity(&self) -> io::Result<(fs::Metadata, Option<FileIdentity>)> {
        Ok((self.metadata()?, self.identity()?))
    }
    fn set_len(&self, size: u64) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
    fn sync_all(&self) -> io::Result<()>;
    fn set_permissions(&self, p: Permissions) -> io::Result<()>;
}
pub trait BackendLease: Send + Sync {
    fn check(&self) -> io::Result<()>;
    #[doc(hidden)]
    fn check_for_append(&self, _pin: &mut AppendParent) -> io::Result<()> {
        self.check()
    }
    #[doc(hidden)]
    fn held_parent(&self) -> Option<AppendParent> {
        None
    }
}
impl BackendFile for File {
    fn metadata(&self) -> io::Result<fs::Metadata> {
        File::metadata(self)
    }
    fn identity(&self) -> io::Result<Option<FileIdentity>> {
        native::file_identity(self).map(Some)
    }
    #[cfg(unix)]
    fn metadata_and_identity(&self) -> io::Result<(fs::Metadata, Option<FileIdentity>)> {
        let meta = File::metadata(self)?;
        let identity = metadata_identity(&meta);
        Ok((meta, Some(identity)))
    }
    fn set_len(&self, size: u64) -> io::Result<()> {
        File::set_len(self, size)
    }
    fn sync_data(&self) -> io::Result<()> {
        native::sync_data(self)
    }
    fn sync_all(&self) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        if self.metadata()?.is_file() {
            native::preflush(self)?;
        }
        File::sync_all(self)
    }
    fn set_permissions(&self, p: Permissions) -> io::Result<()> {
        // A new file's logical permissions can come from its parent. Windows
        // Permissions also contains FILE_ATTRIBUTE_DIRECTORY, which cannot be
        // applied to a file. Carry only the readonly bit to the staged file.
        #[cfg(windows)]
        let p = {
            let mut own = self.metadata()?.permissions();
            own.set_readonly(p.readonly());
            own
        };
        File::set_permissions(self, p)
    }
}
#[derive(Default)]
pub struct DiskBackend;
impl Backend for DiskBackend {
    #[cfg(unix)]
    fn read_sidecar_snapshot(
        &self,
        source: &Path,
        preferred: &std::ffi::OsStr,
        alternate: Option<&std::ffi::OsStr>,
    ) -> Option<(Sidecar, std::time::SystemTime)> {
        native::read_sidecar_snapshot(source, preferred, alternate).ok()
    }

    #[cfg(unix)]
    fn read_sidecar_snapshot_with_lease(
        &self,
        source: &Path,
        preferred: &std::ffi::OsStr,
        alternate: Option<&std::ffi::OsStr>,
        verify_lease: &mut dyn FnMut(&mut AppendParent) -> io::Result<()>,
    ) -> Option<io::Result<Option<(Sidecar, std::time::SystemTime)>>> {
        Some(native::read_sidecar_snapshot_with_lease(
            source,
            preferred,
            alternate,
            verify_lease,
        ))
    }

    #[cfg(unix)]
    fn supports_sibling_append(&self) -> bool {
        true
    }

    #[cfg(unix)]
    fn append_identity(&self, path: &Path) -> Option<io::Result<(FileIdentity, AppendParent)>> {
        Some(native::parent(path).and_then(|parent| {
            let identity = parent.identity(false)?;
            Ok((
                identity,
                AppendParent {
                    parent: Some(parent),
                },
            ))
        }))
    }
    #[cfg(unix)]
    fn preflight_write(
        &self,
        path: &Path,
        options: &DiskOpenOptions,
    ) -> io::Result<WritePreflight> {
        self.preflight_append(path, options, AppendParent::empty())
    }
    #[cfg(unix)]
    fn preflight_append(
        &self,
        path: &Path,
        options: &DiskOpenOptions,
        pin: AppendParent,
    ) -> io::Result<WritePreflight> {
        if options.create || options.create_new || options.truncate || options.custom_flags != 0 {
            return Ok(WritePreflight::Fallback);
        }
        // Only reuse the final lease walk for a sibling's initial lookup.
        // Parent::open still resolves the path from root after opening it.
        if options.append
            && let Some(parent) = pin.parent.and_then(|p| p.into_sibling(path))
        {
            return parent.preflight_write(options);
        }
        // Pinning the immediate parent is speculative. A missing leaf may
        // still be creatable through buffered replay if the pin fails.
        let Ok(parent) = native::parent(path) else {
            return Ok(WritePreflight::Fallback);
        };
        parent.preflight_write(options)
    }
    #[cfg(unix)]
    fn open_sibling_append(
        &self,
        path: &Path,
        options: &DiskOpenOptions,
        pin: &AppendParent,
    ) -> Option<io::Result<WritePreflight>> {
        pin.open_sibling_append(path, options)
    }
    #[cfg(unix)]
    fn sibling_identity(
        &self,
        path: &Path,
        pin: &AppendParent,
    ) -> Option<io::Result<FileIdentity>> {
        pin.sibling_identity(path)
    }
    fn open(&self, path: &Path, o: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
        Ok(Box::new(native::open(path, o)?))
    }
    fn metadata(&self, path: &Path, follow: bool) -> io::Result<fs::Metadata> {
        if follow {
            fs::metadata(path)
        } else {
            fs::symlink_metadata(path)
        }
    }
    fn identity(&self, path: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
        native::path_identity(path, follow).map(Some)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DiskEntry>> {
        let mut entries = Vec::new();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            entries.try_reserve(1).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "directory inventory allocation failed",
                )
            })?;
            entries.push(DiskEntry {
                path: entry.path(),
                file_name: entry.file_name(),
            });
        }
        Ok(entries)
    }
    fn read_dir_with_types(
        &self,
        path: &Path,
    ) -> io::Result<Vec<(DiskEntry, Option<fs::FileType>)>> {
        let mut entries = Vec::new();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            entries.try_reserve(1).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "directory inventory allocation failed",
                )
            })?;
            let file_type = entry.file_type().ok();
            entries.push((
                DiskEntry {
                    path: entry.path(),
                    file_name: entry.file_name(),
                },
                file_type,
            ));
        }
        Ok(entries)
    }
    fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        fs::read_link(path)
    }
    fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
        fs::canonicalize(path)
    }
    fn supports_direct_canonicalize(&self) -> bool {
        true
    }
    fn create_dir(&self, path: &Path, private: bool) -> io::Result<()> {
        native::create_dir(path, private)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        native::remove(path, false)
    }
    fn remove_dir(&self, path: &Path) -> io::Result<()> {
        native::remove(path, true)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        native::rename(from, to)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
        native::rename_no_replace(from, to)
    }
    fn set_permissions(&self, path: &Path, p: Permissions) -> io::Result<()> {
        native::set_permissions(path, p)
    }
    fn sync_directory(&self, path: &Path) -> io::Result<()> {
        native::sync_directory(path)
    }
    fn acquire_lease(&self, request: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
        acquire_lease(request)
    }
    fn open_beneath(&self, root: &Path, relative: &Path) -> io::Result<Box<dyn BackendFile>> {
        Ok(Box::new(native::open_beneath(root, relative)?))
    }
    fn batch_stat_in_dir(
        &self,
        dir: &Path,
        names: &[String],
    ) -> Option<io::Result<Vec<io::Result<DiskStat>>>> {
        #[cfg(unix)]
        {
            Some(native::batch_stat_in_dir(dir, names))
        }
        #[cfg(not(unix))]
        {
            let _ = (dir, names);
            None
        }
    }
}
fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "file identity, token, or private ownership changed",
    )
}
#[cfg(unix)]
mod native {
    use super::*;
    use std::ffi::{CStr, CString};
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
    use std::path::Component;
    fn denied() -> io::Error {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "lease identity, token, or private ownership changed",
        )
    }
    fn open_at(parent: &File, name: &std::ffi::OsStr, directory: bool) -> io::Result<File> {
        // Most Unix components fit in 255 bytes. Keep the terminator on the
        // stack for the duration of openat, without imposing a new path limit.
        let bytes = name.as_bytes();
        let mut buffer = [0u8; 256];
        let long_name;
        let name = if bytes.len() < buffer.len() {
            buffer[..bytes.len()].copy_from_slice(bytes);
            CStr::from_bytes_with_nul(&buffer[..=bytes.len()])
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?
        } else {
            long_name = CString::new(bytes)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
            &long_name
        };
        open_named(parent, name, directory)
    }
    fn open_named(parent: &File, name: &CStr, directory: bool) -> io::Result<File> {
        let flags = libc::O_RDONLY
            | libc::O_CLOEXEC
            | libc::O_NOFOLLOW
            | libc::O_NONBLOCK
            | if directory { libc::O_DIRECTORY } else { 0 };
        // SAFETY: parent is live, name is NUL terminated, and no creation mode is needed.
        let fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: openat returned a fresh descriptor owned by this function.
        Ok(unsafe { File::from_raw_fd(fd) })
    }
    pub(super) fn open_beneath(root: &Path, relative: &Path) -> io::Result<File> {
        let parts: Vec<_> = relative.components().collect();
        if parts.is_empty() || parts.iter().any(|p| !matches!(p, Component::Normal(_))) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected nonempty relative path without traversal",
            ));
        }
        let parent_dir = parent(&root.join(".kit-root-anchor"))?.dir;
        let mut dir: Option<File> = None;
        for (index, part) in parts.iter().enumerate() {
            if let Component::Normal(name) = part {
                let base = dir.as_ref().unwrap_or(&parent_dir);
                dir = Some(open_at(base, name, index + 1 < parts.len())?);
            }
        }
        let dir = dir.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected nonempty relative path without traversal",
            )
        })?;
        if !dir.metadata()?.is_file() || dir.metadata()?.nlink() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a regular file",
            ));
        }
        Ok(dir)
    }
    pub(super) fn batch_stat_in_dir(
        dir: &Path,
        names: &[String],
    ) -> io::Result<Vec<io::Result<DiskStat>>> {
        let pinned = parent(&dir.join(".kit-root-anchor"))?.dir;
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let mut components = Path::new(name).components();
            let is_single_normal = matches!(components.next(), Some(Component::Normal(_)))
                && components.next().is_none();
            if !is_single_normal {
                out.push(Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected a single normal filename",
                )));
                continue;
            }
            let Ok(c_name) = CString::new(name.as_bytes()) else {
                out.push(Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "path contains NUL",
                )));
                continue;
            };
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: pinned is a valid open directory fd, c_name is NUL-terminated, st is valid.
            let rc = unsafe {
                libc::fstatat(
                    pinned.as_raw_fd(),
                    c_name.as_ptr(),
                    &mut st,
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
            if rc != 0 {
                out.push(Err(io::Error::last_os_error()));
                continue;
            }
            let file_type = st.st_mode & libc::S_IFMT;
            if file_type == libc::S_IFLNK {
                out.push(Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "symlink in managed path",
                )));
                continue;
            }
            let modified = modified_time(&st);
            out.push(Ok(DiskStat {
                is_file: file_type == libc::S_IFREG,
                is_dir: file_type == libc::S_IFDIR,
                len: u64::try_from(st.st_size).unwrap_or(0),
                modified,
                identity: FileIdentity {
                    volume: st.st_dev as u64,
                    file: st.st_ino as u64,
                },
                ctime: st.st_ctime as i64,
                ctime_nsec: st.st_ctime_nsec as i64,
                mode: st.st_mode as u32,
            }));
        }
        Ok(out)
    }
    fn modified_time(st: &libc::stat) -> std::time::SystemTime {
        let secs = st.st_mtime;
        let nsecs = u32::try_from(st.st_mtime_nsec).unwrap_or(0);
        if secs >= 0 {
            std::time::UNIX_EPOCH + std::time::Duration::new(secs as u64, nsecs)
        } else {
            std::time::UNIX_EPOCH
                .checked_sub(std::time::Duration::new(secs.unsigned_abs(), 0))
                .unwrap_or(std::time::UNIX_EPOCH)
        }
    }

    pub(super) fn read_sidecar_snapshot(
        source: &Path,
        preferred: &std::ffi::OsStr,
        alternate: Option<&std::ffi::OsStr>,
    ) -> io::Result<(Sidecar, std::time::SystemTime)> {
        let pinned = parent(source)?;
        let mut sidecar = Sidecar::Missing;
        for (index, name) in std::iter::once(preferred).chain(alternate).enumerate() {
            if Path::new(name).file_name() != Some(name) {
                return Err(denied());
            }
            let mut file = match open_at(&pinned.dir, name, false) {
                Ok(file) => file,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let meta = file.metadata()?;
            if !meta.is_file() || meta.nlink() != 1 {
                return Err(denied());
            }
            let bytes = super::super::Fs::read_native_to_end(&mut file)?;
            sidecar = if index == 0 {
                Sidecar::Preferred(bytes)
            } else {
                Sidecar::Alternate(bytes)
            };
            break;
        }
        // Read the transcript timestamp after the title, through a fresh
        // root walk. A directory swap during the read forces fallback.
        let current = parent(source)?;
        pinned.check_directory(&current)?;
        let stat = current.stat(false)?;
        if stat.st_mode & libc::S_IFMT != libc::S_IFREG || stat.st_nlink != 1 || stat.st_mtime < 0 {
            return Err(denied());
        }
        Ok((sidecar, modified_time(&stat)))
    }
    pub(super) fn read_sidecar_snapshot_with_lease(
        source: &Path,
        preferred: &std::ffi::OsStr,
        alternate: Option<&std::ffi::OsStr>,
        verify_lease: &mut dyn FnMut(&mut AppendParent) -> io::Result<()>,
    ) -> io::Result<Option<(Sidecar, std::time::SystemTime)>> {
        let Ok(pinned) = parent(source) else {
            // Even when sidecar reading falls back, run the lease verification
            // so callers still observe lease loss directly.
            let mut pin = AppendParent::empty();
            verify_lease(&mut pin)?;
            return Ok(None);
        };
        let mut sidecar = Sidecar::Missing;
        for (index, name) in std::iter::once(preferred).chain(alternate).enumerate() {
            if Path::new(name).file_name() != Some(name) {
                let mut pin = AppendParent::empty();
                verify_lease(&mut pin)?;
                return Ok(None);
            }
            let mut file = match open_at(&pinned.dir, name, false) {
                Ok(file) => file,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(_) => {
                    let mut pin = AppendParent::empty();
                    verify_lease(&mut pin)?;
                    return Ok(None);
                }
            };
            let Ok(meta) = file.metadata() else {
                let mut pin = AppendParent::empty();
                verify_lease(&mut pin)?;
                return Ok(None);
            };
            if !meta.is_file() || meta.nlink() != 1 {
                let mut pin = AppendParent::empty();
                verify_lease(&mut pin)?;
                return Ok(None);
            }
            let Ok(bytes) = super::super::Fs::read_native_to_end(&mut file) else {
                let mut pin = AppendParent::empty();
                verify_lease(&mut pin)?;
                return Ok(None);
            };
            sidecar = if index == 0 {
                Sidecar::Preferred(bytes)
            } else {
                Sidecar::Alternate(bytes)
            };
            break;
        }
        // Linearize AFTER reading the sidecar: verify the live lease in a fresh
        // root traversal, confirm the parent directory was not swapped during
        // the read, and stat the transcript through that verified directory.
        let mut current = AppendParent::empty();
        verify_lease(&mut current)?;
        let Some(current_parent) = current.parent.as_ref() else {
            return Ok(None);
        };
        if !current_parent.is_canonical_sibling(source)
            || pinned.check_directory(current_parent).is_err()
        {
            return Ok(None);
        }
        let Ok(Ok(stat)) = current_parent
            .with_sibling_c_name(source, |c_name| {
                let mut info = std::mem::MaybeUninit::<libc::stat>::uninit();
                // SAFETY: live parent descriptor, NUL-terminated sibling name, valid stat buffer.
                if unsafe {
                    libc::fstatat(
                        current_parent.dir.as_raw_fd(),
                        c_name.as_ptr(),
                        info.as_mut_ptr(),
                        libc::AT_SYMLINK_NOFOLLOW,
                    )
                } != 0
                {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: successful fstatat initialized `info`.
                Ok(unsafe { info.assume_init() })
            })
            .ok_or_else(denied)
        else {
            return Ok(None);
        };
        if stat.st_mode & libc::S_IFMT != libc::S_IFREG || stat.st_nlink != 1 || stat.st_mtime < 0 {
            return Ok(None);
        }
        Ok(Some((sidecar, modified_time(&stat))))
    }
    pub(super) struct Parent {
        dir: std::sync::Arc<File>,
        name: std::sync::Arc<CStr>,
        path: std::sync::Arc<Path>,
    }
    pub(super) fn parent(path: &Path) -> io::Result<Parent> {
        let absolute = if path.is_absolute() {
            path.to_owned()
        } else {
            std::env::current_dir()?.join(path)
        };
        let mut dir: Option<File> = None;
        let mut parts = absolute.components().peekable();
        while let Some(part) = parts.next() {
            match part {
                Component::RootDir | Component::CurDir => continue,
                Component::Normal(name) if parts.peek().is_none() => {
                    let dir = match dir {
                        Some(d) => d,
                        None => OpenOptions::new()
                            .read(true)
                            .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC)
                            .open("/")?,
                    };
                    return Ok(Parent {
                        dir: std::sync::Arc::new(dir),
                        name: CString::new(name.as_bytes())
                            .map_err(|_| {
                                io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL")
                            })?
                            .into(),
                        path: std::sync::Arc::from(absolute),
                    });
                }
                Component::Normal(name) => {
                    let root;
                    let base = match dir.as_ref() {
                        Some(d) => d,
                        None => {
                            root = OpenOptions::new()
                                .read(true)
                                .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC)
                                .open("/")?;
                            &root
                        }
                    };
                    dir = Some(open_at(base, name, true)?);
                }
                _ => return Err(denied()),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a file name",
        ))
    }
    impl Parent {
        #[cfg(target_os = "macos")]
        pub(super) fn clone_ref(&self) -> Self {
            Self {
                dir: std::sync::Arc::clone(&self.dir),
                name: std::sync::Arc::clone(&self.name),
                path: std::sync::Arc::clone(&self.path),
            }
        }
        pub(super) fn is_canonical_sibling(&self, path: &Path) -> bool {
            if !path.is_absolute()
                || path.file_name().is_none()
                || path
                    .components()
                    .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
            {
                return false;
            }
            let Some(parent) = path.parent() else {
                return false;
            };
            self.path.parent() == Some(parent)
        }
        fn with_sibling_c_name<R>(&self, path: &Path, f: impl FnOnce(&CStr) -> R) -> Option<R> {
            let name = path.file_name()?;
            if path.parent()? != self.path.parent()? || self.path.file_name()? == name {
                return None;
            }
            let bytes = name.as_bytes();
            let mut buffer = [0u8; 256];
            if bytes.len() < buffer.len() {
                buffer[..bytes.len()].copy_from_slice(bytes);
                let c_name = CStr::from_bytes_with_nul(&buffer[..=bytes.len()]).ok()?;
                Some(f(c_name))
            } else {
                let owned = CString::new(bytes).ok()?;
                Some(f(&owned))
            }
        }
        pub(super) fn sibling_identity(&self, path: &Path) -> Option<io::Result<FileIdentity>> {
            self.with_sibling_c_name(path, |c_name| {
                let mut info = std::mem::MaybeUninit::<libc::stat>::uninit();
                // SAFETY: live parent descriptor, NUL-terminated sibling name, valid stat buffer.
                if unsafe {
                    libc::fstatat(
                        self.dir.as_raw_fd(),
                        c_name.as_ptr(),
                        info.as_mut_ptr(),
                        libc::AT_SYMLINK_NOFOLLOW,
                    )
                } != 0
                {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: successful fstatat initialized `info`.
                let info = unsafe { info.assume_init() };
                #[allow(clippy::unnecessary_cast)]
                Ok(FileIdentity {
                    volume: info.st_dev as u64,
                    file: info.st_ino,
                })
            })
        }
        /// Open an existing sibling file for append inside this freshly-walked
        /// parent directory without performing a second full traversal from `/`.
        /// Always issues a fresh kernel `openat` so POSIX permissions and macOS
        /// ACLs (including `deny write` / `deny append`) are enforced on every append.
        pub(super) fn open_sibling_append(
            &self,
            path: &Path,
            options: &DiskOpenOptions,
        ) -> Option<io::Result<WritePreflight>> {
            if !options.append
                || options.create
                || options.create_new
                || options.truncate
                || options.custom_flags != 0
            {
                return None;
            }
            self.with_sibling_c_name(path, |c_name| {
                if self.dir.metadata()?.permissions().readonly() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "parent directory is read-only",
                    ));
                }
                let mut info = std::mem::MaybeUninit::<libc::stat>::uninit();
                // SAFETY: live parent descriptor, NUL-terminated sibling name, valid stat buffer.
                if unsafe {
                    libc::fstatat(
                        self.dir.as_raw_fd(),
                        c_name.as_ptr(),
                        info.as_mut_ptr(),
                        libc::AT_SYMLINK_NOFOLLOW,
                    )
                } != 0
                {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::NotFound {
                        return Ok(WritePreflight::Fallback);
                    }
                    return Err(err);
                }
                // SAFETY: successful fstatat initialized `info`.
                let info = unsafe { info.assume_init() };
                if info.st_mode & libc::S_IFMT == libc::S_IFLNK {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "symlink in managed path",
                    ));
                }
                super::super::validate_write_target(
                    info.st_mode & libc::S_IFMT == libc::S_IFREG,
                    info.st_nlink > 1,
                    info.st_mode & 0o222 == 0,
                )?;
                let access = if options.read {
                    libc::O_RDWR
                } else {
                    libc::O_WRONLY
                };
                let flags =
                    access | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_APPEND;
                // SAFETY: live directory descriptor and NUL-terminated name.
                let fd = unsafe { libc::openat(self.dir.as_raw_fd(), c_name.as_ptr(), flags, 0) };
                if fd < 0 {
                    return Ok(WritePreflight::Existing(Err(io::Error::last_os_error())));
                }
                // SAFETY: fd is newly owned.
                let file = unsafe { File::from_raw_fd(fd) };
                let held = file.metadata()?;
                #[allow(clippy::unnecessary_cast)]
                if !held.is_file()
                    || held.nlink() != 1
                    || held.dev() != info.st_dev as u64
                    || held.ino() != info.st_ino
                {
                    return Ok(WritePreflight::Existing(Err(denied())));
                }
                Ok(WritePreflight::Existing(Ok(
                    Box::new(file) as Box<dyn BackendFile>
                )))
            })
        }
        pub(super) fn into_sibling(mut self, path: &Path) -> Option<Self> {
            let name = path.file_name()?;
            if path.parent()? != self.path.parent()? || self.path.file_name()? == name {
                return None;
            }
            self.name = CString::new(name.as_bytes()).ok()?.into();
            self.path = std::sync::Arc::from(path);
            Some(self)
        }
        pub(super) fn preflight_write(
            &self,
            options: &DiskOpenOptions,
        ) -> io::Result<WritePreflight> {
            if self.dir.metadata()?.permissions().readonly() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "parent directory is read-only",
                ));
            }
            let info = match self.stat(false) {
                Ok(info) => info,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    // A missing leaf has no post-open identity check. Resolve
                    // it again through the ordinary creation path.
                    return Ok(WritePreflight::Fallback);
                }
                Err(e) => return Err(e),
            };
            if info.st_mode & libc::S_IFMT == libc::S_IFLNK {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "symlink in managed path",
                ));
            }
            super::super::validate_write_target(
                info.st_mode & libc::S_IFMT == libc::S_IFREG,
                info.st_nlink > 1,
                info.st_mode & 0o222 == 0,
            )?;
            // Parent::open walks from root again and checks both identities
            // before returning a writable descriptor.
            let file = self.open(options);
            Ok(WritePreflight::Existing(
                file.map(|file| Box::new(file) as Box<dyn BackendFile>),
            ))
        }
        pub(super) fn open(&self, o: &DiskOpenOptions) -> io::Result<File> {
            if !(o.read || o.write || o.append)
                || ((o.truncate || o.create || o.create_new) && !(o.write || o.append))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid open options",
                ));
            }
            let access = if o.read && (o.write || o.append) {
                libc::O_RDWR
            } else if o.write || o.append {
                libc::O_WRONLY
            } else {
                libc::O_RDONLY
            };
            // Never truncate before checking the opened inode. In particular a
            // replay image must not change another file through a hard link.
            let flags = access
                | libc::O_CLOEXEC
                | libc::O_NOFOLLOW
                | libc::O_NONBLOCK
                | (o.custom_flags
                    & !(libc::O_ACCMODE | libc::O_TRUNC | libc::O_CREAT | libc::O_EXCL))
                | if o.append { libc::O_APPEND } else { 0 }
                | if o.create_new {
                    libc::O_CREAT | libc::O_EXCL
                } else if o.create {
                    libc::O_CREAT
                } else {
                    0
                };
            // SAFETY: live directory descriptor and NUL-terminated name; mode supplied for creation.
            let fd = unsafe {
                libc::openat(
                    self.dir.as_raw_fd(),
                    self.name.as_ptr(),
                    flags,
                    if o.private { 0o600 } else { 0o666 },
                )
            };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: fd is newly owned.
            let file = unsafe { File::from_raw_fd(fd) };
            let held = file.metadata()?;
            if !held.is_file() || held.nlink() != 1 {
                return Err(denied());
            }
            self.check(&file)?;
            if o.truncate {
                file.set_len(0)?;
            }
            Ok(file)
        }
        pub(super) fn check(&self, file: &File) -> io::Result<Self> {
            self.check_with_sibling(file, None)
                .map(|(parent, _)| parent)
        }
        pub(super) fn check_with_sibling(
            &self,
            file: &File,
            sibling: Option<Self>,
        ) -> io::Result<(Self, fs::Metadata)> {
            // A target lookup can have seen a transient replacement. Never
            // fence the lease based on a lock in an unrelated directory.
            // Keep the ordinary post-open directory check in either case.
            let sibling = sibling
                .and_then(|p| p.into_sibling(&self.path))
                .filter(|p| self.check_directory(p).is_ok());
            let current = match sibling {
                Some(parent) => parent,
                None => parent(&self.path)?,
            };
            let named = open_named(&current.dir, &current.name, false)?;
            self.check_directory(&current)?;
            let a = file.metadata()?;
            let b = named.metadata()?;
            if !a.is_file() || a.nlink() != 1 || a.dev() != b.dev() || a.ino() != b.ino() {
                return Err(denied());
            }
            Ok((current, a))
        }
        fn check_directory(&self, current: &Self) -> io::Result<()> {
            let held_dir = self.dir.metadata()?;
            let named_dir = current.dir.metadata()?;
            if held_dir.dev() != named_dir.dev() || held_dir.ino() != named_dir.ino() {
                return Err(denied());
            }
            Ok(())
        }
        pub(super) fn remove(&self, directory: bool) -> io::Result<()> {
            // SAFETY: descriptors and names remain live through the syscall.
            let result = unsafe {
                libc::unlinkat(
                    self.dir.as_raw_fd(),
                    self.name.as_ptr(),
                    if directory { libc::AT_REMOVEDIR } else { 0 },
                )
            };
            if result == 0 {
                Ok(())
            } else {
                Err(io::Error::last_os_error())
            }
        }
    }
    pub(super) fn open(path: &Path, o: &DiskOpenOptions) -> io::Result<File> {
        parent(path)?.open(o)
    }
    pub(super) fn remove(path: &Path, directory: bool) -> io::Result<()> {
        parent(path)?.remove(directory)
    }
    pub(super) fn create_dir(path: &Path, private: bool) -> io::Result<()> {
        let p = parent(path)?;
        // SAFETY: live descriptor, terminated name and valid mode.
        if unsafe {
            libc::mkdirat(
                p.dir.as_raw_fd(),
                p.name.as_ptr(),
                if private { 0o700 } else { 0o777 },
            )
        } == 0
        {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    pub(super) fn rename(from: &Path, to: &Path) -> io::Result<()> {
        let a = parent(from)?;
        let b = parent(to)?;
        // SAFETY: both parent descriptors and names remain live.
        if unsafe {
            libc::renameat(
                a.dir.as_raw_fd(),
                a.name.as_ptr(),
                b.dir.as_raw_fd(),
                b.name.as_ptr(),
            )
        } == 0
        {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    pub(super) fn rename_no_replace(from: &Path, to: &Path) -> io::Result<()> {
        let a = parent(from)?;
        let b = parent(to)?;
        #[cfg(target_os = "macos")]
        {
            // SAFETY: both parent descriptors and names remain live.
            if unsafe {
                libc::renameatx_np(
                    a.dir.as_raw_fd(),
                    a.name.as_ptr(),
                    b.dir.as_raw_fd(),
                    b.name.as_ptr(),
                    libc::RENAME_EXCL,
                )
            } == 0
            {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ENOTSUP) {
                return Err(err);
            }
        }
        #[cfg(target_os = "linux")]
        {
            // SAFETY: both parent descriptors and names remain live.
            if unsafe {
                libc::syscall(
                    libc::SYS_renameat2,
                    a.dir.as_raw_fd(),
                    a.name.as_ptr(),
                    b.dir.as_raw_fd(),
                    b.name.as_ptr(),
                    libc::RENAME_NOREPLACE,
                )
            } == 0
            {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if !matches!(
                err.raw_os_error(),
                Some(libc::ENOSYS | libc::EINVAL | libc::EOPNOTSUPP)
            ) {
                return Err(err);
            }
        }
        // Fallback: POSIX atomic linkat (fails with EEXIST if destination exists)
        // followed by removing the temporary source name.
        // SAFETY: both parent descriptors and names remain live.
        if unsafe {
            libc::linkat(
                a.dir.as_raw_fd(),
                a.name.as_ptr(),
                b.dir.as_raw_fd(),
                b.name.as_ptr(),
                0,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: source parent descriptor and name remain live.
        let _ = unsafe { libc::unlinkat(a.dir.as_raw_fd(), a.name.as_ptr(), 0) };
        Ok(())
    }
    pub(super) fn set_permissions(path: &Path, permissions: Permissions) -> io::Result<()> {
        let p = parent(path)?;
        let file = open_named(&p.dir, &p.name, false)?;
        let m = file.metadata()?;
        if !m.is_dir() && (!m.is_file() || m.nlink() != 1) {
            return Err(denied());
        }
        file.set_permissions(permissions)
    }
    // Staging dirty pages separately can shorten the full flush on APFS.
    // Per fcntl(2), F_BARRIERFSYNC only orders writes. The caller must still
    // issue F_FULLFSYNC to persist them, even when this succeeds.
    #[cfg(target_os = "macos")]
    pub(super) fn preflush(file: &File) -> io::Result<()> {
        loop {
            // SAFETY: file owns the live descriptor; this command takes no argument.
            if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_BARRIERFSYNC) } == 0 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                Some(libc::EINTR) => continue,
                // Match XNU's unsupported-command fallback, never a writeback error.
                Some(libc::ENOTTY | libc::ENOTSUP | libc::EINVAL) => return Ok(()),
                _ => return Err(error),
            }
        }
    }

    pub(super) fn sync_data(file: &File) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        {
            // On macOS, std::fs::File::sync_data delegates to fcntl(F_FULLFSYNC),
            // flushing the NVMe volatile cache (~4-6 ms each). POSIX fsync flushes
            // dirty kernel pages and surfaces writeback errors (ENOSPC/EIO) in
            // ~0.03 ms; sync_all retains F_FULLFSYNC for strict durability barriers.
            loop {
                // SAFETY: `file` owns a valid open descriptor for the duration of this call.
                let rc = unsafe { libc::fsync(file.as_raw_fd()) };
                if rc == 0 {
                    return Ok(());
                }
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
        #[cfg(not(target_os = "macos"))]
        {
            file.sync_data()
        }
    }
    pub(super) fn sync_directory(path: &Path) -> io::Result<()> {
        let p = parent(&path.join(".kit-sync-anchor"))?;
        p.dir.sync_all()
    }
    pub(super) fn file_identity(file: &File) -> io::Result<FileIdentity> {
        file.metadata().map(|m| metadata_identity(&m))
    }
    pub(super) fn path_identity(path: &Path, follow: bool) -> io::Result<FileIdentity> {
        if path.file_name().is_none() {
            return file_identity(&parent(&path.join(".kit-identity-anchor"))?.dir);
        }
        parent(path)?.identity(follow)
    }
    impl Parent {
        pub(super) fn identity(&self, follow: bool) -> io::Result<FileIdentity> {
            let info = self.stat(follow)?;
            // dev_t is signed on macOS and u64 on Linux.
            #[allow(clippy::unnecessary_cast)]
            Ok(FileIdentity {
                volume: info.st_dev as u64,
                file: info.st_ino,
            })
        }
        fn stat(&self, follow: bool) -> io::Result<libc::stat> {
            // fstatat reads identity relative to the pinned parent, including a
            // symlink itself when follow=false. It never opens for mutation.
            let mut info = std::mem::MaybeUninit::<libc::stat>::uninit();
            // SAFETY: live parent descriptor, terminated name, writable stat storage.
            if unsafe {
                libc::fstatat(
                    self.dir.as_raw_fd(),
                    self.name.as_ptr(),
                    info.as_mut_ptr(),
                    if follow { 0 } else { libc::AT_SYMLINK_NOFOLLOW },
                )
            } != 0
            {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: successful fstatat initialized the structure.
            Ok(unsafe { info.assume_init() })
        }
    }
    pub(super) fn read_token(file: &File, token: &mut [u8]) -> io::Result<()> {
        file.read_exact_at(token, 0)
    }
    pub(super) fn owned_regular(metadata: &fs::Metadata) -> bool {
        // Lock tokens are not credential data. Historical session locks can
        // have mode 0644, but must still be a single-link file owned by us.
        // SAFETY: geteuid has no preconditions.
        metadata.is_file() && metadata.uid() == unsafe { libc::geteuid() } && metadata.nlink() == 1
    }
    pub(super) fn private_regular(metadata: &fs::Metadata) -> bool {
        owned_regular(metadata) && metadata.mode() & 0o077 == 0
    }
    pub(super) fn tighten_owned_lease(file: &File) -> io::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let metadata = file.metadata()?;
        if !owned_regular(&metadata) {
            return Err(denied());
        }
        if metadata.mode() & 0o077 != 0 {
            // Called only after real OS exclusion and named identity checks.
            // Change the held lock inode, never a pathname or unrelated data.
            file.set_permissions(Permissions::from_mode(0o600))?;
        }
        Ok(())
    }
}

#[cfg(windows)]
mod native {
    use super::*;
    use std::os::windows::fs::{FileExt, MetadataExt, OpenOptionsExt};
    use std::os::windows::io::AsRawHandle;
    use std::path::Component;
    const REPARSE: u32 = 0x00200000;
    const BACKUP: u32 = 0x02000000;
    const REPARSE_ATTRIBUTE: u32 = 0x400;
    #[repr(C)]
    #[derive(Default)]
    struct FileInfo {
        attributes: u32,
        creation: [u32; 2],
        access: [u32; 2],
        write: [u32; 2],
        volume: u32,
        size_high: u32,
        size_low: u32,
        links: u32,
        index_high: u32,
        index_low: u32,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetFileInformationByHandle(handle: *mut std::ffi::c_void, info: *mut FileInfo) -> i32;
    }
    fn file_info(file: &File) -> io::Result<FileInfo> {
        let mut info = FileInfo::default();
        // SAFETY: live file handle and correctly sized writable Win32 structure.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(info)
    }
    pub(super) fn file_identity(file: &File) -> io::Result<FileIdentity> {
        let info = file_info(file)?;
        Ok(FileIdentity {
            volume: u64::from(info.volume),
            file: (u64::from(info.index_high) << 32) | u64::from(info.index_low),
        })
    }
    pub(super) fn path_identity(path: &Path, follow: bool) -> io::Result<FileIdentity> {
        // Keep the same ancestor reparse protection as mutation opens, but
        // permit directories and query without write access or truncation.
        let p = if path.file_name().is_none() {
            parent(&path.join(".kit-identity-anchor"))?
        } else {
            parent(path)?
        };
        let named = if path.file_name().is_none() {
            p.path.parent().ok_or_else(denied)?
        } else {
            &p.path
        };
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(BACKUP | if follow { 0 } else { REPARSE })
            .open(named)?;
        file_identity(&file)
    }
    fn identity(file: &File) -> io::Result<FileIdentity> {
        let info = file_info(file)?;
        if info.links != 1
            || info.attributes & REPARSE_ATTRIBUTE != 0
            || !file.metadata()?.is_file()
        {
            return Err(denied());
        }
        Ok(FileIdentity {
            volume: u64::from(info.volume),
            file: (u64::from(info.index_high) << 32) | u64::from(info.index_low),
        })
    }
    fn directory(path: &Path) -> io::Result<File> {
        // Denying write/delete sharing pins every ancestor against rename and
        // reparse-point modification until the operation has completed.
        let f = OpenOptions::new()
            .read(true)
            .share_mode(1)
            .custom_flags(REPARSE | BACKUP)
            .open(path)?;
        let m = f.metadata()?;
        if !m.is_dir() || m.file_attributes() & REPARSE_ATTRIBUTE != 0 {
            return Err(denied());
        }
        Ok(f)
    }
    pub(super) struct Parent {
        path: PathBuf,
        _ancestors: Vec<File>,
    }
    pub(super) fn parent(path: &Path) -> io::Result<Parent> {
        let absolute = if path.is_absolute() {
            path.to_owned()
        } else {
            std::env::current_dir()?.join(path)
        };
        if absolute.file_name().is_none() {
            return Err(denied());
        }
        let mut prefix = PathBuf::new();
        let mut ancestors = Vec::new();
        for part in absolute.parent().ok_or_else(denied)?.components() {
            match part {
                Component::Prefix(_) => prefix.push(part.as_os_str()),
                Component::RootDir | Component::Normal(_) => {
                    prefix.push(part.as_os_str());
                    ancestors.push(directory(&prefix)?);
                }
                Component::CurDir => {}
                _ => return Err(denied()),
            }
        }
        Ok(Parent {
            path: absolute,
            _ancestors: ancestors,
        })
    }
    impl Parent {
        pub(super) fn open(&self, o: &DiskOpenOptions) -> io::Result<File> {
            let f = OpenOptions::new()
                .read(o.read)
                .write(o.write)
                .append(o.append)
                .create(o.create)
                .create_new(o.create_new)
                .custom_flags(REPARSE | o.custom_flags as u32)
                .open(&self.path)?;
            identity(&f)?;
            self.check(&f)?;
            if o.truncate {
                f.set_len(0)?;
            }
            // Windows private files/directories inherit the containing user's ACL,
            // as the pre-resilient backend did; POSIX mode bits do not model ACLs.
            Ok(f)
        }
        pub(super) fn check(&self, file: &File) -> io::Result<()> {
            let named = OpenOptions::new()
                .read(true)
                .custom_flags(REPARSE)
                .open(&self.path)?;
            if identity(file)? != identity(&named)? {
                return Err(denied());
            }
            Ok(())
        }
        pub(super) fn remove(&self, directory: bool) -> io::Result<()> {
            if directory {
                fs::remove_dir(&self.path)
            } else {
                fs::remove_file(&self.path)
            }
        }
    }
    pub(super) fn open(path: &Path, o: &DiskOpenOptions) -> io::Result<File> {
        parent(path)?.open(o)
    }
    pub(super) fn remove(path: &Path, directory: bool) -> io::Result<()> {
        parent(path)?.remove(directory)
    }
    pub(super) fn create_dir(path: &Path, _private: bool) -> io::Result<()> {
        let p = parent(path)?;
        fs::create_dir(&p.path)
    }
    // MoveFileEx opens the destination directory for write, conflicting with
    // our ancestor pins. A native rename with a bare leaf and no root handle
    // resolves relative to the source's directory without reopening it.
    fn rename_sibling(from: &Path, name: &std::ffi::OsStr, replace: bool) -> io::Result<()> {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Wdk::Storage::FileSystem::{
            FILE_RENAME_INFORMATION, FileRenameInformation, NtSetInformationFile,
        };
        use windows_sys::Win32::Foundation::RtlNtStatusToDosError;
        use windows_sys::Win32::Storage::FileSystem::DELETE;
        use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

        let source = OpenOptions::new()
            .access_mode(DELETE)
            .custom_flags(REPARSE | BACKUP)
            .open(from)?;
        // Keep the native call strictly leaf-relative, including on verbatim
        // paths where forward slashes can occur inside a Rust component.
        if name
            .as_encoded_bytes()
            .iter()
            .any(|c| matches!(c, 0 | b'/' | b':' | b'\\'))
        {
            return Err(denied());
        }
        let leaf: Vec<u16> = name.encode_wide().collect();
        let bytes = size_of_val(leaf.as_slice());
        let len = size_of::<FILE_RENAME_INFORMATION>() + bytes;
        let length = u32::try_from(len).map_err(|_| denied())?;
        let mut buffer = vec![0usize; len.div_ceil(size_of::<usize>())];
        let info = buffer.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
        let mut result = IO_STATUS_BLOCK::default();
        // SAFETY: the zeroed buffer has pointer alignment and room for the
        // header and UTF-16 tail. RootDirectory stays null. The synchronous
        // handle and both buffers remain live through the call.
        let status = unsafe {
            (*info).Anonymous.ReplaceIfExists = replace;
            (*info).FileNameLength = bytes as u32;
            (&raw mut (*info).FileName)
                .cast::<u16>()
                .copy_from_nonoverlapping(leaf.as_ptr(), leaf.len());
            NtSetInformationFile(
                source.as_raw_handle(),
                &mut result,
                info.cast(),
                length,
                FileRenameInformation,
            )
        };
        if status < 0 {
            // SAFETY: the native call returned this NTSTATUS.
            let code = unsafe { RtlNtStatusToDosError(status) };
            return Err(io::Error::from_raw_os_error(code as i32));
        }
        Ok(())
    }
    fn rename_pinned(from: &Path, to: &Path, replace: bool) -> io::Result<()> {
        let a = parent(from)?;
        let b = parent(to)?;
        if a.path.parent() == b.path.parent() {
            return rename_sibling(&a.path, b.path.file_name().ok_or_else(denied)?, replace);
        }
        if replace {
            return fs::rename(&a.path, &b.path);
        }
        fs::hard_link(&a.path, &b.path)?;
        let _ = fs::remove_file(&a.path);
        Ok(())
    }
    pub(super) fn rename(from: &Path, to: &Path) -> io::Result<()> {
        rename_pinned(from, to, true)
    }
    pub(super) fn rename_no_replace(from: &Path, to: &Path) -> io::Result<()> {
        rename_pinned(from, to, false)
    }
    pub(super) fn set_permissions(path: &Path, permissions: Permissions) -> io::Result<()> {
        let p = parent(path)?;
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(REPARSE | BACKUP)
            .open(&p.path)?;
        let m = file.metadata()?;
        if m.file_attributes() & REPARSE_ATTRIBUTE != 0 {
            return Err(denied());
        }
        if !m.is_dir() {
            identity(&file)?;
        }
        file.set_permissions(permissions)
    }
    pub(super) fn sync_data(file: &File) -> io::Result<()> {
        file.sync_data()
    }
    pub(super) fn sync_directory(path: &Path) -> io::Result<()> {
        let _p = parent(&path.join(".kit-sync-anchor"))?;
        // Windows does not support FlushFileBuffers on directory handles.
        Ok(())
    }
    pub(super) fn open_beneath(root: &Path, relative: &Path) -> io::Result<File> {
        if relative.as_os_str().is_empty()
            || relative
                .components()
                .any(|p| !matches!(p, Component::Normal(_)))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected nonempty relative path without traversal",
            ));
        }
        open(
            &root.join(relative),
            &DiskOpenOptions {
                read: true,
                ..Default::default()
            },
        )
    }
    pub(super) fn owned_regular(m: &fs::Metadata) -> bool {
        private_regular(m)
    }
    pub(super) fn tighten_owned_lease(file: &File) -> io::Result<()> {
        // Windows retains its inherited ACL; POSIX modes do not apply.
        identity(file).map(|_| ())
    }
    pub(super) fn private_regular(m: &fs::Metadata) -> bool {
        m.is_file() && m.file_attributes() & REPARSE_ATTRIBUTE == 0
    }
    pub(super) fn read_token(file: &File, mut token: &mut [u8]) -> io::Result<()> {
        let mut offset = 0;
        while !token.is_empty() {
            let n = file.seek_read(token, offset)?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            offset += n as u64;
            token = &mut token[n..];
        }
        Ok(())
    }
}

struct DiskLease {
    file: File,
    parent: native::Parent,
    token: [u8; 64],
    remove_on_drop: bool,
}
impl DiskLease {
    fn check_identity(&self) -> io::Result<AppendParent> {
        self.check_identity_in(AppendParent::empty())
    }
    fn check_identity_in(&self, _pin: AppendParent) -> io::Result<AppendParent> {
        #[cfg(unix)]
        let (current, meta) = self.parent.check_with_sibling(&self.file, _pin.parent)?;
        #[cfg(not(unix))]
        let meta = {
            self.parent.check(&self.file)?;
            self.file.metadata()?
        };
        if !native::private_regular(&meta) {
            return Err(denied());
        }
        Ok(AppendParent {
            #[cfg(unix)]
            parent: Some(current),
        })
    }
}
impl BackendLease for DiskLease {
    fn check(&self) -> io::Result<()> {
        self.check_for_append(&mut AppendParent::empty())
    }
    fn check_for_append(&self, pin: &mut AppendParent) -> io::Result<()> {
        *pin = AppendParent::empty();
        // Perform the fresh post-token root walk first if the held inode was
        // unlinked so absent lock paths still report NotFound before token checks.
        let meta = self.file.metadata()?;
        #[cfg(unix)]
        let unlinked = {
            use std::os::unix::fs::MetadataExt;
            meta.nlink() == 0
        };
        #[cfg(not(unix))]
        let unlinked = false;
        if unlinked {
            *pin = self.check_identity()?;
            return Err(denied());
        }
        if meta.len() != self.token.len() as u64 {
            return Err(denied());
        }
        let mut token = [0; 64];
        native::read_token(&self.file, &mut token)?;
        if token != self.token {
            return Err(denied());
        }
        // Always perform a fresh post-token root walk; never carry a caller pin
        // across the token read or trust a potentially stale directory walk.
        *pin = self.check_identity()?;
        Ok(())
    }
    // Only enable this on macOS. In particular, a Linux bind mount can
    // change writability without changing the device or inode. There we
    // must always open through the freshly resolved directory.
    #[cfg(target_os = "macos")]
    fn held_parent(&self) -> Option<AppendParent> {
        Some(AppendParent {
            parent: Some(self.parent.clone_ref()),
        })
    }
}
impl Drop for DiskLease {
    fn drop(&mut self) {
        // OS ownership remains held through cleanup. The final unlink assumes
        // other actors with write access to this private directory cooperate.
        if self.remove_on_drop && self.check().is_ok() {
            let _ = self.parent.remove(false);
        }
    }
}
fn initialize_lease(
    lease: &mut DiskLease,
    created: bool,
    initialize: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let result = lease
        .check_identity()
        .map(drop)
        .and_then(|()| initialize(&mut lease.file, &lease.token))
        .and_then(|()| lease.check());
    if result.is_err() && created && lease.check_identity().is_ok() {
        // Initialization may have failed before a complete token was written.
        // Identity, not token equality, authorizes rollback of our new inode.
        // The OS lock is still held, and a losing acquirer never reaches here.
        lease.parent.remove(false)?;
    }
    result
}
fn acquire_lease(request: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
    let mut random = zeroize::Zeroizing::new([0u8; 32]);
    getrandom::fill(&mut *random).map_err(io::Error::other)?;
    let mut token = [0; 64];
    for (i, byte) in random.iter().enumerate() {
        token[i * 2] = b"0123456789abcdef"[(byte >> 4) as usize];
        token[i * 2 + 1] = b"0123456789abcdef"[(byte & 15) as usize];
    }
    let parent = native::parent(&request.path)?;
    let mut options = DiskOpenOptions {
        read: true,
        write: true,
        create_new: true,
        private: true,
        ..Default::default()
    };
    let (file, created) = match parent.open(&options) {
        Ok(file) => (file, true),
        Err(e)
            if e.kind() == io::ErrorKind::AlreadyExists
                && request.mode == LeaseMode::ExistingOrNew =>
        {
            options.create_new = false;
            (parent.open(&options)?, false)
        }
        Err(e) => return Err(e),
    };
    if !native::owned_regular(&file.metadata()?) {
        return Err(denied());
    }
    match file.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "lease is held by another owner",
            ));
        }
        Err(fs::TryLockError::Error(e)) => return Err(e),
    }
    // Never tighten a live historical owner's permissions. Only the winner
    // can validate and secure this inode before replacing its opaque token.
    if !created {
        parent.check(&file)?;
        native::tighten_owned_lease(&file)?;
    }
    let mut lease = DiskLease {
        file,
        parent,
        token,
        remove_on_drop: false,
    };
    initialize_lease(&mut lease, created, |file, token| {
        file.set_len(0)?;
        file.write_all(token)?;
        // A lease is an ephemeral, process-bound OS lock: flushing dirty pages
        // via native::sync_data (POSIX fsync on macOS) surfaces writeback errors
        // (ENOSPC/EIO) without paying a full NVMe barrier (F_FULLFSYNC) on every
        // session attach.
        native::sync_data(file)
    })?;
    lease.remove_on_drop = request.remove_on_drop;
    Ok(Box::new(lease))
}

#[cfg(all(test, unix))]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "kit-native-fs-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(fs::canonicalize(path).unwrap())
        }
        fn request(&self, remove_on_drop: bool) -> LeaseRequest {
            LeaseRequest {
                path: self.0.join("lock"),
                scope: self.0.clone(),
                mode: LeaseMode::ExistingOrNew,
                remove_on_drop,
            }
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn stable_identity_matches_handles_directories_and_symlink_semantics() {
        let temp = Temp::new();
        let path = temp.0.join("data");
        fs::write(&path, b"data").unwrap();
        let file = DiskBackend
            .open(
                &path,
                &DiskOpenOptions {
                    read: true,
                    ..Default::default()
                },
            )
            .unwrap();
        let id = file.identity().unwrap().unwrap();
        assert_eq!(Some(id), DiskBackend.identity(&path, false).unwrap());
        assert_eq!(
            Some(id),
            BackendFile::identity(&File::open(&path).unwrap()).unwrap()
        );
        let directory = File::open(&temp.0).unwrap();
        assert_eq!(
            BackendFile::identity(&directory).unwrap(),
            DiskBackend.identity(&temp.0, false).unwrap()
        );
        assert!(
            DiskBackend
                .identity(Path::new("/"), false)
                .unwrap()
                .is_some()
        );
        let link = temp.0.join("link");
        symlink(&path, &link).unwrap();
        assert_eq!(Some(id), DiskBackend.identity(&link, true).unwrap());
        assert_ne!(Some(id), DiskBackend.identity(&link, false).unwrap());
        fs::rename(&path, temp.0.join("old")).unwrap();
        fs::write(&path, b"replacement").unwrap();
        assert_ne!(Some(id), DiskBackend.identity(&path, false).unwrap());
        assert_eq!(Some(id), file.identity().unwrap());
    }
    #[test]
    fn absent_lease_paths_report_not_found_but_replacements_remain_fenced() {
        let temp = Temp::new();
        let dir = temp.0.join("dir");
        fs::create_dir(&dir).unwrap();
        let request = LeaseRequest {
            path: dir.join("lock"),
            scope: dir.clone(),
            mode: LeaseMode::CreateNew,
            remove_on_drop: true,
        };
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        fs::remove_file(&request.path).unwrap();
        assert_eq!(lease.check().unwrap_err().kind(), io::ErrorKind::NotFound);
        drop(lease);
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        fs::rename(&dir, temp.0.join("old")).unwrap();
        assert_eq!(lease.check().unwrap_err().kind(), io::ErrorKind::NotFound);
        fs::create_dir(&dir).unwrap();
        assert_eq!(lease.check().unwrap_err().kind(), io::ErrorKind::NotFound);
        let replacement = DiskBackend.acquire_lease(&request).unwrap();
        assert_eq!(
            lease.check().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        drop(lease);
        replacement.check().unwrap();
    }
    #[test]
    fn historical_ascii_lock_takeover_stays_utf8() {
        let temp = Temp::new();
        let request = temp.request(false);
        fs::write(&request.path, "historical-owner-123\n").unwrap();
        fs::set_permissions(&request.path, Permissions::from_mode(0o644)).unwrap();
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        let token = fs::read_to_string(&request.path).unwrap();
        assert_eq!(token.len(), 64);
        assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
        lease.check().unwrap();
        assert_eq!(fs::metadata(&request.path).unwrap().mode() & 0o777, 0o600);
    }
    #[test]
    fn live_historical_ascii_lock_preserves_permissions_and_token() {
        let temp = Temp::new();
        let request = temp.request(true);
        let mut owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&request.path)
            .unwrap();
        owner
            .set_permissions(Permissions::from_mode(0o644))
            .unwrap();
        owner.try_lock().unwrap();
        owner.write_all(b"historical-live-owner\n").unwrap();
        owner.sync_all().unwrap();
        assert_eq!(
            DiskBackend.acquire_lease(&request).err().unwrap().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(fs::metadata(&request.path).unwrap().mode() & 0o777, 0o644);
        assert_eq!(
            fs::read_to_string(&request.path).unwrap(),
            "historical-live-owner\n"
        );
        assert_eq!(
            fs::metadata(&request.path).unwrap().ino(),
            owner.metadata().unwrap().ino()
        );
        drop(owner);
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        lease.check().unwrap();
        assert_eq!(fs::metadata(&request.path).unwrap().mode() & 0o777, 0o600);
    }
    fn new_test_lease(path: &Path) -> DiskLease {
        let parent = native::parent(path).unwrap();
        let file = parent
            .open(&DiskOpenOptions {
                read: true,
                write: true,
                create_new: true,
                private: true,
                ..Default::default()
            })
            .unwrap();
        file.try_lock().unwrap();
        DiskLease {
            file,
            parent,
            token: [b'a'; 64],
            remove_on_drop: false,
        }
    }
    #[test]
    fn initialization_write_and_sync_errors_remove_own_new_inode() {
        for after_write in [false, true] {
            let temp = Temp::new();
            let path = temp.0.join("lock");
            let mut lease = new_test_lease(&path);
            let result = initialize_lease(&mut lease, true, |file, token| {
                if after_write {
                    file.write_all(token)?;
                }
                // Exercise the actual initialization rollback with a failing IO
                // operation, without adding fault controls to production state.
                Err(io::Error::from_raw_os_error(libc::ENOSPC))
            });
            assert!(result.is_err());
            assert!(!path.exists());
            assert_eq!(lease.file.metadata().unwrap().nlink(), 0);
        }
    }
    #[test]
    fn initialization_failure_never_removes_replacement_or_existing_inode() {
        let temp = Temp::new();
        let path = temp.0.join("lock");
        let mut lease = new_test_lease(&path);
        assert!(
            initialize_lease(&mut lease, false, |_, _| Err(
                io::ErrorKind::StorageFull.into()
            ))
            .is_err()
        );
        assert!(path.exists());
        assert!(
            initialize_lease(&mut lease, true, |_, _| {
                fs::rename(&path, temp.0.join("old"))?;
                fs::write(&path, b"replacement")?;
                Err(io::ErrorKind::StorageFull.into())
            })
            .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), b"replacement");
    }
    #[test]
    fn mutation_parents_and_hardlink_truncation_are_rejected() {
        let temp = Temp::new();
        let real = temp.0.join("real");
        fs::create_dir(&real).unwrap();
        symlink(&real, temp.0.join("alias")).unwrap();
        assert!(
            DiskBackend
                .create_dir(&temp.0.join("alias/child"), true)
                .is_err()
        );
        let file = real.join("file");
        fs::write(&file, b"unchanged").unwrap();
        fs::hard_link(&file, real.join("link")).unwrap();
        assert!(
            DiskBackend
                .open(
                    &file,
                    &DiskOpenOptions {
                        write: true,
                        truncate: true,
                        ..Default::default()
                    }
                )
                .is_err()
        );
        assert_eq!(fs::read(&file).unwrap(), b"unchanged");
        assert!(DiskBackend.remove_file(&temp.0.join("alias/file")).is_err());
        assert!(
            DiskBackend
                .rename(&file, &temp.0.join("alias/new"))
                .is_err()
        );
    }
    #[test]
    fn pinned_preflight_rejects_symlink_back_to_original_ancestor() {
        let temp = Temp::new();
        let ancestor = temp.0.join("ancestor");
        let directory = ancestor.join("dir");
        fs::create_dir_all(&directory).unwrap();
        let path = directory.join("file");
        fs::write(&path, b"unchanged").unwrap();
        let parent = native::parent(&path).unwrap();
        let moved = temp.0.join("moved");
        fs::rename(&ancestor, &moved).unwrap();
        symlink(&moved, &ancestor).unwrap();
        let Ok(WritePreflight::Existing(Err(e))) = parent.preflight_write(&DiskOpenOptions {
            write: true,
            append: true,
            ..Default::default()
        }) else {
            panic!("expected the fresh walk to reject the symlink");
        };
        let service = super::super::Fs::new(std::sync::Arc::new(DiskBackend));
        assert!(!service.best_effort(1024, 4).bufferable(&e));
        assert_eq!(fs::read(&path).unwrap(), b"unchanged");
    }
    fn append_options() -> DiskOpenOptions {
        DiskOpenOptions {
            write: true,
            append: true,
            ..Default::default()
        }
    }

    #[test]
    fn target_in_a_transient_directory_cannot_fence_the_restored_lease() {
        let temp = Temp::new();
        let dir = temp.0.join("session");
        let original = temp.0.join("original");
        fs::create_dir(&dir).unwrap();
        let mut request = temp.request(false);
        request.path = dir.join("lock");
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        fs::rename(&dir, &original).unwrap();
        fs::create_dir(&dir).unwrap();
        let path = dir.join("journal");
        fs::write(&path, b"replacement").unwrap();
        let (_, mut pin) = DiskBackend.append_identity(&path).unwrap().unwrap();
        fs::rename(&dir, temp.0.join("replacement")).unwrap();
        fs::rename(&original, &dir).unwrap();
        lease.check_for_append(&mut pin).unwrap();
        fs::write(&request.path, [0; 64]).unwrap();
        assert!(lease.check().is_err());
    }

    #[test]
    fn target_walk_cannot_authorize_a_detached_lease() {
        let temp = Temp::new();
        let dir = temp.0.join("session");
        fs::create_dir(&dir).unwrap();
        let path = dir.join("journal");
        fs::write(&path, b"old").unwrap();
        let mut request = temp.request(false);
        request.path = dir.join("lock");
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        let lookup = || {
            let (id, pin) = DiskBackend.append_identity(&path).unwrap().unwrap();
            assert_eq!(Some(id), DiskBackend.identity(&path, false).unwrap());
            pin
        };
        let mut pin = lookup();
        fs::set_permissions(&dir, Permissions::from_mode(0o100)).unwrap();
        if File::open(&dir).is_err() {
            assert!(lease.check_for_append(&mut pin).is_err());
        }
        fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
        let mut pin = lookup();
        let moved = temp.0.join("moved");
        fs::rename(&dir, &moved).unwrap();
        symlink(&moved, &dir).unwrap();
        assert!(lease.check_for_append(&mut pin).is_err());
        assert_eq!(fs::read(&path).unwrap(), b"old");
    }

    #[test]
    fn lease_append_rechecks_ancestor_permissions_and_indirection() {
        let temp = Temp::new();
        let ancestor = temp.0.join("ancestor");
        let dir = ancestor.join("dir");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("log");
        fs::write(&path, b"old").unwrap();
        let mut request = temp.request(false);
        request.path = dir.join("lock");
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        let checked_parent = || {
            let mut pin = AppendParent::empty();
            lease.check_for_append(&mut pin).unwrap();
            pin
        };
        let pin = checked_parent();
        fs::set_permissions(&ancestor, Permissions::from_mode(0o100)).unwrap();
        if File::open(&ancestor).is_err() {
            assert!(matches!(
                DiskBackend.preflight_append(&path, &append_options(), pin),
                Ok(WritePreflight::Existing(Err(e))) if e.kind() == io::ErrorKind::PermissionDenied
            ));
        }
        fs::set_permissions(&ancestor, Permissions::from_mode(0o700)).unwrap();
        let pin = checked_parent();
        let moved = temp.0.join("moved");
        fs::rename(&ancestor, &moved).unwrap();
        symlink(&moved, &ancestor).unwrap();
        assert!(matches!(
            DiskBackend.preflight_append(&path, &append_options(), pin),
            Ok(WritePreflight::Existing(Err(_)))
        ));
        assert_eq!(fs::read(&path).unwrap(), b"old");
    }

    #[test]
    fn lease_append_uses_the_target_directory_for_non_siblings() {
        let temp = Temp::new();
        let lease = DiskBackend.acquire_lease(&temp.request(false)).unwrap();
        let mut pin = AppendParent::empty();
        lease.check_for_append(&mut pin).unwrap();
        let other = temp.0.join("other");
        fs::create_dir(&other).unwrap();
        let path = other.join("log");
        fs::write(&path, b"target").unwrap();
        let sibling = temp.0.join("log");
        fs::write(&sibling, b"sibling").unwrap();
        let WritePreflight::Existing(Ok(mut file)) = DiskBackend
            .preflight_append(&path, &append_options(), pin)
            .unwrap()
        else {
            panic!("expected ordinary preflight in other directory");
        };
        file.write_all(b"+").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"target+");
        assert_eq!(fs::read(&sibling).unwrap(), b"sibling");
    }

    #[test]
    fn lease_parent_replacement_fences_owner() {
        let temp = Temp::new();
        let dir = temp.0.join("dir");
        fs::create_dir(&dir).unwrap();
        let request = LeaseRequest {
            path: dir.join("lock"),
            scope: dir.clone(),
            mode: LeaseMode::CreateNew,
            remove_on_drop: true,
        };
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        fs::rename(&dir, temp.0.join("old")).unwrap();
        fs::create_dir(&dir).unwrap();
        assert!(lease.check().is_err());
        drop(lease);
        assert!(temp.0.join("old/lock").exists());
    }
    #[test]
    fn private_creation_and_io() {
        let temp = Temp::new();
        let dir = temp.0.join("private");
        DiskBackend.create_dir(&dir, true).unwrap();
        assert_eq!(
            fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let path = dir.join("data");
        let mut file = DiskBackend
            .open(
                &path,
                &DiskOpenOptions {
                    read: true,
                    write: true,
                    create_new: true,
                    private: true,
                    ..Default::default()
                },
            )
            .unwrap();
        file.write_all(b"contents").unwrap();
        file.sync_all().unwrap();
        file.rewind().unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"contents");
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(DiskBackend.read_dir(&dir).unwrap()[0].path, path);
        DiskBackend.sync_directory(&dir).unwrap();
    }
    #[test]
    fn checked_open_preserves_literal_component_bytes_and_rejects_nuls() {
        let temp = Temp::new();
        let directory = temp.0.join(format!("{}x", "α".repeat(127)));
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("file"), b"safe").unwrap();
        open_checked_regular(&directory.join("file")).unwrap();
        for suffix in ["x".repeat(10), "x".repeat(256)] {
            let mut name = temp.0.join("raw").into_os_string();
            name.push("\0");
            name.push(suffix);
            assert_eq!(
                open_checked_regular(&PathBuf::from(name).join("file"))
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }
    #[test]
    fn checked_open_enforces_ancestor_permissions_and_rejects_indirection() {
        let temp = Temp::new();
        let ancestor = temp.0.join("ancestor");
        let parent = ancestor.join("parent");
        fs::create_dir_all(&parent).unwrap();
        let file = parent.join("file");
        fs::write(&file, b"safe").unwrap();
        open_checked_regular(&file).unwrap();
        symlink("ancestor", temp.0.join("alias")).unwrap();
        assert!(open_checked_regular(&temp.0.join("alias/parent/file")).is_err());
        assert!(open_checked_regular(&ancestor.join("../ancestor/parent/file")).is_err());

        fs::set_permissions(&ancestor, Permissions::from_mode(0o100)).unwrap();
        // Privileged test runners can still open a search-only directory.
        if File::open(&ancestor).is_err() {
            assert_eq!(
                open_checked_regular(&file).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::set_permissions(&ancestor, Permissions::from_mode(0o700)).unwrap();
        open_checked_regular(&file).unwrap();
    }
    #[test]
    fn secure_traversal_rejects_symlinks_and_escape() {
        let temp = Temp::new();
        fs::create_dir(temp.0.join("dir")).unwrap();
        fs::write(temp.0.join("dir/file"), b"safe").unwrap();
        symlink("dir", temp.0.join("alias")).unwrap();
        symlink("dir/file", temp.0.join("link")).unwrap();
        assert!(
            DiskBackend
                .open_beneath(&temp.0, Path::new("dir/file"))
                .is_ok()
        );
        for name in ["alias/file", "link", "../outside", "/etc/passwd", "", "dir"] {
            assert!(
                DiskBackend.open_beneath(&temp.0, Path::new(name)).is_err(),
                "{name}"
            );
        }
    }
    #[test]
    fn real_lock_exclusion_and_retention() {
        let temp = Temp::new();
        let request = temp.request(false);
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        lease.check().unwrap();
        let error = DiskBackend.acquire_lease(&request).err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        lease.check().unwrap(); // Failed contender must not change the token.
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!(
                    "{}::lease_child_probe",
                    module_path!()
                        .split_once("::")
                        .map_or(module_path!(), |(_, path)| path)
                ),
                "--quiet",
            ])
            .env("KIT_NATIVE_LEASE_TEST_PATH", &request.path)
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stdout)
        );
        assert!(
            String::from_utf8_lossy(&child.stdout).contains("running 1 test"),
            "child filter did not run the lease probe: {}",
            String::from_utf8_lossy(&child.stdout)
        );
        drop(lease);
        assert!(request.path.exists());
        let next = DiskBackend.acquire_lease(&request).unwrap();
        next.check().unwrap();
    }
    #[test]
    fn lease_child_probe() {
        let Some(path) = std::env::var_os("KIT_NATIVE_LEASE_TEST_PATH") else {
            return;
        };
        let request = LeaseRequest {
            path: PathBuf::from(path),
            scope: PathBuf::new(),
            mode: LeaseMode::ExistingOrNew,
            remove_on_drop: false,
        };
        assert_eq!(
            DiskBackend.acquire_lease(&request).err().unwrap().kind(),
            io::ErrorKind::WouldBlock
        );
    }
    #[test]
    fn cleanup_and_create_new() {
        let temp = Temp::new();
        let mut request = temp.request(true);
        request.mode = LeaseMode::CreateNew;
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        assert_eq!(
            DiskBackend.acquire_lease(&request).err().unwrap().kind(),
            io::ErrorKind::AlreadyExists
        );
        drop(lease);
        assert!(!request.path.exists());
    }
    #[test]
    fn token_and_replacement_fence_old_owner() {
        let temp = Temp::new();
        let request = temp.request(true);
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        fs::write(&request.path, [0; 32]).unwrap();
        assert!(lease.check().is_err());
        drop(lease);
        assert!(request.path.exists());
        // Another concurrently running test can fork while this descriptor is
        // live. Its CLOEXEC duplicate releases at exec, not at our local drop.
        let mut attempts = 0;
        let lease = loop {
            match DiskBackend.acquire_lease(&request) {
                Ok(lease) => break lease,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock && attempts < 100 => {
                    attempts += 1;
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Err(e) => panic!("lease remained held after drop: {e}"),
            }
        };
        fs::rename(&request.path, temp.0.join("old")).unwrap();
        let replacement = DiskBackend.acquire_lease(&request).unwrap();
        assert!(lease.check().is_err());
        drop(lease);
        replacement.check().unwrap();
        drop(replacement);
        assert!(!request.path.exists());
    }
    #[test]
    fn unsafe_lock_files_rejected_without_modification() {
        let temp = Temp::new();
        let request = temp.request(false);
        let target = temp.0.join("target");
        fs::write(&target, b"untouched").unwrap();
        symlink(&target, &request.path).unwrap();
        assert!(DiskBackend.acquire_lease(&request).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"untouched");
        fs::remove_file(&request.path).unwrap();
        fs::write(&request.path, b"public").unwrap();
        fs::set_permissions(&request.path, Permissions::from_mode(0o644)).unwrap();
        fs::hard_link(&request.path, temp.0.join("hardlink")).unwrap();
        assert!(DiskBackend.acquire_lease(&request).is_err());
        assert_eq!(fs::read(&request.path).unwrap(), b"public");
        assert_eq!(fs::metadata(&request.path).unwrap().mode() & 0o777, 0o644);
    }
    #[test]
    fn parent_fast_path_rejects_unreadable_ancestors_and_lock_indirection() {
        let temp = Temp::new();
        let mid = temp.0.join("a/b/c");
        let leaf_dir = mid.join("d/e");
        fs::create_dir_all(&leaf_dir).unwrap();
        let file = leaf_dir.join("target");
        fs::write(&file, b"ok").unwrap();
        let request = LeaseRequest {
            path: leaf_dir.join("lock"),
            scope: leaf_dir.clone(),
            mode: LeaseMode::CreateNew,
            remove_on_drop: false,
        };
        let lease = DiskBackend.acquire_lease(&request).unwrap();
        lease.check().unwrap();
        open_checked_regular(&file).unwrap();

        // Owner lacks read bit even though group/other retain read bits (0o044 / 0o144).
        fs::set_permissions(&mid, Permissions::from_mode(0o144)).unwrap();
        if File::open(&mid).is_err() {
            assert_eq!(
                open_checked_regular(&file).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert_eq!(
                lease.check().unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::set_permissions(&mid, Permissions::from_mode(0o700)).unwrap();
        lease.check().unwrap();

        // Replacing the lock file with a symlink or unreadable file must fail closed.
        let decoy = leaf_dir.join("decoy");
        fs::write(&decoy, b"decoy").unwrap();
        fs::remove_file(&request.path).unwrap();
        symlink(&decoy, &request.path).unwrap();
        assert!(lease.check().is_err());
    }
}
