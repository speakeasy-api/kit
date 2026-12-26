//! Process-owned, bounded write-back filesystem.
//!
//! Successful writes and syncs mean *accepted*, not durable: ENOSPC/EDQUOT
//! obligations remain in memory until recovery succeeds. `require_disk` is the
//! explicit durability barrier. No memory state survives process termination.
//! Native locks and secure descriptor traversal never pretend disk success.
mod backend;
pub use backend::*;
pub use std::fs::Permissions;
use std::{
    borrow::Cow,
    collections::VecDeque,
    ffi::OsString,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::SystemTime,
};
use zeroize::Zeroizing;

// The caller already retains the journal prefix. Compare through EOF without
// allocating a second copy or trusting the length observed before the read.
#[cfg(unix)]
fn matches_private_prefix(reader: &mut dyn Read, mut expected: &[u8]) -> io::Result<bool> {
    let mut chunk = Zeroizing::new([0; 8192]);
    loop {
        match reader.read(&mut *chunk) {
            Ok(0) => return Ok(expected.is_empty()),
            Ok(n) => {
                let Some(rest) = expected.strip_prefix(&chunk[..n]) else {
                    return Ok(false);
                };
                expected = rest;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

fn validate_write_target(regular: bool, linked: bool, readonly: bool) -> io::Result<()> {
    if !regular {
        return Err(error(io::ErrorKind::InvalidInput, "not a regular file"));
    }
    if linked {
        return Err(error(
            io::ErrorKind::Unsupported,
            "hard-linked mutation unsupported",
        ));
    }
    if readonly {
        return Err(error(io::ErrorKind::PermissionDenied, "read-only file"));
    }
    Ok(())
}
fn error(kind: io::ErrorKind, msg: &str) -> io::Error {
    io::Error::new(kind, msg)
}
fn capacity(e: &io::Error) -> bool {
    if matches!(
        e.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    ) {
        return true;
    }
    #[cfg(unix)]
    {
        matches!(e.raw_os_error(), Some(libc::ENOSPC) | Some(libc::EDQUOT))
    }
    #[cfg(not(unix))]
    {
        matches!(e.raw_os_error(), Some(112) | Some(39) | Some(1816))
    }
}
// Actual allocator failures signal process-wide pressure, unlike an individual
// service's configurable budget. The application decides cancellation policy.
static ALLOCATION_EXHAUSTED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static ALLOCATION_FAILURE_HANDLER: OnceLock<fn() -> !> = OnceLock::new();

/// Install a process-level emergency exit before callers can allocate an error
/// wrapper. Configured-budget exhaustion still uses ordinary cancellation.
pub fn set_allocation_failure_handler(handler: fn() -> !) -> Result<(), fn() -> !> {
    ALLOCATION_FAILURE_HANDLER.set(handler)
}

fn allocation_oom() -> io::Error {
    ALLOCATION_EXHAUSTED.store(true, std::sync::atomic::Ordering::Release);
    if let Some(handler) = ALLOCATION_FAILURE_HANDLER.get() {
        handler();
    }
    oom()
}
fn oom() -> io::Error {
    io::ErrorKind::OutOfMemory.into()
}
/// An unwind interrupted guarded filesystem state. The affected service or
/// lease is isolated rather than inferring success from a partial transition.
#[derive(Debug)]
pub struct PoisonedState;
impl std::fmt::Display for PoisonedState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("resilient filesystem state poisoned by an interrupted operation")
    }
}
impl std::error::Error for PoisonedState {}

// Never recover a guard: backend callbacks can unwind after changing disk but
// before the corresponding image, cursor, replay stage, or lease is updated.
fn lock<T>(m: &Mutex<T>) -> io::Result<std::sync::MutexGuard<'_, T>> {
    m.lock().map_err(|_| io::Error::other(PoisonedState))
}
fn bytes(data: &[u8]) -> io::Result<Zeroizing<Vec<u8>>> {
    let mut v = Vec::new();
    v.try_reserve_exact(data.len())
        .map_err(|_| allocation_oom())?;
    v.extend_from_slice(data);
    Ok(Zeroizing::new(v))
}
#[cfg(unix)]
fn permissions(private: bool, dir: bool) -> Permissions {
    use std::os::unix::fs::PermissionsExt;
    Permissions::from_mode(if private {
        if dir { 0o700 } else { 0o600 }
    } else if dir {
        0o755
    } else {
        0o644
    })
}
#[derive(Clone, Copy, Debug)]
pub struct FileType {
    file: bool,
    dir: bool,
    symlink: bool,
}
impl FileType {
    pub fn is_file(&self) -> bool {
        self.file
    }
    pub fn is_dir(&self) -> bool {
        self.dir
    }
    pub fn is_symlink(&self) -> bool {
        self.symlink
    }
}
fn same_disk_identity(a: Option<FileIdentity>, b: Option<FileIdentity>) -> bool {
    a.is_some() && a == b
}
fn next_identity() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}
#[derive(Clone, Debug)]
pub struct Metadata {
    identity: u64,
    disk_identity: Option<FileIdentity>,
    disk: Option<std::fs::Metadata>,
    unix_ctime: Option<(i64, i64)>,
    kind: FileType,
    len: u64,
    permissions: Permissions,
    modified: SystemTime,
}
impl Metadata {
    fn disk(m: std::fs::Metadata, disk_identity: Option<FileIdentity>) -> Self {
        #[cfg(unix)]
        let unix_ctime = {
            use std::os::unix::fs::MetadataExt;
            Some((m.ctime(), m.ctime_nsec()))
        };
        #[cfg(not(unix))]
        let unix_ctime = None;
        Self {
            identity: 0,
            disk_identity,
            unix_ctime,
            kind: FileType {
                file: m.is_file(),
                dir: m.is_dir(),
                symlink: m.file_type().is_symlink(),
            },
            len: m.len(),
            permissions: m.permissions(),
            modified: m.modified().unwrap_or(SystemTime::UNIX_EPOCH),
            disk: Some(m),
        }
    }
    #[cfg(unix)]
    fn from_disk_stat(stat: backend::DiskStat) -> Self {
        use std::os::unix::fs::PermissionsExt;
        Self {
            identity: 0,
            disk_identity: Some(stat.identity),
            unix_ctime: Some((stat.ctime, stat.ctime_nsec)),
            kind: FileType {
                file: stat.is_file,
                dir: stat.is_dir,
                symlink: false,
            },
            len: stat.len,
            permissions: Permissions::from_mode(stat.mode),
            modified: stat.modified,
            disk: None,
        }
    }
    pub fn disk_identity(&self) -> Option<FileIdentity> {
        self.disk_identity
    }
    pub fn unix_ctime(&self) -> Option<(i64, i64)> {
        self.unix_ctime
    }
    pub fn is_file(&self) -> bool {
        self.kind.file
    }
    pub fn is_dir(&self) -> bool {
        self.kind.dir
    }
    pub fn file_type(&self) -> FileType {
        self.kind
    }
    pub fn len(&self) -> u64 {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn permissions(&self) -> Permissions {
        self.permissions.clone()
    }
    pub fn modified(&self) -> io::Result<SystemTime> {
        Ok(self.modified)
    }
    pub fn same_identity(&self, other: &Metadata) -> bool {
        if self.identity != 0 && other.identity != 0 {
            return self.identity == other.identity;
        }
        same_disk_identity(self.disk_identity, other.disk_identity)
    }
    pub fn disk_metadata(&self) -> Option<&std::fs::Metadata> {
        self.disk.as_ref()
    }
}
type Payload = Arc<Zeroizing<Vec<u8>>>;
type Native = Arc<Mutex<Box<dyn BackendFile>>>;
#[derive(Clone)]
enum Source {
    Memory(Payload),
    Native(Native),
}
#[derive(Clone)]
struct Patch {
    offset: u64,
    data: Payload,
    len: u64,
}
#[derive(Clone)]
struct Image {
    source: Source,
    base_len: u64,
    len: u64,
    patches: Arc<Vec<Patch>>,
}
impl Image {
    fn memory(data: Payload) -> Self {
        let len = data.len() as u64;
        Self {
            source: Source::Memory(data),
            base_len: len,
            len,
            patches: Arc::new(Vec::new()),
        }
    }
    fn native(file: Box<dyn BackendFile>) -> io::Result<Self> {
        let len = file.metadata()?.len();
        Ok(Self {
            source: Source::Native(Arc::new(Mutex::new(file))),
            base_len: len,
            len,
            patches: Arc::new(Vec::new()),
        })
    }
    fn payload_bytes(&self) -> usize {
        let base = match &self.source {
            Source::Memory(d) => d.len(),
            Source::Native(_) => 0,
        };
        self.patches
            .iter()
            .fold(base, |n, p| n.saturating_add(p.data.len()))
    }
    fn patched(&self, offset: u64, data: &[u8], len: u64) -> io::Result<Self> {
        let mut patches = Vec::new();
        patches
            .try_reserve_exact(self.patches.len() + 1)
            .map_err(|_| allocation_oom())?;
        patches.extend(self.patches.iter().cloned());
        patches.push(Patch {
            offset,
            data: Arc::new(bytes(data)?),
            len,
        });
        Ok(Self {
            source: self.source.clone(),
            base_len: self.base_len,
            len,
            patches: Arc::new(patches),
        })
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        // Both lengths are bounded by the addressable output buffer.
        let n = self.len.saturating_sub(offset).min(buf.len() as u64) as usize;
        let buf = &mut buf[..n];
        buf.fill(0);
        let base_n = self.base_len.saturating_sub(offset).min(n as u64) as usize;
        match &self.source {
            Source::Memory(data) => {
                if base_n > 0 {
                    buf[..base_n].copy_from_slice(&data[offset as usize..offset as usize + base_n]);
                }
            }
            Source::Native(file) => {
                if base_n > 0 {
                    let mut file = lock(file)?;
                    file.seek(SeekFrom::Start(offset))?;
                    file.read_exact(&mut buf[..base_n])?;
                }
            }
        }
        for patch in self.patches.iter() {
            if patch.len < offset + n as u64 {
                let start = patch.len.saturating_sub(offset).min(n as u64) as usize;
                buf[start..].fill(0);
            }
            let lo = offset.max(patch.offset);
            let hi = (offset + n as u64)
                .min(patch.offset + patch.data.len() as u64)
                .min(patch.len);
            if hi > lo {
                buf[(lo - offset) as usize..(hi - offset) as usize].copy_from_slice(
                    &patch.data[(lo - patch.offset) as usize..(hi - patch.offset) as usize],
                );
            }
        }
        Ok(n)
    }
    fn matches_bytes(&self, contents: &[u8]) -> io::Result<bool> {
        if self.len != contents.len() as u64 {
            return Ok(false);
        }
        let mut buf = Zeroizing::new([0u8; 4096]);
        let mut offset = 0;
        for chunk in contents.chunks(buf.len()) {
            let len = self.read_at(offset, &mut *buf)?;
            if &buf[..len] != chunk {
                return Ok(false);
            }
            offset += len as u64;
        }
        Ok(true)
    }
    fn write_to(&self, file: &mut dyn BackendFile) -> io::Result<()> {
        let mut buf = Zeroizing::new([0u8; 64 * 1024]);
        let mut offset = 0;
        while offset < self.len {
            let n = self.read_at(offset, &mut *buf)?;
            file.write_all(&buf[..n])?;
            offset += n as u64;
        }
        Ok(())
    }
}
struct Object {
    image: Image,
    meta: Metadata,
    path: Option<PathBuf>,
    dirty: bool,
}
impl Object {
    fn memory(data: Payload, meta: Metadata) -> Self {
        Self {
            image: Image::memory(data),
            meta,
            path: None,
            dirty: true,
        }
    }
    fn native(file: Box<dyn BackendFile>, path: PathBuf) -> io::Result<Self> {
        let meta = Metadata::disk(file.metadata()?, file.identity()?);
        Ok(Self {
            image: Image::native(file)?,
            meta,
            path: Some(path),
            dirty: false,
        })
    }
}
type Obj = Arc<Mutex<Object>>;
struct Entry {
    path: PathBuf,
    object: Option<Obj>,
}
struct ReadOnlyBackend(Arc<dyn Backend>);

impl ReadOnlyBackend {
    fn denied() -> io::Error {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "preparation namespace is read-only",
        )
    }
}

impl Backend for ReadOnlyBackend {
    fn open(&self, path: &Path, options: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
        if options.write
            || options.append
            || options.truncate
            || options.create
            || options.create_new
        {
            return Err(Self::denied());
        }
        self.0.open(path, options)
    }

    fn metadata(&self, path: &Path, follow: bool) -> io::Result<std::fs::Metadata> {
        self.0.metadata(path, follow)
    }

    fn identity(&self, path: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
        self.0.identity(path, follow)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DiskEntry>> {
        self.0.read_dir(path)
    }

    fn read_dir_with_types(
        &self,
        path: &Path,
    ) -> io::Result<Vec<(DiskEntry, Option<std::fs::FileType>)>> {
        self.0.read_dir_with_types(path)
    }

    fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        self.0.read_link(path)
    }

    fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
        self.0.canonicalize(path)
    }

    fn create_dir(&self, _path: &Path, _private: bool) -> io::Result<()> {
        Err(Self::denied())
    }

    fn remove_file(&self, _path: &Path) -> io::Result<()> {
        Err(Self::denied())
    }

    fn remove_dir(&self, _path: &Path) -> io::Result<()> {
        Err(Self::denied())
    }

    fn rename(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        Err(Self::denied())
    }

    fn rename_no_replace(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        Err(Self::denied())
    }

    fn set_permissions(&self, _path: &Path, _p: Permissions) -> io::Result<()> {
        Err(Self::denied())
    }

    fn sync_directory(&self, _path: &Path) -> io::Result<()> {
        Err(Self::denied())
    }

    fn acquire_lease(&self, _request: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
        Err(Self::denied())
    }

    fn open_beneath(&self, root: &Path, relative: &Path) -> io::Result<Box<dyn BackendFile>> {
        self.0.open_beneath(root, relative)
    }

    fn batch_stat_in_dir(
        &self,
        dir: &Path,
        names: &[String],
    ) -> Option<io::Result<Vec<io::Result<DiskStat>>>> {
        self.0.batch_stat_in_dir(dir, names)
    }
}

impl PreparationNamespace {
    /// Returns a read-only isolated view of the underlying backend for
    /// pre-commit validation. All mutating operations on this view fail with
    /// `PermissionDenied` and cannot touch disk or bypass the original service.
    #[doc(hidden)]
    pub fn filesystem(&self) -> &Fs {
        &self.read_only
    }

    pub fn prepare_private_replace_with_parents<P: AsRef<Path>>(
        self,
        path: P,
        contents: &[u8],
    ) -> io::Result<PreparedPrivateReplace> {
        let fs = &self.isolated;
        let path = fs.norm(path.as_ref())?;
        let mut state = fs.state()?;
        let mut parents = Vec::new();
        let mut current = PathBuf::new();
        for component in path
            .parent()
            .ok_or_else(|| error(io::ErrorKind::InvalidInput, "no parent"))?
            .components()
        {
            current.push(component.as_os_str());
            match fs.lookup(&state, &current) {
                Ok(meta) if meta.is_dir() => continue,
                Ok(_) => {
                    return Err(error(
                        io::ErrorKind::NotADirectory,
                        "ancestor is not a directory",
                    ));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            fs.secure_path(&state, &current, false)?;
            fs.parent(&state, &current)?;
            Fs::prepare(&mut state, 1)?;
            parents.try_reserve(1).map_err(|_| allocation_oom())?;
            let meta = Metadata {
                identity: next_identity(),
                disk_identity: None,
                disk: None,
                unix_ctime: None,
                kind: FileType {
                    file: false,
                    dir: true,
                    symlink: false,
                },
                len: 0,
                permissions: fs.new_permissions(&state, &current, false, true)?,
                modified: SystemTime::now(),
            };
            let object = Arc::new(Mutex::new(Object::memory(
                Arc::new(Zeroizing::new(Vec::new())),
                meta,
            )));
            // lookup exposes entries only while an action owns their overlay.
            // This isolated queue is a virtual plan, never submitted/recovered;
            // after taking this guard we use only direct read-only helpers.
            state.pending.push_back(Pending {
                action: Action::Mkdir {
                    path: current.clone(),
                    private: false,
                    stage: 0,
                },
                lease: None,
            });
            Fs::entry(&mut state, current.clone(), Some(object.clone()))?;
            parents.push((current.clone(), object));
        }
        // Existing preflight opens an existing file without create/truncate to
        // validate write permission; it never writes bytes or creates a probe.
        fs.preflight(&state, &path)?;
        let permissions = fs.new_permissions(&state, &path, true, false)?;
        let data = Arc::new(bytes(contents)?);
        let image = Image::memory(data.clone());
        let object = Arc::new(Mutex::new(Object::memory(
            data,
            Metadata {
                identity: next_identity(),
                disk_identity: None,
                disk: None,
                unix_ctime: None,
                kind: FileType {
                    file: true,
                    dir: false,
                    symlink: false,
                },
                len: image.len,
                permissions: permissions.clone(),
                modified: SystemTime::now(),
            },
        )));
        drop(state);
        Ok(PreparedPrivateReplace {
            original: self.original,
            revision: self.revision,
            parents,
            path,
            object,
            image,
            permissions,
        })
    }
}

impl PreparedPrivateReplace {
    /// Validate without I/O, then submit parent-first under the same state guard.
    /// No recovery or global preflight precedes submission. A stale plan is
    /// rejected with WouldBlock and must be prepared again, never replayed.
    pub fn commit(self) -> io::Result<()> {
        let fs = &self.original;
        let (mut state, previous) = fs.service.acquire()?;
        if previous.is_none_or(|ticket| !self.revision.ptr_eq(&Arc::downgrade(&ticket))) {
            return Err(error(
                io::ErrorKind::WouldBlock,
                "stale preparation; retry the operation",
            ));
        }
        fs.preparation_quiescent(&state)?;
        Fs::prepare(&mut state, self.parents.len() + 1)?;
        let result = (|| {
            for (path, object) in self.parents {
                fs.submit(
                    &mut state,
                    Action::Mkdir {
                        path: path.clone(),
                        private: false,
                        stage: 0,
                    },
                )?;
                Fs::entry(&mut state, path, Some(object))?;
            }
            let action = Fs::put_action(
                &mut state,
                &self.path,
                self.image,
                self.permissions,
                false,
                None,
            );
            fs.submit(&mut state, action)?;
            // Quiescence excludes old live handles; acquisitions creating one
            // invalidate the ticket. Therefore replacement cannot rebind a handle.
            Fs::entry(&mut state, self.path, Some(self.object))?;
            fs.rebase(&mut state)?;
            Ok(())
        })();
        // Remove completed plan bookkeeping on success AND ordinary rejection.
        // This is still owned commit work; preparation must not drop arbitrary
        // backend descriptors under the original state lock just to prune.
        // Pending overlays remain intact for process-owned recovery. An unwind
        // instead poisons the service, as in ordinary mutation paths.
        Fs::prune(&mut state);
        result
    }
}

#[derive(Clone)]
pub struct Fs {
    service: Arc<Service>,
    lease: Option<Arc<LeaseCaller>>,
}
/// Isolated namespace protected by an original-service revision ticket.
/// No backend reads hold the original service mutex. Concurrent original-service
/// access conservatively invalidates this preparation, except observational
/// status queries and recovery passes that do no work.
pub struct PreparationNamespace {
    original: Fs,
    isolated: Fs,
    read_only: Fs,
    revision: std::sync::Weak<()>,
}

/// A validated private replacement. Dropping it has no filesystem effects.
/// Commit uses the original service; mkdir plus replace is not atomic: accepted
/// directories can remain if a later action is rejected.
pub struct PreparedPrivateReplace {
    original: Fs,
    revision: std::sync::Weak<()>,
    parents: Vec<(PathBuf, Obj)>,
    path: PathBuf,
    object: Obj,
    image: Image,
    permissions: Permissions,
}

// Lock order: service state -> cursor (when present) -> object -> native file.
// Lease fencing is acquired under service state, or independently by observers;
// it never acquires service state. No guard crosses an await. File and namespace
// callbacks run under state so an unwind also isolates sibling handles.
// Backends must not reenter this service while a synchronous call is active.
struct Service {
    backend: Arc<dyn Backend>,
    state: Mutex<State>,
    max_bytes: usize,
    max_operations: usize,
    best_effort: bool,
}
impl Service {
    // Ordinary acquisitions invalidate preparation, including reads and rejected
    // operations. Only status queries and provably idle recovery bypass this.
    // Weak tickets cannot keep an obsolete generation alive, and
    // allocation identity cannot wrap or be reused while its Weak survives.
    // Only preparation needs an identity. Taking it consumes the ticket even
    // when this acquisition subsequently fails validation or unwinds.
    fn acquire(&self) -> io::Result<(std::sync::MutexGuard<'_, State>, Option<Arc<()>>)> {
        let mut state = lock(&self.state)?;
        let previous = state.revision.take();
        Ok((state, previous))
    }
}
// Fs and File transitions coordinate namespace entries/redirects, live object
// images, budget accounting, replay stages, and retained lease authority here.
// Disk effects cannot be rolled back generically after an unwind.
struct State {
    revision: Option<Arc<()>>,
    entries: Vec<Entry>,
    redirects: Vec<(PathBuf, PathBuf)>,
    objects: Vec<std::sync::Weak<Mutex<Object>>>,
    pending: VecDeque<Pending>,
    // Paths whose previously accepted buffered `create_new` lost a destination
    // conflict during recovery, so `require_disk(path)` reports the loss rather
    // than mistaking the winner's file for our accepted write.
    lost_creates: VecDeque<PathBuf>,
    next: u64,
    exhausted: bool,
    dropped: bool,
    leases: Vec<(
        PathBuf,
        std::sync::Weak<LeaseInner>,
        std::sync::Weak<LeaseCaller>,
    )>,
}
#[derive(Debug)]
pub struct Status {
    /// `usize::MAX` when poison prevents a trustworthy snapshot.
    pub pending_operations: usize,
    /// `usize::MAX` when poison prevents a trustworthy snapshot.
    pub retained_bytes: usize,
    pub exhausted: bool,
}
/// Observable state of an opt-in loss scope. `Ready` is not a durability proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BestEffortStatus {
    Ready,
    Buffered,
    /// Permanently fenced. Call `Fs::abandon_best_effort` to release retained
    /// queue state, or drop all owners. No later recovery can replay this scope.
    Dropped,
    Poisoned,
}

/// The entire best-effort service has been abandoned. No clone or file handle
/// can resume its writes; create a new scope only for an independent stream.
#[derive(Debug)]
pub struct DroppedScope;
impl std::fmt::Display for DroppedScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("best-effort persistence scope abandoned")
    }
}
impl std::error::Error for DroppedScope {}

#[derive(Debug)]
pub struct RecoveryReport {
    pub completed_operations: usize,
    /// `usize::MAX` when poison or a dropped scope prevents recovery.
    pub remaining_operations: usize,
    pub blocked: Option<io::Error>,
    // Native ownership failures are never storage-fallback permission.
    lease_blocked: bool,
    // Terminal exclusive-create conflict discarded during recovery so unrelated
    // queued operations are not permanently wedged behind a lost create race.
    discarded_conflict: Option<(PathBuf, io::Error)>,
}
pub struct Lease {
    inner: Arc<LeaseCaller>,
}
struct LeaseCaller {
    authority: Arc<LeaseInner>,
}
impl std::ops::Deref for LeaseCaller {
    type Target = LeaseInner;
    fn deref(&self) -> &LeaseInner {
        &self.authority
    }
}
struct LeaseInner {
    fenced: Mutex<Option<io::ErrorKind>>,
    native: Box<dyn BackendLease>,
    scope: PathBuf,
    service: std::sync::Weak<Service>,
    // In-flight/queued obligations may live in a best-effort sibling. The originating
    // registry must not mistake that foreign retained authority for clean state.
    outstanding_operations: std::sync::atomic::AtomicUsize,
}
impl LeaseInner {
    fn check(&self) -> io::Result<()> {
        self.check_inner(None)
    }
    fn check_fenced(&self) -> io::Result<()> {
        let fenced = lock(&self.fenced)?;
        if fenced.is_some() {
            drop(fenced);
            return self.check_inner(None);
        }
        Ok(())
    }
    fn held_parent(&self) -> Option<AppendParent> {
        self.native.held_parent()
    }
    fn check_inner(&self, pin: Option<&mut AppendParent>) -> io::Result<()> {
        let mut fenced = lock(&self.fenced)?;
        if let Some(kind) = *fenced {
            if kind == io::ErrorKind::NotFound {
                // Keep Missing while the name is absent, but report a replaced
                // owner as PermissionDenied. A restored old inode stays fenced.
                match self.native.check() {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(e),
                    _ => {
                        *fenced = Some(io::ErrorKind::PermissionDenied);
                        return Err(io::ErrorKind::PermissionDenied.into());
                    }
                }
            }
            return Err(kind.into());
        }
        let result = match pin {
            Some(parent) => self.native.check_for_append(parent),
            None => self.native.check(),
        };
        if let Err(e) = &result {
            *fenced = Some(e.kind());
        }
        result
    }
}
impl Lease {
    pub fn check(&self) -> io::Result<()> {
        self.inner.check()
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Replacement {
    Write,
    Replace,
    CreateNew,
    LeasedCache,
}

enum Action {
    Put {
        path: PathBuf,
        temp: PathBuf,
        temp_file: Option<Native>,
        parent_identity: Option<FileIdentity>,
        image: Image,
        permissions: Permissions,
        create_new: bool,
        discard_if_fenced: bool,
        object: Option<std::sync::Weak<Mutex<Object>>>,
        stage: u8,
    },
    Mkdir {
        path: PathBuf,
        private: bool,
        stage: u8,
    },
    Unlink {
        path: PathBuf,
        dir: bool,
        stage: u8,
    },
    Rename {
        from: PathBuf,
        to: PathBuf,
        stage: u8,
    },
    Chmod {
        path: PathBuf,
        permissions: Permissions,
    },
    Sync {
        path: PathBuf,
    },
}
// Exactly one provisional claim per submitted operation, acquired before its
// authority check/disk effects and transferred to the queue on buffering. It is
// released on completion, rejection, abandonment, or owner/unwind drop.
// No foreign service lock is acquired. Each claim owns an authority Arc, whose
// reference-count limit also bounds this count below usize overflow.
struct PendingLease {
    authority: Arc<LeaseInner>,
}
impl PendingLease {
    fn new(authority: Arc<LeaseInner>) -> Self {
        authority
            .outstanding_operations
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self { authority }
    }
}
impl std::ops::Deref for PendingLease {
    type Target = LeaseInner;
    fn deref(&self) -> &LeaseInner {
        &self.authority
    }
}
impl Drop for PendingLease {
    fn drop(&mut self) {
        self.authority
            .outstanding_operations
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}
struct Pending {
    action: Action,
    lease: Option<PendingLease>,
}
impl Action {
    fn bytes(&self) -> usize {
        match self {
            Self::Put { image, .. } => image.payload_bytes(),
            _ => 0,
        }
    }
    fn touches(&self, p: &Path) -> bool {
        match self {
            Self::Rename { from, to, .. } => {
                from.starts_with(p) || p.starts_with(from) || to.starts_with(p) || p.starts_with(to)
            }
            Self::Put { path, .. }
            | Self::Mkdir { path, .. }
            | Self::Unlink { path, .. }
            | Self::Chmod { path, .. }
            | Self::Sync { path } => path.starts_with(p) || p.starts_with(path),
        }
    }
}
static GLOBAL: OnceLock<Fs> = OnceLock::new();
static BEST_EFFORT_GLOBAL: OnceLock<Fs> = OnceLock::new();
pub fn initialize_global(fs: Fs) -> Result<(), Fs> {
    GLOBAL.set(fs)
}
pub fn global() -> &'static Fs {
    GLOBAL.get_or_init(|| Fs::new(Arc::new(DiskBackend)))
}
/// Process-owned best-effort namespace, with a budget independent of strict
/// storage. All participating readers and writers use this same service. Loss
/// retires the whole namespace for this process; it is never silently reset.
pub fn best_effort_global() -> &'static Fs {
    BEST_EFFORT_GLOBAL.get_or_init(|| global().best_effort(64 * 1024 * 1024, 4096))
}

/// Lock-free native file reader returned by [`Fs::open_clean_native_reader`]
/// when no in-memory overlay entries, pending operations, or redirects exist.
#[doc(hidden)]
pub struct CleanNativeReader(Box<dyn BackendFile>);

impl Read for CleanNativeReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}

impl Fs {
    pub fn new(backend: Arc<dyn Backend>) -> Self {
        Self::with_budget(backend, 64 * 1024 * 1024, 4096)
    }
    pub fn with_budget(backend: Arc<dyn Backend>, max_bytes: usize, max_operations: usize) -> Self {
        Self::with_policy(backend, max_bytes, max_operations, false)
    }

    /// Create an independent best-effort loss scope sharing only this backend.
    /// All dependent writes (and reads of buffered images) must use this service.
    /// Leases are not inherited. Explicitly guard a native lease acquired on
    /// this service or its strict owner sharing the identical backend Arc.
    /// Do not mix strict and best-effort writers for the same stream. Recovery
    /// uses the ordinary queue; keep this service alive and call `recover` during
    /// idle periods. Neither global recovery nor global reads see its memory.
    pub fn best_effort(&self, max_bytes: usize, max_operations: usize) -> Self {
        Self::with_policy(
            self.service.backend.clone(),
            max_bytes,
            max_operations,
            true,
        )
    }

    fn with_policy(
        backend: Arc<dyn Backend>,
        max_bytes: usize,
        max_operations: usize,
        best_effort: bool,
    ) -> Self {
        Self {
            service: Arc::new(Service {
                backend,
                state: Mutex::new(State {
                    revision: None,
                    entries: Vec::new(),
                    redirects: Vec::new(),
                    objects: Vec::new(),
                    pending: VecDeque::new(),
                    lost_creates: VecDeque::new(),
                    next: 0,
                    exhausted: false,
                    dropped: false,
                    leases: Vec::new(),
                }),
                max_bytes,
                max_operations,
                best_effort,
            }),
            lease: None,
        }
    }
    fn preparation_quiescent(&self, state: &State) -> io::Result<()> {
        if state.dropped {
            return Err(io::Error::other(DroppedScope));
        }
        if state.exhausted || ALLOCATION_EXHAUSTED.load(std::sync::atomic::Ordering::Acquire) {
            return Err(oom());
        }
        // Native lease validation is I/O, so leased namespaces cannot use this
        // optimistic path. Ordinary guarded operations retain their semantics.
        if self.lease.is_some()
            || state
                .leases
                .iter()
                .any(|(_, lease, _)| lease.strong_count() > 0)
        {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "leased preparation unsupported",
            ));
        }
        if !state.pending.is_empty()
            || !state.entries.is_empty()
            || !state.redirects.is_empty()
            || state.objects.iter().any(|object| object.strong_count() > 0)
        {
            return Err(error(
                io::ErrorKind::WouldBlock,
                "storage is busy; retry the operation",
            ));
        }
        Ok(())
    }

    /// Capture a quiescent revision BEFORE any normalization or backend reads.
    /// The returned namespace shares only a read-only view of the backend, never
    /// the original queue, locks, objects, or lease authority. Retry preparation on WouldBlock.
    pub fn prepare_namespace(&self) -> io::Result<PreparationNamespace> {
        let mut state = self.state()?;
        self.preparation_quiescent(&state)?;
        let revision = Arc::downgrade(state.revision.insert(Arc::new(())));
        drop(state);
        Ok(PreparationNamespace {
            original: self.clone(),
            isolated: Self::with_policy(
                self.service.backend.clone(),
                self.service.max_bytes,
                self.service.max_operations,
                self.service.best_effort,
            ),
            read_only: Self::with_policy(
                Arc::new(ReadOnlyBackend(self.service.backend.clone())),
                self.service.max_bytes,
                self.service.max_operations,
                self.service.best_effort,
            ),
            revision,
        })
    }

    pub fn prepare_private_replace_with_parents<P: AsRef<Path>>(
        &self,
        path: P,
        contents: &[u8],
    ) -> io::Result<PreparedPrivateReplace> {
        self.prepare_namespace()?
            .prepare_private_replace_with_parents(path, contents)
    }

    // Fence IO entry points, not just queue submission: reads
    // must not mistake an abandoned image for a complete transcript either.
    fn state(&self) -> io::Result<std::sync::MutexGuard<'_, State>> {
        let s = self.service.acquire().map(|(state, _)| state)?;
        if s.dropped {
            return Err(io::Error::other(DroppedScope));
        }
        Ok(s)
    }

    fn bufferable(&self, e: &io::Error) -> bool {
        // EIO and device errors are Uncategorized on some Rust targets; that
        // unstable ErrorKind cannot be named in a portable match.
        #[cfg(unix)]
        let device_io = matches!(
            e.raw_os_error(),
            Some(libc::EIO | libc::ESTALE | libc::ENODEV | libc::ENXIO | libc::EBUSY)
        );
        #[cfg(not(unix))]
        let device_io = matches!(e.raw_os_error(), Some(21 | 23 | 29 | 30 | 1117 | 1167));
        capacity(e)
            || self.service.best_effort
                && (device_io
                    || matches!(
                        e.kind(),
                        io::ErrorKind::Other
                            | io::ErrorKind::Interrupted
                            | io::ErrorKind::WouldBlock
                            | io::ErrorKind::TimedOut
                            | io::ErrorKind::WriteZero
                            | io::ErrorKind::ReadOnlyFilesystem
                    ))
                && !e
                    .get_ref()
                    .is_some_and(|e| e.is::<PoisonedState>() || e.is::<DroppedScope>())
    }

    pub fn best_effort_status(&self) -> Option<BestEffortStatus> {
        if !self.service.best_effort {
            return None;
        }
        Some(match lock(&self.service.state) {
            Err(_) => BestEffortStatus::Poisoned,
            Ok(s) if s.dropped => BestEffortStatus::Dropped,
            Ok(s) if !s.pending.is_empty() => BestEffortStatus::Buffered,
            Ok(_) => BestEffortStatus::Ready,
        })
    }

    /// Permanently abandon this entire loss scope, including dependent pending
    /// operations. Already published disk effects cannot be undone. Budget
    /// rejection fences automatically; call this to release queued images and
    /// retained leases promptly. Live handles remain fenced until dropped.
    /// Poison is isolated, never inspected or repaired. Strict services reject
    /// this operation. Temporary cleanup is identity-checked and best effort.
    pub fn abandon_best_effort(&self) -> io::Result<()> {
        if !self.service.best_effort {
            return Err(error(
                io::ErrorKind::InvalidInput,
                "not a best-effort service",
            ));
        }
        let mut s = self.service.acquire().map(|(state, _)| state)?;
        let changed = !s.dropped
            || !s.pending.is_empty()
            || !s.entries.is_empty()
            || !s.redirects.is_empty()
            || !s.objects.is_empty()
            || !s.leases.is_empty();
        s.dropped = true;
        let pending = std::mem::take(&mut s.pending);
        let entries = std::mem::take(&mut s.entries);
        let redirects = std::mem::take(&mut s.redirects);
        let objects = std::mem::take(&mut s.objects);
        let leases = std::mem::take(&mut s.leases);
        drop(s);
        // Backend callbacks and descriptor/lease destructors run without a
        // service guard. The tombstone is committed before any can unwind.
        for p in &pending {
            self.abandon(&p.action);
        }
        drop((pending, entries, redirects, objects, leases));
        if changed {
            crate::storage_runtime::notify_recovery_worker();
        }
        Ok(())
    }

    pub fn guarded(&self, lease: &Lease) -> io::Result<Self> {
        lease.check()?;
        let same_service = lease.inner.service.ptr_eq(&Arc::downgrade(&self.service));
        // A best-effort namespace can retain real authority acquired by its
        // strict backend owner. This does not synthesize a lease: every replay
        // still checks the same native lease and path scope. Strict services
        // never accept foreign leases, nor do unrelated backend instances.
        let shared_backend = self.service.best_effort
            && lease.inner.service.upgrade().is_some_and(|owner| {
                !owner.best_effort && Arc::ptr_eq(&owner.backend, &self.service.backend)
            });
        if !same_service && !shared_backend {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "lease belongs to another filesystem",
            ));
        }
        Ok(Self {
            service: self.service.clone(),
            lease: Some(lease.inner.clone()),
        })
    }
    pub fn acquire_lease<P: AsRef<Path>, Q: AsRef<Path>>(
        &self,
        path: P,
        scope: Q,
        mode: LeaseMode,
    ) -> io::Result<Lease> {
        let cleanup = matches!(mode, LeaseMode::CreateNew);
        self.acquire_lease_with_cleanup(path, scope, mode, cleanup)
    }
    pub fn acquire_lease_with_cleanup<P: AsRef<Path>, Q: AsRef<Path>>(
        &self,
        path: P,
        scope: Q,
        mode: LeaseMode,
        remove_on_drop: bool,
    ) -> io::Result<Lease> {
        let path = self.norm(path.as_ref())?;
        let scope = self.norm(scope.as_ref())?;
        let mut state = self.state()?;
        state
            .leases
            .retain(|(_, authority, _)| authority.strong_count() > 0);
        if let Some(index) = state.leases.iter().position(|(p, _, _)| *p == path)
            && let Some(authority) = state.leases[index].1.upgrade()
        {
            let valid = authority.check();
            let dirty = authority
                .outstanding_operations
                .load(std::sync::atomic::Ordering::Acquire)
                != 0;
            if valid.is_err() && !dirty {
                // A lost *clean* lease does not reserve a namespace forever.
                // The old observer remains fenced; reacquisition is real native IO.
                state.leases.remove(index);
            } else {
                valid?;
                if state.leases[index].2.upgrade().is_some() {
                    return Err(error(
                        io::ErrorKind::WouldBlock,
                        "lease has a live observer",
                    ));
                }
                if authority.scope != scope {
                    return Err(error(
                        io::ErrorKind::PermissionDenied,
                        "retained lease scope mismatch",
                    ));
                }
                let owner = Arc::new(LeaseCaller { authority });
                state.leases[index].2 = Arc::downgrade(&owner);
                return Ok(Lease { inner: owner });
            }
        }
        // Retained authority precedes recovery: parent sync touches the lock.
        let report = self.recover_locked(&mut state);
        self.rebase(&mut state)?;
        Self::prune(&mut state);
        if state.pending.iter().any(|p| p.action.touches(&path)) {
            return Err(report.blocked.unwrap_or_else(|| {
                error(
                    io::ErrorKind::WouldBlock,
                    "bounded recovery has pending work",
                )
            }));
        }
        state.leases.try_reserve(1).map_err(|_| allocation_oom())?;
        let native = self.service.backend.acquire_lease(&LeaseRequest {
            path: path.clone(),
            scope: scope.clone(),
            mode,
            remove_on_drop,
        })?;
        let authority = Arc::new(LeaseInner {
            fenced: Mutex::new(None),
            native,
            scope,
            service: Arc::downgrade(&self.service),
            outstanding_operations: std::sync::atomic::AtomicUsize::new(0),
        });
        let caller = Arc::new(LeaseCaller {
            authority: authority.clone(),
        });
        state
            .leases
            .push((path, Arc::downgrade(&authority), Arc::downgrade(&caller)));
        Ok(Lease { inner: caller })
    }
    fn norm(&self, path: &Path) -> io::Result<PathBuf> {
        let state = self.state()?;
        self.norm_locked(&state, path)
    }
    fn norm_locked(&self, _state: &State, path: &Path) -> io::Result<PathBuf> {
        // Canonicalize a real ancestor, never collapse `..` through a symlink.
        let absolute = if path.is_absolute() {
            Cow::Borrowed(path)
        } else {
            Cow::Owned(std::env::current_dir()?.join(path))
        };
        if absolute
            .components()
            .any(|c| matches!(c, Component::ParentDir))
        {
            return self.service.backend.canonicalize(&absolute);
        }
        let mut ancestor = absolute.parent().unwrap_or(&absolute);
        let mut suffix = Vec::new();
        loop {
            match self.service.backend.canonicalize(ancestor) {
                Ok(mut base) => {
                    for part in suffix.iter().rev() {
                        base.push(part);
                    }
                    if let Some(name) = absolute.file_name() {
                        base.push(name);
                    }
                    return Ok(base);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    if let Some(name) = ancestor.file_name() {
                        suffix.push(name);
                    }
                    ancestor = ancestor.parent().ok_or(e)?;
                }
                Err(e) => return Err(e),
            }
        }
    }
    fn authority(&self, path: &Path) -> io::Result<()> {
        self.check_authority(path, None)
    }
    #[doc(hidden)]
    pub fn check_lease(&self) -> io::Result<()> {
        if let Some(l) = &self.lease {
            l.check()?;
        }
        Ok(())
    }
    #[doc(hidden)]
    pub fn same_lease(&self, lease: &Lease) -> bool {
        self.lease
            .as_ref()
            .is_some_and(|held| Arc::ptr_eq(held, &lease.inner))
    }
    fn check_authority(&self, path: &Path, pin: Option<&mut AppendParent>) -> io::Result<()> {
        if let Some(l) = &self.lease {
            l.check_inner(pin)?;
            if !path.starts_with(&l.scope) {
                return Err(error(
                    io::ErrorKind::PermissionDenied,
                    "mutation outside lease scope",
                ));
            }
        }
        Ok(())
    }
    fn secure_path(&self, s: &State, path: &Path, final_link: bool) -> io::Result<()> {
        let mut cur = PathBuf::new();
        for c in path.components() {
            cur.push(c.as_os_str());
            if final_link && cur == path {
                break;
            }
            if let Some(e) = s.entries.iter().find(|e| e.path == cur) {
                if let Some(o) = &e.object {
                    if lock(o)?.meta.kind.symlink {
                        return Err(error(
                            io::ErrorKind::PermissionDenied,
                            "symlink in managed path",
                        ));
                    }
                    continue;
                } else {
                    continue;
                }
            }
            match self
                .service
                .backend
                .metadata(&Self::disk_path(s, &cur), false)
            {
                Ok(m) if m.file_type().is_symlink() => {
                    return Err(error(
                        io::ErrorKind::PermissionDenied,
                        "symlink in managed path",
                    ));
                }
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }
    fn retained(s: &State) -> io::Result<usize> {
        let objects = s
            .objects
            .iter()
            .filter_map(|o| o.upgrade())
            .try_fold(0usize, |total, o| {
                Ok::<_, io::Error>(total.saturating_add(lock(&o)?.image.payload_bytes()))
            })?;
        Ok(objects.saturating_add(s.pending.iter().map(|p| p.action.bytes()).sum::<usize>()))
    }
    /// Poison makes accounting unknowable. The infallible snapshot reports
    /// saturated counts and exhaustion rather than inspecting interrupted state.
    /// Use `recover().blocked` for the typed poison error.
    pub fn status(&self) -> Status {
        let snapshot = || -> io::Result<Status> {
            let s = lock(&self.service.state)?;
            Ok(Status {
                pending_operations: s.pending.len(),
                retained_bytes: Self::retained(&s)?,
                exhausted: s.exhausted
                    || ALLOCATION_EXHAUSTED.load(std::sync::atomic::Ordering::Acquire),
            })
        };
        snapshot().unwrap_or(Status {
            pending_operations: usize::MAX,
            retained_bytes: usize::MAX,
            exhausted: true,
        })
    }
    fn reserve(&self, s: &mut State, additional: usize, entries: usize) -> io::Result<()> {
        if s.pending.len() >= self.service.max_operations
            || Self::retained(s)?.saturating_add(additional) > self.service.max_bytes
            || s.entries.len().saturating_add(entries)
                > self.service.max_operations.saturating_mul(4)
        {
            if self.service.best_effort {
                // No individual operation may be dropped while its dependent
                // tail survives. This tombstone also fences existing handles.
                s.dropped = true;
                crate::storage_runtime::notify_recovery_worker();
                return Err(io::Error::other(DroppedScope));
            }
            s.exhausted = true;
            crate::storage_runtime::notify_recovery_worker();
            return Err(oom());
        }
        s.objects.retain(|w| w.strong_count() > 0);
        if s.pending.try_reserve(1).is_err()
            || s.entries.try_reserve(entries).is_err()
            || s.objects.try_reserve(entries).is_err()
        {
            s.exhausted = true;
            crate::storage_runtime::notify_recovery_worker();
            return Err(allocation_oom());
        }
        Ok(())
    }
    fn disk_path<'a>(s: &State, path: &'a Path) -> Cow<'a, Path> {
        if s.redirects.is_empty() && s.pending.is_empty() {
            return Cow::Borrowed(path);
        }
        let mut mapped = if let Some((_, from, relative)) = s
            .redirects
            .iter()
            .filter_map(|(to, from)| {
                path.strip_prefix(to)
                    .ok()
                    .map(|relative| (to, from, relative))
            })
            .max_by_key(|(to, _, _)| to.components().count())
        {
            if relative.as_os_str().is_empty() {
                from.clone()
            } else {
                from.join(relative)
            }
        } else {
            path.to_path_buf()
        };
        for p in &s.pending {
            if let Action::Rename { from, to, stage: 1 } = &p.action
                && let Ok(relative) = mapped.strip_prefix(from)
            {
                mapped = if relative.as_os_str().is_empty() {
                    to.clone()
                } else {
                    to.join(relative)
                };
            }
        }
        Cow::Owned(mapped)
    }
    fn prepare(s: &mut State, entries: usize) -> io::Result<()> {
        s.entries
            .try_reserve(entries)
            .map_err(|_| allocation_oom())?;
        s.objects
            .try_reserve(entries)
            .map_err(|_| allocation_oom())?;
        s.redirects
            .try_reserve(entries)
            .map_err(|_| allocation_oom())?;
        s.pending.try_reserve(1).map_err(|_| allocation_oom())?;
        Ok(())
    }
    fn lookup(&self, s: &State, path: &Path) -> io::Result<Metadata> {
        if let Some(e) = s
            .entries
            .iter()
            .rev()
            .find(|e| e.path == path && s.pending.iter().any(|p| p.action.touches(path)))
        {
            return e
                .object
                .as_ref()
                .ok_or_else(|| error(io::ErrorKind::NotFound, "removed path"))
                .and_then(|o| Ok(lock(o)?.meta.clone()));
        }
        if s.entries.iter().any(|e| {
            e.object.is_none()
                && path.starts_with(&e.path)
                && s.pending.iter().any(|p| p.action.touches(&e.path))
        }) {
            return Err(error(io::ErrorKind::NotFound, "removed ancestor"));
        }
        let path = Self::disk_path(s, path);
        Ok(Metadata::disk(
            self.service.backend.metadata(&path, false)?,
            self.service.backend.identity(&path, false)?,
        ))
    }
    fn object(&self, s: &mut State, path: &Path) -> io::Result<Obj> {
        if let Some(e) = s.entries.iter().find(|e| e.path == path) {
            return e
                .object
                .clone()
                .ok_or_else(|| error(io::ErrorKind::NotFound, "removed path"));
        }
        let meta = self.lookup(s, path)?;
        if !meta.is_file() {
            return Err(error(io::ErrorKind::InvalidInput, "not a regular file"));
        }
        let native = self.service.backend.open(
            &Self::disk_path(s, path),
            &DiskOpenOptions {
                read: true,
                ..Default::default()
            },
        )?;
        let opened = Object::native(native, path.to_path_buf())?;
        // Share logical identity only while the named inode still matches.
        // Explicit and external replacements must remain distinct.
        for object in s.objects.iter().filter_map(|w| w.upgrade()) {
            let mut held = lock(&object)?;
            if held.path.as_deref() == Some(path)
                && same_disk_identity(held.meta.disk_identity, opened.meta.disk_identity)
            {
                if !held.dirty && matches!(held.image.source, Source::Native(_)) {
                    let identity = held.meta.identity;
                    held.image.base_len = opened.image.base_len;
                    held.image.len = opened.image.len;
                    held.meta = opened.meta;
                    held.meta.identity = identity;
                }
                drop(held);
                return Ok(object);
            }
        }
        let object = Arc::new(Mutex::new(opened));
        s.objects.try_reserve(1).map_err(|_| allocation_oom())?;
        s.objects.push(Arc::downgrade(&object));
        Ok(object)
    }
    fn live_object(&self, s: &State, path: &Path) -> io::Result<Option<Obj>> {
        if let Some(entry) = s.entries.iter().find(|e| e.path == path) {
            return Ok(entry.object.clone());
        }
        let identity = match self.service.backend.identity(path, false) {
            Ok(identity) => identity,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        for object in s.objects.iter().filter_map(|w| w.upgrade()) {
            let o = lock(&object)?;
            if o.path.as_deref() == Some(path) && same_disk_identity(o.meta.disk_identity, identity)
            {
                drop(o);
                return Ok(Some(object));
            }
        }
        Ok(None)
    }
    fn entry(s: &mut State, path: PathBuf, object: Option<Obj>) -> io::Result<()> {
        if let Some(o) = &object {
            lock(o)?.path = Some(path.clone());
        }
        if let Some(o) = &object
            && !s.objects.iter().any(|w| w.ptr_eq(&Arc::downgrade(o)))
        {
            s.objects.push(Arc::downgrade(o));
        }
        if let Some(e) = s.entries.iter_mut().find(|e| e.path == path) {
            e.object = object;
        } else {
            s.entries.push(Entry { path, object });
        }
        Ok(())
    }
    fn new_permissions(
        &self,
        s: &State,
        path: &Path,
        private: bool,
        dir: bool,
    ) -> io::Result<Permissions> {
        #[cfg(unix)]
        {
            if private || dir {
                return Ok(permissions(private, dir));
            }
            // Let the kernel apply umask without changing process-global state.
            // Probe an empty exclusive file; never broaden its mode.
            let mut parent = path
                .parent()
                .ok_or_else(|| error(io::ErrorKind::InvalidInput, "no parent"))?;
            while s
                .entries
                .iter()
                .filter(|e| e.path == parent)
                .try_fold(false, |found, e| {
                    Ok::<_, io::Error>(
                        found
                            || match &e.object {
                                Some(o) => lock(o)?.meta.is_dir(),
                                None => false,
                            },
                    )
                })?
                && matches!(self.service.backend.metadata(parent, false),
                Err(e) if e.kind() == io::ErrorKind::NotFound)
            {
                parent = parent
                    .parent()
                    .ok_or_else(|| error(io::ErrorKind::InvalidInput, "no disk ancestor"))?;
            }
            for _ in 0..8 {
                let mut random = [0u8; 16];
                getrandom::fill(&mut random).map_err(io::Error::other)?;
                let probe = parent.join(format!(
                    ".kit-mode-{:032x}.tmp",
                    u128::from_ne_bytes(random)
                ));
                match self.service.backend.open(
                    &probe,
                    &DiskOpenOptions {
                        write: true,
                        create_new: true,
                        ..Default::default()
                    },
                ) {
                    Ok(file) => {
                        let result = file.metadata().map(|m| m.permissions());
                        // Never unlink another actor's replacement, including a
                        // symlink. Keep the descriptor alive through cleanup.
                        if !same_disk_identity(
                            file.identity()?,
                            self.service.backend.identity(&probe, false)?,
                        ) {
                            return Err(error(
                                io::ErrorKind::PermissionDenied,
                                "permission probe identity changed",
                            ));
                        }
                        match self.service.backend.remove_file(&probe) {
                            Ok(()) => {}
                            // An empty probe may remain, but no user bytes are
                            // exposed and capacity failure must permit fallback.
                            Err(e) if self.bufferable(&e) => {}
                            Err(e) => return Err(e),
                        }
                        return result;
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                    // Storage fallback uses a restrictive mode; never infer umask.
                    Err(e) if self.bufferable(&e) => return Ok(permissions(true, false)),
                    Err(e) => return Err(e),
                }
            }
            Err(error(
                io::ErrorKind::AlreadyExists,
                "permission probe collisions",
            ))
        }
        #[cfg(not(unix))]
        {
            let _ = (private, dir);
            let parent = path
                .parent()
                .ok_or_else(|| error(io::ErrorKind::InvalidInput, "no parent"))?;
            let mut p = self.lookup(s, parent)?.permissions();
            // This branch is non-Unix: clear the Windows readonly attribute,
            // never broaden Unix mode bits. ACL policy remains in DiskBackend.
            #[allow(clippy::permissions_set_readonly_false)]
            p.set_readonly(false);
            Ok(p)
        }
    }
    fn parent(&self, s: &State, path: &Path) -> io::Result<()> {
        let p = path
            .parent()
            .ok_or_else(|| error(io::ErrorKind::InvalidInput, "no parent"))?;
        let parent = self.lookup(s, p)?;
        if parent.permissions().readonly() {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "parent directory is read-only",
            ));
        }
        if !parent.is_dir() {
            return Err(error(
                io::ErrorKind::NotADirectory,
                "parent is not a directory",
            ));
        }
        Ok(())
    }
    fn preflight(&self, s: &State, path: &Path) -> io::Result<()> {
        self.preflight_open(s, path, DiskOpenOptions::default(), AppendParent::empty())
            .map(|_| ())
    }
    fn preflight_open(
        &self,
        s: &State,
        path: &Path,
        options: DiskOpenOptions,
        mut pin: AppendParent,
    ) -> io::Result<Option<Box<dyn BackendFile>>> {
        let options = DiskOpenOptions {
            write: true,
            ..options
        };
        // Only the transcript and journal append paths expect an existing
        // file. Creation and overlay operations use ordinary lookup directly.
        if options.append && s.entries.is_empty() && s.pending.is_empty() && s.redirects.is_empty()
        {
            self.check_authority(path, Some(&mut pin))?;
            match self.service.backend.preflight_append(path, &options, pin)? {
                WritePreflight::Existing(Ok(file)) => return Ok(Some(file)),
                WritePreflight::Existing(Err(e)) if !self.bufferable(&e) => return Err(e),
                // An open error can precede the fresh post-open walk. Never
                // authorize buffering from a potentially detached parent.
                WritePreflight::Existing(Err(_)) | WritePreflight::Fallback => {}
            }
        } else {
            self.authority(path)?;
        }
        self.secure_path(s, path, false)?;
        self.parent(s, path)?;
        let m = match self.lookup(s, path) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        #[cfg(unix)]
        let linked = {
            use std::os::unix::fs::MetadataExt;
            m.disk_metadata().is_some_and(|d| d.nlink() > 1)
        };
        #[cfg(not(unix))]
        let linked = false;
        validate_write_target(m.is_file(), linked, m.permissions().readonly())?;
        match self.service.backend.open(path, &options) {
            Ok(file) => Ok(Some(file)),
            Err(e) if self.bufferable(&e) => Ok(None),
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    && s.entries
                        .iter()
                        .any(|e| e.path == path && e.object.is_some()) =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
    /// Fast 1-walk lease-fenced append for a private journal on `DiskBackend`.
    /// Reserves in-flight lease authority, acquires `Service::state` through
    /// validation, prefix verification, write, `sync_all`, rollback, and
    /// post-sync live-lease/pathname verification. Falls back to
    /// `try_append_private` on non-`DiskBackend` implementations or unleased
    /// handles.
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn try_append_private_guarded(
        &self,
        path: &Path,
        previous: &Metadata,
        expected: &[u8],
        record: &[u8],
    ) -> io::Result<Option<Metadata>> {
        use std::os::unix::fs::MetadataExt;

        let Some(lease) = &self.lease else {
            return self.try_append_private(path, previous, expected, record);
        };
        if !self.service.backend.supports_sibling_append() {
            return self.try_append_private(path, previous, expected, record);
        }
        // Reserve in-flight lease authority before checking the lease so
        // foreign registries cannot reacquire it while this append runs.
        let _pending_lease = PendingLease::new(lease.authority.clone());
        let state = self.state()?;
        if !state.pending.is_empty() || !state.entries.is_empty() || !state.redirects.is_empty() {
            return Ok(None);
        }
        let mut pin = AppendParent::empty();
        lease.check_inner(Some(&mut pin))?;
        let path = if pin.is_canonical_sibling(path) {
            Cow::Borrowed(path)
        } else {
            Cow::Owned(self.norm_locked(&state, path)?)
        };
        if !path.starts_with(&lease.scope) {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "mutation outside lease scope",
            ));
        }
        if state
            .lost_creates
            .iter()
            .any(|p| p.as_path() == path.as_ref())
        {
            return Ok(None);
        }
        for object in state.objects.iter().filter_map(|object| object.upgrade()) {
            let held = lock(&object)?;
            if held.path.as_deref() == Some(path.as_ref())
                || same_disk_identity(held.meta.disk_identity, previous.disk_identity())
            {
                return Ok(None);
            }
        }
        let options = DiskOpenOptions {
            read: true,
            write: true,
            append: true,
            ..Default::default()
        };
        let Some(preflight) = self
            .service
            .backend
            .open_sibling_append(&path, &options, &pin)
        else {
            drop(state);
            return self.try_append_private(&path, previous, expected, record);
        };
        let mut file = match preflight? {
            WritePreflight::Existing(Ok(file)) => file,
            WritePreflight::Existing(Err(e)) if !self.bufferable(&e) => return Err(e),
            WritePreflight::Existing(Err(_)) | WritePreflight::Fallback => return Ok(None),
        };
        let (meta, disk_identity) = file.metadata_and_identity()?;
        // SAFETY: geteuid has no preconditions.
        let owner = unsafe { libc::geteuid() };
        let private = |m: &std::fs::Metadata| {
            m.uid() == owner && m.mode() & 0o7777 == 0o600 && m.nlink() == 1
        };
        if !private(&meta)
            || meta.len() != expected.len() as u64
            || previous.unix_ctime() != Some((meta.ctime(), meta.ctime_nsec()))
            || !same_disk_identity(previous.disk_identity(), disk_identity)
        {
            return Ok(None);
        }
        // Verify the exact bytes covered by the caller's running checksum so a
        // same-length rewrite within filesystem ctime granularity forces full
        // snapshot replacement.
        file.seek(SeekFrom::Start(0))?;
        if !matches_private_prefix(&mut *file, expected)? {
            return Ok(None);
        }
        // Recheck live lease authority, named pathname identity, and descriptor
        // metadata right at the write boundary after reading the prefix.
        let mut pre_write_pin = AppendParent::empty();
        lease.check_inner(Some(&mut pre_write_pin))?;
        let pre_write_named = match self.service.backend.sibling_identity(&path, &pre_write_pin) {
            Some(Ok(id)) => Some(id),
            Some(Err(_)) => return Ok(None),
            None => match self.service.backend.identity(&path, false) {
                Ok(id) => id,
                Err(_) => return Ok(None),
            },
        };
        let live_meta = file.metadata()?;
        if !same_disk_identity(disk_identity, pre_write_named)
            || !private(&live_meta)
            || live_meta.len() != meta.len()
            || live_meta.ctime() != meta.ctime()
            || live_meta.ctime_nsec() != meta.ctime_nsec()
        {
            return Ok(None);
        }
        if let Err(error) = file.write_all(record).and_then(|()| file.sync_all()) {
            // A failed rollback can leave a torn final record. Never retry an
            // append or build an overlay on it; the caller has a full snapshot.
            let _ = file.set_len(meta.len()).and_then(|()| file.sync_all());
            return Err(error);
        }
        let after = file.metadata()?;
        if !private(&after) || after.len() != meta.len().saturating_add(record.len() as u64) {
            return Ok(None);
        }
        // Confirm the lease and live pathname identity survived the durability
        // barrier before acknowledging a durable stamp.
        let mut post_pin = AppendParent::empty();
        lease.check_inner(Some(&mut post_pin))?;
        let post_named = match self.service.backend.sibling_identity(&path, &post_pin) {
            Some(Ok(id)) => Some(id),
            Some(Err(_)) => return Ok(None),
            None => match self.service.backend.identity(&path, false) {
                Ok(id) => id,
                Err(_) => return Ok(None),
            },
        };
        if !same_disk_identity(disk_identity, post_named) {
            return Ok(None);
        }
        Ok(Some(Metadata::disk(after, disk_identity)))
    }

    /// Extend an unchanged private journal without replacing its directory entry.
    /// The caller owns the single-writer lease, frames crash-tolerant records,
    /// and must replace the complete image on None or error. No write is queued
    /// here: only a completed `sync_all` barrier returns a new append stamp.
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn try_append_private(
        &self,
        path: &Path,
        previous: &Metadata,
        expected: &[u8],
        record: &[u8],
    ) -> io::Result<Option<Metadata>> {
        use std::os::unix::fs::MetadataExt;

        let mut initial_pin = AppendParent::empty();
        let (path, prechecked_authority) = if let Some(lease) = &self.lease {
            lease.check_inner(Some(&mut initial_pin))?;
            let normalized = if initial_pin.is_canonical_sibling(path) {
                path.to_path_buf()
            } else {
                self.norm(path)?
            };
            if !normalized.starts_with(&lease.scope) {
                return Err(error(
                    io::ErrorKind::PermissionDenied,
                    "mutation outside lease scope",
                ));
            }
            (normalized, true)
        } else {
            (self.norm(path)?, false)
        };
        let mut state = self.state()?;
        // Never bypass a pending namespace operation, or change an inode
        // underneath a live object whose image and cursor would become stale.
        let available = |s: &State| -> io::Result<bool> {
            if !s.pending.is_empty() || s.lost_creates.contains(&path) {
                return Ok(false);
            }
            for object in s.objects.iter().filter_map(|object| object.upgrade()) {
                let held = lock(&object)?;
                if held.path.as_ref() == Some(&path)
                    || same_disk_identity(held.meta.disk_identity, previous.disk_identity())
                {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        if !Self::needs_rebase(&state) && available(&state)? {
            // Under the state lock there is no replay or dirty rebase to
            // authorize. Keep accounting and pruning.
            self.rebase(&mut state)?;
            Self::prune(&mut state);
        } else {
            self.recover_before(&mut state)?;
            if !available(&state)? {
                return Ok(None);
            }
        }
        let options = DiskOpenOptions {
            read: true,
            write: true,
            append: true,
            ..Default::default()
        };
        let mut file = if prechecked_authority
            && state.entries.is_empty()
            && state.pending.is_empty()
            && state.redirects.is_empty()
            && let Some(preflight) =
                self.service
                    .backend
                    .open_sibling_append(&path, &options, &initial_pin)
        {
            match preflight? {
                WritePreflight::Existing(Ok(file)) => file,
                WritePreflight::Existing(Err(e)) if !self.bufferable(&e) => return Err(e),
                WritePreflight::Existing(Err(_)) | WritePreflight::Fallback => {
                    let Some(file) =
                        self.preflight_open(&state, &path, options, AppendParent::empty())?
                    else {
                        return Ok(None);
                    };
                    file
                }
            }
        } else {
            let Some(file) = self.preflight_open(&state, &path, options, initial_pin)? else {
                return Ok(None);
            };
            file
        };
        let meta = file.metadata()?;
        // SAFETY: geteuid has no preconditions.
        let owner = unsafe { libc::geteuid() };
        let private = |m: &std::fs::Metadata| {
            m.uid() == owner && m.mode() & 0o7777 == 0o600 && m.nlink() == 1
        };
        if !private(&meta)
            || meta.len() != expected.len() as u64
            || previous.unix_ctime() != Some((meta.ctime(), meta.ctime_nsec()))
            || !same_disk_identity(previous.disk_identity(), file.identity()?)
        {
            return Ok(None);
        }
        // Even equal timestamps and sizes do not establish equal contents.
        let mut buffer = [0; 8192];
        for chunk in expected.chunks(buffer.len()) {
            file.read_exact(&mut buffer[..chunk.len()])?;
            if &buffer[..chunk.len()] != chunk {
                return Ok(None);
            }
        }
        // Recheck lease ownership and sibling identity in one fresh root walk
        // after reading the prefix and before writing the new batch.
        let mut pre_pin = AppendParent::empty();
        self.check_authority(&path, Some(&mut pre_pin))?;
        let named = match self.service.backend.sibling_identity(&path, &pre_pin) {
            Some(result) => Some(result?),
            None => self.service.backend.identity(&path, false)?,
        };
        let verified = file.metadata()?;
        if !same_disk_identity(previous.disk_identity(), named)
            || !private(&verified)
            || previous.unix_ctime() != Some((verified.ctime(), verified.ctime_nsec()))
            || verified.len() != meta.len()
        {
            return Ok(None);
        }
        if let Err(error) = file.write_all(record).and_then(|()| file.sync_all()) {
            // A failed rollback can leave a torn final record. Never retry an
            // append or build an overlay on it; the caller has a full snapshot.
            let _ = file.set_len(meta.len()).and_then(|()| file.sync_all());
            return Err(error);
        }
        let mut post_pin = AppendParent::empty();
        self.check_authority(&path, Some(&mut post_pin))?;
        let post_named = match self.service.backend.sibling_identity(&path, &post_pin) {
            Some(result) => Some(result?),
            None => self.service.backend.identity(&path, false)?,
        };
        let after = file.metadata()?;
        if !private(&after)
            || after.len() != meta.len().saturating_add(record.len() as u64)
            || !same_disk_identity(named, post_named)
        {
            return Ok(None);
        }
        Ok(Some(Metadata::disk(after, named)))
    }

    fn put_action(
        s: &mut State,
        path: &Path,
        image: Image,
        permissions: Permissions,
        create_new: bool,
        object: Option<std::sync::Weak<Mutex<Object>>>,
    ) -> Action {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        s.next = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        static START: OnceLock<u128> = OnceLock::new();
        let start = START.get_or_init(|| {
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        });
        let temp = path.with_file_name(format!(
            ".kit-resilient-{}-{}-{}.tmp",
            std::process::id(),
            start,
            s.next
        ));
        Action::Put {
            path: path.to_path_buf(),
            temp,
            temp_file: None,
            parent_identity: None,
            image,
            permissions,
            create_new,
            discard_if_fenced: false,
            object,
            stage: 0,
        }
    }
    // Healthy IO never consumes the configured fallback budget. Only a
    // complete, unpublished obligation enters the bounded write-back queue.
    // Ok means accepted (possibly queued), never durable. Err means rejected;
    // callers must not publish an image, namespace change, or cursor on rejection.
    fn submit(&self, s: &mut State, mut action: Action) -> io::Result<()> {
        if s.pending.try_reserve(1).is_err() {
            return Err(allocation_oom());
        }
        let lease = self
            .lease
            .as_ref()
            .map(|c| PendingLease::new(c.authority.clone()));
        if !s.pending.is_empty() {
            self.reserve(s, action.bytes().saturating_mul(2), 1)?;
            return self.enqueue(s, action, lease);
        }
        let authority = lease.as_ref().map_or(Ok(()), |l| l.check());
        let result = if self.service.best_effort {
            authority?;
            self.replay(&mut action)
        } else {
            authority.and_then(|_| self.replay(&mut action))
        };
        match result {
            Ok(()) => Ok(()),
            Err(e) => {
                let published = matches!(
                    action,
                    Action::Put { stage: 3, .. }
                        | Action::Rename { stage: 1, .. }
                        | Action::Mkdir { stage: 1, .. }
                        | Action::Unlink { stage: 1, .. }
                );
                if published && let Action::Put { image, .. } = &mut action {
                    *image = Image::memory(Arc::new(Zeroizing::new(Vec::new())));
                }
                if !self.bufferable(&e) && !published {
                    self.abandon(&action);
                    return Err(e);
                }
                if (self.service.best_effort || !published)
                    && let Err(e) = self.reserve(s, action.bytes().saturating_mul(2), 1)
                {
                    self.abandon(&action);
                    return Err(e);
                }
                s.pending.push_back(Pending { action, lease });
                crate::storage_runtime::notify_recovery_worker();
                Ok(())
            }
        }
    }
    fn abandon(&self, action: &Action) {
        // Best-effort cleanup needs a trustworthy descriptor identity. A
        // poisoned descriptor cannot authorize deleting a temporary pathname.
        if let Action::Put {
            temp,
            temp_file: Some(file),
            stage: 1 | 2,
            ..
        } = action
            && let Ok(file) = lock(file)
            && let Ok(held) = file.identity()
            && let Ok(named) = self.service.backend.identity(temp, false)
            && same_disk_identity(held, named)
        {
            let _ = self.service.backend.remove_file(temp);
        }
    }
    #[doc(hidden)]
    pub fn has_pending_rebase(&self) -> bool {
        let Ok(s) = lock(&self.service.state) else {
            return true;
        };
        if s.dropped {
            return false;
        }
        Self::needs_rebase(&s)
    }

    fn needs_rebase(s: &State) -> bool {
        s.objects.iter().filter_map(|w| w.upgrade()).any(|obj| {
            lock(&obj).map_or(true, |object| {
                object.dirty && object.meta.is_file() && object.path.is_some()
            })
        })
    }

    fn rebase(&self, s: &mut State) -> io::Result<()> {
        self.rebase_inner(s, true)
    }

    fn rebase_inner(&self, s: &mut State, notify_if_dirty: bool) -> io::Result<()> {
        let mut still_dirty = false;
        for object in s.objects.iter().filter_map(|w| w.upgrade()) {
            let mut object = lock(&object)?;
            let Some(path) = object.path.as_ref() else {
                continue;
            };
            if !object.dirty || !object.meta.is_file() {
                continue;
            }
            if s.pending.iter().any(|p| {
                p.action.touches(path)
                    && !matches!(p.action, Action::Put { stage: 3, .. } | Action::Sync { .. })
            }) {
                continue;
            }
            let published = s.pending.iter().rev().find_map(|p| match &p.action {
                Action::Put {
                    path: p,
                    temp_file: Some(file),
                    stage: 3,
                    ..
                } if p == path => Some(file.clone()),
                _ => None,
            });
            if let Some(file) = published {
                let snapshot = {
                    let held = lock(&file)?;
                    held.metadata()
                        .and_then(|meta| Ok((meta, held.identity()?)))
                };
                if let Ok((meta, disk_identity)) = snapshot {
                    let len = meta.len();
                    object.image = Image {
                        source: Source::Native(file),
                        base_len: len,
                        len,
                        patches: Arc::new(Vec::new()),
                    };
                    let identity = object.meta.identity;
                    object.meta = Metadata::disk(meta, disk_identity);
                    object.meta.identity = identity;
                    object.dirty = false;
                }
            } else if let Ok(native) = self.service.backend.open(
                path,
                &DiskOpenOptions {
                    read: true,
                    ..Default::default()
                },
            ) && let Ok(meta) = native.metadata()
                && let Ok(disk_identity) = native.identity()
                && let Ok(image) = Image::native(native)
            {
                object.image = image;
                let identity = object.meta.identity;
                object.meta = Metadata::disk(meta, disk_identity);
                object.meta.identity = identity;
                object.dirty = false;
            }
            if object.dirty {
                still_dirty = true;
            }
        }
        // Successful publication (including a pending directory sync) can shed
        // the action image before the caller installs its logical object. If a
        // native metadata/identity read above failed, that object still owns
        // payload memory. Charge the complete retained state after installation,
        // even with an empty queue; healthy rebases retain no payload charge.
        if self.service.best_effort && Self::retained(s)? > self.service.max_bytes {
            s.dropped = true;
            crate::storage_runtime::notify_recovery_worker();
            return Err(io::Error::other(DroppedScope));
        }
        if notify_if_dirty && still_dirty {
            crate::storage_runtime::notify_recovery_worker();
        }
        Ok(())
    }
    fn enqueue(
        &self,
        s: &mut State,
        action: Action,
        lease: Option<PendingLease>,
    ) -> io::Result<()> {
        let before_len = s.pending.len();
        let target_path = match &action {
            Action::Put { path, .. }
            | Action::Mkdir { path, .. }
            | Action::Unlink { path, .. }
            | Action::Chmod { path, .. }
            | Action::Sync { path } => Some(path.clone()),
            Action::Rename { to, .. } => Some(to.clone()),
        };
        s.pending.push_back(Pending { action, lease });
        let r = self.recover_locked(s);
        if let Some((lost_path, e)) = r.discarded_conflict {
            // A synchronous conflict was never accepted into the caller's view,
            // so don't taint future durability checks with a lost-write marker.
            if target_path.as_deref() == Some(lost_path.as_path()) {
                s.lost_creates.retain(|p| p != &lost_path);
            }
            return Err(e);
        }
        match r.blocked {
            Some(e) if (self.service.best_effort && r.lease_blocked) || !self.bufferable(&e) => {
                // An unpublished temporary image can be abandoned safely. An
                // already published rename retains its directory-sync obligation.
                let published = s.pending.len() == 1
                    && s.pending.back().is_some_and(|p| {
                        matches!(
                            p.action,
                            Action::Put { stage: 3, .. }
                                | Action::Rename { stage: 1, .. }
                                | Action::Mkdir { stage: 1, .. }
                                | Action::Unlink { stage: 1, .. }
                        )
                    });
                if !published
                    && s.pending.len() > before_len
                    && let Some(p) = s.pending.pop_back()
                {
                    self.abandon(&p.action);
                }
                if published {
                    if let Some(path) = target_path {
                        s.lost_creates.retain(|p| p != &path);
                    }
                    Ok(())
                } else {
                    Err(e)
                }
            }
            _ => {
                if let Some(path) = target_path {
                    s.lost_creates.retain(|p| p != &path);
                }
                Ok(())
            }
        }
    }
    pub fn recover(&self) -> RecoveryReport {
        let mut s = match lock(&self.service.state) {
            Ok(s) => s,
            Err(e) => {
                return RecoveryReport {
                    completed_operations: 0,
                    remaining_operations: usize::MAX,
                    blocked: Some(e),
                    lease_blocked: false,
                    discarded_conflict: None,
                };
            }
        };
        // An empty queue alone is insufficient: rebase can change live objects
        // and prune can remove overlays/registrations. Classify under the same
        // guard, and bypass all recovery work only for a demonstrably idle pass.
        if !s.dropped
            && s.pending.is_empty()
            && s.entries.is_empty()
            && s.redirects.is_empty()
            && s.objects.is_empty()
            && self.lease.is_none()
            && !s
                .leases
                .iter()
                .any(|(_, lease, _)| lease.strong_count() > 0)
        {
            return RecoveryReport {
                completed_operations: 0,
                remaining_operations: 0,
                blocked: None,
                lease_blocked: false,
                discarded_conflict: None,
            };
        }
        // Fence before any attempted work, including failed replay/rebase and
        // rejected recovery on an abandoned scope. Never restore a generation.
        s.revision = None;
        if s.dropped {
            return RecoveryReport {
                completed_operations: 0,
                remaining_operations: usize::MAX,
                blocked: Some(io::Error::other(DroppedScope)),
                lease_blocked: false,
                discarded_conflict: None,
            };
        }
        let mut report = self.recover_locked(&mut s);
        if let Err(e) = self.rebase_inner(&mut s, false) {
            report.blocked = Some(e);
        }
        Self::prune(&mut s);
        let notify = report.completed_operations > 0 && s.pending.is_empty();
        drop(s);
        if notify {
            crate::storage_runtime::notify_recovery_worker();
        }
        report
    }
    fn record_lost_create(s: &mut State, path: &Path) {
        if !s.lost_creates.iter().any(|p| p == path) {
            if s.lost_creates.len() >= 1024 {
                s.lost_creates.pop_front();
            }
            s.lost_creates.push_back(path.to_path_buf());
        }
    }
    fn detach_lost_object(s: &mut State, lost_object: Option<&std::sync::Weak<Mutex<Object>>>) {
        let Some(lost_object) = lost_object.and_then(std::sync::Weak::upgrade) else {
            return;
        };
        if let Ok(mut object) = lock(&lost_object) {
            object.path = None;
        }
        s.entries.retain(|entry| {
            !entry
                .object
                .as_ref()
                .is_some_and(|o| Arc::ptr_eq(o, &lost_object))
        });
    }
    fn discard_create_conflict(
        &self,
        s: &mut State,
        lost_path: &Path,
        lost_object: Option<std::sync::Weak<Mutex<Object>>>,
    ) {
        let mut tracked = vec![lost_path.to_path_buf()];
        Self::detach_lost_object(s, lost_object.as_ref());
        Self::record_lost_create(s, lost_path);

        let mut remaining = VecDeque::with_capacity(s.pending.len());
        while let Some(pending) = s.pending.pop_front() {
            match &pending.action {
                Action::Rename { from, to, .. } => {
                    if tracked.iter().any(|p| p == from || p == to) {
                        let moved_from_lost = tracked.iter().any(|p| p == from);
                        let destination = to.clone();
                        self.abandon(&pending.action);
                        if moved_from_lost && !tracked.iter().any(|p| p == &destination) {
                            Self::record_lost_create(s, &destination);
                            tracked.push(destination);
                        }
                    } else {
                        // Keep ancestor directory renames so later writes under `to`
                        // stay valid, and move the tracked lost file path from
                        // `from/...` to `to/...` so a later independent reuse of
                        // the old `from/...` path is not discarded.
                        for p in &mut tracked {
                            if let Ok(rel) = p.strip_prefix(from) {
                                let moved = to.join(rel);
                                Self::record_lost_create(s, &moved);
                                *p = moved;
                            }
                        }
                        remaining.push_back(pending);
                    }
                }
                Action::Put { path, object, .. } => {
                    if tracked.iter().any(|p| path == p || path.starts_with(p)) {
                        Self::detach_lost_object(s, object.as_ref());
                        self.abandon(&pending.action);
                    } else {
                        // An independent later mutation reusing a vacated source path
                        // supersedes any earlier lost-create marker at that path.
                        s.lost_creates.retain(|lost| lost != path);
                        remaining.push_back(pending);
                    }
                }
                Action::Mkdir { path, .. }
                | Action::Unlink { path, .. }
                | Action::Chmod { path, .. }
                | Action::Sync { path } => {
                    if tracked.iter().any(|p| path == p || path.starts_with(p)) {
                        self.abandon(&pending.action);
                    } else {
                        s.lost_creates.retain(|lost| lost != path);
                        remaining.push_back(pending);
                    }
                }
            }
        }
        s.pending = remaining;
    }
    fn sync_fenced_cache_parent(
        &self,
        path: &Path,
        expected: Option<FileIdentity>,
    ) -> io::Result<()> {
        // A barrier on a different directory cannot make the old rename
        // durable. Retain the obligation on I/O errors or unknown identity.
        let directory = path
            .parent()
            .ok_or_else(|| error(io::ErrorKind::InvalidInput, "missing cache parent"))?;
        let backend = &self.service.backend;
        match (expected, backend.identity(directory, false)?) {
            (Some(original), Some(current)) if original != current => Ok(()),
            _ => backend.sync_directory(directory),
        }
    }

    fn recover_locked(&self, s: &mut State) -> RecoveryReport {
        let mut completed = 0;
        let mut blocked = None;
        let mut lease_blocked = false;
        let mut discarded_conflict = None;
        for _ in 0..64 {
            let Some(p) = s.pending.front_mut() else {
                break;
            };
            let authority = p.lease.as_ref().map_or(Ok(()), |l| l.check());
            // Only disposable private snapshots opt in. Once their owner is
            // fenced, never publish a stale image and never make unrelated
            // writers wait for an authority that cannot recover. Ordinary
            // transcript and namespace operations still fail closed below.
            if authority.is_err()
                && let Action::Put {
                    discard_if_fenced: true,
                    path,
                    parent_identity,
                    stage,
                    object,
                    ..
                } = &p.action
            {
                let stale = object.clone();
                if *stage == 3 {
                    // Rename already committed. The only remaining operation
                    // is a directory barrier; never replay the file write.
                    // If the directory itself disappeared, the publication
                    // no longer exists in this namespace.
                    if let Err(error) = self.sync_fenced_cache_parent(path, *parent_identity)
                        && !matches!(
                            error.kind(),
                            io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                        )
                    {
                        blocked = Some(error);
                        break;
                    }
                }
                if let Some(pending) = s.pending.pop_front() {
                    self.abandon(&pending.action);
                }
                Self::detach_lost_object(s, stale.as_ref());
                completed += 1;
                continue;
            }
            lease_blocked = authority.is_err();
            let result = authority.and_then(|_| self.replay(&mut p.action));
            match result {
                Ok(()) => {
                    if let Some(Pending {
                        action: Action::Rename { from, to, .. },
                        ..
                    }) = s.pending.pop_front()
                    {
                        s.redirects.retain(|(path, _)| *path != to);
                        for (_, source) in &mut s.redirects {
                            if let Ok(relative) = source.strip_prefix(&from) {
                                *source = if relative.as_os_str().is_empty() {
                                    to.clone()
                                } else {
                                    to.join(relative)
                                };
                            }
                        }
                    }
                    completed += 1;
                }
                Err(e) => {
                    if !lease_blocked
                        && e.kind() == io::ErrorKind::AlreadyExists
                        && let Some(Pending {
                            action:
                                Action::Put {
                                    path,
                                    create_new: true,
                                    object,
                                    stage: 2,
                                    ..
                                },
                            ..
                        }) = s.pending.front()
                    {
                        let lost_path = path.clone();
                        let lost_object = object.clone();
                        if let Some(lost) = s.pending.pop_front() {
                            self.abandon(&lost.action);
                        }
                        self.discard_create_conflict(s, &lost_path, lost_object);
                        discarded_conflict.get_or_insert((lost_path, e));
                        continue;
                    }
                    blocked = Some(e);
                    break;
                }
            }
        }
        RecoveryReport {
            completed_operations: completed,
            remaining_operations: s.pending.len(),
            blocked,
            lease_blocked,
            discarded_conflict,
        }
    }
    fn replay(&self, a: &mut Action) -> io::Result<()> {
        let b = &*self.service.backend;
        if let Action::Put { path, stage, .. } = a {
            let directory = path
                .parent()
                .ok_or_else(|| {
                    error(
                        io::ErrorKind::InvalidInput,
                        "replacement path has no parent",
                    )
                })?
                .to_path_buf();
            if *stage < 2 {
                Self::stage_put_temp(b, &directory, a, true)?;
            }
            if let Action::Put { stage: 2, .. } = a {
                let _ = Self::publish_put_temp(b, &directory, a, false)?;
            }
            return b.sync_directory(&directory);
        }
        match a {
            Action::Put { .. } => Ok(()),
            Action::Mkdir {
                path,
                private,
                stage,
            } => {
                let directory = path.parent().ok_or_else(|| {
                    error(io::ErrorKind::InvalidInput, "directory path has no parent")
                })?;
                if *stage == 0 {
                    b.create_dir(path, *private)?;
                    *stage = 1;
                }
                b.sync_directory(directory)
            }
            Action::Unlink { path, dir, stage } => {
                let directory = path.parent().ok_or_else(|| {
                    error(io::ErrorKind::InvalidInput, "removed path has no parent")
                })?;
                if *stage == 0 {
                    match if *dir {
                        b.remove_dir(path)
                    } else {
                        b.remove_file(path)
                    } {
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        r => r?,
                    }
                    *stage = 1;
                }
                b.sync_directory(directory)
            }
            Action::Rename { from, to, stage } => {
                let from_parent = from.parent().ok_or_else(|| {
                    error(io::ErrorKind::InvalidInput, "rename source has no parent")
                })?;
                let to_parent = to.parent().ok_or_else(|| {
                    error(
                        io::ErrorKind::InvalidInput,
                        "rename destination has no parent",
                    )
                })?;
                if *stage == 0 {
                    b.rename(from, to)?;
                    *stage = 1;
                }
                b.sync_directory(to_parent)?;
                if from_parent != to_parent {
                    b.sync_directory(from_parent)?;
                }
                Ok(())
            }
            Action::Chmod { path, permissions } => b.set_permissions(path, permissions.clone()),
            Action::Sync { path } => b.sync_directory(path),
        }
    }
    pub fn require_disk<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        let path = self.norm(path.as_ref())?;
        let mut s = self.state()?;
        let report = self.recover_locked(&mut s);
        self.rebase(&mut s)?;
        Self::prune(&mut s);
        if s.pending.iter().any(|p| p.action.touches(&path)) {
            return Err(report.blocked.unwrap_or_else(|| {
                error(
                    io::ErrorKind::WouldBlock,
                    "bounded recovery has pending work",
                )
            }));
        }
        if s.lost_creates.iter().any(|lost| lost == &path) {
            return Err(error(
                io::ErrorKind::AlreadyExists,
                "buffered exclusive create lost destination conflict",
            ));
        }
        Ok(())
    }
    /// Drains any pending buffered operations touching `path` under the current
    /// lease and flushes the file with a full durability barrier (`sync_all`,
    /// i.e. `F_FULLFSYNC` on macOS). Used by explicit checkpoints after fast
    /// `append_durable` writes that only executed `sync_data`.
    pub fn sync_file_barrier<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        let path = self.norm(path.as_ref())?;
        let mut s = self.state()?;
        let report = self.recover_locked(&mut s);
        self.rebase(&mut s)?;
        Self::prune(&mut s);
        if s.pending.iter().any(|p| p.action.touches(&path)) {
            return Err(report.blocked.unwrap_or_else(|| {
                error(
                    io::ErrorKind::WouldBlock,
                    "bounded recovery has pending work",
                )
            }));
        }
        if s.lost_creates.iter().any(|lost| lost == &path) {
            return Err(error(
                io::ErrorKind::AlreadyExists,
                "buffered exclusive create lost destination conflict",
            ));
        }
        self.authority(&path)?;
        self.secure_path(&s, &path, false)?;
        let file = self.service.backend.open(
            &path,
            &DiskOpenOptions {
                write: true,
                append: true,
                ..Default::default()
            },
        )?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(error(io::ErrorKind::InvalidInput, "not a regular file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.nlink() > 1 {
                return Err(error(
                    io::ErrorKind::Unsupported,
                    "hard-linked mutation unsupported",
                ));
            }
        }
        file.sync_all()
    }
    fn secure_path_disk(&self, path: &Path, final_link: bool) -> io::Result<()> {
        let mut cur = PathBuf::new();
        for c in path.components() {
            cur.push(c.as_os_str());
            if final_link && cur == path {
                break;
            }
            match self.service.backend.metadata(&cur, false) {
                Ok(m) if m.file_type().is_symlink() => {
                    return Err(error(
                        io::ErrorKind::PermissionDenied,
                        "symlink in managed path",
                    ));
                }
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }
    pub fn metadata<P: AsRef<Path>>(&self, path: P) -> io::Result<Metadata> {
        let path = self.norm(path.as_ref())?;
        let s = self.state()?;
        if s.entries.is_empty() && s.pending.is_empty() && s.redirects.is_empty() {
            drop(s);
            return self.disk_metadata(&path);
        }
        self.secure_path(&s, &path, false)?;
        self.lookup(&s, &path)
    }
    fn disk_metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.secure_path_disk(path, false)?;
        Ok(Metadata::disk(
            self.service.backend.metadata(path, false)?,
            self.service.backend.identity(path, false)?,
        ))
    }
    /// Try one clean-disk observation of a file's modification time and
    /// its preferred or alternate sidecar. No directory handle escapes.
    #[doc(hidden)]
    pub fn read_sidecar_snapshot(
        &self,
        source: &Path,
        preferred: &Path,
        alternate: Option<&Path>,
    ) -> Option<(Sidecar, SystemTime)> {
        let directory = source.parent()?;
        // With .., norm canonicalizes the entire source, including a
        // symlink leaf. Its siblings may belong to a different directory.
        if source.components().any(|part| part == Component::ParentDir)
            || preferred.parent()? != directory
            || alternate.is_some_and(|p| p.parent() != Some(directory))
        {
            return None;
        }
        let alternate = match alternate {
            Some(path) => Some(path.file_name()?),
            None => None,
        };
        let source = self.norm(source).ok()?;
        let s = self.state().ok()?;
        if !s.entries.is_empty() || !s.pending.is_empty() || !s.redirects.is_empty() {
            return None;
        }
        drop(s);
        self.service
            .backend
            .read_sidecar_snapshot(&source, preferred.file_name()?, alternate)
    }
    /// Read the preferred/alternate sidecar on clean disk and linearize AFTER
    /// reading by validating this handle's lease, verifying the parent
    /// directory was not swapped, and reading the source mtime from that
    /// verified directory descriptor. Returns `Err` on lease loss, `Ok(None)`
    /// when the caller must fall back to ordinary reads.
    #[doc(hidden)]
    pub fn read_leased_sidecar_snapshot(
        &self,
        source: &Path,
        preferred: &Path,
        alternate: Option<&Path>,
    ) -> io::Result<Option<(Sidecar, SystemTime)>> {
        let Some(lease) = &self.lease else {
            return Ok(None);
        };
        let Some(directory) = source.parent() else {
            return Ok(None);
        };
        if source.components().any(|part| part == Component::ParentDir)
            || preferred.parent() != Some(directory)
            || alternate.is_some_and(|p| p.parent() != Some(directory))
        {
            return Ok(None);
        }
        let Some(preferred_name) = preferred.file_name() else {
            return Ok(None);
        };
        let alternate_name = match alternate {
            Some(path) => match path.file_name() {
                Some(name) => Some(name),
                None => return Ok(None),
            },
            None => None,
        };
        {
            let s = self.state()?;
            if !s.entries.is_empty() || !s.pending.is_empty() || !s.redirects.is_empty() {
                return Ok(None);
            }
        }
        let source = self.norm(source)?;
        if !source.starts_with(&lease.scope) {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "read outside lease scope",
            ));
        }
        let mut verify_lease = |pin: &mut AppendParent| lease.check_inner(Some(pin));
        match self.service.backend.read_sidecar_snapshot_with_lease(
            &source,
            preferred_name,
            alternate_name,
            &mut verify_lease,
        ) {
            Some(result) => result,
            None => Ok(None),
        }
    }
    /// Fetch metadata for multiple direct children of `dir`, amortizing
    /// directory canonicalization and ancestor symlink checks on the clean-disk
    /// fast path. Falls back to per-path `metadata` when overlay/pending state exists.
    pub fn batch_metadata<P: AsRef<Path>>(
        &self,
        dir: P,
        names: &[String],
    ) -> io::Result<Vec<io::Result<Metadata>>> {
        let dir_norm = self.norm(dir.as_ref())?;
        let fast = {
            let s = self.state()?;
            s.entries.is_empty() && s.pending.is_empty() && s.redirects.is_empty()
        };
        if fast && let Some(batch) = self.service.backend.batch_stat_in_dir(&dir_norm, names) {
            #[cfg(unix)]
            return batch.map(|results| {
                results
                    .into_iter()
                    .map(|res| res.map(Metadata::from_disk_stat))
                    .collect()
            });
            #[cfg(not(unix))]
            let _ = batch;
        }
        Ok(names
            .iter()
            .map(|name| self.metadata(dir_norm.join(name)))
            .collect())
    }
    /// Optional configuration files are often absent. Avoid resolving each
    /// component from the root again when one secure walk proves the miss.
    #[cfg(unix)]
    pub(crate) fn missing_plain_config(&self, path: &Path) -> io::Result<bool> {
        if !path.is_absolute() || path.components().any(|c| c == Component::ParentDir) {
            return Ok(false);
        }
        {
            let s = self.state()?;
            if !s.entries.is_empty() || !s.pending.is_empty() || !s.redirects.is_empty() {
                return Ok(false);
            }
        }
        // A replacement can leave the descriptor pointing into an old tree.
        // Require the current pathname to agree before reporting absence.
        Ok(self.service.backend.missing_without_links(path)
            && self.secure_path_disk(path, true).is_ok()
            && self
                .service
                .backend
                .metadata(path, false)
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound))
    }

    pub fn symlink_metadata<P: AsRef<Path>>(&self, path: P) -> io::Result<Metadata> {
        let path = self.norm(path.as_ref())?;
        let s = self.state()?;
        if s.entries.is_empty() && s.pending.is_empty() && s.redirects.is_empty() {
            drop(s);
            self.secure_path_disk(&path, true)?;
            return Ok(Metadata::disk(
                self.service.backend.metadata(&path, false)?,
                self.service.backend.identity(&path, false)?,
            ));
        }
        self.secure_path(&s, &path, true)?;
        self.lookup(&s, &path)
    }
    pub fn try_exists<P: AsRef<Path>>(&self, path: P) -> io::Result<bool> {
        match self.metadata(path) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }
    fn read_native_to_end(f: &mut dyn BackendFile) -> io::Result<Vec<u8>> {
        let hint = usize::try_from(f.metadata()?.len()).map_err(|_| allocation_oom())?;
        let mut data = Zeroizing::new(Vec::new());
        data.try_reserve(hint).map_err(|_| allocation_oom())?;
        f.seek(SeekFrom::Start(0))?;
        let mut chunk = Zeroizing::new([0u8; 8192]);
        loop {
            match f.read(&mut *chunk) {
                Ok(0) => break,
                Ok(n) => {
                    data.try_reserve(n).map_err(|_| allocation_oom())?;
                    data.extend_from_slice(&chunk[..n]);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(std::mem::take(&mut *data))
    }
    pub fn read<P: AsRef<Path>>(&self, path: P) -> io::Result<Vec<u8>> {
        let norm = self.norm(path.as_ref())?;
        let fast = {
            let s = self.state()?;
            s.entries.is_empty() && s.pending.is_empty() && s.redirects.is_empty()
        };
        if fast {
            self.secure_path_disk(&norm, false)?;
            let mut f = self.service.backend.open(
                &norm,
                &DiskOpenOptions {
                    read: true,
                    ..Default::default()
                },
            )?;
            return Self::read_native_to_end(&mut *f);
        }
        let file = self.open(path)?;
        let _state = self.state()?;
        let (image, dirty) = {
            let object = lock(&file.object)?;
            (object.image.clone(), object.dirty)
        };
        if !dirty && let Source::Native(native) = &image.source {
            let mut native = lock(native)?;
            return Self::read_native_to_end(&mut **native);
        }
        let len = usize::try_from(image.len).map_err(|_| allocation_oom())?;
        let mut data = Zeroizing::new(Vec::new());
        data.try_reserve_exact(len).map_err(|_| allocation_oom())?;
        data.resize(len, 0);
        image.read_at(0, &mut data)?;
        Ok(std::mem::take(&mut *data))
    }

    /// Opens a clean native file for lock-free streaming reads when no overlay
    /// entries, pending operations, or redirects are active. Returns `Ok(None)`
    /// when callers should fall back to [`Self::read`] so dirty overlays apply
    /// buffered patches in one pass.
    #[doc(hidden)]
    pub fn open_clean_native_reader<P: AsRef<Path>>(
        &self,
        path: P,
    ) -> io::Result<Option<CleanNativeReader>> {
        let norm = self.norm(path.as_ref())?;
        let fast = {
            let s = self.state()?;
            s.entries.is_empty() && s.pending.is_empty() && s.redirects.is_empty()
        };
        if !fast {
            return Ok(None);
        }
        self.secure_path_disk(&norm, false)?;
        self.service
            .backend
            .open(
                &norm,
                &DiskOpenOptions {
                    read: true,
                    ..Default::default()
                },
            )
            .map(|file| Some(CleanNativeReader(file)))
    }

    pub fn read_to_string<P: AsRef<Path>>(&self, path: P) -> io::Result<String> {
        String::from_utf8(self.read(path)?)
            .map_err(|e| error(io::ErrorKind::InvalidData, &e.to_string()))
    }
    pub fn write<P: AsRef<Path>, C: AsRef<[u8]>>(&self, path: P, contents: C) -> io::Result<()> {
        self.replace_impl(path.as_ref(), contents.as_ref(), false, Replacement::Write)
            .map(drop)
    }
    pub fn replace<P: AsRef<Path>>(&self, path: P, contents: &[u8]) -> io::Result<()> {
        self.replace_impl(path.as_ref(), contents, false, Replacement::Replace)
            .map(drop)
    }
    pub fn replace_private<P: AsRef<Path>>(&self, path: P, contents: &[u8]) -> io::Result<()> {
        self.replace_impl(path.as_ref(), contents, true, Replacement::Replace)
            .map(drop)
    }
    /// Atomically replace a best-effort private sidecar (such as a generated
    /// session title) using `sync_data` instead of full NVMe `sync_all` +
    /// directory sync barriers. Preserves atomic rename, 0600 permissions,
    /// lease fencing, and ACL write preflight; falls back to the resilient
    /// path when overlays or bufferable faults are active.
    #[doc(hidden)]
    pub fn replace_private_data<P: AsRef<Path>>(&self, path: P, contents: &[u8]) -> io::Result<()> {
        let path = self.norm(path.as_ref())?;
        if self
            .try_replace_private_unlocked(&path, contents, Replacement::Replace, false)?
            .is_some()
        {
            return Ok(());
        }
        self.replace_impl(&path, contents, true, Replacement::Replace)
            .map(drop)
    }
    pub fn create_new<P: AsRef<Path>>(&self, path: P, contents: &[u8]) -> io::Result<()> {
        self.replace_impl(path.as_ref(), contents, false, Replacement::CreateNew)
            .map(drop)
    }
    pub fn create_new_private<P: AsRef<Path>>(&self, path: P, contents: &[u8]) -> io::Result<()> {
        self.replace_impl(path.as_ref(), contents, true, Replacement::CreateNew)
            .map(drop)
    }
    /// Replace a disposable private sidecar. A buffered image is valid only
    /// for this lease: on ownership loss, recovery retires it independently.
    /// Never use this for authoritative data such as the transcript.
    /// Returns the durable stamp, or None while recovery still owes a write
    /// or directory barrier.
    #[doc(hidden)]
    pub fn replace_private_cache(
        &self,
        path: &Path,
        contents: &[u8],
    ) -> io::Result<Option<Metadata>> {
        if !self.service.best_effort || self.lease.is_none() {
            return Err(error(
                io::ErrorKind::InvalidInput,
                "cache requires a guarded best-effort filesystem",
            ));
        }
        self.replace_impl(path, contents, true, Replacement::LeasedCache)
    }

    fn validate_existing_write_target(b: &dyn Backend, path: &Path) -> io::Result<()> {
        match b.metadata(path, false) {
            Ok(m) => {
                #[cfg(unix)]
                let linked = {
                    use std::os::unix::fs::MetadataExt;
                    m.nlink() > 1
                };
                #[cfg(not(unix))]
                let linked = false;
                validate_write_target(m.is_file(), linked, m.permissions().readonly())?;
                // Match `preflight_open`: open the existing target for write so
                // kernel ACLs (such as macOS `deny write,append`) reject
                // replacement rather than letting atomic rename bypass them.
                let _ = b.open(
                    path,
                    &DiskOpenOptions {
                        write: true,
                        ..Default::default()
                    },
                )?;
                Ok(())
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn verify_staged_put_temp(
        b: &dyn Backend,
        directory: &Path,
        temp: &Path,
        parent_identity: Option<FileIdentity>,
        file: &dyn BackendFile,
    ) -> io::Result<()> {
        #[cfg(unix)]
        let named = b.metadata(temp, false)?;
        if !same_disk_identity(file.identity()?, b.identity(temp, false)?)
            || !same_disk_identity(parent_identity, b.identity(directory, false)?)
        {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "temporary file or parent identity changed",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if named.nlink() != 1 {
                return Err(error(
                    io::ErrorKind::PermissionDenied,
                    "temporary file is hard-linked",
                ));
            }
        }
        Ok(())
    }

    fn stage_put_temp(
        b: &dyn Backend,
        directory: &Path,
        action: &mut Action,
        full_sync: bool,
    ) -> io::Result<()> {
        let Action::Put {
            temp,
            temp_file,
            parent_identity,
            image,
            permissions,
            stage,
            ..
        } = action
        else {
            return Err(error(io::ErrorKind::InvalidData, "missing put action"));
        };
        if *stage == 0 {
            let parent = b.metadata(directory, false)?;
            if !parent.is_dir() {
                return Err(error(
                    io::ErrorKind::NotADirectory,
                    "replacement parent changed",
                ));
            }
            *parent_identity = b.identity(directory, false)?;
            if parent_identity.is_none() {
                return Err(error(
                    io::ErrorKind::PermissionDenied,
                    "replacement parent identity unavailable",
                ));
            }
            let file = b.open(
                temp,
                &DiskOpenOptions {
                    read: true,
                    write: true,
                    create_new: true,
                    private: true,
                    ..Default::default()
                },
            )?;
            *temp_file = Some(Arc::new(Mutex::new(file)));
            *stage = 1;
        }
        if *stage == 1 {
            let file = temp_file
                .as_ref()
                .ok_or_else(|| error(io::ErrorKind::InvalidData, "missing temporary descriptor"))?;
            let mut file = lock(file)?;
            Self::verify_staged_put_temp(b, directory, temp, *parent_identity, &**file)?;
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            file.set_permissions(permissions.clone())?;
            image.write_to(&mut **file)?;
            if full_sync {
                file.sync_all()?;
            } else {
                file.sync_data()?;
            }
            *stage = 2;
        }
        Ok(())
    }

    fn publish_put_temp(
        b: &dyn Backend,
        directory: &Path,
        action: &mut Action,
        capture_meta: bool,
    ) -> io::Result<Option<Metadata>> {
        let Action::Put {
            path,
            temp,
            temp_file,
            parent_identity,
            create_new,
            stage,
            ..
        } = action
        else {
            return Err(error(io::ErrorKind::InvalidData, "missing put action"));
        };
        let file_arc = temp_file
            .as_ref()
            .ok_or_else(|| error(io::ErrorKind::InvalidData, "missing temporary descriptor"))?;
        let file = lock(file_arc)?;
        Self::verify_staged_put_temp(b, directory, temp, *parent_identity, &**file)?;
        if !*create_new {
            Self::validate_existing_write_target(b, path)?;
        }
        if *create_new {
            b.rename_no_replace(temp, path)?;
        } else {
            b.rename(temp, path)?;
        }
        // Publication succeeded on disk: advance stage immediately so a later
        // metadata read failure can never requeue the already-consumed temp path.
        *stage = 3;
        // When a LeasedCache caller needs a durable stamp, capture post-rename
        // metadata directly from the descriptor we just published so a
        // concurrent replacement can never be stamped instead.
        let published = if capture_meta {
            file.metadata_and_identity()
                .ok()
                .map(|(published_meta, published_identity)| {
                    Metadata::disk(published_meta, published_identity)
                })
        } else {
            None
        };
        drop(file);
        *temp_file = None;
        Ok(published)
    }

    fn detach_handles_for_path(s: &State, path: &Path) -> io::Result<()> {
        for object in s.objects.iter().filter_map(|w| w.upgrade()) {
            let mut object = lock(&object)?;
            if object.path.as_deref() == Some(path) {
                object.path = None;
            }
        }
        Ok(())
    }

    fn try_replace_private_unlocked(
        &self,
        path: &Path,
        contents: &[u8],
        replacement: Replacement,
        full_sync: bool,
    ) -> io::Result<Option<Option<Metadata>>> {
        let directory = path.parent().ok_or_else(|| {
            error(
                io::ErrorKind::InvalidInput,
                "replacement path has no parent",
            )
        })?;
        struct AbandonOnDrop<'a> {
            fs: &'a Fs,
            action: Option<Action>,
        }
        impl Drop for AbandonOnDrop<'_> {
            fn drop(&mut self) {
                if let Some(action) = self.action.take() {
                    self.fs.abandon(&action);
                }
            }
        }
        let (data, perms, action) = {
            let mut s = self.state()?;
            if !s.pending.is_empty() || !s.entries.is_empty() || !s.redirects.is_empty() {
                return Ok(None);
            }
            for object in s.objects.iter().filter_map(|w| w.upgrade()) {
                if lock(&object)?.path.as_deref() == Some(path) {
                    return Ok(None);
                }
            }
            let perms = self.new_permissions(&s, path, true, false)?;
            let data = Arc::new(bytes(contents)?);
            let action = Self::put_action(
                &mut s,
                path,
                Image::memory(data.clone()),
                perms.clone(),
                false,
                None,
            );
            (data, perms, action)
        };
        // Reserve in-flight lease authority before releasing the state lock so
        // a foreign registry cannot reacquire the lease while staging runs.
        let mut pending_lease = self
            .lease
            .as_ref()
            .map(|c| PendingLease::new(c.authority.clone()));
        let mut guard = AbandonOnDrop {
            fs: self,
            action: Some(action),
        };
        self.authority(path)?;
        self.secure_path_disk(path, false)?;
        let b = &*self.service.backend;
        match b.metadata(directory, false) {
            Ok(parent) => {
                if !parent.is_dir() {
                    return Err(error(
                        io::ErrorKind::NotADirectory,
                        "replacement parent changed",
                    ));
                }
                if parent.permissions().readonly() {
                    return Err(error(
                        io::ErrorKind::PermissionDenied,
                        "parent directory is read-only",
                    ));
                }
            }
            Err(e) if self.bufferable(&e) => return Ok(None),
            Err(e) => return Err(e),
        }
        match Self::validate_existing_write_target(b, path) {
            Ok(()) => {}
            Err(e) if self.bufferable(&e) => return Ok(None),
            Err(e) => return Err(e),
        }
        let stage_res = match guard.action.as_mut() {
            Some(action) => Self::stage_put_temp(b, directory, action, full_sync),
            None => Err(error(io::ErrorKind::InvalidData, "missing put action")),
        };
        if let Err(e) = stage_res {
            if !self.bufferable(&e) {
                return Err(e);
            }
            // Acquire State BEFORE disarming `AbandonOnDrop` so a poisoned or
            // abandoned scope never orphans the staged temporary file.
            let mut s = self.state()?;
            let Some(action) = guard.action.take() else {
                return Err(e);
            };
            self.buffer_unlocked_put(
                &mut s,
                path,
                action,
                data,
                perms,
                replacement,
                pending_lease.take(),
            )?;
            return Ok(Some(None));
        }
        // Serialize publication and any required directory sync under `State`
        // so concurrent operations observe publication and directory-barrier
        // obligations in strict order.
        let mut s = self.state()?;
        let clean = s.pending.is_empty()
            && s.entries.is_empty()
            && s.redirects.is_empty()
            && !s.objects.iter().filter_map(|w| w.upgrade()).any(|obj| {
                lock(&obj)
                    .map(|o| o.path.as_deref() == Some(path))
                    .unwrap_or(true)
            });
        if !clean {
            return Ok(None);
        }
        self.authority(path)?;
        let publish_res = match guard.action.as_mut() {
            Some(action) => Self::publish_put_temp(
                b,
                directory,
                action,
                replacement == Replacement::LeasedCache,
            ),
            None => Err(error(io::ErrorKind::InvalidData, "missing put action")),
        };
        let published_meta = match publish_res {
            Ok(meta) => meta,
            Err(e) => {
                if !self.bufferable(&e) {
                    return Err(e);
                }
                let Some(action) = guard.action.take() else {
                    return Err(e);
                };
                self.buffer_unlocked_put(
                    &mut s,
                    path,
                    action,
                    data,
                    perms,
                    replacement,
                    pending_lease.take(),
                )?;
                return Ok(Some(None));
            }
        };
        // Rename succeeded on disk; keep only the post-rename directory-sync
        // stage if `sync_directory` fails, without installing an overlay entry.
        let Some(mut action) = guard.action.take() else {
            return Err(error(io::ErrorKind::InvalidData, "missing put action"));
        };
        if full_sync && let Err(e) = b.sync_directory(directory) {
            if !self.bufferable(&e) {
                return Err(e);
            }
            if let Action::Put {
                image,
                object,
                discard_if_fenced,
                ..
            } = &mut action
            {
                *image = Image::memory(Arc::new(Zeroizing::new(Vec::new())));
                *object = None;
                *discard_if_fenced = replacement == Replacement::LeasedCache;
            }
            s.pending.try_reserve(1).map_err(|_| allocation_oom())?;
            self.reserve(&mut s, 0, 1)?;
            s.pending.push_back(Pending {
                action,
                lease: pending_lease.take(),
            });
            crate::storage_runtime::notify_recovery_worker();
            return Ok(Some(None));
        }
        drop(pending_lease);
        if replacement == Replacement::LeasedCache {
            let Some(published) = published_meta else {
                return Ok(Some(None));
            };
            // Verify that both the live lease and the published pathname inode
            // survived the directory barrier before returning a durable stamp.
            let mut post_pin = AppendParent::empty();
            if let Some(lease) = &self.lease {
                lease.check_inner(Some(&mut post_pin))?;
            }
            let live_identity = match b.sibling_identity(path, &post_pin) {
                Some(Ok(id)) => Some(id),
                Some(Err(_)) => return Ok(Some(None)),
                None => match b.identity(path, false) {
                    Ok(id) => id,
                    Err(_) => return Ok(Some(None)),
                },
            };
            if !same_disk_identity(published.disk_identity(), live_identity) {
                return Ok(Some(None));
            }
            return Ok(Some(Some(published)));
        }
        Ok(Some(None))
    }

    #[allow(clippy::too_many_arguments)]
    fn buffer_unlocked_put(
        &self,
        s: &mut State,
        path: &Path,
        mut action: Action,
        data: Arc<Zeroizing<Vec<u8>>>,
        perms: Permissions,
        replacement: Replacement,
        lease: Option<PendingLease>,
    ) -> io::Result<()> {
        if s.pending.try_reserve(1).is_err()
            || s.entries.try_reserve(1).is_err()
            || s.objects.try_reserve(1).is_err()
        {
            self.abandon(&action);
            return Err(allocation_oom());
        }
        if let Err(e) = self.reserve(s, action.bytes().saturating_mul(2), 1) {
            self.abandon(&action);
            return Err(e);
        }
        // Detach any writable handle opened to the previous inode while staging
        // ran unlocked so it cannot publish stale writes over this replacement.
        if let Err(e) = Self::detach_handles_for_path(s, path) {
            self.abandon(&action);
            return Err(e);
        }
        let meta = Metadata {
            identity: next_identity(),
            disk_identity: None,
            disk: None,
            unix_ctime: None,
            kind: FileType {
                file: true,
                dir: false,
                symlink: false,
            },
            len: data.len() as u64,
            permissions: perms,
            modified: SystemTime::now(),
        };
        let object = Arc::new(Mutex::new(Object::memory(data, meta)));
        if let Action::Put {
            object: slot,
            discard_if_fenced,
            ..
        } = &mut action
        {
            *slot = Some(Arc::downgrade(&object));
            *discard_if_fenced = replacement == Replacement::LeasedCache;
        }
        s.pending.push_back(Pending { action, lease });
        crate::storage_runtime::notify_recovery_worker();
        Self::entry(s, path.to_path_buf(), Some(object))?;
        self.rebase(s)?;
        Self::prune(s);
        Ok(())
    }

    fn replace_impl(
        &self,
        path: &Path,
        contents: &[u8],
        private: bool,
        replacement: Replacement,
    ) -> io::Result<Option<Metadata>> {
        let new_object = replacement != Replacement::Write;
        let create_new = replacement == Replacement::CreateNew;
        let path = self.norm(path)?;
        if self.service.best_effort
            && private
            && !create_new
            && matches!(replacement, Replacement::Replace | Replacement::LeasedCache)
            && let Some(result) =
                self.try_replace_private_unlocked(&path, contents, replacement, true)?
        {
            return Ok(result);
        }
        let mut s = self.state()?;
        self.recover_before(&mut s)?;
        if create_new {
            match self.lookup(&s, &path) {
                Ok(_) => return Err(error(io::ErrorKind::AlreadyExists, "path exists")),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        // An unchanged retry during a persistent outage must not consume
        // another operation in the process-wide recovery budget. Compare the
        // accepted image only while it is the last action for this name.
        if replacement == Replacement::LeasedCache
            && let Some(Pending {
                action:
                    Action::Put {
                        discard_if_fenced: true,
                        object: Some(object),
                        ..
                    },
                lease: Some(lease),
            }) = s.pending.iter().rev().find(|p| p.action.touches(&path))
            && self
                .lease
                .as_ref()
                .is_some_and(|guard| Arc::ptr_eq(&guard.authority, &lease.authority))
            && let Some(object) = object.upgrade()
        {
            let object = lock(&object)?;
            if object.path.as_ref() == Some(&path) && object.image.matches_bytes(contents)? {
                return Ok(None);
            }
        }
        self.preflight(&s, &path)?;
        s.entries.try_reserve(1).map_err(|_| allocation_oom())?;
        s.objects.try_reserve(1).map_err(|_| allocation_oom())?;
        let perms = if private {
            self.new_permissions(&s, &path, true, false)?
        } else {
            self.lookup(&s, &path)
                .map(|m| m.permissions())
                .map_or_else(
                    |e| {
                        if e.kind() == io::ErrorKind::NotFound {
                            self.new_permissions(&s, &path, false, false)
                        } else {
                            Err(e)
                        }
                    },
                    Ok,
                )?
        };
        let data = Arc::new(bytes(contents)?);
        let object = if !new_object {
            self.live_object(&s, &path)?
        } else {
            None
        };
        let meta = Metadata {
            identity: next_identity(),
            disk_identity: None,
            disk: None,
            unix_ctime: None,
            kind: FileType {
                file: true,
                dir: false,
                symlink: false,
            },
            len: data.len() as u64,
            permissions: perms.clone(),
            modified: SystemTime::now(),
        };
        let a = Self::put_action(
            &mut s,
            &path,
            Image::memory(data.clone()),
            perms,
            create_new,
            None,
        );
        self.submit(&mut s, a)?;
        if new_object {
            // Acceptance replaces the logical name even when publication is queued.
            // Old handles must not publish writes or chmod through that name.
            Self::detach_handles_for_path(&s, &path)?;
        }
        let object = if let Some(o) = object {
            *lock(&o)? = Object::memory(data.clone(), meta);
            o
        } else {
            Arc::new(Mutex::new(Object::memory(data.clone(), meta)))
        };
        if let Some(Pending {
            action:
                Action::Put {
                    path: pending_path,
                    object: slot,
                    discard_if_fenced,
                    ..
                },
            ..
        }) = s.pending.back_mut()
            && pending_path == &path
        {
            *slot = Some(Arc::downgrade(&object));
            // Mark only an accepted snapshot, under the same state guard as
            // the overlay publication. Synchronous rejection stays an error.
            *discard_if_fenced = replacement == Replacement::LeasedCache;
        }
        Self::entry(&mut s, path.clone(), Some(object))?;
        self.rebase(&mut s)?;
        Self::prune(&mut s);
        // Capture the stamp in the same critical section as publication.
        // A post-rename directory barrier is still pending even though the
        // overlay may already have disk identity.
        if replacement == Replacement::LeasedCache {
            self.authority(&path)?;
            if !s.pending.iter().any(|p| p.action.touches(&path)) && !s.lost_creates.contains(&path)
            {
                self.secure_path(&s, &path, false)?;
                return self.lookup(&s, &path).map(Some);
            }
        }
        Ok(None)
    }
    fn prune(s: &mut State) {
        s.entries
            .retain(|entry| s.pending.iter().any(|p| p.action.touches(&entry.path)));
        s.objects.retain(|w| w.strong_count() > 0);
        s.redirects
            .retain(|(path, _)| s.pending.iter().any(|p| p.action.touches(path)));
    }
    fn recover_before(&self, s: &mut State) -> io::Result<()> {
        if self.service.best_effort
            && let Some(lease) = &self.lease
        {
            lease.check()?;
        }
        let report = self.recover_locked(s);
        self.rebase(s)?;
        Self::prune(s);
        match report.blocked {
            Some(e)
                if (self.service.best_effort && report.lease_blocked) || !self.bufferable(&e) =>
            {
                Err(e)
            }
            _ => Ok(()),
        }
    }
    pub fn open<P: AsRef<Path>>(&self, path: P) -> io::Result<File> {
        OpenOptions::new().read(true).open_in(self, path)
    }
    pub fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open_in(self, path)
    }
    pub fn read_link<P: AsRef<Path>>(&self, path: P) -> io::Result<PathBuf> {
        let p = self.norm(path.as_ref())?;
        let s = self.state()?;
        self.secure_path(&s, &p, true)?;
        if !self.lookup(&s, &p)?.file_type().is_symlink() {
            return Err(error(io::ErrorKind::InvalidInput, "not a symlink"));
        }
        self.service.backend.read_link(&p)
    }
    /// Resolve an existing disk path in one pass when the backend permits it.
    /// Missing paths can still exist in the overlay, so retry through the normal
    /// resolver on failure. Keep custom backends' parent checks by default.
    #[doc(hidden)]
    pub fn canonicalize_disk_ready(&self, path: &Path) -> io::Result<PathBuf> {
        if path.is_absolute() && self.service.backend.supports_direct_canonicalize() {
            let _state = self.state()?;
            if let Ok(resolved) = self.service.backend.canonicalize(path) {
                return Ok(resolved);
            }
        }
        self.canonicalize(path)
    }

    pub fn canonicalize<P: AsRef<Path>>(&self, path: P) -> io::Result<PathBuf> {
        let p = self.norm(path.as_ref())?;
        let s = self.state()?;
        match self.service.backend.canonicalize(&p) {
            Ok(p) => Ok(p),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.secure_path(&s, &p, false)?;
                self.lookup(&s, &p)?;
                Ok(p)
            }
            Err(e) => Err(e),
        }
    }
}
#[derive(Clone)]
pub struct DirEntry {
    fs: Fs,
    path: PathBuf,
    key: PathBuf,
    file_type: Option<FileType>,
}
impl DirEntry {
    pub fn path(&self) -> PathBuf {
        self.path.clone()
    }
    pub fn file_name(&self) -> OsString {
        self.path.file_name().unwrap_or_default().to_os_string()
    }
    pub fn metadata(&self) -> io::Result<Metadata> {
        self.fs.symlink_metadata(&self.key)
    }
    pub fn file_type(&self) -> io::Result<FileType> {
        Ok(self.metadata()?.file_type())
    }
    /// Returns the file type captured during `read_dir` inventory when available,
    /// falling back to a live metadata check otherwise.
    pub fn inventory_file_type(&self) -> io::Result<FileType> {
        if let Some(ft) = self.file_type {
            return Ok(ft);
        }
        self.file_type()
    }
}
pub struct ReadDir {
    entries: std::vec::IntoIter<io::Result<DirEntry>>,
}
impl Iterator for ReadDir {
    type Item = io::Result<DirEntry>;
    fn next(&mut self) -> Option<Self::Item> {
        self.entries.next()
    }
}
impl Fs {
    fn list(&self, s: &State, path: &Path) -> io::Result<Vec<PathBuf>> {
        Ok(self
            .list_with_types(s, path)?
            .into_iter()
            .map(|(p, _)| p)
            .collect())
    }
    fn list_with_types(
        &self,
        s: &State,
        path: &Path,
    ) -> io::Result<Vec<(PathBuf, Option<FileType>)>> {
        if !self.lookup(s, path)?.is_dir() {
            return Err(error(io::ErrorKind::NotADirectory, "not a directory"));
        }
        let passthrough = s.entries.is_empty() && s.pending.is_empty() && s.redirects.is_empty();
        let mut paths = Vec::new();
        match self
            .service
            .backend
            .read_dir_with_types(&Self::disk_path(s, path))
        {
            Ok(entries) => {
                paths
                    .try_reserve(entries.len())
                    .map_err(|_| allocation_oom())?;
                for (e, file_type) in entries {
                    let entry_path = path.join(e.file_name);
                    if passthrough {
                        let ft = file_type.map(|ft| FileType {
                            file: ft.is_file(),
                            dir: ft.is_dir(),
                            symlink: ft.is_symlink(),
                        });
                        paths.push((entry_path, ft));
                        continue;
                    }
                    if s.pending
                        .iter()
                        .any(|p| matches!(&p.action,Action::Put{temp,..} if *temp==entry_path))
                    {
                        continue;
                    }
                    match self.lookup(s, &entry_path) {
                        Ok(_) => paths.push((entry_path, None)),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                }
            }
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    && s.entries
                        .iter()
                        .any(|e| e.path == path && e.object.is_some()) => {}
            Err(e) => return Err(e),
        }
        if !passthrough {
            for e in &s.entries {
                if e.path.parent() == Some(path)
                    && e.object.is_some()
                    && s.pending.iter().any(|p| p.action.touches(&e.path))
                    && !paths.iter().any(|(p, _)| p == &e.path)
                {
                    paths.try_reserve(1).map_err(|_| allocation_oom())?;
                    paths.push((e.path.clone(), None));
                }
            }
        }
        paths.sort_by(|(a, _), (b, _)| a.cmp(b));
        Ok(paths)
    }
    pub fn read_dir<P: AsRef<Path>>(&self, path: P) -> io::Result<ReadDir> {
        let p = self.norm(path.as_ref())?;
        let s = self.state()?;
        self.secure_path(&s, &p, false)?;
        let paths = self.list_with_types(&s, &p)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(paths.len())
            .map_err(|_| allocation_oom())?;
        for (key, file_type) in paths {
            let display = path.as_ref().join(key.file_name().unwrap_or_default());
            entries.push(Ok(DirEntry {
                fs: self.clone(),
                path: display,
                key,
                file_type,
            }));
        }
        Ok(ReadDir {
            entries: entries.into_iter(),
        })
    }
    pub fn create_dir<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.mkdir(path.as_ref(), false)
    }
    fn mkdir(&self, path: &Path, private: bool) -> io::Result<()> {
        let p = self.norm(path)?;
        let mut s = self.state()?;
        self.recover_before(&mut s)?;
        self.authority(&p)?;
        self.secure_path(&s, &p, false)?;
        self.parent(&s, &p)?;
        match self.lookup(&s, &p) {
            Ok(_) => return Err(error(io::ErrorKind::AlreadyExists, "path exists")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        Self::prepare(&mut s, 1)?;
        let meta = Metadata {
            identity: next_identity(),
            disk_identity: None,
            disk: None,
            unix_ctime: None,
            kind: FileType {
                file: false,
                dir: true,
                symlink: false,
            },
            len: 0,
            permissions: self.new_permissions(&s, &p, private, true)?,
            modified: SystemTime::now(),
        };
        self.submit(
            &mut s,
            Action::Mkdir {
                path: p.clone(),
                private,
                stage: 0,
            },
        )?;
        Self::entry(
            &mut s,
            p.clone(),
            Some(Arc::new(Mutex::new(Object::memory(
                Arc::new(Zeroizing::new(Vec::new())),
                meta,
            )))),
        )?;
        Ok(())
    }
    pub fn create_dir_all<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.mkdir_all(path.as_ref(), false)
    }
    pub fn create_private_dir_all<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.mkdir_all(path.as_ref(), true)
    }
    fn mkdir_all(&self, path: &Path, private: bool) -> io::Result<()> {
        let p = self.norm(path)?;
        match self.metadata(&p) {
            Ok(m) if m.is_dir() => {
                #[cfg(unix)]
                if private {
                    use std::os::unix::fs::PermissionsExt;
                    if (m.permissions().mode() & 0o777) != 0o700 {
                        self.set_permissions(&p, permissions(true, true))?;
                    } else if self.lease.is_some() {
                        self.authority(&p)?;
                    }
                }
                return Ok(());
            }
            Ok(_) => {
                return Err(error(
                    io::ErrorKind::NotADirectory,
                    "ancestor is not a directory",
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let mut cur = PathBuf::new();
        for c in p.components() {
            cur.push(c.as_os_str());
            match self.metadata(&cur) {
                Ok(m) if m.is_dir() => {}
                Ok(_) => {
                    return Err(error(
                        io::ErrorKind::NotADirectory,
                        "ancestor is not a directory",
                    ));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => match self.mkdir(&cur, private) {
                    Err(e)
                        if e.kind() == io::ErrorKind::AlreadyExists
                            && self.metadata(&cur)?.is_dir() => {}
                    r => r?,
                },
                Err(e) => return Err(e),
            }
        }
        #[cfg(unix)]
        if private {
            self.set_permissions(&p, permissions(true, true))?;
        }
        Ok(())
    }
    pub fn remove_file<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.unlink(path.as_ref(), false)
    }
    pub fn remove_dir<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.unlink(path.as_ref(), true)
    }
    fn unlink(&self, path: &Path, dir: bool) -> io::Result<()> {
        let p = self.norm(path)?;
        let mut s = self.state()?;
        self.recover_before(&mut s)?;
        self.authority(&p)?;
        self.secure_path(&s, &p, false)?;
        let m = self.lookup(&s, &p)?;
        if m.is_dir() != dir {
            return Err(error(io::ErrorKind::InvalidInput, "incorrect removal type"));
        }
        if dir && !self.list(&s, &p)?.is_empty() {
            return Err(error(
                io::ErrorKind::DirectoryNotEmpty,
                "directory not empty",
            ));
        }
        Self::prepare(&mut s, 1)?;
        self.submit(
            &mut s,
            Action::Unlink {
                path: p.clone(),
                dir,
                stage: 0,
            },
        )?;
        for object in s.objects.iter().filter_map(|w| w.upgrade()) {
            let mut object = lock(&object)?;
            if object.path.as_ref() == Some(&p) {
                object.path = None;
            }
        }
        Self::entry(&mut s, p, None)?;

        Ok(())
    }
    pub fn remove_dir_all<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        let p = self.norm(path.as_ref())?;
        for e in self.read_dir(&p)? {
            let e = e?;
            if e.file_type()?.is_dir() {
                self.remove_dir_all(e.path())?;
            } else {
                self.remove_file(e.path())?;
            }
        }
        self.remove_dir(p)
    }
    pub fn rename<P: AsRef<Path>, Q: AsRef<Path>>(&self, from: P, to: Q) -> io::Result<()> {
        let from = self.norm(from.as_ref())?;
        let to = self.norm(to.as_ref())?;
        let mut s = self.state()?;
        self.recover_before(&mut s)?;
        self.authority(&from)?;
        self.authority(&to)?;
        self.secure_path(&s, &from, false)?;
        self.secure_path(&s, &to, false)?;
        let meta = self.lookup(&s, &from)?;
        if from == to {
            return Ok(());
        }
        if to.starts_with(&from) {
            return Err(error(
                io::ErrorKind::InvalidInput,
                "rename into own subtree",
            ));
        }
        self.parent(&s, &to)?;
        match self.lookup(&s, &to) {
            Ok(dest) => {
                if dest.is_dir() != meta.is_dir() {
                    return Err(error(io::ErrorKind::InvalidInput, "rename type mismatch"));
                }
                if dest.is_dir() && !self.list(&s, &to)?.is_empty() {
                    return Err(error(
                        io::ErrorKind::DirectoryNotEmpty,
                        "destination not empty",
                    ));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let count = s
            .entries
            .iter()
            .filter(|e| e.path.starts_with(&from))
            .count();
        Self::prepare(&mut s, count + 2)?;
        let source = Self::disk_path(&s, &from).into_owned();
        // Capture only a descriptor and metadata, never directory descendants or
        // file payloads. A redirect merges unchanged descendants during fallback.
        let root = if meta.is_file() {
            self.object(&mut s, &from)?
        } else {
            Arc::new(Mutex::new(Object::memory(
                Arc::new(Zeroizing::new(Vec::new())),
                meta,
            )))
        };
        let mut moved = Vec::new();
        moved
            .try_reserve_exact(count + 1)
            .map_err(|_| allocation_oom())?;
        moved.push((to.clone(), Some(root.clone())));
        for e in &s.entries {
            if e.path != from
                && let Ok(relative) = e.path.strip_prefix(&from)
            {
                moved.push((to.join(relative), e.object.clone()));
            }
        }
        self.submit(
            &mut s,
            Action::Rename {
                from: from.clone(),
                to: to.clone(),
                stage: 0,
            },
        )?;
        for object in s.objects.iter().filter_map(|w| w.upgrade()) {
            let mut object = lock(&object)?;
            if let Some(path) = &object.path {
                if let Ok(relative) = path.strip_prefix(&from) {
                    object.path = Some(if relative.as_os_str().is_empty() {
                        to.clone()
                    } else {
                        to.join(relative)
                    });
                } else if path.starts_with(&to) {
                    object.path = None;
                }
            }
        }
        for e in &mut s.entries {
            if e.path.starts_with(&from) {
                e.object = None;
            }
        }
        Self::entry(&mut s, from.clone(), None)?;
        for (path, object) in moved {
            Self::entry(&mut s, path, object)?;
        }
        s.redirects
            .retain(|(path, _)| !path.starts_with(&from) && !path.starts_with(&to));
        if s.pending.iter().any(|p| p.action.touches(&to)) {
            s.redirects.push((to, source));
        }

        Ok(())
    }
    pub fn copy<P: AsRef<Path>, Q: AsRef<Path>>(&self, from: P, to: Q) -> io::Result<u64> {
        let data = Zeroizing::new(self.read(&from)?);
        let p = self.metadata(&from)?.permissions();
        self.write(&to, &*data)?;
        self.set_permissions(to, p)?;
        Ok(data.len() as u64)
    }
    pub fn set_permissions<P: AsRef<Path>>(
        &self,
        path: P,
        permissions: Permissions,
    ) -> io::Result<()> {
        let p = self.norm(path.as_ref())?;
        let mut s = self.state()?;
        self.recover_before(&mut s)?;
        self.authority(&p)?;
        self.secure_path(&s, &p, false)?;
        self.capture_shallow(&mut s, &p)?;
        Self::prepare(&mut s, 0)?;
        self.submit(
            &mut s,
            Action::Chmod {
                path: p.clone(),
                permissions: permissions.clone(),
            },
        )?;
        if let Some(o) = s
            .entries
            .iter()
            .find(|e| e.path == p)
            .and_then(|e| e.object.as_ref())
        {
            let mut o = lock(o)?;
            o.meta.permissions = permissions.clone();
            o.meta.disk = None;
        }
        Ok(())
    }
    fn capture_shallow(&self, s: &mut State, p: &Path) -> io::Result<()> {
        let meta = self.lookup(s, p)?;
        if meta.is_file() {
            self.object(s, p)?;
        } else if meta.is_dir() && !s.entries.iter().any(|e| e.path == p) {
            Self::prepare(s, 1)?;
            Self::entry(
                s,
                p.to_path_buf(),
                Some(Arc::new(Mutex::new(Object::memory(
                    Arc::new(Zeroizing::new(Vec::new())),
                    meta,
                )))),
            )?;
        }
        Ok(())
    }
    pub fn sync_directory<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        let p = self.norm(path.as_ref())?;
        let mut s = self.state()?;
        self.recover_before(&mut s)?;
        self.authority(&p)?;
        self.secure_path(&s, &p, false)?;
        if !self.lookup(&s, &p)?.is_dir() {
            return Err(error(io::ErrorKind::NotADirectory, "not a directory"));
        }
        Self::prepare(&mut s, 0)?;
        self.submit(&mut s, Action::Sync { path: p })
    }
    pub fn open_beneath<P: AsRef<Path>, Q: AsRef<Path>>(
        &self,
        root: P,
        relative: Q,
    ) -> io::Result<File> {
        let relative = relative.as_ref();
        if relative.as_os_str().is_empty()
            || relative
                .components()
                .any(|c| !matches!(c, Component::Normal(_)))
        {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "relative path must contain normal components only",
            ));
        }
        let root = self.norm(root.as_ref())?;
        let p = root.join(relative);
        let mut s = self.state()?;
        let _ = self.recover_locked(&mut s);
        self.rebase(&mut s)?;
        Self::prune(&mut s);
        self.secure_path(&s, &p, false)?;
        if s.entries.iter().any(|e| e.path == p) {
            let object = self.object(&mut s, &p)?;
            return Ok(File {
                fs: self.clone(),
                object,
                cursor: Arc::new(Mutex::new(0)),
                read: true,
                write: false,
                append: false,
            });
        }
        let native = self
            .service
            .backend
            .open_beneath(&Self::disk_path(&s, &root), relative)?;
        if !native.metadata()?.is_file() {
            return Err(error(io::ErrorKind::InvalidInput, "not a regular file"));
        }
        let object = Arc::new(Mutex::new(Object::native(native, p)?));
        s.objects.try_reserve(1).map_err(|_| allocation_oom())?;
        s.objects.push(Arc::downgrade(&object));

        Ok(File {
            fs: self.clone(),
            object,
            cursor: Arc::new(Mutex::new(0)),
            read: true,
            write: false,
            append: false,
        })
    }
}
#[derive(Clone, Default, Debug)]
pub struct OpenOptions {
    options: DiskOpenOptions,
}
impl OpenOptions {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn read(&mut self, v: bool) -> &mut Self {
        self.options.read = v;
        self
    }
    pub fn write(&mut self, v: bool) -> &mut Self {
        self.options.write = v;
        self
    }
    pub fn append(&mut self, v: bool) -> &mut Self {
        self.options.append = v;
        self
    }
    pub fn truncate(&mut self, v: bool) -> &mut Self {
        self.options.truncate = v;
        self
    }
    pub fn create(&mut self, v: bool) -> &mut Self {
        self.options.create = v;
        self
    }
    pub fn create_new(&mut self, v: bool) -> &mut Self {
        self.options.create_new = v;
        self
    }
    pub fn private(&mut self, v: bool) -> &mut Self {
        self.options.private = v;
        self
    }
    pub fn open<P: AsRef<Path>>(&self, path: P) -> io::Result<File> {
        self.open_in(global(), path)
    }
    pub fn open_in<P: AsRef<Path>>(&self, fs: &Fs, path: P) -> io::Result<File> {
        let p = fs.norm(path.as_ref())?;
        let o = &self.options;
        let writable = o.write || o.append;
        if (o.create_new || o.create || o.truncate || !o.read) && !writable
            || o.truncate && o.append && !o.create_new
        {
            return Err(error(io::ErrorKind::InvalidInput, "invalid open options"));
        }
        let mut s = fs.state()?;
        if writable {
            fs.recover_before(&mut s)?;
        } else {
            let _ = fs.recover_locked(&mut s);
            fs.rebase(&mut s)?;
            Fs::prune(&mut s);
        }
        fs.secure_path(&s, &p, false)?;
        let exists = match fs.lookup(&s, &p) {
            Ok(m) => {
                if !m.is_file() {
                    return Err(error(io::ErrorKind::InvalidInput, "not a regular file"));
                }
                true
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => return Err(e),
        };
        if exists && o.create_new {
            return Err(error(io::ErrorKind::AlreadyExists, "path exists"));
        }
        if !exists && !o.create && !o.create_new {
            return Err(error(io::ErrorKind::NotFound, "path does not exist"));
        }
        if writable {
            fs.preflight(&s, &p)?;
        }
        if !exists || o.truncate {
            s.entries.try_reserve(1).map_err(|_| allocation_oom())?;
            s.objects.try_reserve(1).map_err(|_| allocation_oom())?;
            let perms = if o.private {
                fs.new_permissions(&s, &p, true, false)?
            } else {
                fs.lookup(&s, &p).map(|m| m.permissions()).map_or_else(
                    |e| {
                        if e.kind() == io::ErrorKind::NotFound {
                            fs.new_permissions(&s, &p, false, false)
                        } else {
                            Err(e)
                        }
                    },
                    Ok,
                )?
            };
            let data = Arc::new(Zeroizing::new(Vec::new()));
            let meta = Metadata {
                identity: next_identity(),
                disk_identity: None,
                disk: None,
                unix_ctime: None,
                kind: FileType {
                    file: true,
                    dir: false,
                    symlink: false,
                },
                len: 0,
                permissions: perms.clone(),
                modified: SystemTime::now(),
            };
            let obj = fs.live_object(&s, &p)?;
            let a = Fs::put_action(
                &mut s,
                &p,
                Image::memory(data.clone()),
                perms,
                o.create_new,
                None,
            );
            fs.submit(&mut s, a)?;
            let object = if let Some(obj) = obj {
                *lock(&obj)? = Object::memory(data.clone(), meta);
                obj
            } else {
                Arc::new(Mutex::new(Object::memory(data.clone(), meta)))
            };
            if let Some(Pending {
                action:
                    Action::Put {
                        path: pending_path,
                        object: slot,
                        ..
                    },
                ..
            }) = s.pending.back_mut()
                && pending_path == &p
            {
                *slot = Some(Arc::downgrade(&object));
            }
            Fs::entry(&mut s, p.clone(), Some(object))?;
        }
        fs.rebase(&mut s)?;
        let object = fs.object(&mut s, &p)?;
        Ok(File {
            fs: fs.clone(),
            object,
            cursor: Arc::new(Mutex::new(0)),
            read: o.read,
            write: writable,
            append: o.append,
        })
    }
}
#[doc(hidden)]
#[derive(Debug)]
pub enum GuardedAppend {
    LeaseFailed(io::Error),
    Fallback,
    Attempted(io::Result<()>),
}

pub struct File {
    fs: Fs,
    object: Obj,
    cursor: Arc<Mutex<u64>>,
    read: bool,
    write: bool,
    append: bool,
}
impl File {
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        global().open(path)
    }
    pub fn create<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        global().create(path)
    }
    pub fn open_in<P: AsRef<Path>>(fs: &Fs, path: P) -> io::Result<Self> {
        fs.open(path)
    }
    pub fn create_in<P: AsRef<Path>>(fs: &Fs, path: P) -> io::Result<Self> {
        fs.create(path)
    }
    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            fs: self.fs.clone(),
            object: self.object.clone(),
            cursor: self.cursor.clone(),
            read: self.read,
            write: self.write,
            append: self.append,
        })
    }
    pub fn metadata(&self) -> io::Result<Metadata> {
        let _state = self.fs.state()?;
        self.metadata_locked()
    }
    // Caller holds service state; seek also holds the cursor in lock order.
    fn metadata_locked(&self) -> io::Result<Metadata> {
        let object = lock(&self.object)?;
        if !object.dirty
            && let Source::Native(file) = &object.image.source
        {
            let file = lock(file)?;
            let mut meta = Metadata::disk(file.metadata()?, file.identity()?);
            meta.identity = object.meta.identity;
            Ok(meta)
        } else {
            Ok(object.meta.clone())
        }
    }
    fn mutate(&self, offset: Option<u64>, data: &[u8], size: Option<u64>) -> io::Result<usize> {
        if !self.write {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "handle is not writable",
            ));
        }
        if data.is_empty() && size.is_none() {
            if self.fs.service.best_effort {
                drop(self.fs.state()?);
            }
            return Ok(0);
        }
        let mut s = self.fs.state()?;
        self.fs.recover_before(&mut s)?;
        let mut cursor = lock(&self.cursor)?;
        let mut object = lock(&self.object)?;
        if !object.dirty
            && let Source::Native(native) = &object.image.source
        {
            let (meta, disk_identity) = {
                let native = lock(native)?;
                (native.metadata()?, native.identity()?)
            };
            if disk_identity.is_none() {
                return Err(error(
                    io::ErrorKind::PermissionDenied,
                    "native file identity unavailable",
                ));
            }
            if let Some(path) = &object.path
                && !s.pending.iter().any(|p| p.action.touches(path))
            {
                match self.fs.service.backend.identity(path, false) {
                    Ok(named) if same_disk_identity(disk_identity, named) => {}
                    Ok(None) => {
                        return Err(error(
                            io::ErrorKind::PermissionDenied,
                            "native identity unavailable",
                        ));
                    }
                    Ok(_) => object.path = None,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => object.path = None,
                    Err(e) => return Err(e),
                }
            }
            object.image.base_len = meta.len();
            object.image.len = meta.len();
            let identity = object.meta.identity;
            object.meta = Metadata::disk(meta, disk_identity);
            object.meta.identity = identity;
        }
        let path = object.path.clone();
        let start = if self.append && size.is_none() {
            object.image.len
        } else {
            offset.unwrap_or(*cursor)
        };
        let end = start
            .checked_add(data.len() as u64)
            .ok_or_else(allocation_oom)?;
        let len = size.unwrap_or(end.max(object.image.len));
        let image = object.image.patched(start, data, len)?;
        let perms = object.meta.permissions();
        drop(object);
        if let Some(path) = &path {
            self.fs.preflight(&s, path)?;
        } else if let Some(lease) = &self.fs.lease {
            lease.check()?;
        }
        if let Some(path) = &path {
            s.entries.try_reserve(1).map_err(|_| allocation_oom())?;
            s.objects.try_reserve(1).map_err(|_| allocation_oom())?;
            let action = Fs::put_action(
                &mut s,
                path,
                image.clone(),
                perms,
                false,
                Some(Arc::downgrade(&self.object)),
            );
            self.fs.submit(&mut s, action)
        } else {
            self.fs.reserve(&mut s, image.payload_bytes(), 0)?;
            Ok(())
        }?;
        {
            let mut object = lock(&self.object)?;
            object.image = image;
            object.meta.len = len;
            object.meta.modified = SystemTime::now();
            object.meta.disk = None;
            if object.meta.identity == 0 {
                object.meta.identity = next_identity();
            }
            object.dirty = true;
        }
        if let Some(path) = path {
            Fs::entry(&mut s, path, Some(self.object.clone()))?;
        }
        if size.is_none() {
            *cursor = end;
        }
        self.fs.rebase(&mut s)?;
        Ok(data.len())
    }
    /// Append bytes durably to an append-only log (such as JSONL transcripts
    /// that tolerate incomplete trailing records on abrupt crash). On a healthy
    /// disk this writes only the appended bytes via O_APPEND + sync_data in O(k)
    /// instead of copying the entire file; on bufferable storage failure it
    /// rolls back any partial bytes and falls back to the resilient queue.
    pub fn append_durable(&self, data: &[u8]) -> io::Result<()> {
        if !self.write || !self.append {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "handle is not appendable",
            ));
        }
        if data.is_empty() {
            return self.sync_data();
        }
        let mut s = self.fs.state()?;
        self.fs.recover_before(&mut s)?;
        self.append_after_recovery(data, s)
    }

    /// Combine an owner's lease and existence checks with a clean append.
    /// Inspection errors still need the owner's lease-loss handling. Only
    /// Fallback permits another append attempt, after normal owner recovery.
    #[doc(hidden)]
    pub fn try_append_guarded(
        &self,
        lease: &Lease,
        path: &Path,
        data: &[u8],
    ) -> io::Result<GuardedAppend> {
        if !self.fs.service.best_effort
            || data.is_empty()
            || !self.write
            || !self.append
            || !self
                .fs
                .lease
                .as_ref()
                .is_some_and(|held| Arc::ptr_eq(held, &lease.inner))
        {
            return Ok(GuardedAppend::Fallback);
        }
        if self.fs.service.backend.supports_sibling_append() {
            // Reserve in-flight lease authority and hold `State` across the
            // live lease check, sibling append open, identity validation, and
            // write/sync so the pathname and lease are fenced at the write
            // boundary with zero gap between open and mutation.
            let _pending_lease = PendingLease::new(lease.inner.authority.clone());
            let mut s = match self.fs.state() {
                Ok(s) => s,
                Err(_) => return Ok(GuardedAppend::Fallback),
            };
            if !s.pending.is_empty() || !s.entries.is_empty() || !s.redirects.is_empty() {
                return Ok(GuardedAppend::Fallback);
            }
            let lease_failure = |error: io::Error| {
                if error.kind() == io::ErrorKind::NotFound {
                    GuardedAppend::Fallback
                } else {
                    GuardedAppend::LeaseFailed(error)
                }
            };
            let held = lease
                .inner
                .held_parent()
                .filter(|pin| pin.is_canonical_sibling(path));
            let (path, open_pin, deferred) = if let Some(pin) = held {
                if let Err(error) = lease.inner.check_fenced() {
                    return Ok(lease_failure(error));
                }
                (Cow::Borrowed(path), pin, true)
            } else {
                let mut pin = AppendParent::empty();
                if let Err(error) = lease.inner.check_inner(Some(&mut pin)) {
                    return Ok(lease_failure(error));
                }
                let path = if pin.is_canonical_sibling(path) {
                    Cow::Borrowed(path)
                } else {
                    Cow::Owned(self.fs.norm_locked(&s, path)?)
                };
                (path, pin, false)
            };
            // The held directory only locates the file. Defer classification
            // of every outcome (including metadata errors) until the live
            // lease check below, so a lost lease takes precedence.
            let inspected = (|| -> io::Result<_> {
                if !path.starts_with(&lease.inner.scope) {
                    return Ok(Err(GuardedAppend::LeaseFailed(error(
                        io::ErrorKind::PermissionDenied,
                        "mutation outside lease scope",
                    ))));
                }
                if s.lost_creates.iter().any(|p| p.as_path() == path.as_ref()) {
                    return Ok(Err(GuardedAppend::Fallback));
                }
                for object in s.objects.iter().filter_map(|object| object.upgrade()) {
                    let object = lock(&object)?;
                    if object.dirty && object.path.is_some() && object.meta.is_file() {
                        return Ok(Err(GuardedAppend::Fallback));
                    }
                }
                let open_opts = DiskOpenOptions {
                    write: true,
                    append: true,
                    ..Default::default()
                };
                let Some(preflight) = self
                    .fs
                    .service
                    .backend
                    .open_sibling_append(&path, &open_opts, &open_pin)
                else {
                    return Ok(Err(GuardedAppend::Fallback));
                };
                let writable = match preflight? {
                    WritePreflight::Existing(Ok(file)) => file,
                    WritePreflight::Existing(Err(e)) if !self.fs.bufferable(&e) => {
                        return Ok(Err(GuardedAppend::Attempted(Err(e))));
                    }
                    WritePreflight::Existing(Err(_)) | WritePreflight::Fallback => {
                        return Ok(Err(GuardedAppend::Fallback));
                    }
                };
                let cursor = lock(&self.cursor)?;
                let object = lock(&self.object)?;
                if object.path.as_deref() != Some(path.as_ref())
                    || object.dirty
                    || !matches!(object.image.source, Source::Native(_))
                {
                    return Ok(Err(GuardedAppend::Fallback));
                }
                let (meta, disk_identity) = match &object.image.source {
                    Source::Native(native) => lock(native)?.metadata_and_identity()?,
                    _ => return Ok(Err(GuardedAppend::Fallback)),
                };
                let (writable_meta, writable_identity) = writable.metadata_and_identity()?;
                if disk_identity.is_none()
                    || !same_disk_identity(disk_identity, object.meta.disk_identity)
                    || !same_disk_identity(disk_identity, writable_identity)
                    || writable_meta.len() != meta.len()
                {
                    return Ok(Err(GuardedAppend::Fallback));
                }
                Ok(Ok((writable, cursor, object, meta, disk_identity)))
            })();
            let mut pre_write_pin = AppendParent::empty();
            if (deferred || matches!(inspected, Ok(Ok(_))))
                && let Err(error) = lease.inner.check_inner(Some(&mut pre_write_pin))
            {
                return Ok(lease_failure(error));
            }
            let (mut writable, mut cursor, mut object, meta, disk_identity) = match inspected? {
                Ok(ready) => ready,
                Err(outcome) => return Ok(outcome),
            };
            let live_named = match self
                .fs
                .service
                .backend
                .sibling_identity(&path, &pre_write_pin)
            {
                Some(Ok(id)) => Some(id),
                Some(Err(_)) => return Ok(GuardedAppend::Fallback),
                None => match self.fs.service.backend.identity(&path, false) {
                    Ok(id) => id,
                    Err(_) => return Ok(GuardedAppend::Fallback),
                },
            };
            if !same_disk_identity(disk_identity, live_named) {
                return Ok(GuardedAppend::Fallback);
            }
            let start = meta.len();
            let end = start
                .checked_add(data.len() as u64)
                .ok_or_else(allocation_oom)?;
            object.image.base_len = start;
            object.image.len = start;
            let identity = object.meta.identity;
            object.meta = Metadata::disk(meta, disk_identity);
            object.meta.identity = identity;
            drop(object);
            match writable.write_all(data).and_then(|()| writable.sync_data()) {
                Ok(()) => {
                    let mut object = lock(&self.object)?;
                    object.image.base_len = end;
                    object.image.len = end;
                    object.meta.len = end;
                    object.meta.modified = SystemTime::now();
                    object.meta.disk = None;
                    *cursor = end;
                    drop(object);
                    drop(cursor);
                    self.fs.rebase(&mut s)?;
                    Fs::prune(&mut s);
                    return Ok(GuardedAppend::Attempted(Ok(())));
                }
                Err(e) => {
                    let rolled_back = writable
                        .set_len(start)
                        .and_then(|()| writable.metadata())
                        .is_ok_and(|meta| meta.len() == start);
                    if !rolled_back || !self.fs.bufferable(&e) {
                        return Ok(GuardedAppend::Attempted(Err(e)));
                    }
                    drop(cursor);
                    drop(s);
                    let res = self.mutate(None, data, None).and_then(|_| self.sync_data());
                    return Ok(GuardedAppend::Attempted(res));
                }
            }
        }
        let Ok(s) = self.fs.state() else {
            return Ok(GuardedAppend::Fallback);
        };
        if !s.pending.is_empty() || !s.entries.is_empty() || !s.redirects.is_empty() {
            return Ok(GuardedAppend::Fallback);
        }
        drop(s);
        // As in the owner's normal existence check, do not serialize unrelated
        // sessions behind a potentially slow lease or metadata read.
        if let Err(error) = lease.check() {
            return Ok(if error.kind() == io::ErrorKind::NotFound {
                GuardedAppend::Fallback
            } else {
                GuardedAppend::LeaseFailed(error)
            });
        }
        let path = Cow::Owned(self.fs.norm(path)?);
        // Walk the live path after checking ownership. A detached lease
        // parent must not hide a missing transcript from owner recovery.
        let inspected = match self.fs.service.backend.append_identity(&path) {
            Some(result) => result.map(|(identity, _)| Some(identity)),
            None => self.fs.disk_metadata(&path).map(|m| m.disk_identity),
        };
        let named = match inspected {
            Ok(identity) => identity,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(GuardedAppend::Fallback),
            Err(e) => return Err(e),
        };
        let mut s = self.fs.state()?;
        if !s.pending.is_empty()
            || !s.entries.is_empty()
            || !s.redirects.is_empty()
            || s.lost_creates.iter().any(|p| p.as_path() == path.as_ref())
            || lock(&lease.inner.fenced)?.is_some()
        {
            return Ok(GuardedAppend::Fallback);
        }
        for object in s.objects.iter().filter_map(|object| object.upgrade()) {
            let object = lock(&object)?;
            if object.dirty && object.path.is_some() && object.meta.is_file() {
                return Ok(GuardedAppend::Fallback);
            }
        }
        let object = lock(&self.object)?;
        if object.path.as_deref() != Some(path.as_ref())
            || object.dirty
            || !matches!(object.image.source, Source::Native(_))
            || !same_disk_identity(named, object.meta.disk_identity)
        {
            return Ok(GuardedAppend::Fallback);
        }
        drop(object);
        // No replay or dirty rebase can mutate storage here. Retain budget
        // accounting and pruning. The append checks the name again after
        // reading the held descriptor, then revalidates authority at preflight.
        self.fs.rebase(&mut s)?;
        Fs::prune(&mut s);
        Ok(GuardedAppend::Attempted(
            self.append_after_recovery(data, s),
        ))
    }

    fn append_after_recovery(
        &self,
        data: &[u8],
        state: std::sync::MutexGuard<'_, State>,
    ) -> io::Result<()> {
        {
            let s = state;
            if s.pending.is_empty() {
                let mut cursor = lock(&self.cursor)?;
                let mut object = lock(&self.object)?;
                if !object.dirty
                    && let Source::Native(native) = &object.image.source
                    && let Some(path) = object.path.clone()
                {
                    let (meta, disk_identity) = {
                        let native = lock(native)?;
                        (native.metadata()?, native.identity()?)
                    };
                    if disk_identity.is_none() {
                        return Err(error(
                            io::ErrorKind::PermissionDenied,
                            "native file identity unavailable",
                        ));
                    }
                    let backend = &self.fs.service.backend;
                    let named = match backend.append_identity(&path) {
                        Some(result) => result.map(|(id, pin)| (Some(id), pin)),
                        None => backend
                            .identity(&path, false)
                            .map(|id| (id, AppendParent::empty())),
                    };
                    let checked = match named {
                        Ok((named, pin)) if same_disk_identity(disk_identity, named) => Some(pin),
                        Ok((None, _)) => {
                            return Err(error(
                                io::ErrorKind::PermissionDenied,
                                "native identity unavailable",
                            ));
                        }
                        Ok(_) => {
                            object.path = None;
                            None
                        }
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {
                            object.path = None;
                            None
                        }
                        Err(e) => return Err(e),
                    };
                    if let Some(pin) = checked {
                        let start = meta.len();
                        let end = start
                            .checked_add(data.len() as u64)
                            .ok_or_else(allocation_oom)?;
                        object.image.base_len = start;
                        object.image.len = start;
                        let identity = object.meta.identity;
                        object.meta = Metadata::disk(meta, disk_identity);
                        object.meta.identity = identity;
                        drop(object);
                        let writable = self.fs.preflight_open(
                            &s,
                            &path,
                            DiskOpenOptions {
                                append: true,
                                ..Default::default()
                            },
                            pin,
                        )?;
                        if let Some(mut writable) = writable
                            && same_disk_identity(disk_identity, writable.identity()?)
                            && writable.metadata()?.len() == start
                        {
                            match writable.write_all(data).and_then(|()| writable.sync_data()) {
                                Ok(()) => {
                                    let mut object = lock(&self.object)?;
                                    object.image.base_len = end;
                                    object.image.len = end;
                                    object.meta.len = end;
                                    object.meta.modified = SystemTime::now();
                                    object.meta.disk = None;
                                    *cursor = end;
                                    return Ok(());
                                }
                                Err(e) => {
                                    let rolled_back = writable
                                        .set_len(start)
                                        .and_then(|()| writable.metadata())
                                        .is_ok_and(|meta| meta.len() == start);
                                    if !rolled_back || !self.fs.bufferable(&e) {
                                        return Err(e);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        self.mutate(None, data, None)?;
        self.sync_data()
    }
    pub fn set_len(&self, size: u64) -> io::Result<()> {
        self.mutate(None, &[], Some(size)).map(|_| ())
    }
    pub fn sync_data(&self) -> io::Result<()> {
        let r = self.fs.recover();
        match r.blocked {
            Some(e)
                if (self.fs.service.best_effort && r.lease_blocked) || !self.fs.bufferable(&e) =>
            {
                Err(e)
            }
            _ => Ok(()),
        }
    }
    pub fn sync_all(&self) -> io::Result<()> {
        self.sync_data()
    }
    pub fn set_permissions(&self, p: Permissions) -> io::Result<()> {
        let mut s = self.fs.state()?;
        self.fs.recover_before(&mut s)?;
        let path = {
            let mut object = lock(&self.object)?;
            if let Some(path) = &object.path
                && !s.pending.iter().any(|p| p.action.touches(path))
                && let Source::Native(native) = &object.image.source
            {
                let held = lock(native)?.identity()?;
                match self.fs.service.backend.identity(path, false) {
                    Ok(named) if same_disk_identity(held, named) => {}
                    Ok(None) => {
                        return Err(error(
                            io::ErrorKind::PermissionDenied,
                            "native identity unavailable",
                        ));
                    }
                    Ok(_) => object.path = None,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => object.path = None,
                    Err(e) => return Err(e),
                }
            }
            object.path.clone()
        };
        if let Some(path) = &path {
            self.fs.authority(path)?;
            self.fs.secure_path(&s, path, false)?;
            Fs::prepare(&mut s, 1)?;
            self.fs.submit(
                &mut s,
                Action::Chmod {
                    path: path.clone(),
                    permissions: p.clone(),
                },
            )
        } else {
            if let Some(lease) = &self.fs.lease {
                lease.check()?;
            }
            Ok(())
        }?;
        let mut object = lock(&self.object)?;
        object.meta.permissions = p;
        object.meta.disk = None;
        object.dirty = true;
        drop(object);
        if let Some(path) = path {
            Fs::entry(&mut s, path, Some(self.object.clone()))?;
        }
        self.fs.rebase(&mut s)?;

        Ok(())
    }
}
impl Read for File {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if !self.read {
            return Err(error(
                io::ErrorKind::PermissionDenied,
                "handle is not readable",
            ));
        }
        let _state = self.fs.state()?;
        let mut cursor = lock(&self.cursor)?;
        let (image, dirty) = {
            let object = lock(&self.object)?;
            (object.image.clone(), object.dirty)
        };
        let n = if !dirty && let Source::Native(file) = &image.source {
            let mut file = lock(file)?;
            file.seek(SeekFrom::Start(*cursor))?;
            file.read(buf)?
        } else {
            image.read_at(*cursor, buf)?
        };
        *cursor += n as u64;
        Ok(n)
    }
}
impl Write for File {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.mutate(None, data, None)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.sync_data()
    }
}
impl Seek for File {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let _state = self.fs.state()?;
        let mut cursor = lock(&self.cursor)?;
        let next = match from {
            SeekFrom::Start(n) => n as i128,
            SeekFrom::Current(n) => *cursor as i128 + n as i128,
            SeekFrom::End(n) => self.metadata_locked()?.len() as i128 + n as i128,
        };
        if !(0..=u64::MAX as i128).contains(&next) {
            return Err(error(io::ErrorKind::InvalidInput, "invalid seek"));
        }
        *cursor = next as u64;
        Ok(*cursor)
    }
}
macro_rules! forward {($($name:ident -> $out:ty;)+)=>{$(pub fn $name<P:AsRef<Path>>(path:P)->io::Result<$out>{global().$name(path)})+};}
forward! {read->Vec<u8>;read_to_string->String;create_dir->();create_dir_all->();create_private_dir_all->();remove_file->();remove_dir->();remove_dir_all->();metadata->Metadata;symlink_metadata->Metadata;read_dir->ReadDir;read_link->PathBuf;canonicalize->PathBuf;try_exists->bool;sync_directory->();require_disk->();}
pub fn write<P: AsRef<Path>, C: AsRef<[u8]>>(path: P, contents: C) -> io::Result<()> {
    global().write(path, contents)
}
pub fn replace<P: AsRef<Path>>(path: P, contents: &[u8]) -> io::Result<()> {
    global().replace(path, contents)
}
pub fn replace_private<P: AsRef<Path>>(path: P, contents: &[u8]) -> io::Result<()> {
    global().replace_private(path, contents)
}
pub fn create_new<P: AsRef<Path>>(path: P, contents: &[u8]) -> io::Result<()> {
    global().create_new(path, contents)
}
pub fn create_new_private<P: AsRef<Path>>(path: P, contents: &[u8]) -> io::Result<()> {
    global().create_new_private(path, contents)
}
pub fn set_permissions<P: AsRef<Path>>(path: P, p: Permissions) -> io::Result<()> {
    global().set_permissions(path, p)
}
pub fn rename<P: AsRef<Path>, Q: AsRef<Path>>(from: P, to: Q) -> io::Result<()> {
    global().rename(from, to)
}
pub fn copy<P: AsRef<Path>, Q: AsRef<Path>>(from: P, to: Q) -> io::Result<u64> {
    global().copy(from, to)
}
pub fn open_beneath<P: AsRef<Path>, Q: AsRef<Path>>(root: P, relative: Q) -> io::Result<File> {
    global().open_beneath(root, relative)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests;

#[derive(Default, Debug)]
pub struct DirBuilder {
    mode: Option<u32>,
}
impl DirBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn mode(&mut self, mode: u32) -> &mut Self {
        self.mode = Some(mode);
        self
    }
    pub fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        match self.mode {
            Some(0o700) => global().mkdir(path.as_ref(), true),
            None => global().create_dir(path),
            Some(_) => Err(error(
                io::ErrorKind::Unsupported,
                "only private directory mode 0700 is supported",
            )),
        }
    }
}
impl std::fmt::Debug for File {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("File")
            .field("read", &self.read)
            .field("write", &self.write)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for Fs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fs").finish_non_exhaustive()
    }
}
