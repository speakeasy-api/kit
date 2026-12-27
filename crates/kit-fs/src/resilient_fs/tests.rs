//! Black-box fault injection around the production disk backend.
use super::*;
use std::fs as native;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Point {
    Open,
    Write,
    Sync,
    SyncData,
    SyncAll,
    Rename,
    Mkdir,
    DirectorySync,
    Chmod,
    Remove,
    #[cfg(unix)]
    Canonicalize,
    #[cfg(unix)]
    PublishAfterMiss,
    ProbeCollision,
    ProbeSwap,
    #[cfg(unix)]
    PinnedOpenSwap,
    Read,
    Seek,
    Metadata,
    Identity,
    AfterWrite,
    AfterRename,
    LeaseCheck,
    FileDrop,
}
type PausedFault = (Point, Arc<std::sync::Barrier>, Arc<std::sync::Barrier>);

#[derive(Default)]
struct Faults(
    Mutex<Vec<(Point, i32)>>,
    AtomicUsize,
    AtomicUsize,
    Mutex<Option<PausedFault>>,
);
impl Faults {
    fn pause_at(&self, point: Point) {
        let pause = {
            let mut armed = self.3.lock().unwrap();
            if armed.as_ref().is_some_and(|(p, _, _)| *p == point) {
                armed.take()
            } else {
                None
            }
        };
        if let Some((_, entered, resume)) = pause {
            entered.wait();
            resume.wait();
        }
    }
    fn arm_panic(&self, point: Point) {
        self.2.store(point as usize + 1, Ordering::SeqCst);
    }
    fn panic_at(&self, point: Point) {
        if self
            .2
            .compare_exchange(point as usize + 1, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            panic!("backend panic at {point:?}");
        }
    }
    fn arm(&self, point: Point, code: i32) {
        self.arm_many(&[(point, code)]);
    }
    fn arm_many(&self, faults: &[(Point, i32)]) {
        *self.0.lock().unwrap() = faults.to_vec();
    }
    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
    fn check(&self, point: Point) -> io::Result<()> {
        match self.0.lock().unwrap().iter().find(|(p, _)| *p == point) {
            Some((_, code)) => Err(io::Error::from_raw_os_error(*code)),
            None => Ok(()),
        }
    }
}
struct Injected {
    disk: DiskBackend,
    faults: Arc<Faults>,
}
struct InjectedFile {
    disk: Box<dyn BackendFile>,
    faults: Arc<Faults>,
    wrote_prefix: bool,
}
impl Read for InjectedFile {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        let n = self.disk.read(b)?;
        self.faults.pause_at(Point::Read);
        self.faults.panic_at(Point::Read);
        self.faults.check(Point::Read)?;
        Ok(n)
    }
}
impl Seek for InjectedFile {
    fn seek(&mut self, p: SeekFrom) -> io::Result<u64> {
        let position = self.disk.seek(p)?;
        self.faults.panic_at(Point::Seek);
        self.faults.check(Point::Seek)?;
        Ok(position)
    }
}
impl Write for InjectedFile {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.faults.pause_at(Point::Write);
        if self.faults.check(Point::Write).is_err() && !b.is_empty() {
            if self.wrote_prefix {
                self.faults.check(Point::Write)?;
            }
            self.wrote_prefix = true;
            return self.disk.write(&b[..b.len().min(3)]);
        }
        let n = self.disk.write(b)?;
        self.faults.panic_at(Point::AfterWrite);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.disk.flush()
    }
}
impl BackendFile for InjectedFile {
    fn identity(&self) -> io::Result<Option<FileIdentity>> {
        self.faults.check(Point::Identity)?;
        self.disk.identity()
    }
    fn metadata(&self) -> io::Result<native::Metadata> {
        self.faults.pause_at(Point::Identity);
        let meta = self.disk.metadata()?;
        self.faults.panic_at(Point::Metadata);
        self.faults.check(Point::Metadata)?;
        Ok(meta)
    }
    fn set_len(&self, n: u64) -> io::Result<()> {
        self.disk.set_len(n)
    }
    fn sync_data(&self) -> io::Result<()> {
        self.faults.check(Point::SyncData)?;
        self.faults.check(Point::Sync)?;
        self.disk.sync_data()
    }
    fn sync_all(&self) -> io::Result<()> {
        self.faults.check(Point::SyncAll)?;
        self.faults.check(Point::Sync)?;
        self.disk.sync_all()
    }
    fn set_permissions(&self, p: Permissions) -> io::Result<()> {
        self.disk.set_permissions(p)
    }
}
impl Drop for InjectedFile {
    fn drop(&mut self) {
        self.faults.panic_at(Point::FileDrop);
    }
}
struct InjectedLease {
    disk: Box<dyn BackendLease>,
    faults: Arc<Faults>,
}
impl BackendLease for InjectedLease {
    fn check(&self) -> io::Result<()> {
        self.disk.check()?;
        self.faults.pause_at(Point::LeaseCheck);
        self.faults.panic_at(Point::LeaseCheck);
        self.faults.check(Point::LeaseCheck)
    }
}
impl Backend for Injected {
    #[cfg(unix)]
    fn missing_without_links(&self, path: &Path) -> bool {
        let missing =
            self.faults.check(Point::Canonicalize).is_ok() && self.disk.missing_without_links(path);
        if missing && self.faults.check(Point::PublishAfterMiss).is_err() {
            let parent = path.parent().unwrap();
            native::rename(parent.with_extension("next"), parent).unwrap();
        }
        missing
    }
    #[cfg(unix)]
    fn read_sidecar_snapshot(
        &self,
        source: &Path,
        preferred: &std::ffi::OsStr,
        alternate: Option<&std::ffi::OsStr>,
    ) -> Option<(Sidecar, std::time::SystemTime)> {
        self.disk
            .read_sidecar_snapshot(source, preferred, alternate)
    }
    #[cfg(unix)]
    fn preflight_write(&self, path: &Path, _: &DiskOpenOptions) -> io::Result<WritePreflight> {
        use std::os::unix::fs::PermissionsExt;
        if let Err(error) = self.faults.check(Point::PinnedOpenSwap) {
            let parent = path.parent().unwrap();
            native::rename(parent, parent.with_extension("moved"))?;
            native::create_dir(parent)?;
            native::write(path, b"replacement")?;
            native::set_permissions(path, Permissions::from_mode(0o400))?;
            return Ok(WritePreflight::Existing(Err(error)));
        }
        Ok(WritePreflight::Fallback)
    }
    fn identity(&self, path: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
        self.disk.identity(path, follow)
    }
    fn open(&self, p: &Path, o: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
        if o.write || o.append {
            self.faults.check(Point::Open)?;
        }
        let probe = p
            .file_name()
            .is_some_and(|n| n.to_string_lossy().starts_with(".kit-mode-"));
        if probe {
            self.faults.1.fetch_add(1, Ordering::Relaxed);
            self.faults.check(Point::ProbeCollision)?;
        }
        let disk = self.disk.open(p, o)?;
        if probe && self.faults.check(Point::ProbeSwap).is_err() {
            native::rename(p, p.with_extension("held")).unwrap();
            native::write(p, b"replacement").unwrap();
        }
        Ok(Box::new(InjectedFile {
            disk,
            faults: self.faults.clone(),
            wrote_prefix: false,
        }))
    }
    fn metadata(&self, p: &Path, follow: bool) -> io::Result<native::Metadata> {
        self.faults.panic_at(Point::Metadata);
        self.faults.pause_at(Point::Metadata);
        self.disk.metadata(p, follow)
    }
    fn read_dir(&self, p: &Path) -> io::Result<Vec<DiskEntry>> {
        self.disk.read_dir(p)
    }
    fn read_link(&self, p: &Path) -> io::Result<PathBuf> {
        self.disk.read_link(p)
    }
    fn canonicalize(&self, p: &Path) -> io::Result<PathBuf> {
        #[cfg(unix)]
        self.faults.check(Point::Canonicalize)?;
        self.disk.canonicalize(p)
    }
    fn create_dir(&self, p: &Path, private: bool) -> io::Result<()> {
        self.faults.check(Point::Mkdir)?;
        self.disk.create_dir(p, private)
    }
    fn remove_file(&self, p: &Path) -> io::Result<()> {
        self.faults.check(Point::Remove)?;
        self.disk.remove_file(p)
    }
    fn remove_dir(&self, p: &Path) -> io::Result<()> {
        self.disk.remove_dir(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.faults.check(Point::Rename)?;
        self.disk.rename(a, b)?;
        self.faults.panic_at(Point::AfterRename);
        self.faults.pause_at(Point::AfterRename);
        Ok(())
    }
    fn rename_no_replace(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.faults.check(Point::Rename)?;
        self.disk.rename_no_replace(a, b)?;
        self.faults.panic_at(Point::AfterRename);
        self.faults.pause_at(Point::AfterRename);
        Ok(())
    }
    fn set_permissions(&self, p: &Path, mode: Permissions) -> io::Result<()> {
        self.faults.check(Point::Chmod)?;
        self.disk.set_permissions(p, mode)
    }
    fn sync_directory(&self, p: &Path) -> io::Result<()> {
        self.faults.check(Point::DirectorySync)?;
        self.disk.sync_directory(p)
    }
    fn acquire_lease(&self, r: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
        Ok(Box::new(InjectedLease {
            disk: self.disk.acquire_lease(r)?,
            faults: self.faults.clone(),
        }))
    }
    fn open_beneath(&self, root: &Path, p: &Path) -> io::Result<Box<dyn BackendFile>> {
        self.disk.open_beneath(root, p)
    }
}

#[cfg(unix)]
#[test]
fn optional_config_rechecks_the_name_after_a_descriptor_miss() {
    let fixture = Fixture::new();
    let root = native::canonicalize(&fixture.root).unwrap();
    native::create_dir(root.join("current")).unwrap();
    native::create_dir(root.join("current.next")).unwrap();
    native::write(root.join("current.next/config"), b"published").unwrap();
    fixture.faults.arm(Point::PublishAfterMiss, libc::ENOENT);
    let bytes =
        crate::config_files::read_optional_in(&fixture.fs, &root.join("current/config")).unwrap();
    assert_eq!(bytes.unwrap(), b"published");
}

#[cfg(unix)]
#[test]
fn absent_config_keeps_backend_denials() {
    let fixture = Fixture::new();
    let path = fixture.path("config.toml");
    fixture.faults.arm(Point::Canonicalize, libc::EACCES);
    assert_eq!(
        crate::config_files::read_optional_in(&fixture.fs, &path)
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
}

#[cfg(unix)]
#[test]
fn config_reads_buffered_contents_despite_disk_miss() {
    let fixture = Fixture::new();
    let path = native::canonicalize(&fixture.root)
        .unwrap()
        .join("config.toml");
    fixture.faults.arm(Point::Open, libc::ENOSPC);
    fixture.fs.write(&path, b"pending").unwrap();
    assert!(!path.exists());
    assert_eq!(
        crate::config_files::read_optional_in(&fixture.fs, &path)
            .unwrap()
            .unwrap(),
        b"pending"
    );
    fixture.settle();
    assert_eq!(native::read(path).unwrap(), b"pending");
}

#[cfg(unix)]
#[test]
fn disk_ready_resolution_respects_backend_denials_for_existing_paths() {
    let fixture = Fixture::new();
    let path = fixture.root.join("skill");
    native::create_dir(&path).unwrap();
    fixture.faults.arm(Point::Canonicalize, libc::EACCES);
    assert_eq!(
        fixture
            .fs
            .canonicalize_disk_ready(&path)
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    fixture.faults.clear();
    assert_eq!(
        fixture.fs.canonicalize_disk_ready(&path).unwrap(),
        native::canonicalize(&path).unwrap()
    );
}

struct Fixture {
    root: PathBuf,
    fs: Fs,
    faults: Arc<Faults>,
}
impl Fixture {
    fn new() -> Self {
        Self::budget(1024 * 1024, 4096)
    }
    fn budget(bytes: usize, ops: usize) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "kit-resilient-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        native::create_dir(&root).unwrap();
        let faults = Arc::new(Faults::default());
        let fs = Fs::with_budget(
            Arc::new(Injected {
                disk: DiskBackend,
                faults: faults.clone(),
            }),
            bytes,
            ops,
        );
        Self { root, fs, faults }
    }
    fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }
    fn settle(&self) {
        self.faults.clear();
        self.fs.require_disk(&self.root).unwrap();
        let report = self.fs.recover();
        assert_eq!(report.remaining_operations, 0);
        assert!(report.blocked.is_none());
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = native::remove_dir_all(&self.root);
    }
}
fn names(fs: &Fs, p: &Path) -> Vec<OsString> {
    let mut names: Vec<_> = fs
        .read_dir(p)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[test]
#[cfg(unix)]
fn capacity_at_each_commit_stage_is_accepted_but_not_durable() {
    for code in [libc::ENOSPC, libc::EDQUOT] {
        for point in [
            Point::Open,
            Point::Write,
            Point::Sync,
            Point::Rename,
            Point::DirectorySync,
        ] {
            let t = Fixture::new();
            let p = t.path("value");
            native::write(&p, b"old disk content").unwrap();
            t.faults.arm(point, code);
            t.fs.replace(&p, b"complete replacement bytes").unwrap();
            assert_eq!(
                t.fs.read(&p).unwrap(),
                b"complete replacement bytes",
                "{point:?}"
            );
            for _ in 0..3 {
                let r = t.fs.recover();
                assert!(r.remaining_operations > 0, "{point:?}");
                assert_eq!(r.blocked.unwrap().raw_os_error(), Some(code));
                assert_eq!(
                    t.fs.require_disk(&p).unwrap_err().raw_os_error(),
                    Some(code)
                );
            }
            t.settle();
            assert_eq!(native::read(&p).unwrap(), b"complete replacement bytes");
            let disk_names: Vec<_> = native::read_dir(&t.root)
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect();
            assert_eq!(
                disk_names,
                vec![OsString::from("value")],
                "temporary file leaked at {point:?}"
            );
        }
    }
}

#[test]
#[cfg(unix)]
fn handles_close_reopen_append_seek_clone_and_truncate_during_outage() {
    let t = Fixture::new();
    let p = t.path("log");
    t.faults.arm(Point::Open, libc::ENOSPC);
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open_in(&t.fs, &p)
        .unwrap();
    f.write_all(b"abcdef").unwrap();
    f.sync_data().unwrap();
    f.seek(SeekFrom::Start(2)).unwrap();
    let mut clone = f.try_clone().unwrap();
    clone.write_all(b"XY").unwrap();
    assert_eq!(f.stream_position().unwrap(), 4);
    drop(clone);
    drop(f);
    assert_eq!(t.fs.read(&p).unwrap(), b"abXYef");
    let mut append = OpenOptions::new().append(true).open_in(&t.fs, &p).unwrap();
    append.seek(SeekFrom::Start(0)).unwrap();
    append.write_all(b"!").unwrap();
    append.sync_all().unwrap();
    drop(append);
    assert_eq!(t.fs.read(&p).unwrap(), b"abXYef!");
    let f = OpenOptions::new().write(true).open_in(&t.fs, &p).unwrap();
    f.set_len(4).unwrap();
    f.set_len(6).unwrap();
    drop(f);
    assert_eq!(t.fs.read(&p).unwrap(), b"abXY\0\0");
    t.settle();
    assert_eq!(native::read(&p).unwrap(), b"abXY\0\0");
    let mut f = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open_in(&t.fs, &p)
        .unwrap();
    f.write_all(b"new").unwrap();
    drop(f);
    t.settle();
    assert_eq!(native::read(&p).unwrap(), b"new");
}

#[test]
#[cfg(unix)]
fn overlay_directory_tree_rename_delete_and_recreate() {
    let t = Fixture::new();
    for code in [libc::ENOSPC, libc::EDQUOT] {
        t.faults.arm(Point::Mkdir, code);
        let a = t.path("a");
        let b = t.path("b");
        t.fs.create_dir_all(a.join("nested")).unwrap();
        t.fs.write(a.join("nested/one"), b"one").unwrap();
        t.fs.write(a.join("two"), b"two").unwrap();
        assert!(!a.exists());
        assert!(t.fs.metadata(&a).unwrap().is_dir());
        assert_eq!(
            names(&t.fs, &a),
            vec![OsString::from("nested"), OsString::from("two")]
        );
        t.fs.rename(&a, &b).unwrap();
        assert!(!t.fs.try_exists(&a).unwrap());
        assert_eq!(t.fs.read(b.join("nested/one")).unwrap(), b"one");
        t.fs.remove_file(b.join("two")).unwrap();
        t.fs.write(b.join("two"), b"reborn").unwrap();
        t.fs.remove_dir_all(b.join("nested")).unwrap();
        t.fs.create_dir(b.join("nested")).unwrap();
        t.fs.write(b.join("nested/new"), b"new").unwrap();
        t.settle();
        assert!(!a.exists());
        assert_eq!(native::read(b.join("two")).unwrap(), b"reborn");
        assert!(!b.join("nested/one").exists());
        assert_eq!(native::read(b.join("nested/new")).unwrap(), b"new");
        t.fs.remove_dir_all(&b).unwrap();
        t.settle();
        assert!(!b.exists());
    }
}

#[test]
#[cfg(unix)]
fn noncapacity_errors_are_not_reported_as_success() {
    for code in [libc::EACCES, libc::EIO, libc::EROFS] {
        for point in [
            Point::Open,
            Point::Write,
            Point::Sync,
            Point::Rename,
            Point::DirectorySync,
            Point::Mkdir,
        ] {
            let t = Fixture::new();
            t.faults.arm(point, code);
            let result = if point == Point::Mkdir {
                t.fs.create_dir(t.path("dir"))
            } else {
                t.fs.replace(t.path("file"), b"long enough for partial write")
            };
            if point == Point::DirectorySync {
                assert!(result.is_ok());
                assert!(t.fs.recover().blocked.is_some());
            } else {
                assert_eq!(result.unwrap_err().raw_os_error(), Some(code), "{point:?}");
            }
        }
    }
}

#[test]
#[cfg(unix)]
fn private_modes_survive_fallback_and_recovery() {
    use std::os::unix::fs::PermissionsExt;
    let t = Fixture::new();
    t.faults.arm(Point::Mkdir, libc::EDQUOT);
    let dir = t.path("private");
    let p = dir.join("secret");
    t.fs.create_private_dir_all(&dir).unwrap();
    t.fs.replace_private(&p, b"secret").unwrap();
    assert_eq!(
        t.fs.metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        t.fs.metadata(&p).unwrap().permissions().mode() & 0o777,
        0o600
    );
    t.settle();
    assert_eq!(
        native::metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        native::metadata(&p).unwrap().permissions().mode() & 0o777,
        0o600
    );
    native::set_permissions(&p, Permissions::from_mode(0o640)).unwrap();
    let fs = Fs::new(Arc::new(DiskBackend));
    fs.replace(&p, b"updated").unwrap();
    fs.require_disk(&p).unwrap();
    assert_eq!(
        native::metadata(&p).unwrap().permissions().mode() & 0o777,
        0o640
    );
}

#[test]
#[cfg(unix)]
fn budgets_reject_without_losing_previously_accepted_data() {
    for (bytes, ops) in [(16, 100), (1024, 1)] {
        let t = Fixture::budget(bytes, ops);
        t.faults.arm(Point::Open, libc::ENOSPC);
        let p = t.path("accepted");
        t.fs.replace(&p, b"kept").unwrap();
        let rejected = t.path("rejected");
        let payload = vec![b'x'; if bytes == 16 { 32 } else { 4 }];
        assert_eq!(
            t.fs.replace(&rejected, &payload).unwrap_err().kind(),
            io::ErrorKind::OutOfMemory
        );
        assert_eq!(t.fs.read(&p).unwrap(), b"kept");
        assert!(!t.fs.try_exists(&rejected).unwrap());
        t.settle();
        assert_eq!(native::read(&p).unwrap(), b"kept");
        assert!(!rejected.exists());
    }
}

#[test]
fn open_modes_reject_invalid_access_and_exclusive_recreation() {
    let t = Fixture::new();
    let p = t.path("file");
    assert!(OpenOptions::new().open_in(&t.fs, &p).is_err());
    assert!(
        OpenOptions::new()
            .read(true)
            .create(true)
            .open_in(&t.fs, &p)
            .is_err()
    );
    t.fs.write(&p, b"contents").unwrap();
    assert_eq!(
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open_in(&t.fs, &p)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    let mut read = t.fs.open(&p).unwrap();
    assert!(read.write_all(b"bad").is_err());
    assert!(read.set_len(0).is_err());
    let mut write = OpenOptions::new().write(true).open_in(&t.fs, &p).unwrap();
    assert!(write.read(&mut [0]).is_err());
    assert_eq!(t.fs.read(&p).unwrap(), b"contents");
}

#[test]
#[cfg(unix)]
fn pending_work_retains_native_lease_until_recovery() {
    let t = Fixture::new();
    let lock_path = t.path("owner.lock");
    let lease =
        t.fs.acquire_lease(&lock_path, &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = t.fs.guarded(&lease).unwrap();
    assert!(Fs::new(Arc::new(DiskBackend)).guarded(&lease).is_err());
    t.faults.arm(Point::Open, libc::ENOSPC);
    guarded
        .replace(t.path("value"), b"owned pending bytes")
        .unwrap();
    drop(guarded);
    drop(lease);
    assert!(lock_path.exists());
    let competitor = Fs::new(Arc::new(DiskBackend));
    assert!(
        competitor
            .acquire_lease(&lock_path, &t.root, LeaseMode::ExistingOrNew)
            .is_err()
    );
    t.settle();
    assert_eq!(
        native::read(t.path("value")).unwrap(),
        b"owned pending bytes"
    );
    assert!(!lock_path.exists());
    let next = competitor
        .acquire_lease(&lock_path, &t.root, LeaseMode::CreateNew)
        .unwrap();
    drop(next);
    assert!(!lock_path.exists());
}

#[test]
#[cfg(unix)]
fn changed_lease_identity_blocks_replay_and_does_not_unlink_replacement() {
    let t = Fixture::new();
    let lock_path = t.path("owner.lock");
    let lease =
        t.fs.acquire_lease(&lock_path, &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = t.fs.guarded(&lease).unwrap();
    t.faults.arm(Point::Open, libc::ENOSPC);
    guarded
        .replace(t.path("value"), b"must not replay")
        .unwrap();
    native::rename(&lock_path, t.path("old.lock")).unwrap();
    native::write(&lock_path, b"different owner").unwrap();
    t.faults.clear();
    let r = t.fs.recover();
    assert!(r.remaining_operations > 0);
    assert!(r.blocked.is_some());
    assert!(t.fs.require_disk(t.path("value")).is_err());
    assert!(!t.path("value").exists());
    drop(guarded);
    drop(lease);
    assert_eq!(native::read(&lock_path).unwrap(), b"different owner");
}

#[test]
#[cfg(unix)]
fn open_handle_tracks_rename_but_not_deleted_path_recreation() {
    let t = Fixture::new();
    let a = t.path("a");
    let b = t.path("b");
    t.fs.write(&a, b"original").unwrap();
    let mut held = OpenOptions::new()
        .read(true)
        .write(true)
        .open_in(&t.fs, &a)
        .unwrap();
    t.faults.arm(Point::Rename, libc::ENOSPC);
    t.fs.rename(&a, &b).unwrap();
    held.seek(SeekFrom::Start(0)).unwrap();
    held.write_all(b"renamed!").unwrap();
    assert_eq!(t.fs.read(&b).unwrap(), b"renamed!");
    t.fs.remove_file(&b).unwrap();
    t.fs.write(&b, b"replacement").unwrap();
    held.seek(SeekFrom::Start(0)).unwrap();
    let mut old = Vec::new();
    held.read_to_end(&mut old).unwrap();
    assert_eq!(old, b"renamed!");
    held.seek(SeekFrom::Start(0)).unwrap();
    held.write_all(b"detached").unwrap();
    assert_eq!(t.fs.read(&b).unwrap(), b"replacement");
    drop(held);
    t.settle();
    assert!(!a.exists());
    assert_eq!(native::read(&b).unwrap(), b"replacement");
}

#[test]
#[cfg(unix)]
fn dropping_service_releases_pending_lease_without_claiming_durability() {
    let t = Fixture::new();
    let fs = Fs::new(Arc::new(Injected {
        disk: DiskBackend,
        faults: t.faults.clone(),
    }));
    let lock_path = t.path("owner.lock");
    let lease = fs
        .acquire_lease(&lock_path, &t.root, LeaseMode::CreateNew)
        .unwrap();
    let guarded = fs.guarded(&lease).unwrap();
    t.faults.arm(Point::Open, libc::EDQUOT);
    guarded.replace(t.path("pending"), b"memory only").unwrap();
    drop(lease);
    drop(guarded);
    assert!(lock_path.exists());
    drop(fs);
    assert!(!lock_path.exists());
    assert!(!t.path("pending").exists());
}

#[test]
#[cfg(unix)]
fn secure_beneath_checks_disk_links_even_for_memory_entries() {
    use std::os::unix::fs::symlink;
    let t = Fixture::new();
    native::create_dir(t.path("dir")).unwrap();
    native::write(t.path("dir/disk"), b"disk").unwrap();
    let mut f = t.fs.open_beneath(&t.root, "dir/disk").unwrap();
    let mut data = String::new();
    f.read_to_string(&mut data).unwrap();
    assert_eq!(data, "disk");
    t.faults.arm(Point::Open, libc::ENOSPC);
    t.fs.write(t.path("dir/memory"), b"memory").unwrap();
    assert!(t.fs.open_beneath(&t.root, "dir/memory").is_ok());
    native::rename(t.path("dir"), t.path("moved")).unwrap();
    symlink(t.path("moved"), t.path("dir")).unwrap();
    assert!(t.fs.open_beneath(&t.root, "dir/memory").is_err());
    assert!(t.fs.open_beneath(&t.root, "dir/disk").is_err());
    assert!(t.fs.open_beneath(&t.root, "../outside").is_err());
}

#[test]
#[cfg(unix)]
fn directory_sync_failure_keeps_namespace_and_retry_stages() {
    let t = Fixture::new();
    t.faults.arm(Point::DirectorySync, libc::ENOSPC);
    t.fs.create_dir(t.path("dir")).unwrap();
    assert!(t.fs.metadata(t.path("dir")).unwrap().is_dir());
    assert!(t.fs.recover().blocked.is_some());
    t.settle();
    t.faults.arm(Point::DirectorySync, libc::ENOSPC);
    t.fs.remove_dir(t.path("dir")).unwrap();
    assert!(!t.fs.try_exists(t.path("dir")).unwrap());
    assert!(t.fs.recover().blocked.is_some());
    t.settle();
    assert!(!t.path("dir").exists());
}

#[test]
#[cfg(unix)]
fn rejected_capacity_payload_does_not_publish_and_orphans_remain_budgeted() {
    let t = Fixture::new();
    let fs = Fs::with_budget(
        Arc::new(Injected {
            disk: DiskBackend,
            faults: t.faults.clone(),
        }),
        32,
        16,
    );
    fs.write(t.path("old"), b"12345678").unwrap();
    let held = fs.open(t.path("old")).unwrap();
    fs.remove_file(t.path("old")).unwrap();
    fs.recover();
    assert_eq!(fs.status().retained_bytes, 0); // healthy detached descriptor is streaming
    t.faults.arm(Point::Open, libc::ENOSPC);
    assert_eq!(
        fs.write(t.path("large"), [0; 20]).unwrap_err().kind(),
        io::ErrorKind::OutOfMemory
    );
    assert!(!fs.try_exists(t.path("large")).unwrap());
    assert!(fs.status().exhausted);
    drop(held);
    fs.recover();
    assert_eq!(fs.status().retained_bytes, 0);
}

#[test]
#[cfg(unix)]
fn noncapacity_partial_image_is_abandoned_not_replayed() {
    let t = Fixture::new();
    t.fs.write(t.path("value"), b"old").unwrap();
    t.faults.arm(Point::Write, libc::EIO);
    assert_eq!(
        t.fs.write(t.path("value"), b"not accepted")
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EIO)
    );
    assert_eq!(t.fs.read(t.path("value")).unwrap(), b"old");
    assert_eq!(t.fs.status().pending_operations, 0);
    t.settle();
    assert_eq!(native::read(t.path("value")).unwrap(), b"old");
    assert_eq!(names(&t.fs, &t.root), vec![OsString::from("value")]);
}

#[test]
#[cfg(unix)]
fn bounded_recovery_does_not_discard_later_work() {
    let t = Fixture::new();
    t.faults.arm(Point::Open, libc::ENOSPC);
    for index in 0..80 {
        t.fs.write(t.path(&format!("item-{index}")), [index as u8])
            .unwrap();
    }
    assert_eq!(t.fs.status().pending_operations, 80);
    t.faults.clear();
    let first = t.fs.recover();
    assert_eq!(first.completed_operations, 64);
    assert_eq!(first.remaining_operations, 16);
    assert!(first.blocked.is_none());
    let second = t.fs.recover();
    assert_eq!(second.completed_operations, 16);
    assert_eq!(second.remaining_operations, 0);
    assert_eq!(t.fs.recover().completed_operations, 0);
    for index in 0..80 {
        assert_eq!(
            native::read(t.path(&format!("item-{index}"))).unwrap(),
            [index as u8]
        );
    }
}

#[test]
#[cfg(unix)]
fn temporary_images_are_not_namespace_entries() {
    let t = Fixture::new();
    t.faults.arm(Point::Write, libc::ENOSPC);
    t.fs.write(t.path("visible"), b"intended complete contents")
        .unwrap();
    assert_eq!(names(&t.fs, &t.root), vec![OsString::from("visible")]);
    assert_eq!(
        t.fs.read(t.path("visible")).unwrap(),
        b"intended complete contents"
    );
    t.settle();
}

#[test]
fn healthy_large_files_and_directory_renames_do_not_use_fallback_budget() {
    let t = Fixture::new();
    native::create_dir(t.path("large-dir")).unwrap();
    let path = t.path("large-dir/file");
    let native_file = native::File::create(&path).unwrap();
    native_file.set_len(4 * 1024 * 1024).unwrap();
    drop(native_file);
    let fs = Fs::with_budget(Arc::new(DiskBackend), 16, 1);
    let mut old = fs.open(&path).unwrap();
    old.seek(SeekFrom::End(-1)).unwrap();
    assert_eq!(old.read(&mut [1]).unwrap(), 1);
    let secure = fs.open_beneath(t.path("large-dir"), "file").unwrap();
    assert_eq!(secure.metadata().unwrap().len(), 4 * 1024 * 1024);
    fs.rename(t.path("large-dir"), t.path("moved")).unwrap();
    let mut writer = OpenOptions::new()
        .append(true)
        .open_in(&fs, t.path("moved/file"))
        .unwrap();
    writer.write_all(b"tail").unwrap();
    assert_eq!(writer.metadata().unwrap().len(), 4 * 1024 * 1024 + 4);
    assert_eq!(fs.status().retained_bytes, 0);
    assert!(!fs.status().exhausted);
    fs.write(t.path("new-large"), [7u8; 8192]).unwrap();
    assert_eq!(fs.status().retained_bytes, 0);
}

#[test]
fn fresh_reads_do_not_use_clean_live_handle_cache() {
    let t = Fixture::new();
    t.fs.write(t.path("value"), b"old").unwrap();
    let mut held = t.fs.open(t.path("value")).unwrap();
    native::write(t.path("replacement"), b"new and longer").unwrap();
    native::rename(t.path("replacement"), t.path("value")).unwrap();
    assert_eq!(t.fs.read(t.path("value")).unwrap(), b"new and longer");
    let mut old = String::new();
    held.read_to_string(&mut old).unwrap();
    assert_eq!(old, "old");
    assert_eq!(t.fs.metadata(t.path("value")).unwrap().len(), 14);
}

#[test]
#[cfg(unix)]
fn dirty_lease_handoff_reopens_but_rejects_live_callers() {
    let t = Fixture::new();
    let lock_path = t.path("session.lock");
    let lease =
        t.fs.acquire_lease(&lock_path, &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = t.fs.guarded(&lease).unwrap();
    let mut writer = OpenOptions::new()
        .append(true)
        .create(true)
        .private(true)
        .open_in(&guarded, t.path("session"))
        .unwrap();
    writer.write_all(b"first\n").unwrap();
    t.faults.arm(Point::Open, libc::ENOSPC);
    writer.write_all(b"second\n").unwrap();
    assert_eq!(
        t.fs.acquire_lease(&lock_path, &t.root, LeaseMode::ExistingOrNew)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    drop(lease);
    drop(guarded);
    assert_eq!(
        t.fs.acquire_lease(&lock_path, &t.root, LeaseMode::ExistingOrNew)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    drop(writer);
    let resumed =
        t.fs.acquire_lease(&lock_path, &t.root, LeaseMode::ExistingOrNew)
            .unwrap();
    let guarded = t.fs.guarded(&resumed).unwrap();
    assert_eq!(guarded.read(t.path("session")).unwrap(), b"first\nsecond\n");
    let mut writer = OpenOptions::new()
        .append(true)
        .open_in(&guarded, t.path("session"))
        .unwrap();
    writer.write_all(b"third\n").unwrap();
    drop(writer);
    drop(guarded);
    drop(resumed);
    t.settle();
    assert_eq!(
        native::read(t.path("session")).unwrap(),
        b"first\nsecond\nthird\n"
    );
    assert!(!lock_path.exists());
}

#[test]
#[cfg(unix)]
fn large_native_baseline_accepts_small_bounded_delta() {
    let t = Fixture::new();
    let path = t.path("large");
    let file = native::File::create(&path).unwrap();
    file.set_len(1024 * 1024).unwrap();
    drop(file);
    let fs = Fs::with_budget(
        Arc::new(Injected {
            disk: DiskBackend,
            faults: t.faults.clone(),
        }),
        64,
        16,
    );
    let mut writer = OpenOptions::new().append(true).open_in(&fs, &path).unwrap();
    t.faults.arm(Point::Write, libc::ENOSPC);
    writer.write_all(b"delta").unwrap();
    drop(writer);
    assert!(fs.status().retained_bytes <= 64);
    let mut read = fs.open(&path).unwrap();
    read.seek(SeekFrom::End(-5)).unwrap();
    let mut tail = [0; 5];
    read.read_exact(&mut tail).unwrap();
    assert_eq!(&tail, b"delta");
    drop(read);
    t.faults.clear();
    fs.require_disk(&path).unwrap();
    assert_eq!(native::metadata(&path).unwrap().len(), 1024 * 1024 + 5);
}

#[test]
#[cfg(unix)]
fn rejected_delta_does_not_replay_or_advance_cursor() {
    let t = Fixture::new();
    t.fs.write(t.path("value"), b"old").unwrap();
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open_in(&t.fs, t.path("value"))
        .unwrap();
    t.faults.arm(Point::Write, libc::EIO);
    assert!(file.write_all(b"rejected delta").is_err());
    assert_eq!(file.stream_position().unwrap(), 0);
    assert_eq!(t.fs.status().pending_operations, 0);
    assert_eq!(t.fs.read(t.path("value")).unwrap(), b"old");
    t.settle();
    assert_eq!(native::read(t.path("value")).unwrap(), b"old");
}

#[test]
#[cfg(unix)]
fn recovery_does_not_truncate_a_replaced_or_hardlinked_temp() {
    use std::os::unix::fs::PermissionsExt;
    for hardlink in [false, true] {
        let t = Fixture::new();
        t.faults.arm(Point::Write, libc::ENOSPC);
        t.fs.write(t.path("value"), b"accepted data longer than prefix")
            .unwrap();
        let temp = native::read_dir(&t.root)
            .unwrap()
            .map(Result::unwrap)
            .find(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(".kit-resilient-")
            })
            .unwrap()
            .path();
        if hardlink {
            native::hard_link(&temp, t.path("linked")).unwrap();
        } else {
            native::remove_file(&temp).unwrap();
            native::write(&temp, b"other owner").unwrap();
            native::set_permissions(&temp, Permissions::from_mode(0o600)).unwrap();
        }
        let before = native::read(&temp).unwrap();
        t.faults.clear();
        assert_eq!(
            t.fs.recover().blocked.unwrap().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(native::read(&temp).unwrap(), before);
        assert_eq!(
            t.fs.read(t.path("value")).unwrap(),
            b"accepted data longer than prefix"
        );
    }
}

#[test]
#[cfg(unix)]
fn missing_suffix_under_alias_survives_buffering_and_recovery() {
    let t = Fixture::new();
    native::create_dir(t.path("actual")).unwrap();
    std::os::unix::fs::symlink(t.path("actual"), t.path("alias")).unwrap();
    t.faults.arm(Point::Mkdir, libc::ENOSPC);
    t.fs.create_dir_all(t.path("alias/a/b")).unwrap();
    t.fs.write(t.path("alias/a/b/file"), b"value").unwrap();
    assert_eq!(t.fs.read(t.path("actual/a/b/file")).unwrap(), b"value");
    t.settle();
    assert_eq!(native::read(t.path("actual/a/b/file")).unwrap(), b"value");
    assert_eq!(t.fs.read(t.path("alias/a/b/file")).unwrap(), b"value");
}

#[test]
#[cfg(unix)]
fn renamed_directory_redirects_follow_partially_completed_recovery() {
    let t = Fixture::new();
    native::create_dir(t.path("a")).unwrap();
    native::write(t.path("a/child"), b"unchanged baseline").unwrap();
    t.faults.arm(Point::Rename, libc::ENOSPC);
    t.fs.rename(t.path("a"), t.path("b")).unwrap();
    t.fs.rename(t.path("b"), t.path("c")).unwrap();
    assert_eq!(t.fs.read(t.path("c/child")).unwrap(), b"unchanged baseline");
    t.faults.arm(Point::DirectorySync, libc::ENOSPC);
    assert!(t.fs.recover().blocked.is_some());
    assert_eq!(t.fs.read(t.path("c/child")).unwrap(), b"unchanged baseline");
    t.settle();
    assert_eq!(
        native::read(t.path("c/child")).unwrap(),
        b"unchanged baseline"
    );
}

#[test]
#[cfg(unix)]
fn public_directory_entries_preserve_symlink_alias_spelling() {
    use std::os::unix::fs::symlink;
    let t = Fixture::new();
    native::create_dir(t.path("actual")).unwrap();
    native::write(t.path("actual/disk"), b"disk").unwrap();
    symlink(t.path("actual"), t.path("alias")).unwrap();
    // Use an alias in an ancestor, as /var -> /private/var on macOS does.
    native::create_dir(t.path("actual/listed")).unwrap();
    native::write(t.path("actual/listed/disk"), b"disk").unwrap();
    let requested = t.path("alias/listed");
    let entry = t.fs.read_dir(&requested).unwrap().next().unwrap().unwrap();
    assert_eq!(entry.path(), requested.join("disk"));
    assert_eq!(
        entry.path().strip_prefix(&requested).unwrap(),
        Path::new("disk")
    );
    assert!(entry.metadata().unwrap().is_file());
    t.faults.arm(Point::Open, libc::ENOSPC);
    t.fs.write(requested.join("memory"), b"memory").unwrap();
    for entry in t.fs.read_dir(&requested).unwrap() {
        assert!(entry.unwrap().path().starts_with(&requested));
    }
    t.settle();
}

#[test]
#[cfg(unix)]
fn clean_lost_lease_can_be_reacquired_while_old_observer_stays_fenced() {
    let t = Fixture::new();
    let path = t.path("lease.lock");
    let old =
        t.fs.acquire_lease(&path, &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = t.fs.guarded(&old).unwrap();
    guarded.write(t.path("value"), b"durable").unwrap();
    native::remove_file(&path).unwrap();
    assert_eq!(old.check().unwrap_err().kind(), io::ErrorKind::NotFound);
    assert_eq!(old.check().unwrap_err().kind(), io::ErrorKind::NotFound);
    let new =
        t.fs.acquire_lease(&path, &t.root, LeaseMode::CreateNew)
            .unwrap();
    new.check().unwrap();
    assert_eq!(
        old.check().unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(guarded.write(t.path("value"), b"forbidden").is_err());
    assert_eq!(t.fs.read(t.path("value")).unwrap(), b"durable");
    drop(old);
    drop(guarded);
    new.check().unwrap();
}

#[test]
#[cfg(unix)]
fn dirty_lost_lease_cannot_acquire_new_authority_for_old_pending_bytes() {
    let t = Fixture::new();
    let path = t.path("lease.lock");
    let lease =
        t.fs.acquire_lease(&path, &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = t.fs.guarded(&lease).unwrap();
    t.faults.arm(Point::Open, libc::ENOSPC);
    guarded
        .write(t.path("value"), b"must remain pending")
        .unwrap();
    drop(guarded);
    drop(lease);
    native::remove_file(&path).unwrap();
    t.faults.clear();
    assert!(
        t.fs.acquire_lease(&path, &t.root, LeaseMode::CreateNew)
            .is_err()
    );
    assert!(!path.exists());
    assert!(!t.path("value").exists());
    assert_eq!(t.fs.status().pending_operations, 1);
    assert_eq!(t.fs.read(t.path("value")).unwrap(), b"must remain pending");
}

#[test]
#[cfg(unix)]
fn private_directory_creation_tightens_only_existing_target() {
    use std::os::unix::fs::PermissionsExt;
    let t = Fixture::new();
    native::create_dir(t.path("parent")).unwrap();
    native::create_dir(t.path("parent/target")).unwrap();
    native::set_permissions(t.path("parent"), Permissions::from_mode(0o755)).unwrap();
    native::set_permissions(t.path("parent/target"), Permissions::from_mode(0o755)).unwrap();
    t.fs.create_private_dir_all(t.path("parent/target"))
        .unwrap();
    assert_eq!(
        native::metadata(t.path("parent"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o755
    );
    assert_eq!(
        native::metadata(t.path("parent/target"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
}

#[test]
fn metadata_identity_is_physical_or_stable_overlay_not_file_contents() {
    let t = Fixture::new();
    t.fs.write(t.path("one"), b"same").unwrap();
    t.fs.write(t.path("two"), b"same").unwrap();
    let one = t.fs.metadata(t.path("one")).unwrap();
    let one_file = t.fs.open(t.path("one")).unwrap().metadata().unwrap();
    let two = t.fs.metadata(t.path("two")).unwrap();
    assert!(one.same_identity(&one_file));
    assert!(!one.same_identity(&two));
    t.faults.arm(Point::Open, if cfg!(unix) { 28 } else { 112 });
    t.fs.write(t.path("pending"), b"memory").unwrap();
    let first = t.fs.metadata(t.path("pending")).unwrap();
    let second = t.fs.metadata(t.path("pending")).unwrap();
    assert!(first.same_identity(&second));
}

#[test]
fn allocator_failure_invokes_exit_hook_before_returning_an_error() {
    const CHILD: &str = "KIT_FS_ALLOCATOR_FAILURE_CHILD";
    if std::env::var_os(CHILD).is_some() {
        set_allocation_failure_handler(|| std::process::exit(73)).unwrap();
        let _ = allocation_oom();
        panic!("allocator failure returned past the exit hook");
    }
    let module = module_path!().split_once("::").unwrap().1;
    let name = format!("{module}::allocator_failure_invokes_exit_hook_before_returning_an_error");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name, "--nocapture"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(73), "{output:?}");
}

#[test]
fn independent_append_handles_share_service_mutations() {
    let t = Fixture::new();
    native::write(t.path("value"), b"start").unwrap();
    let mut a = OpenOptions::new()
        .append(true)
        .open_in(&t.fs, t.path("value"))
        .unwrap();
    let mut b = OpenOptions::new()
        .append(true)
        .open_in(&t.fs, t.path("value"))
        .unwrap();
    a.write_all(b"A").unwrap();
    b.write_all(b"B").unwrap();
    assert_eq!(native::read(t.path("value")).unwrap(), b"startAB");
    t.fs.write(t.path("value"), b"ordinary").unwrap();
    b.write_all(b"B").unwrap();
    assert_eq!(native::read(t.path("value")).unwrap(), b"ordinaryB");
    let _truncated = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open_in(&t.fs, t.path("value"))
        .unwrap();
    a.write_all(b"after truncate").unwrap();
    assert_eq!(native::read(t.path("value")).unwrap(), b"after truncate");
    t.fs.replace(t.path("value"), b"replacement").unwrap();
    b.write_all(b"old inode").unwrap();
    assert_eq!(native::read(t.path("value")).unwrap(), b"replacement");
}

#[test]
fn handle_chmod_obeys_operation_budget() {
    let t = Fixture::budget(1024, 1);
    native::write(t.path("value"), b"start").unwrap();
    let mut file = OpenOptions::new()
        .append(true)
        .open_in(&t.fs, t.path("value"))
        .unwrap();
    let before = file.metadata().unwrap().permissions();
    t.faults.arm(Point::Open, libc::ENOSPC);
    file.write_all(b"pending").unwrap();
    let mut changed = before.clone();
    changed.set_readonly(true);
    for _ in 0..3 {
        assert_eq!(
            file.set_permissions(changed.clone()).unwrap_err().kind(),
            io::ErrorKind::OutOfMemory
        );
        assert_eq!(t.fs.status().pending_operations, 1);
        assert_eq!(file.metadata().unwrap().permissions(), before);
    }
    t.settle();
}

#[test]
fn retained_lease_handoff_with_pending_parent_sync() {
    let t = Fixture::new();
    let path = t.path("session.lock");
    let lease =
        t.fs.acquire_lease(&path, &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = t.fs.guarded(&lease).unwrap();
    t.faults.arm(Point::DirectorySync, libc::ENOSPC);
    guarded.write(t.path("value"), b"published").unwrap();
    guarded.sync_directory(&t.root).unwrap();
    assert!(t.fs.status().pending_operations > 0);
    assert_eq!(
        t.fs.acquire_lease(&path, &t.root, LeaseMode::ExistingOrNew)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    drop(guarded);
    drop(lease);
    let resumed =
        t.fs.acquire_lease(&path, &t.root, LeaseMode::ExistingOrNew)
            .unwrap();
    resumed.check().unwrap();
    t.settle();
}

#[cfg(unix)]
#[test]
fn ordinary_creation_honors_restrictive_umask() {
    use std::os::unix::fs::PermissionsExt;
    const CHILD: &str = "KIT_FS_UMASK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Only the isolated child changes umask, before running its sole test.
        use std::os::unix::process::CommandExt;
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        let test_name = std::thread::current().name().unwrap().to_owned();
        command.args(["--exact", &test_name, "--nocapture"]);
        command.env(CHILD, "1");
        unsafe {
            command.pre_exec(|| {
                libc::umask(0o077);
                Ok(())
            });
        }
        assert!(command.status().unwrap().success());
        return;
    }
    let t = Fixture::new();
    t.fs.write(t.path("write"), b"secret").unwrap();
    let _file = OpenOptions::new()
        .write(true)
        .create(true)
        .open_in(&t.fs, t.path("open"))
        .unwrap();
    for name in ["write", "open"] {
        assert_eq!(
            native::metadata(t.path(name)).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    native::set_permissions(t.path("write"), Permissions::from_mode(0o640)).unwrap();
    t.fs.write(t.path("write"), b"preserved").unwrap();
    assert_eq!(
        native::metadata(t.path("write"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o640
    );
    t.faults.arm(Point::Open, libc::ENOSPC);
    t.fs.write(t.path("fallback"), b"secret").unwrap();
    t.settle();
    assert_eq!(
        native::metadata(t.path("fallback"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
}

#[cfg(unix)]
#[test]
fn stale_handle_chmod_does_not_change_replacement() {
    use std::os::unix::fs::PermissionsExt;
    for external in [false, true] {
        let t = Fixture::new();
        let path = t.path("value");
        native::write(&path, b"old").unwrap();
        let file = OpenOptions::new().read(true).open_in(&t.fs, &path).unwrap();
        if external {
            native::write(t.path("new"), b"replacement").unwrap();
            native::rename(t.path("new"), &path).unwrap();
        } else {
            t.fs.replace(&path, b"replacement").unwrap();
        }
        native::set_permissions(&path, Permissions::from_mode(0o640)).unwrap();
        file.set_permissions(Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            native::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o640
        );
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
}

#[cfg(unix)]
#[test]
fn blocked_replacement_detaches_stale_handle_mutations() {
    use std::os::unix::fs::PermissionsExt;
    for replacement in [
        "replace",
        "private",
        "unlink",
        "rename",
        "replace-rename",
        "rename-replace",
    ] {
        for mutation in ["chmod", "write", "set_len"] {
            for dirty in [false, true] {
                let t = Fixture::new();
                let path = t.path("value");
                let moved = t.path("moved");
                native::write(&path, b"baseline").unwrap();
                native::set_permissions(&path, Permissions::from_mode(0o640)).unwrap();
                native::write(t.path("source"), b"replacement").unwrap();
                native::set_permissions(t.path("source"), Permissions::from_mode(0o640)).unwrap();
                let mut held = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open_in(&t.fs, &path)
                    .unwrap();
                t.faults.arm(Point::Rename, libc::ENOSPC);
                if dirty {
                    // Also cover a displaced object with an existing queued image.
                    t.fs.write(&path, b"baseline").unwrap();
                }
                let named = match replacement {
                    "replace" => {
                        t.fs.replace(&path, b"replacement").unwrap();
                        &path
                    }
                    "private" => {
                        t.fs.replace_private(&path, b"replacement").unwrap();
                        &path
                    }
                    "unlink" => {
                        t.faults.arm(Point::Remove, libc::ENOSPC);
                        t.fs.remove_file(&path).unwrap();
                        t.fs.write(&path, b"replacement").unwrap();
                        t.fs.set_permissions(&path, Permissions::from_mode(0o640))
                            .unwrap();
                        &path
                    }
                    "rename" => {
                        t.fs.rename(t.path("source"), &path).unwrap();
                        &path
                    }
                    "replace-rename" => {
                        t.fs.replace(&path, b"replacement").unwrap();
                        t.fs.rename(&path, &moved).unwrap();
                        &moved
                    }
                    "rename-replace" => {
                        t.fs.rename(&path, &moved).unwrap();
                        t.fs.replace(&moved, b"replacement").unwrap();
                        &moved
                    }
                    _ => unreachable!(),
                };
                let mode = if replacement == "private" {
                    0o600
                } else {
                    0o640
                };
                let pending = t.fs.status().pending_operations;
                assert!(pending > 0);
                match mutation {
                    "chmod" => held.set_permissions(Permissions::from_mode(0o400)).unwrap(),
                    "write" => held.write_all(b"stale").unwrap(),
                    "set_len" => held.set_len(3).unwrap(),
                    _ => unreachable!(),
                }
                assert_eq!(t.fs.status().pending_operations, pending);
                assert_eq!(native::read(&path).unwrap(), b"baseline");
                assert_eq!(
                    native::metadata(&path).unwrap().permissions().mode() & 0o777,
                    0o640
                );
                assert_eq!(t.fs.read(named).unwrap(), b"replacement");
                assert_eq!(
                    t.fs.metadata(named).unwrap().permissions().mode() & 0o777,
                    mode
                );
                held.rewind().unwrap();
                let mut old = Vec::new();
                held.read_to_end(&mut old).unwrap();
                assert_eq!(
                    old,
                    match mutation {
                        "write" => b"staleine".as_slice(),
                        "set_len" => b"bas".as_slice(),
                        _ => b"baseline".as_slice(),
                    }
                );
                assert_eq!(
                    held.metadata().unwrap().permissions().mode() & 0o777,
                    if mutation == "chmod" { 0o400 } else { 0o640 }
                );
                t.settle();
                assert_eq!(native::read(named).unwrap(), b"replacement");
                assert_eq!(
                    native::metadata(named).unwrap().permissions().mode() & 0o777,
                    mode
                );
                assert_eq!(t.fs.read(named).unwrap(), b"replacement");
                if named == &moved {
                    assert!(!t.fs.try_exists(&path).unwrap());
                    assert!(!path.exists());
                }
            }
        }
    }
}

#[cfg(unix)]
#[test]
fn blocked_ordinary_write_and_truncate_keep_shared_handle_identity() {
    use std::os::unix::fs::PermissionsExt;
    let t = Fixture::new();
    let path = t.path("value");
    native::write(&path, b"baseline").unwrap();
    native::set_permissions(&path, Permissions::from_mode(0o640)).unwrap();
    let mut held = OpenOptions::new()
        .read(true)
        .write(true)
        .open_in(&t.fs, &path)
        .unwrap();
    t.faults.arm(Point::Rename, libc::ENOSPC);
    t.fs.write(&path, b"ordinary").unwrap();
    let mut bytes = Vec::new();
    held.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"ordinary");
    let truncated = t.fs.create(&path).unwrap();
    assert_eq!(held.metadata().unwrap().len(), 0);
    held.rewind().unwrap();
    held.write_all(b"shared").unwrap();
    assert_eq!(truncated.metadata().unwrap().len(), 6);
    held.set_permissions(Permissions::from_mode(0o600)).unwrap();
    assert_eq!(t.fs.read(&path).unwrap(), b"shared");
    assert_eq!(
        t.fs.metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    t.settle();
    assert_eq!(native::read(&path).unwrap(), b"shared");
    assert_eq!(
        native::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[cfg(unix)]
#[test]
fn pending_handle_metadata_and_zero_patch_reads_are_logical() {
    use std::os::unix::fs::PermissionsExt;
    let t = Fixture::new();
    let path = t.path("value");
    native::write(&path, b"baseline").unwrap();
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open_in(&t.fs, &path)
        .unwrap();
    t.faults.arm(Point::Chmod, libc::ENOSPC);
    file.set_permissions(Permissions::from_mode(0o600)).unwrap();
    assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(
        t.fs.metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    t.settle();
    t.faults.arm(Point::Open, libc::ENOSPC);
    file.set_len(0).unwrap();
    assert_eq!(file.metadata().unwrap().len(), 0);
    assert_eq!(file.seek(SeekFrom::End(0)).unwrap(), 0);
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).unwrap();
    assert!(bytes.is_empty());
    file.set_len(5).unwrap();
    assert_eq!(file.metadata().unwrap().len(), 5);
    file.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, [0; 5]);
    t.settle();
    assert_eq!(native::read(&path).unwrap(), [0; 5]);
}

#[cfg(unix)]
#[test]
fn permission_probe_retries_collisions_and_preserves_replacements() {
    let t = Fixture::new();
    t.faults.arm(Point::ProbeCollision, libc::EEXIST);
    assert_eq!(
        t.fs.write(t.path("value"), b"data").unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(t.fs.status().pending_operations, 0);
    assert_eq!(t.faults.1.load(Ordering::Relaxed), 8);
    t.faults.arm(Point::ProbeSwap, libc::EIO);
    assert_eq!(
        t.fs.write(t.path("value"), b"data").unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    let replacement = native::read_dir(&t.root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "tmp"))
        .unwrap();
    assert_eq!(native::read(replacement).unwrap(), b"replacement");
}

#[cfg(unix)]
#[test]
fn capacity_during_permission_probe_cleanup_does_not_reject_write() {
    let t = Fixture::new();
    t.faults.arm(Point::Remove, libc::ENOSPC);
    t.fs.write(t.path("value"), b"data").unwrap();
    assert_eq!(native::read(t.path("value")).unwrap(), b"data");
    t.settle();
}

fn assert_poison(e: io::Error) {
    assert_eq!(e.kind(), io::ErrorKind::Other);
    assert!(e.get_ref().unwrap().is::<PoisonedState>());
}

fn assert_service_isolated(t: &Fixture) {
    let report = t.fs.recover();
    assert_eq!(report.completed_operations, 0);
    assert_eq!(report.remaining_operations, usize::MAX);
    assert_poison(report.blocked.unwrap());
    let status = t.fs.status();
    assert!(status.exhausted);
    assert_eq!(status.pending_operations, usize::MAX);
    assert_eq!(status.retained_bytes, usize::MAX);
    assert_poison(t.fs.require_disk(&t.root).unwrap_err());
    assert_poison(t.fs.write(t.path("must-not-appear"), b"no").unwrap_err());
    assert!(!t.path("must-not-appear").exists());
    assert!(t.fs.service.state.is_poisoned());
    // Poison is scoped to this service, not a process-wide recovery default.
    let other = Fixture::new();
    other.fs.write(other.path("healthy"), b"yes").unwrap();
    other.settle();
}

#[test]
fn backend_panic_after_disk_effect_is_not_replayed_or_hidden() {
    for point in [Point::AfterWrite, Point::AfterRename, Point::FileDrop] {
        let t = Fixture::new();
        let path = t.path("value");
        native::write(&path, b"old").unwrap();
        let held = t.fs.open(&path).unwrap();
        t.faults.arm_panic(point);
        let fs = t.fs.clone();
        let target = path.clone();
        assert!(
            std::thread::spawn(move || fs.write(target, b"replacement"))
                .join()
                .is_err()
        );
        let expected = if point == Point::AfterRename {
            b"replacement".as_slice()
        } else {
            b"old".as_slice()
        };
        assert_eq!(native::read(&path).unwrap(), expected);
        let before: Vec<_> = native::read_dir(&t.root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_service_isolated(&t);
        assert_poison(held.metadata().unwrap_err());
        assert_eq!(native::read(&path).unwrap(), expected);
        let after: Vec<_> = native::read_dir(&t.root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(
            before, after,
            "recovery must not clean or replay unknown disk state"
        );
    }
}

#[test]
fn handle_backend_panics_fence_clones_and_service() {
    for point in [Point::Read, Point::Seek, Point::Metadata] {
        let t = Fixture::new();
        let path = t.path("value");
        native::write(&path, b"contents").unwrap();
        let mut held = t.fs.open(&path).unwrap();
        let mut worker = held.try_clone().unwrap();
        t.faults.arm_panic(point);
        assert!(
            std::thread::spawn(move || {
                if point == Point::Metadata {
                    worker.seek(SeekFrom::End(0)).unwrap();
                } else {
                    worker.read_exact(&mut [0; 2]).unwrap();
                }
            })
            .join()
            .is_err()
        );
        assert!(held.cursor.is_poisoned());
        {
            let object = held.object.lock();
            if point == Point::Metadata {
                assert!(object.is_err());
                drop(object);
                assert_poison(lock(&held.object).err().unwrap());
            } else {
                let object = object.unwrap();
                let Source::Native(native) = &object.image.source else {
                    panic!("expected native source")
                };
                assert!(native.is_poisoned());
                assert_poison(lock(native).err().unwrap());
            }
        }
        assert_poison(lock(&held.cursor).err().unwrap());
        assert_poison(held.read(&mut [0; 2]).unwrap_err());
        assert_poison(held.seek(SeekFrom::Start(0)).unwrap_err());
        assert_poison(held.sync_all().unwrap_err());
        assert_service_isolated(&t);
        assert_eq!(native::read(&path).unwrap(), b"contents");
    }
}

#[test]
fn lease_callback_panic_permanently_fences_authority() {
    let t = Fixture::new();
    let lease =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = t.fs.guarded(&lease).unwrap();
    let authority = lease.inner.clone();
    t.faults.arm_panic(Point::LeaseCheck);
    assert!(
        std::thread::spawn(move || authority.check())
            .join()
            .is_err()
    );
    assert_poison(lease.check().unwrap_err());
    assert_poison(guarded.write(t.path("value"), b"no").unwrap_err());
    assert!(!t.path("value").exists());
    assert!(lease.inner.fenced.is_poisoned());
    assert!(!t.fs.service.state.is_poisoned());
    // A rejected authority check must not corrupt service accounting.
    assert_eq!(t.fs.status().pending_operations, 0);
}

#[test]
#[cfg(unix)]
fn failed_native_read_and_seek_do_not_commit_logical_cursor() {
    for point in [Point::Read, Point::Seek] {
        let t = Fixture::new();
        let path = t.path("value");
        native::write(&path, b"abcdef").unwrap();
        let mut file = t.fs.open(&path).unwrap();
        file.seek(SeekFrom::Start(2)).unwrap();
        t.faults.arm(point, libc::EIO);
        assert_eq!(
            file.read(&mut [0; 2]).unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );
        assert!(!t.fs.service.state.is_poisoned());
        t.faults.clear();
        assert_eq!(file.stream_position().unwrap(), 2);
        let mut clone = file.try_clone().unwrap();
        let mut data = [0; 2];
        clone.read_exact(&mut data).unwrap();
        assert_eq!(&data, b"cd");
        assert_eq!(file.stream_position().unwrap(), 4);
        t.settle();
    }
}

#[test]
#[cfg(unix)]
fn panic_during_pending_publication_blocks_further_recovery() {
    let t = Fixture::new();
    let path = t.path("value");
    native::write(&path, b"old").unwrap();
    t.faults.arm(Point::Open, libc::ENOSPC);
    t.fs.write(&path, b"queued").unwrap();
    assert_eq!(t.fs.status().pending_operations, 1);
    assert_eq!(native::read(&path).unwrap(), b"old");
    t.faults.clear();
    t.faults.arm_panic(Point::AfterRename);
    let fs = t.fs.clone();
    assert!(std::thread::spawn(move || fs.recover()).join().is_err());
    // Native publication happened, but the stage and completion count were not
    // committed. Replaying this action or claiming durability would be unsound.
    assert_eq!(native::read(&path).unwrap(), b"queued");
    assert_service_isolated(&t);
    assert_eq!(native::read(&path).unwrap(), b"queued");
}

#[test]
#[cfg(unix)]
fn rejected_truncation_preserves_shared_image_cursor_and_disk() {
    let t = Fixture::new();
    let path = t.path("value");
    t.fs.write(&path, b"original").unwrap();
    let mut held = OpenOptions::new()
        .read(true)
        .write(true)
        .open_in(&t.fs, &path)
        .unwrap();
    held.seek(SeekFrom::Start(3)).unwrap();
    let mut clone = held.try_clone().unwrap();

    // The temporary file has been changed when sync fails, but neither API
    // may commit truncation to the shared object or its logical namespace.
    t.faults.arm(Point::Sync, libc::EIO);
    assert_eq!(
        t.fs.create(&path).unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
    assert_eq!(held.set_len(2).unwrap_err().raw_os_error(), Some(libc::EIO));
    assert_eq!(held.metadata().unwrap().len(), 8);
    assert_eq!(clone.stream_position().unwrap(), 3);
    assert_eq!(t.fs.read(&path).unwrap(), b"original");
    assert_eq!(native::read(&path).unwrap(), b"original");
    assert_eq!(t.fs.status().pending_operations, 0);

    t.settle();
    clone.write_all(b"!").unwrap();
    assert_eq!(held.stream_position().unwrap(), 4);
    t.settle();
    assert_eq!(native::read(&path).unwrap(), b"ori!inal");
    assert_eq!(native::read_dir(&t.root).unwrap().count(), 1);
}

#[test]
#[cfg(unix)]
fn best_effort_noncapacity_failures_buffer_and_recover_in_order() {
    for point in [
        Point::Open,
        Point::Write,
        Point::Sync,
        Point::Rename,
        Point::DirectorySync,
    ] {
        let t = Fixture::new();
        let fs = t.fs.best_effort(1024 * 1024, 100);
        let path = t.path("transcript");
        fs.replace_private(&path, b"header\n").unwrap();
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .open_in(&fs, &path)
            .unwrap();
        t.faults.arm(point, libc::EIO);
        file.write_all(b"first record\n").unwrap();
        file.write_all(b"second record\n").unwrap();
        file.sync_all().unwrap();
        assert_eq!(
            fs.best_effort_status(),
            Some(BestEffortStatus::Buffered),
            "{point:?}"
        );
        assert_eq!(
            fs.read(&path).unwrap(),
            b"header\nfirst record\nsecond record\n"
        );
        // Another service cannot see this service's uncommitted overlay.
        if point != Point::DirectorySync {
            assert_eq!(t.fs.read(&path).unwrap(), b"header\n");
        }
        t.faults.clear();
        fs.require_disk(&path).unwrap();
        assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Ready));
        assert_eq!(
            native::read(&path).unwrap(),
            b"header\nfirst record\nsecond record\n"
        );
        assert_eq!(names(&fs, &t.root), vec![OsString::from("transcript")]);
        assert!(!t.fs.status().exhausted);
    }
}

#[test]
#[cfg(unix)]
fn best_effort_budget_abandons_entire_stream_and_fences_live_handles() {
    for (bytes, operations) in [(50, 100), (1024 * 1024, 1)] {
        let t = Fixture::new();
        let fs = t.fs.best_effort(bytes, operations);
        let path = t.path("transcript");
        fs.replace_private(&path, b"header\n").unwrap();
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .open_in(&fs, &path)
            .unwrap();
        t.faults.arm(Point::Write, libc::EIO);
        file.write_all(b"first record\n").unwrap();
        let rejected = file.write_all(b"second record\n").unwrap_err();
        assert!(rejected.get_ref().unwrap().is::<DroppedScope>());
        assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Dropped));
        assert!(!fs.status().exhausted);
        assert!(!t.fs.status().exhausted);
        t.faults.clear();
        assert!(
            fs.recover()
                .blocked
                .unwrap()
                .get_ref()
                .unwrap()
                .is::<DroppedScope>()
        );
        assert!(file.write_all(b"tail\n").is_err());
        assert!(file.set_len(0).is_err());
        assert!(file.sync_all().is_err());
        assert!(file.sync_data().is_err());
        assert!(file.flush().is_err());
        assert!(file.write(&[]).is_err());
        assert!(file.read(&mut [0; 1]).is_err());
        assert!(fs.replace_private(&path, b"tail\n").is_err());
        assert_eq!(native::read(&path).unwrap(), b"header\n");
        fs.abandon_best_effort().unwrap();
        assert_eq!(fs.status().pending_operations, 0);
        assert!(fs.recover().blocked.is_some());
        assert_eq!(names(&t.fs, &t.root), vec![OsString::from("transcript")]);
        t.fs.write(t.path("strict"), b"independent").unwrap();
        assert!(!t.fs.status().exhausted);
    }
}

#[test]
#[cfg(unix)]
fn best_effort_scope_does_not_change_strict_failure_policy() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(1024, 10);
    t.faults.arm(Point::Write, libc::EIO);
    fs.replace_private(t.path("best"), b"buffer this").unwrap();
    assert_eq!(
        t.fs.replace_private(t.path("strict"), b"reject this")
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EIO)
    );
    assert_eq!(t.fs.status().pending_operations, 0);
    assert!(t.fs.abandon_best_effort().is_err());
    t.faults.clear();
    fs.require_disk(t.path("best")).unwrap();
    assert!(!t.path("strict").exists());
}

#[test]
#[cfg(unix)]
fn best_effort_poison_is_isolated_not_buffered_or_recovered() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(1024, 10);
    fs.replace_private(t.path("best"), b"old").unwrap();
    t.faults.arm_panic(Point::AfterRename);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = fs.replace_private(t.path("best"), b"published before unwind");
        }))
        .is_err()
    );
    assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Poisoned));
    assert_poison(fs.recover().blocked.unwrap());
    assert_poison(fs.abandon_best_effort().unwrap_err());
    assert_poison(fs.replace_private(t.path("tail"), b"no").unwrap_err());
    t.fs.replace_private(t.path("strict"), b"yes").unwrap();
    assert!(!t.fs.status().exhausted);
    assert_eq!(
        native::read(t.path("best")).unwrap(),
        b"published before unwind"
    );
    assert!(!t.path("tail").exists());
}

#[test]
#[cfg(unix)]
fn best_effort_native_authority_and_traversal_failures_remain_real() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(1024, 10);
    let lease = fs
        .acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
        .unwrap();
    let guarded = fs.guarded(&lease).unwrap();
    assert!(t.fs.guarded(&lease).is_err());
    std::os::unix::fs::symlink(t.path("target"), t.path("link")).unwrap();
    assert_eq!(
        guarded
            .replace_private(t.path("link"), b"no")
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    native::remove_file(t.path("lock")).unwrap();
    assert!(guarded.replace_private(t.path("value"), b"no").is_err());
    assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Ready));
    assert!(!t.path("value").exists());
}

#[test]
#[cfg(unix)]
fn best_effort_retained_lease_io_failure_is_not_storage_fallback() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(4096, 100);
    let lease = fs
        .acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
        .unwrap();
    let guarded = fs.guarded(&lease).unwrap();
    let path = t.path("transcript");
    guarded.replace_private(&path, b"old").unwrap();
    // Keep an unguarded observer to exercise the retained queue authority,
    // independently of recover_before's check of the caller's own authority.
    let file = fs.open(&path).unwrap();
    t.faults.arm(Point::Write, libc::EIO);
    guarded.replace_private(&path, b"pending record").unwrap();
    drop(guarded);
    drop(lease);
    t.faults.arm(Point::LeaseCheck, libc::EIO);
    assert_eq!(file.sync_all().unwrap_err().raw_os_error(), Some(libc::EIO));
    assert!(fs.replace_private(t.path("tail"), b"no").is_err());
    t.faults.clear();
    // A failed native ownership check stays fenced even after IO recovers.
    assert!(fs.recover().blocked.is_some());
    assert_eq!(native::read(&path).unwrap(), b"old");
    assert!(!t.path("tail").exists());
    fs.abandon_best_effort().unwrap();
}

#[test]
#[cfg(unix)]
fn best_effort_budget_never_invokes_emergency_allocation_handler() {
    const CHILD: &str = "KIT_FS_BEST_EFFORT_BUDGET_CHILD";
    if std::env::var_os(CHILD).is_some() {
        set_allocation_failure_handler(|| std::process::exit(73)).unwrap();
        let t = Fixture::new();
        let fs = t.fs.best_effort(0, 0);
        t.faults.arm(Point::Write, libc::EIO);
        assert!(
            fs.replace_private(t.path("value"), b"not retained")
                .unwrap_err()
                .get_ref()
                .unwrap()
                .is::<DroppedScope>()
        );
        assert!(!fs.status().exhausted);
        assert!(!t.fs.status().exhausted);
        fs.abandon_best_effort().unwrap();
        return;
    }
    let module = module_path!().split_once("::").unwrap().1;
    let name = format!("{module}::best_effort_budget_never_invokes_emergency_allocation_handler");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name, "--nocapture"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
}

#[test]
#[cfg(unix)]
fn best_effort_abandon_commits_fence_before_backend_drop_unwinds() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(4096, 10);
    fs.replace_private(t.path("value"), b"old").unwrap();
    t.faults.arm(Point::Write, libc::EIO);
    fs.replace_private(t.path("value"), b"unpublished image")
        .unwrap();
    t.faults.clear();
    t.faults.arm_panic(Point::FileDrop);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = fs.abandon_best_effort();
        }))
        .is_err()
    );
    assert!(!fs.service.state.is_poisoned());
    assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Dropped));
    assert_eq!(fs.status().pending_operations, 0);
    assert!(fs.recover().blocked.is_some());
    assert!(fs.replace_private(t.path("tail"), b"no").is_err());
    assert_eq!(native::read(t.path("value")).unwrap(), b"old");
    t.fs.replace_private(t.path("strict"), b"yes").unwrap();
}

#[test]
#[cfg(unix)]
fn best_effort_namespace_dependencies_recover_without_skipping_head() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(4096, 100);
    t.faults.arm(Point::Mkdir, libc::EIO);
    fs.create_dir(t.path("before")).unwrap();
    fs.replace_private(t.path("before/transcript"), b"header\n")
        .unwrap();
    fs.rename(t.path("before"), t.path("after")).unwrap();
    assert_eq!(fs.read(t.path("after/transcript")).unwrap(), b"header\n");
    assert!(!t.path("before").exists());
    assert!(!t.path("after").exists());
    t.faults.clear();
    fs.require_disk(&t.root).unwrap();
    assert_eq!(
        native::read(t.path("after/transcript")).unwrap(),
        b"header\n"
    );
    assert!(!t.path("before").exists());
}

#[test]
#[cfg(unix)]
fn best_effort_published_sync_obligation_cannot_bypass_operation_budget() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(0, 0);
    t.faults.arm(Point::DirectorySync, libc::EIO);
    assert!(
        fs.replace_private(t.path("value"), b"already published")
            .unwrap_err()
            .get_ref()
            .unwrap()
            .is::<DroppedScope>()
    );
    assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Dropped));
    assert_eq!(native::read(t.path("value")).unwrap(), b"already published");
    assert!(!fs.status().exhausted);
    t.faults.clear();
    assert!(fs.replace_private(t.path("value"), b"tail").is_err());
    fs.abandon_best_effort().unwrap();
    assert!(fs.require_disk(t.path("value")).is_err());
}

#[test]
#[cfg(unix)]
fn best_effort_foreign_guard_requires_identical_backend_and_keeps_scope() {
    let t = Fixture::new();
    native::create_dir(t.path("scope")).unwrap();
    let lease =
        t.fs.acquire_lease(t.path("lock"), t.path("scope"), LeaseMode::CreateNew)
            .unwrap();
    let best = t.fs.best_effort(4096, 100);
    let guarded = best.guarded(&lease).unwrap();
    guarded
        .replace_private(t.path("scope/value"), b"yes")
        .unwrap();
    assert_eq!(
        guarded
            .replace_private(t.path("outside"), b"no")
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    let unrelated = Fs::new(Arc::new(Injected {
        disk: DiskBackend,
        faults: t.faults.clone(),
    }))
    .best_effort(4096, 100);
    assert_eq!(
        unrelated.guarded(&lease).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    let foreign_strict = Fs::new(t.fs.service.backend.clone());
    assert_eq!(
        foreign_strict.guarded(&lease).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    // Retiring optional persistence must not retire the strict native owner.
    best.abandon_best_effort().unwrap();
    lease.check().unwrap();
    t.fs.guarded(&lease)
        .unwrap()
        .replace_private(t.path("scope/strict"), b"yes")
        .unwrap();
}

#[test]
#[cfg(unix)]
fn best_effort_foreign_queue_retains_native_lock_after_all_source_owners_drop() {
    let t = Fixture::new();
    let owner = Fs::new(t.fs.service.backend.clone());
    let best = owner.best_effort(4096, 100);
    let lease = owner
        .acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
        .unwrap();
    let guarded = best.guarded(&lease).unwrap();
    t.faults.arm(Point::Write, libc::EIO);
    guarded
        .replace_private(t.path("value"), b"retained record")
        .unwrap();
    drop(guarded);
    drop(lease);
    drop(owner);
    assert!(t.path("lock").exists());
    assert!(
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::ExistingOrNew)
            .is_err()
    );
    t.faults.clear();
    best.require_disk(t.path("value")).unwrap();
    assert_eq!(native::read(t.path("value")).unwrap(), b"retained record");
    assert!(!t.path("lock").exists());
    let fresh =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    fresh.check().unwrap();
}

#[test]
#[cfg(unix)]
fn best_effort_foreign_pending_authority_can_handoff_through_strict_registry() {
    let t = Fixture::new();
    let best = t.fs.best_effort(4096, 100);
    let lease =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = best.guarded(&lease).unwrap();
    t.faults.arm(Point::Write, libc::EIO);
    guarded
        .replace_private(t.path("value"), b"retained record")
        .unwrap();
    drop(lease);
    assert_eq!(
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    drop(guarded);
    assert_eq!(
        t.fs.acquire_lease(t.path("lock"), t.path("different"), LeaseMode::CreateNew)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    let handoff =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    best.guarded(&handoff).unwrap();
    t.faults.clear();
    best.require_disk(t.path("value")).unwrap();
    assert!(t.path("lock").exists());
    handoff.check().unwrap();
    drop(handoff);
    assert!(!t.path("lock").exists());
}

#[test]
#[cfg(unix)]
fn best_effort_foreign_lease_replacement_fences_replay_and_preserves_new_owner() {
    let t = Fixture::new();
    let best = t.fs.best_effort(4096, 100);
    let lease =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = best.guarded(&lease).unwrap();
    t.faults.arm(Point::Write, libc::EIO);
    guarded
        .replace_private(t.path("value"), b"must not replay")
        .unwrap();
    native::rename(t.path("lock"), t.path("old-lock")).unwrap();
    let replacement_owner = Fs::new(t.fs.service.backend.clone());
    let replacement = replacement_owner
        .acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
        .unwrap();
    let replacement_bytes = native::read(t.path("lock")).unwrap();
    t.faults.clear();
    assert_eq!(
        best.recover().blocked.unwrap().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        guarded
            .replace_private(t.path("tail"), b"no")
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    drop(guarded);
    drop(lease);
    best.abandon_best_effort().unwrap();
    replacement.check().unwrap();
    assert_eq!(native::read(t.path("lock")).unwrap(), replacement_bytes);
    assert!(!t.path("value").exists());
    assert!(!t.path("tail").exists());
}

#[test]
#[cfg(unix)]
fn best_effort_foreign_dirty_lease_cannot_be_reacquired_as_clean() {
    let t = Fixture::new();
    let best = t.fs.best_effort(4096, 100);
    let lease =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = best.guarded(&lease).unwrap();
    t.faults.arm(Point::Write, libc::EIO);
    guarded
        .replace_private(t.path("value"), b"retained record")
        .unwrap();
    let sibling = t.fs.best_effort(4096, 100);
    sibling
        .guarded(&lease)
        .unwrap()
        .replace_private(t.path("sibling-value"), b"another retained record")
        .unwrap();
    native::remove_file(t.path("lock")).unwrap();
    drop(guarded);
    drop(lease);
    t.faults.clear();
    assert!(
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .is_err()
    );
    assert!(!t.path("lock").exists());
    best.abandon_best_effort().unwrap();
    assert!(
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .is_err()
    );
    drop(sibling);
    let fresh =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    fresh.check().unwrap();
    assert!(!t.path("value").exists());
}

#[test]
#[cfg(unix)]
fn best_effort_startup_open_and_create_buffer_storage_faults() {
    for existing in [false, true] {
        for point in [Point::Open, Point::Write, Point::Sync, Point::Rename] {
            let t = Fixture::new();
            let best = t.fs.best_effort(4096, 100);
            let lease =
                t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
                    .unwrap();
            let guarded = best.guarded(&lease).unwrap();
            if existing {
                native::write(t.path("value"), b"header\n").unwrap();
            }
            t.faults.arm(point, libc::EIO);
            let mut file = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open_in(&guarded, t.path("value"))
                .unwrap();
            file.write_all(b"first record\n").unwrap();
            let expected = if existing {
                b"header\nfirst record\n".as_slice()
            } else {
                b"first record\n".as_slice()
            };
            assert_eq!(best.read(t.path("value")).unwrap(), expected);
            assert_eq!(best.best_effort_status(), Some(BestEffortStatus::Buffered));
            lease.check().unwrap();
            t.faults.clear();
            best.require_disk(t.path("value")).unwrap();
            assert_eq!(native::read(t.path("value")).unwrap(), expected);
        }
    }
}

#[test]
#[cfg(unix)]
fn best_effort_foreign_inflight_write_reserves_authority_before_buffering() {
    let t = Fixture::new();
    let best = t.fs.best_effort(4096, 100);
    let lease =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = best.guarded(&lease).unwrap();
    let entered = Arc::new(std::sync::Barrier::new(2));
    let resume = Arc::new(std::sync::Barrier::new(2));
    *t.faults.3.lock().unwrap() = Some((Point::Write, entered.clone(), resume.clone()));
    t.faults.arm(Point::Write, libc::EIO);
    let result = std::thread::scope(|scope| {
        let writer = scope.spawn(|| guarded.replace_private(t.path("value"), b"in-flight record"));
        entered.wait();
        let result = native::remove_file(t.path("lock")).and_then(|()| {
            t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
        });
        resume.wait();
        writer.join().unwrap().unwrap();
        result
    });
    assert!(result.is_err());
    assert!(!t.path("lock").exists());
    t.faults.clear();
    assert!(best.recover().blocked.is_some());
    best.abandon_best_effort().unwrap();
    assert!(!t.path("value").exists());
}

#[test]
#[cfg(unix)]
fn best_effort_foreign_guard_rejects_best_effort_owners_including_abandoned() {
    for abandoned in [false, true] {
        let t = Fixture::new();
        let source = t.fs.best_effort(4096, 100);
        let target = t.fs.best_effort(4096, 100);
        let lease = source
            .acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
        source.guarded(&lease).unwrap();
        if abandoned {
            source.abandon_best_effort().unwrap();
        }
        lease.check().unwrap();
        assert_eq!(
            target.guarded(&lease).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            t.fs.guarded(&lease).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}

#[test]
#[cfg(unix)]
fn best_effort_post_publication_payload_cannot_bypass_retained_budget() {
    for best_effort in [false, true] {
        for directory_sync_fails in [false, true] {
            for fault in [Point::Metadata, Point::Identity] {
                for through_handle in [false, true] {
                    let t = Fixture::new();
                    let fs = if best_effort {
                        t.fs.best_effort(1, 10)
                    } else {
                        Fs::with_budget(t.fs.service.backend.clone(), 1, 10)
                    };
                    let path = t.path("value");
                    fs.replace_private(&path, b"header\n").unwrap();
                    let mut file = OpenOptions::new().append(true).open_in(&fs, &path).unwrap();
                    // Pause after real publication so preflight/native baseline
                    // reads succeed; only rebase's descriptor snapshot fails.
                    let entered = Arc::new(std::sync::Barrier::new(2));
                    let resume = Arc::new(std::sync::Barrier::new(2));
                    *t.faults.3.lock().unwrap() =
                        Some((Point::AfterRename, entered.clone(), resume.clone()));
                    let result = std::thread::scope(|scope| {
                        let writer = scope.spawn(|| {
                            if through_handle {
                                file.write_all(b"record larger than budget\n")
                            } else {
                                fs.replace_private(&path, b"record larger than budget\n")
                            }
                        });
                        entered.wait();
                        if directory_sync_fails {
                            t.faults
                                .arm_many(&[(Point::DirectorySync, libc::EIO), (fault, libc::EIO)]);
                        } else {
                            t.faults.arm(fault, libc::EIO);
                        }
                        resume.wait();
                        writer.join().unwrap()
                    });
                    let expected = if through_handle {
                        b"header\nrecord larger than budget\n".as_slice()
                    } else {
                        b"record larger than budget\n".as_slice()
                    };
                    assert_eq!(native::read(&path).unwrap(), expected);
                    assert_eq!(
                        fs.status().pending_operations,
                        usize::from(directory_sync_fails)
                    );
                    assert!(!fs.status().exhausted);
                    assert!(!t.fs.status().exhausted);
                    if best_effort {
                        assert!(result.unwrap_err().get_ref().unwrap().is::<DroppedScope>());
                        assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Dropped));
                        t.faults.clear();
                        assert!(
                            fs.recover()
                                .blocked
                                .unwrap()
                                .get_ref()
                                .unwrap()
                                .is::<DroppedScope>()
                        );
                        assert!(file.write_all(b"no tail").is_err());
                        assert!(fs.replace_private(&path, b"no tail").is_err());
                        fs.abandon_best_effort().unwrap();
                    } else {
                        result.unwrap();
                        t.faults.clear();
                        fs.require_disk(&path).unwrap();
                    }
                    assert_eq!(native::read(&path).unwrap(), expected);
                }
            }
        }
    }
}

#[test]
fn prepared_replace_is_effect_free_until_commit_and_preserves_legacy_parents() {
    let t = Fixture::new();
    let path = t.path("legacy/metadata/session.json");
    let prepared =
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .unwrap();
    assert!(!t.path("legacy").exists());
    drop(prepared);
    assert!(!t.path("legacy").exists());
    let prepared =
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .unwrap();
    prepared.commit().unwrap();
    assert_eq!(native::read(&path).unwrap(), b"new");
    // Native inspection above does not prune or access the original service.
    // A second commit must work without an intervening service read or recovery.
    t.fs.prepare_private_replace_with_parents(&path, b"second")
        .unwrap()
        .commit()
        .unwrap();
    assert_eq!(native::read(&path).unwrap(), b"second");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            native::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        // Compare with ordinary create_dir_all under the same process umask.
        native::create_dir_all(t.path("ordinary/child")).unwrap();
        assert_eq!(
            native::metadata(t.path("legacy"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            native::metadata(t.path("ordinary"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        );
    }
}

#[test]
fn abandoned_preparation_does_not_revalidate_an_older_commit() {
    let t = Fixture::new();
    let path = t.path("value");
    let stale =
        t.fs.prepare_private_replace_with_parents(&path, b"stale")
            .unwrap();
    drop(t.fs.prepare_namespace().unwrap());
    assert_eq!(
        stale.commit().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(!path.exists());
    t.fs.prepare_private_replace_with_parents(&path, b"fresh")
        .unwrap()
        .commit()
        .unwrap();
    assert_eq!(native::read(path).unwrap(), b"fresh");
}

#[test]
fn prepared_replace_reads_share_ticket_and_aba_access_invalidates_it() {
    let t = Fixture::new();
    let path = t.path("value");
    native::write(&path, b"old").unwrap();
    let namespace = t.fs.prepare_namespace().unwrap();
    assert_eq!(namespace.filesystem().read(&path).unwrap(), b"old");
    // Open and drop leaves no live object, but must still invalidate the ticket.
    drop(t.fs.open(&path).unwrap());
    let prepared = namespace
        .prepare_private_replace_with_parents(&path, b"new")
        .unwrap();
    t.faults.arm_panic(Point::Metadata);
    assert_eq!(
        prepared.commit().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(native::read(&path).unwrap(), b"old");
    t.faults.2.store(0, Ordering::SeqCst);
    t.fs.prepare_private_replace_with_parents(&path, b"retry")
        .unwrap()
        .commit()
        .unwrap();
    assert_eq!(native::read(&path).unwrap(), b"retry");
}

#[test]
fn prepared_replace_blocked_preflight_does_not_hold_original_state() {
    let t = Fixture::new();
    let entered = Arc::new(std::sync::Barrier::new(2));
    let resume = Arc::new(std::sync::Barrier::new(2));
    *t.faults.3.lock().unwrap() = Some((Point::Metadata, entered.clone(), resume.clone()));
    let fs = t.fs.clone();
    let path = t.path("value");
    let worker = std::thread::spawn(move || fs.prepare_private_replace_with_parents(path, b"new"));
    entered.wait();
    // A synchronous acquisition completes while isolated backend I/O is paused.
    assert_eq!(t.fs.status().pending_operations, 0);
    resume.wait();
    worker.join().unwrap().unwrap().commit().unwrap();
    assert_eq!(native::read(t.path("value")).unwrap(), b"new");
}

#[test]
fn prepared_replace_survives_observational_status_and_idle_recovery() {
    for best_effort in [false, true] {
        let t = Fixture::new();
        let fs = if best_effort {
            t.fs.best_effort(1024, 16)
        } else {
            t.fs.clone()
        };
        let prepared = fs
            .prepare_private_replace_with_parents(t.path("value"), b"new")
            .unwrap();
        assert_eq!(fs.status().pending_operations, 0);
        assert_eq!(
            fs.best_effort_status(),
            best_effort.then_some(BestEffortStatus::Ready)
        );
        let report = fs.recover();
        assert_eq!(report.completed_operations, 0);
        assert_eq!(report.remaining_operations, 0);
        assert!(report.blocked.is_none());
        prepared.commit().unwrap();
        assert_eq!(native::read(t.path("value")).unwrap(), b"new");
    }
}

#[test]
fn prepared_replace_empty_queue_recovery_still_fences_object_cleanup() {
    let t = Fixture::new();
    let path = t.path("value");
    native::write(&path, b"old").unwrap();
    drop(t.fs.open(&path).unwrap());
    // Acquire the ticket AFTER handle access, so only recovery can stale it.
    let prepared =
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .unwrap();
    assert_eq!(t.fs.status().pending_operations, 0);
    assert!(t.fs.recover().blocked.is_none());
    assert_eq!(
        prepared.commit().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(native::read(&path).unwrap(), b"old");
    let prepared =
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .unwrap();
    assert!(t.fs.recover().blocked.is_none());
    prepared.commit().unwrap();
    assert_eq!(native::read(&path).unwrap(), b"new");
}

#[test]
fn prepared_replace_failed_mutation_stays_stale_after_idle_recovery() {
    let t = Fixture::new();
    let prepared =
        t.fs.prepare_private_replace_with_parents(t.path("value"), b"new")
            .unwrap();
    assert_eq!(
        t.fs.remove_file(t.path("missing")).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(t.fs.recover().blocked.is_none());
    assert_eq!(t.fs.status().pending_operations, 0);
    assert_eq!(
        prepared.commit().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(!t.path("value").exists());
}

#[test]
fn prepared_replace_preflight_panic_is_isolated_but_commit_panic_poisons() {
    let t = Fixture::new();
    let path = t.path("value");
    t.faults.arm_panic(Point::Metadata);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = t.fs.prepare_private_replace_with_parents(&path, b"new");
        }))
        .is_err()
    );
    let prepared =
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .unwrap();
    t.faults.arm_panic(Point::AfterRename);
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| prepared.commit())).is_err());
    assert_eq!(native::read(&path).unwrap(), b"new");
    let err = t.fs.prepare_namespace().err().unwrap();
    assert!(err.get_ref().is_some_and(|e| e.is::<PoisonedState>()));
}

#[test]
fn prepared_replace_rejects_live_handles_and_never_rebinds_old_handle() {
    let t = Fixture::new();
    let path = t.path("value");
    native::write(&path, b"old").unwrap();
    let prepared =
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .unwrap();
    let mut handle = t.fs.open(&path).unwrap();
    assert_eq!(
        t.fs.prepare_namespace().err().unwrap().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        prepared.commit().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let mut contents = String::new();
    handle.read_to_string(&mut contents).unwrap();
    assert_eq!(contents, "old");
}

#[test]
#[cfg(unix)]
fn prepared_replace_queues_parent_first_and_rejects_existing_overlay() {
    let t = Fixture::new();
    let path = t.path("legacy/metadata/value");
    let prepared =
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .unwrap();
    t.faults.arm(Point::Mkdir, libc::ENOSPC);
    prepared.commit().unwrap();
    assert!(!t.path("legacy").exists());
    assert_eq!(t.fs.read(&path).unwrap(), b"new");
    t.faults.clear();
    // No preparation-side recovery may flush accepted obligations.
    assert_eq!(
        t.fs.prepare_namespace().err().unwrap().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(!path.exists());
    t.settle();
    assert_eq!(native::read(&path).unwrap(), b"new");
}

#[test]
#[cfg(unix)]
fn prepared_replace_partial_plan_rejection_keeps_accepted_directory() {
    let t = Fixture::new();
    let path = t.path("legacy/value");
    let prepared =
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .unwrap();
    t.faults.arm(Point::Open, libc::EACCES);
    assert_eq!(
        prepared.commit().unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(t.path("legacy").is_dir());
    assert!(!path.exists());
    t.faults.clear();
    t.fs.prepare_private_replace_with_parents(&path, b"retry")
        .unwrap()
        .commit()
        .unwrap();
    assert_eq!(native::read(&path).unwrap(), b"retry");
}

#[test]
fn prepared_replace_fences_dropped_scopes_and_invalidates_sibling_tickets() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(1024, 16);
    let first = fs
        .prepare_private_replace_with_parents(t.path("first"), b"one")
        .unwrap();
    let second = fs
        .prepare_private_replace_with_parents(t.path("second"), b"two")
        .unwrap();
    assert_eq!(
        first.commit().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    // Even a rejected commit invalidates competing preparations.
    assert_eq!(
        second.commit().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let prepared = fs
        .prepare_private_replace_with_parents(t.path("value"), b"new")
        .unwrap();
    fs.abandon_best_effort().unwrap();
    assert!(prepared.commit().is_err());
    let err = fs.prepare_namespace().err().unwrap();
    assert!(err.get_ref().is_some_and(|e| e.is::<DroppedScope>()));
    assert!(!t.path("value").exists());
}

#[test]
#[cfg(unix)]
fn prepared_replace_rejects_exhausted_and_leased_services_without_preflight() {
    let t = Fixture::budget(0, 0);
    let prepared =
        t.fs.prepare_private_replace_with_parents(t.path("value"), b"new")
            .unwrap();
    t.faults.arm(Point::Open, libc::ENOSPC);
    assert_eq!(
        prepared.commit().unwrap_err().kind(),
        io::ErrorKind::OutOfMemory
    );
    t.faults.clear();
    t.faults.arm_panic(Point::Metadata);
    assert_eq!(
        t.fs.prepare_namespace().err().unwrap().kind(),
        io::ErrorKind::OutOfMemory
    );
    assert!(!t.path("value").exists());

    let t = Fixture::new();
    let lease =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = t.fs.guarded(&lease).unwrap();
    t.faults.arm_panic(Point::LeaseCheck);
    assert_eq!(
        guarded.prepare_namespace().err().unwrap().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        t.fs.prepare_namespace().err().unwrap().kind(),
        io::ErrorKind::PermissionDenied
    );
    t.faults.2.store(0, Ordering::SeqCst);
}

#[test]
#[cfg(unix)]
fn prepared_replace_preserves_preflight_file_validation() {
    use std::os::unix::fs::PermissionsExt;
    let t = Fixture::new();
    let path = t.path("value");
    native::write(&path, b"old").unwrap();
    native::set_permissions(&path, Permissions::from_mode(0o400)).unwrap();
    assert_eq!(
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    native::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    native::hard_link(&path, t.path("other")).unwrap();
    assert_eq!(
        t.fs.prepare_private_replace_with_parents(&path, b"new")
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::Unsupported
    );
    assert_eq!(native::read(&path).unwrap(), b"old");
}

#[cfg(unix)]
#[test]
fn failed_pinned_open_rechecks_replacement_before_buffering() {
    let t = Fixture::new();
    native::create_dir(t.path("dir")).unwrap();
    let path = t.path("dir/journal");
    t.fs.replace_private(&path, b"one").unwrap();
    let stamp = t.fs.metadata(&path).unwrap();
    t.faults.arm(Point::PinnedOpenSwap, libc::ENOSPC);
    let error =
        t.fs.try_append_private(&path, &stamp, b"one", b"two")
            .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(native::read(&path).unwrap(), b"replacement");
    assert_eq!(native::read(t.path("dir.moved/journal")).unwrap(), b"one");
    assert_eq!(t.fs.status().pending_operations, 0);
}

#[cfg(unix)]
#[test]
fn best_effort_missing_leaf_buffers_replay_open_failure() {
    let t = Fixture::new();
    let fs = t.fs.best_effort(1024 * 1024, 4);
    let path = t.path("new");
    t.faults.arm(Point::Open, libc::EIO);
    fs.create_new_private(&path, b"new").unwrap();
    assert_eq!(fs.status().pending_operations, 1);
    assert_eq!(fs.read(&path).unwrap(), b"new");
    t.faults.clear();
    fs.require_disk(&path).unwrap();
    assert_eq!(native::read(&path).unwrap(), b"new");
}

#[cfg(unix)]
#[test]
fn sidecar_snapshot_checks_each_name_and_invalidates_prepared_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let preferred = dir.path().join("preferred");
    let alternate = dir.path().join("alternate");
    native::write(&source, b"old").unwrap();
    let fs = Fs::new(Arc::new(DiskBackend));
    let read = || fs.read_sidecar_snapshot(&source, &preferred, Some(&alternate));
    let prepared = fs
        .prepare_private_replace_with_parents(&source, b"new")
        .unwrap();
    let (Sidecar::Missing, modified) = read().unwrap() else {
        panic!()
    };
    assert_eq!(
        modified,
        native::metadata(&source).unwrap().modified().unwrap()
    );
    assert_eq!(
        prepared.commit().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(native::read(&source).unwrap(), b"old");
    native::write(&alternate, b"generated").unwrap();
    assert!(matches!(read(), Some((Sidecar::Alternate(v), _)) if v == b"generated"));
    native::write(&preferred, b"manual").unwrap();
    assert!(matches!(read(), Some((Sidecar::Preferred(v), _)) if v == b"manual"));
    native::remove_file(&preferred).unwrap();
    std::os::unix::fs::symlink(&source, &preferred).unwrap();
    assert!(read().is_none());
    native::remove_file(&preferred).unwrap();
    native::hard_link(&alternate, &preferred).unwrap();
    assert!(read().is_none());
}

#[cfg(unix)]
#[test]
fn sidecar_snapshot_defers_to_an_overlay_until_recovery() {
    let t = Fixture::new();
    let source = t.path("source");
    let preferred = t.path("title");
    native::write(&source, b"source").unwrap();
    let read = || t.fs.read_sidecar_snapshot(&source, &preferred, None);
    assert!(matches!(read(), Some((Sidecar::Missing, _))));
    t.faults.arm(Point::Write, libc::ENOSPC);
    t.fs.write(&preferred, b"buffered title").unwrap();
    assert!(read().is_none());
    assert_eq!(t.fs.read(&preferred).unwrap(), b"buffered title");
    t.faults.clear();
    assert_eq!(t.fs.recover().remaining_operations, 0);
    assert!(matches!(read(), Some((Sidecar::Preferred(v), _)) if v == b"buffered title"));
}

#[cfg(unix)]
#[test]
fn sidecar_snapshot_rejects_ambiguous_parents() {
    let dir = tempfile::tempdir().unwrap();
    let other = dir.path().join("other");
    native::create_dir(&other).unwrap();
    native::write(other.join("source"), b"unrelated").unwrap();
    native::write(other.join("title"), b"wrong title").unwrap();
    std::os::unix::fs::symlink(other.join("source"), dir.path().join("source")).unwrap();
    let fs = Fs::new(Arc::new(DiskBackend));
    assert!(
        fs.read_sidecar_snapshot(
            &other.join("source"),
            &other.join("title"),
            Some(&other.join(".."))
        )
        .is_none()
    );
    let parent = other.join("..");
    assert!(
        fs.read_sidecar_snapshot(&parent.join("source"), &parent.join("title"), None)
            .is_none()
    );
    assert!(
        fs.read_sidecar_snapshot(&other.join("source"), &dir.path().join("title"), None)
            .is_none()
    );
}

#[cfg(unix)]
#[test]
fn native_preflight_opens_journal_for_prefix_checks_and_append() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    let fs = Fs::new(Arc::new(DiskBackend));
    let lease = fs
        .acquire_lease(dir.path().join("lock"), dir.path(), LeaseMode::CreateNew)
        .unwrap();
    let guarded = fs.guarded(&lease).unwrap();
    guarded.replace_private(&path, b"one").unwrap();
    let stamp = guarded.metadata(&path).unwrap();
    let append = |prefix| {
        guarded
            .try_append_private(&path, &stamp, prefix, b"two")
            .unwrap()
    };
    assert!(append(b"bad").is_none());
    assert_eq!(native::read(&path).unwrap(), b"one");
    assert!(append(b"one").unwrap().same_identity(&stamp));
    assert_eq!(native::read(&path).unwrap(), b"onetwo");
}

#[cfg(unix)]
#[test]
fn native_preflight_checks_parent_and_leaf_on_each_mutation() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("dir");
    native::create_dir(&dir).unwrap();
    let path = dir.join("file");
    let fs = Fs::new(Arc::new(DiskBackend));
    fs.create_new_private(&path, b"old").unwrap();
    let file = OpenOptions::new().append(true).open_in(&fs, &path).unwrap();
    native::set_permissions(&dir, Permissions::from_mode(0o500)).unwrap();
    let result = file.append_durable(b"forbidden");
    native::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    native::set_permissions(&path, Permissions::from_mode(0o400)).unwrap();
    assert_eq!(
        file.append_durable(b"forbidden").unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    native::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    let alias = dir.join("alias");
    native::hard_link(&path, &alias).unwrap();
    assert_eq!(
        file.append_durable(b"forbidden").unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    native::remove_file(&alias).unwrap();
    symlink(&path, &alias).unwrap();
    assert_eq!(
        fs.replace_private(&alias, b"forbidden").unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    file.append_durable(b"-new").unwrap();
    assert_eq!(native::read(&path).unwrap(), b"old-new");
}

#[test]
#[cfg(unix)]
fn append_durable_writes_in_place_when_healthy_and_buffers_on_outage() {
    use std::os::unix::fs::MetadataExt;
    let t = Fixture::new();
    let path = t.path("transcript.jsonl");
    t.fs.create_new_private(&path, b"header\n").unwrap();
    assert_eq!(
        t.fs.create_new_private(&path, b"dup").unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    let initial_ino = native::metadata(&path).unwrap().ino();
    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .open_in(&t.fs, &path)
        .unwrap();
    file.append_durable(b"line1\n").unwrap();
    file.append_durable(b"line2\n").unwrap();
    // Healthy in-place append avoids temp-file rename and full-file copy.
    assert_eq!(native::metadata(&path).unwrap().ino(), initial_ino);
    assert_eq!(native::read(&path).unwrap(), b"header\nline1\nline2\n");
    assert_eq!(file.metadata().unwrap().len(), 19);

    // Outage rolls back and buffers via resilient fallback, then recovers.
    t.faults.arm(Point::Write, libc::ENOSPC);
    file.append_durable(b"line3\n").unwrap();
    assert_eq!(t.fs.status().pending_operations, 1);
    assert_eq!(t.fs.read(&path).unwrap(), b"header\nline1\nline2\nline3\n");
    assert_eq!(native::read(&path).unwrap(), b"header\nline1\nline2\n");
    t.faults.clear();
    t.fs.require_disk(&path).unwrap();
    assert_eq!(
        native::read(&path).unwrap(),
        b"header\nline1\nline2\nline3\n"
    );
}

#[test]
#[cfg(unix)]
fn slow_path_read_sees_external_same_inode_resize_with_live_handle() {
    let t = Fixture::new();
    let watched = t.path("watched.jsonl");
    let unrelated = t.path("unrelated.txt");
    t.fs.create_new_private(&watched, b"line1\n").unwrap();
    // Hold an open clean native handle so `s.objects` tracks the inode.
    let _held = t.fs.open(&watched).unwrap();

    // Queue an unrelated pending write so `Fs::read` must use its slow path.
    t.faults.arm(Point::Write, libc::ENOSPC);
    t.fs.write(&unrelated, b"pending").unwrap();
    assert_eq!(t.fs.status().pending_operations, 1);

    // Externally grow and then shrink the same inode in place.
    native::write(&watched, b"line1\n{\n").unwrap();
    assert_eq!(t.fs.read(&watched).unwrap(), b"line1\n{\n");
    native::write(&watched, b"ok\n").unwrap();
    assert_eq!(t.fs.read(&watched).unwrap(), b"ok\n");

    t.faults.clear();
    t.fs.require_disk(&unrelated).unwrap();
}

#[test]
#[cfg(unix)]
fn create_new_enforces_exclusive_publication_atomically() {
    struct RacingBackend {
        disk: DiskBackend,
        target: PathBuf,
        installed: std::sync::atomic::AtomicBool,
    }
    impl Backend for RacingBackend {
        fn open(&self, path: &Path, options: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
            self.disk.open(path, options)
        }
        fn metadata(&self, path: &Path, follow: bool) -> io::Result<native::Metadata> {
            self.disk.metadata(path, follow)
        }
        fn identity(&self, path: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
            self.disk.identity(path, follow)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<DiskEntry>> {
            self.disk.read_dir(path)
        }
        fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
            self.disk.read_link(path)
        }
        fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
            self.disk.canonicalize(path)
        }
        fn create_dir(&self, path: &Path, private: bool) -> io::Result<()> {
            self.disk.create_dir(path, private)
        }
        fn remove_file(&self, path: &Path) -> io::Result<()> {
            self.disk.remove_file(path)
        }
        fn remove_dir(&self, path: &Path) -> io::Result<()> {
            self.disk.remove_dir(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename(from, to)
        }
        fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
            if to == self.target && !self.installed.swap(true, Ordering::SeqCst) {
                native::write(to, b"other writer").unwrap();
            }
            self.disk.rename_no_replace(from, to)
        }
        fn set_permissions(&self, path: &Path, p: Permissions) -> io::Result<()> {
            self.disk.set_permissions(path, p)
        }
        fn sync_directory(&self, path: &Path) -> io::Result<()> {
            self.disk.sync_directory(path)
        }
        fn acquire_lease(&self, request: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
            self.disk.acquire_lease(request)
        }
        fn open_beneath(&self, root: &Path, relative: &Path) -> io::Result<Box<dyn BackendFile>> {
            self.disk.open_beneath(root, relative)
        }
    }

    let root = tempfile::tempdir().unwrap();
    let target = root.path().canonicalize().unwrap().join("artifact");
    let fs = Fs::new(Arc::new(RacingBackend {
        disk: DiskBackend,
        target: target.clone(),
        installed: std::sync::atomic::AtomicBool::new(false),
    }));
    let err = fs.create_new(&target, b"ours").unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(native::read(&target).unwrap(), b"other writer");
    assert_eq!(fs.status().pending_operations, 0);
}

#[test]
#[cfg(unix)]
fn append_durable_does_not_retry_when_rollback_fails() {
    struct PartialNoRollbackFile {
        inner: Box<dyn BackendFile>,
        fail: Arc<std::sync::atomic::AtomicBool>,
    }
    impl Read for PartialNoRollbackFile {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read(buf)
        }
    }
    impl Write for PartialNoRollbackFile {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.fail.load(Ordering::SeqCst) {
                let _ = self.inner.write_all(&buf[..1.min(buf.len())]);
                return Err(io::Error::from_raw_os_error(libc::ENOSPC));
            }
            self.inner.write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }
    impl Seek for PartialNoRollbackFile {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.inner.seek(pos)
        }
    }
    impl BackendFile for PartialNoRollbackFile {
        fn metadata(&self) -> io::Result<native::Metadata> {
            self.inner.metadata()
        }
        fn identity(&self) -> io::Result<Option<FileIdentity>> {
            self.inner.identity()
        }
        fn set_len(&self, len: u64) -> io::Result<()> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            self.inner.set_len(len)
        }
        fn sync_data(&self) -> io::Result<()> {
            self.inner.sync_data()
        }
        fn sync_all(&self) -> io::Result<()> {
            self.inner.sync_all()
        }
        fn set_permissions(&self, p: Permissions) -> io::Result<()> {
            self.inner.set_permissions(p)
        }
    }
    struct PartialNoRollbackBackend {
        disk: DiskBackend,
        fail: Arc<std::sync::atomic::AtomicBool>,
    }
    impl Backend for PartialNoRollbackBackend {
        fn open(&self, path: &Path, options: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
            let inner = self.disk.open(path, options)?;
            if options.append {
                Ok(Box::new(PartialNoRollbackFile {
                    inner,
                    fail: Arc::clone(&self.fail),
                }))
            } else {
                Ok(inner)
            }
        }
        fn metadata(&self, path: &Path, follow: bool) -> io::Result<native::Metadata> {
            self.disk.metadata(path, follow)
        }
        fn identity(&self, path: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
            self.disk.identity(path, follow)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<DiskEntry>> {
            self.disk.read_dir(path)
        }
        fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
            self.disk.read_link(path)
        }
        fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
            self.disk.canonicalize(path)
        }
        fn create_dir(&self, path: &Path, private: bool) -> io::Result<()> {
            self.disk.create_dir(path, private)
        }
        fn remove_file(&self, path: &Path) -> io::Result<()> {
            self.disk.remove_file(path)
        }
        fn remove_dir(&self, path: &Path) -> io::Result<()> {
            self.disk.remove_dir(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename(from, to)
        }
        fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename_no_replace(from, to)
        }
        fn set_permissions(&self, path: &Path, p: Permissions) -> io::Result<()> {
            self.disk.set_permissions(path, p)
        }
        fn sync_directory(&self, path: &Path) -> io::Result<()> {
            self.disk.sync_directory(path)
        }
        fn acquire_lease(&self, request: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
            self.disk.acquire_lease(request)
        }
        fn open_beneath(&self, root: &Path, relative: &Path) -> io::Result<Box<dyn BackendFile>> {
            self.disk.open_beneath(root, relative)
        }
    }

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("transcript.jsonl");
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fs = Fs::new(Arc::new(PartialNoRollbackBackend {
        disk: DiskBackend,
        fail: Arc::clone(&fail),
    }));
    fs.create_new_private(&path, b"first\n").unwrap();
    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .open_in(&fs, &path)
        .unwrap();
    fail.store(true, Ordering::SeqCst);
    assert!(file.append_durable(b"second\n").is_err());
    assert_eq!(fs.status().pending_operations, 0);
}

#[test]
#[cfg(unix)]
fn buffered_create_new_conflict_recovers_without_wedging_queue() {
    let t = Fixture::new();
    let target = t.path("artifact");
    let unrelated = t.path("unrelated");

    t.faults.arm(Point::Rename, libc::ENOSPC);
    t.fs.create_new(&target, b"ours").unwrap();
    assert_eq!(t.fs.status().pending_operations, 1);

    // Storage recovers after another writer already installed `target`.
    t.faults.clear();
    native::write(&target, b"other writer").unwrap();

    let report = t.fs.recover();
    assert_eq!(report.remaining_operations, 0);
    assert!(report.blocked.is_none());
    assert_eq!(t.fs.status().pending_operations, 0);

    // Durability check for the lost create must still report the conflict
    // even after recovery discarded it, while unrelated writes proceed normally.
    assert_eq!(
        t.fs.require_disk(&target).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    t.fs.write(&unrelated, b"saved").unwrap();
    t.fs.require_disk(&unrelated).unwrap();
    assert_eq!(native::read(&target).unwrap(), b"other writer");
    assert_eq!(native::read(&unrelated).unwrap(), b"saved");

    // Calling require_disk directly (without a prior recover) also reports the conflict.
    let target2 = t.path("artifact2");
    t.faults.arm(Point::Rename, libc::ENOSPC);
    t.fs.create_new(&target2, b"ours").unwrap();
    t.faults.clear();
    native::write(&target2, b"other writer 2").unwrap();
    assert_eq!(
        t.fs.require_disk(&target2).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(native::read(&target2).unwrap(), b"other writer 2");
    assert_eq!(t.fs.status().pending_operations, 0);
}

#[test]
#[cfg(unix)]
fn buffered_create_new_conflict_keeps_ancestor_directory_rename_and_unrelated_writes() {
    let t = Fixture::new();
    let src = t.path("src");
    let dst = t.path("dst");
    let unrelated = t.path("unrelated");
    t.fs.create_dir(&src).unwrap();

    t.faults.arm(Point::Rename, libc::ENOSPC);
    t.fs.create_new(src.join("lost"), b"ours").unwrap();
    t.fs.rename(&src, &dst).unwrap();
    t.fs.write(dst.join("new"), b"queued").unwrap();
    t.fs.write(dst.join("lost"), b"should-not-overwrite")
        .unwrap();
    native::write(src.join("lost"), b"other writer").unwrap();
    t.faults.clear();

    t.fs.write(&unrelated, b"saved").unwrap();
    assert_eq!(t.fs.status().pending_operations, 0);
    assert_eq!(native::read(&unrelated).unwrap(), b"saved");
    assert_eq!(native::read(dst.join("new")).unwrap(), b"queued");
    assert_eq!(native::read(dst.join("lost")).unwrap(), b"other writer");
    assert_eq!(
        t.fs.require_disk(dst.join("lost")).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    t.fs.require_disk(dst.join("new")).unwrap();

    // Recreating the old source path after an ancestor rename is an independent
    // write and must be replayed rather than discarded.
    let src2 = t.path("src2");
    let dst2 = t.path("dst2");
    t.fs.create_dir(&src2).unwrap();
    t.faults.arm(Point::Rename, libc::ENOSPC);
    t.fs.create_new(src2.join("lost"), b"ours").unwrap();
    t.fs.rename(&src2, &dst2).unwrap();
    t.fs.create_dir(&src2).unwrap();
    t.fs.write(src2.join("lost"), b"new file").unwrap();
    let mut handle = OpenOptions::new()
        .append(true)
        .open_in(&t.fs, src2.join("lost"))
        .unwrap();
    native::write(src2.join("lost"), b"other writer").unwrap();
    t.faults.clear();

    let report = t.fs.recover();
    assert_eq!(report.remaining_operations, 0);
    assert_eq!(native::read(src2.join("lost")).unwrap(), b"new file");
    assert_eq!(native::read(dst2.join("lost")).unwrap(), b"other writer");
    t.fs.require_disk(src2.join("lost")).unwrap();
    assert_eq!(
        t.fs.require_disk(dst2.join("lost")).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    // Open handle to the recreated replacement file must remain attached after recovery.
    handle.write_all(b"!").unwrap();
    handle.sync_data().unwrap();
    assert_eq!(native::read(src2.join("lost")).unwrap(), b"new file!");

    // An in-place buffered `Fs::write` reuses the same logical object while
    // replacing its `meta.identity`; conflict recovery must still detach the
    // stale handle so later mutations on it cannot truncate the competing file.
    let overwritten = t.path("overwritten");
    t.faults.arm(Point::Rename, libc::ENOSPC);
    t.fs.create_new(&overwritten, b"ours").unwrap();
    let stale_handle = OpenOptions::new()
        .write(true)
        .open_in(&t.fs, &overwritten)
        .unwrap();
    t.fs.write(&overwritten, b"updated").unwrap();
    native::write(&overwritten, b"other writer").unwrap();
    t.faults.clear();
    assert_eq!(t.fs.recover().remaining_operations, 0);
    stale_handle.set_len(0).unwrap();
    assert_eq!(native::read(&overwritten).unwrap(), b"other writer");
}

#[test]
fn open_clean_native_reader_streams_clean_files_and_defers_dirty_overlays() {
    let t = Fixture::new();
    let path = t.path("transcript.jsonl");
    t.fs.write(&path, b"line-1\nline-2\n").unwrap();

    let mut reader =
        t.fs.open_clean_native_reader(&path)
            .unwrap()
            .expect("clean storage should open native reader");
    let mut contents = String::new();
    reader.read_to_string(&mut contents).unwrap();
    assert_eq!(contents, "line-1\nline-2\n");

    // Once a buffered overlay write is pending, open_clean_native_reader must
    // return Ok(None) so callers fall back to Fs::read's single-pass overlay.
    t.faults.arm(Point::Write, libc::ENOSPC);
    let dirty_path = t.path("dirty.jsonl");
    t.fs.write(&dirty_path, b"buffered\n").unwrap();
    assert!(
        t.fs.open_clean_native_reader(&dirty_path)
            .unwrap()
            .is_none()
    );
    assert_eq!(t.fs.read(&dirty_path).unwrap(), b"buffered\n");

    t.faults.clear();
    assert_eq!(t.fs.recover().remaining_operations, 0);
    let mut recovered =
        t.fs.open_clean_native_reader(&dirty_path)
            .unwrap()
            .expect("clean storage after recovery should reopen native reader");
    contents.clear();
    recovered.read_to_string(&mut contents).unwrap();
    assert_eq!(contents, "buffered\n");
}

#[test]
fn preparation_namespace_filesystem_is_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let existing = dir.path().join("existing.txt");
    std::fs::write(&existing, b"original").unwrap();
    let fs = Fs::new(Arc::new(DiskBackend));
    let namespace = fs.prepare_namespace().unwrap();
    assert_eq!(namespace.filesystem().read(&existing).unwrap(), b"original");
    let err = namespace
        .filesystem()
        .write(&existing, b"mutated")
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(std::fs::read(&existing).unwrap(), b"original");
    let new_file = dir.path().join("new.txt");
    let err = namespace
        .filesystem()
        .write(&new_file, b"created")
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert!(!new_file.exists());
}

#[test]
#[cfg(unix)]
fn append_durable_uses_sync_data_while_sync_file_barrier_enforces_sync_all() {
    let t = Fixture::new();
    let transcript = t.path("session.jsonl");
    t.fs.replace_private(&transcript, b"initial\n").unwrap();

    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .open_in(&t.fs, &transcript)
        .unwrap();

    // Healthy append_durable must use sync_data and must not invoke sync_all.
    t.faults.arm(Point::SyncAll, libc::EIO);
    file.append_durable(b"turn-1\n").unwrap();
    assert_eq!(native::read(&transcript).unwrap(), b"initial\nturn-1\n");

    // Explicit checkpoint barrier must invoke sync_all and fail closed on error.
    let err = t.fs.sync_file_barrier(&transcript).unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EIO));

    // Once sync_all succeeds, sync_file_barrier completes cleanly.
    t.faults.clear();
    t.fs.sync_file_barrier(&transcript).unwrap();

    // ENOSPC on sync_data alone triggers append_durable's atomic fallback (sync_all).
    t.faults.arm(Point::SyncData, libc::ENOSPC);
    file.append_durable(b"turn-1b\n").unwrap();
    assert_eq!(t.fs.status().pending_operations, 0);
    assert_eq!(
        native::read(&transcript).unwrap(),
        b"initial\nturn-1\nturn-1b\n"
    );

    // ENOSPC on sync (both fast sync_data and fallback sync_all) buffers append_durable
    // and recovers cleanly via sync_file_barrier once storage is healthy again.
    t.faults.arm(Point::Sync, libc::ENOSPC);
    file.append_durable(b"turn-2\n").unwrap();
    assert_eq!(t.fs.status().pending_operations, 1);
    assert_eq!(
        native::read(&transcript).unwrap(),
        b"initial\nturn-1\nturn-1b\n"
    );
    t.faults.clear();
    t.fs.sync_file_barrier(&transcript).unwrap();
    assert_eq!(t.fs.status().pending_operations, 0);
    assert_eq!(
        native::read(&transcript).unwrap(),
        b"initial\nturn-1\nturn-1b\nturn-2\n"
    );
}

#[cfg(unix)]
#[test]
fn private_journal_requires_an_unchanged_private_file_without_live_handles() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new();
    let path = f.path("journal");
    f.fs.replace_private(&path, b"one").unwrap();
    let stamp = f.fs.metadata(&path).unwrap();
    let append = |meta: &Metadata, expected: &[u8]| {
        f.fs.try_append_private(&path, meta, expected, b"two")
            .unwrap()
    };
    assert!(append(&stamp, b"bad").is_none());
    let held = f.fs.open(&path).unwrap();
    assert!(append(&stamp, b"one").is_none());
    drop(held);
    f.fs.replace_private(&path, b"one").unwrap();
    assert!(append(&stamp, b"one").is_none());
    native::set_permissions(&path, Permissions::from_mode(0o644)).unwrap();
    assert!(append(&f.fs.metadata(&path).unwrap(), b"one").is_none());
    assert_eq!(native::read(&path).unwrap(), b"one");
    native::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    let fresh = f.fs.metadata(&path).unwrap();
    let _transcript = f.fs.create(f.path("transcript")).unwrap();
    f.faults.arm(Point::DirectorySync, libc::ENOSPC);
    let after = append(&fresh, b"one").unwrap();
    assert!(after.same_identity(&fresh));
    assert_eq!(f.fs.read(&path).unwrap(), b"onetwo");
}

#[cfg(unix)]
#[test]
fn private_journal_failure_rolls_back_and_allows_full_image_recovery() {
    for point in [Point::Write, Point::SyncAll] {
        let f = Fixture::new();
        let path = f.path("journal");
        f.fs.replace_private(&path, b"base").unwrap();
        let stamp = f.fs.metadata(&path).unwrap();
        f.faults.arm(point, libc::ENOSPC);
        assert!(
            f.fs.try_append_private(&path, &stamp, b"base", b"record")
                .is_err()
        );
        assert_eq!(native::read(&path).unwrap(), b"base");
        f.fs.replace_private(&path, b"complete").unwrap();
        assert_eq!(f.fs.read(&path).unwrap(), b"complete");
        assert!(
            f.fs.try_append_private(&path, &stamp, b"base", b"record")
                .unwrap()
                .is_none()
        );
        f.settle();
        assert_eq!(native::read(path).unwrap(), b"complete");
    }
}

#[cfg(unix)]
#[test]
fn private_journal_unwind_fences_the_service_after_disk_effects() {
    let f = Fixture::new();
    let path = f.path("journal");
    f.fs.replace_private(&path, b"base").unwrap();
    let stamp = f.fs.metadata(&path).unwrap();
    f.faults.arm_panic(Point::AfterWrite);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = f.fs.try_append_private(&path, &stamp, b"base", b"record");
        }))
        .is_err()
    );
    assert_eq!(native::read(&path).unwrap(), b"baserecord");
    assert!(f.fs.read(&path).is_err());
    assert!(f.fs.replace_private(&path, b"new").is_err());
    assert!(f.fs.recover().blocked.is_some());
}

#[cfg(unix)]
#[test]
fn private_journal_rechecks_ownership_during_clean_append() {
    use std::sync::Barrier;
    for (pause, expected) in [(Point::Read, "base"), (Point::Write, "basebatch")] {
        let t = Fixture::new();
        let (fs, lease, _, _transcript) = guarded_log(&t);
        let guarded = fs.guarded(&lease).unwrap();
        let path = t.path("journal");
        guarded.replace_private(&path, b"base").unwrap();
        let stamp = guarded.metadata(&path).unwrap();
        let entered = Arc::new(Barrier::new(2));
        let resume = Arc::new(Barrier::new(2));
        *t.faults.3.lock().unwrap() = Some((pause, entered.clone(), resume.clone()));
        std::thread::scope(|scope| {
            let append =
                scope.spawn(|| guarded.try_append_private(&path, &stamp, b"base", b"batch"));
            entered.wait();
            native::rename(t.path("lock"), t.path("old-lock")).unwrap();
            native::write(t.path("lock"), b"new owner").unwrap();
            resume.wait();
            assert!(append.join().unwrap().is_err());
        });
        // Loss during the write can leave a complete batch, but must never
        // return a stamp or authorize the stale owner's replacement snapshot.
        assert!(lease.check().is_err());
        assert!(guarded.replace_private_cache(&path, b"stale").is_err());
        assert_eq!(native::read(&path).unwrap(), expected.as_bytes());
        assert_eq!(fs.status().pending_operations, 0);
    }
}

#[cfg(unix)]
#[test]
fn private_journal_fences_append_and_failed_snapshot_recovery_on_lease_loss() {
    let f = Fixture::new();
    let best = f.fs.best_effort(4096, 100);
    let lease =
        f.fs.acquire_lease(f.path("lock"), &f.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = best.guarded(&lease).unwrap();
    let path = f.path("journal");
    guarded.replace_private(&path, b"base").unwrap();
    let stamp = guarded.metadata(&path).unwrap();
    f.faults.arm(Point::Write, libc::EIO);
    assert!(
        guarded
            .try_append_private(&path, &stamp, b"base", b"batch")
            .is_err()
    );
    guarded.replace_private(&path, b"complete").unwrap();
    native::rename(f.path("lock"), f.path("old-lock")).unwrap();
    f.faults.clear();
    assert!(
        guarded
            .try_append_private(&path, &stamp, b"base", b"batch")
            .is_err()
    );
    assert!(best.recover().blocked.is_some());
    assert_eq!(native::read(path).unwrap(), b"base");
}

#[cfg(unix)]
#[test]
fn fenced_cache_cannot_block_an_unrelated_transcript_or_overwrite_a_new_owner() {
    for fault in [
        Point::Write,
        Point::SyncAll,
        Point::Rename,
        Point::DirectorySync,
    ] {
        let f = Fixture::new();
        let best = f.fs.best_effort(4096, 3);
        let acquire = |name: &str| {
            f.fs.acquire_lease(f.path(name), &f.root, LeaseMode::CreateNew)
                .unwrap()
        };
        let cursor_owner = acquire("cursor.lock");
        let guarded = best.guarded(&cursor_owner).unwrap();
        let other_owner = acquire("other.lock");
        let other = best.guarded(&other_owner).unwrap();
        let transcript = f.path("transcript");
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open_in(&other, &transcript)
            .unwrap();
        let path = f.path("journal");
        guarded.replace_private(&path, b"base").unwrap();
        let stamp = guarded.metadata(&path).unwrap();
        f.faults.arm(Point::Write, libc::EIO);
        assert!(
            guarded
                .try_append_private(&path, &stamp, b"base", b"record")
                .is_err()
        );
        f.faults.arm(fault, libc::EIO);
        for _ in 0..8 {
            assert!(
                guarded
                    .replace_private_cache(&path, b"old snapshot")
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(best.read(&path).unwrap(), b"old snapshot");
        native::rename(f.path("cursor.lock"), f.path("old-lock")).unwrap();
        native::write(&path, b"replacement owner").unwrap();
        if fault == Point::DirectorySync {
            // A fenced post-rename image still owes its directory barrier.
            assert!(best.recover().blocked.is_some());
        }
        f.faults.clear();
        file.append_durable(b"next turn\n").unwrap();
        other.sync_file_barrier(&transcript).unwrap();
        assert_eq!(native::read(&transcript).unwrap(), b"next turn\n");
        assert_eq!(best.read(&path).unwrap(), b"replacement owner");
        assert_eq!(native::read(&path).unwrap(), b"replacement owner");
        assert_eq!(best.status().pending_operations, 0);
        assert!(guarded.replace_private_cache(&path, b"stale").is_err());
        acquire("cursor.lock").check().unwrap();
    }
}

#[cfg(unix)]
#[test]
fn fenced_cursor_barrier_retires_when_the_original_parent_is_gone() {
    use std::os::unix::fs::PermissionsExt;
    enum Parent {
        Missing,
        File,
        InaccessibleDirectory,
    }
    for replacement in [Parent::Missing, Parent::File, Parent::InaccessibleDirectory] {
        let f = Fixture::new();
        let best = f.fs.best_effort(4096, 100);
        let directory = f.path("cursors");
        native::create_dir(&directory).unwrap();
        let owner =
            f.fs.acquire_lease(directory.join("lock"), &directory, LeaseMode::CreateNew)
                .unwrap();
        let guarded = best.guarded(&owner).unwrap();
        let other =
            f.fs.acquire_lease(f.path("other.lock"), &f.root, LeaseMode::CreateNew)
                .unwrap();
        let unrelated = best.guarded(&other).unwrap();
        let path = f.path("transcript");
        let transcript = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open_in(&unrelated, &path)
            .unwrap();
        f.faults.arm(Point::DirectorySync, libc::EIO);
        assert!(
            guarded
                .replace_private_cache(&directory.join("journal"), b"snapshot")
                .unwrap()
                .is_none()
        );
        native::rename(&directory, f.path("moved")).unwrap();
        match replacement {
            Parent::Missing => (),
            Parent::File => native::write(&directory, b"replacement").unwrap(),
            Parent::InaccessibleDirectory => {
                native::create_dir(&directory).unwrap();
                native::set_permissions(&directory, native::Permissions::from_mode(0o000)).unwrap();
            }
        }
        // Even a backend that still fails every directory sync can now drain
        // this queue: no barrier is owed against a replacement namespace.
        let recovered = best.recover();
        assert!(recovered.blocked.is_none());
        assert_eq!(recovered.remaining_operations, 0);
        f.faults.clear();
        transcript.append_durable(b"next turn\n").unwrap();
        unrelated.sync_file_barrier(&path).unwrap();
        assert_eq!(native::read(&path).unwrap(), b"next turn\n");
        assert_eq!(best.status().pending_operations, 0);
        match replacement {
            Parent::Missing => assert!(!directory.exists()),
            Parent::File => assert_eq!(native::read(&directory).unwrap(), b"replacement"),
            Parent::InaccessibleDirectory => {
                native::set_permissions(&directory, native::Permissions::from_mode(0o700)).unwrap()
            }
        }
    }
}

fn guarded_log(t: &Fixture) -> (Fs, Lease, PathBuf, File) {
    let fs = t.fs.best_effort(4096, 100);
    let lease =
        t.fs.acquire_lease(t.path("lock"), &t.root, LeaseMode::CreateNew)
            .unwrap();
    let guarded = fs.guarded(&lease).unwrap();
    let path = t.path("log");
    native::write(&path, b"old").unwrap();
    let file = OpenOptions::new()
        .append(true)
        .read(true)
        .open_in(&guarded, &path)
        .unwrap();
    (fs, lease, path, file)
}

#[test]
fn guarded_append_checks_live_name_and_refreshes_external_length() {
    let t = Fixture::new();
    let (_fs, lease, path, file) = guarded_log(&t);
    let append = || file.try_append_guarded(&lease, &path, b"+next");
    native::write(&path, b"external").unwrap();
    assert!(matches!(
        append().unwrap(),
        GuardedAppend::Attempted(Ok(()))
    ));
    assert_eq!(native::read(&path).unwrap(), b"external+next");
    let moved = t.path("moved");
    native::rename(&path, &moved).unwrap();
    assert!(matches!(append().unwrap(), GuardedAppend::Fallback));
    native::write(&path, b"other").unwrap();
    assert!(matches!(append().unwrap(), GuardedAppend::Fallback));
    assert_eq!(native::read(&path).unwrap(), b"other");
    native::remove_file(&path).unwrap();
    native::rename(&moved, &path).unwrap();
    assert!(matches!(
        append().unwrap(),
        GuardedAppend::Attempted(Ok(()))
    ));
    assert_eq!(native::read(&path).unwrap(), b"external+next+next");
}

#[cfg(unix)]
#[test]
fn guarded_append_resolves_the_live_alias_after_lease_validation() {
    use std::os::unix::fs::symlink;
    use std::sync::Barrier;
    let t = Fixture::new();
    let (fs, lease, path, file) = guarded_log(&t);
    let alias = t.path("current");
    symlink(&t.root, &alias).unwrap();
    let other = t.path("other");
    native::create_dir(&other).unwrap();
    native::write(other.join("log"), b"replacement").unwrap();
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    *t.faults.3.lock().unwrap() = Some((Point::LeaseCheck, entered.clone(), resume.clone()));
    std::thread::scope(|scope| {
        let append = scope.spawn(|| file.try_append_guarded(&lease, &alias.join("log"), b"bad"));
        entered.wait();
        native::remove_file(&alias).unwrap();
        symlink(&other, &alias).unwrap();
        resume.wait();
        assert!(matches!(
            append.join().unwrap().unwrap(),
            GuardedAppend::Fallback
        ));
    });
    assert_eq!(native::read(path).unwrap(), b"old");
    assert_eq!(native::read(alias.join("log")).unwrap(), b"replacement");
    assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Ready));
}

#[test]
fn guarded_append_fences_lease_loss_during_path_inspection() {
    use std::sync::Barrier;
    let t = Fixture::new();
    let (fs, lease, path, file) = guarded_log(&t);
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    *t.faults.3.lock().unwrap() = Some((Point::Metadata, entered.clone(), resume.clone()));
    std::thread::scope(|scope| {
        let append = scope.spawn(|| file.try_append_guarded(&lease, &path, b"bad"));
        entered.wait();
        let unrelated = fs.metadata(t.path("lock"));
        t.faults.arm(Point::LeaseCheck, libc::EIO);
        resume.wait();
        assert!(unrelated.unwrap().is_file());
        assert!(matches!(
            append.join().unwrap().unwrap(),
            GuardedAppend::Attempted(Err(_))
        ));
    });
    t.faults.clear();
    assert!(lease.check().is_err());
    assert_eq!(native::read(&path).unwrap(), b"old");
    assert_eq!(fs.status().pending_operations, 0);
}

#[test]
fn guarded_append_unwind_after_write_fences_further_records() {
    let t = Fixture::new();
    let (fs, lease, path, file) = guarded_log(&t);
    t.faults.arm_panic(Point::AfterWrite);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = file.try_append_guarded(&lease, &path, b"+partial");
        }))
        .is_err()
    );
    assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Poisoned));
    assert_poison(file.append_durable(b"more").unwrap_err());
    assert_eq!(native::read(&path).unwrap(), b"old+partial");
}

#[test]
fn guarded_append_rolls_back_and_defers_to_pending_replay() {
    let t = Fixture::new();
    let (fs, lease, path, file) = guarded_log(&t);
    #[cfg(unix)]
    t.faults.arm(Point::Write, libc::ENOSPC);
    #[cfg(not(unix))]
    t.faults.arm(Point::Write, 112);
    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"+first").unwrap(),
        GuardedAppend::Attempted(Ok(()))
    ));
    assert_eq!(native::read(&path).unwrap(), b"old");
    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"+second").unwrap(),
        GuardedAppend::Fallback
    ));
    t.faults.clear();
    file.append_durable(b"+second").unwrap();
    fs.require_disk(&path).unwrap();
    assert_eq!(native::read(&path).unwrap(), b"old+first+second");
}

#[test]
fn guarded_append_reports_original_lease_failure() {
    let t = Fixture::new();
    let (_fs, lease, path, file) = guarded_log(&t);
    t.faults.arm(Point::LeaseCheck, libc::EIO);
    let result = file.try_append_guarded(&lease, &path, b"bad").unwrap();
    assert!(matches!(result, GuardedAppend::LeaseFailed(e) if e.raw_os_error() == Some(libc::EIO)));
    t.faults.clear();
    assert!(lease.check().is_err());
    assert_eq!(native::read(path).unwrap(), b"old");
}

#[cfg(unix)]
#[test]
fn guarded_append_rechecks_name_after_descriptor_metadata() {
    use std::sync::Barrier;
    let t = Fixture::new();
    let (fs, lease, path, file) = guarded_log(&t);
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    *t.faults.3.lock().unwrap() = Some((Point::Identity, entered.clone(), resume.clone()));
    let moved = t.path("moved");
    std::thread::scope(|scope| {
        let append = scope.spawn(|| file.try_append_guarded(&lease, &path, b"bad"));
        entered.wait();
        native::rename(&path, &moved).unwrap();
        native::create_dir(&path).unwrap();
        resume.wait();
        assert!(matches!(
            append.join().unwrap().unwrap(),
            GuardedAppend::Attempted(Ok(()))
        ));
    });
    assert!(path.is_dir());
    assert_eq!(native::read(moved).unwrap(), b"old");
    assert_eq!(fs.best_effort_status(), Some(BestEffortStatus::Ready));
}

#[cfg(unix)]
#[test]
fn guarded_append_revalidates_permissions_links_and_replacement() {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let root = native::canonicalize(temp.path()).unwrap();
    let dir = root.join("session");
    native::create_dir(&dir).unwrap();
    let path = dir.join("session.jsonl");
    native::write(&path, b"base\n").unwrap();
    let owner = Fs::new(Arc::new(DiskBackend));
    let lease = owner
        .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
        .unwrap();
    let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .append(true)
        .open_in(&fs, &path)
        .unwrap();

    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"one\n").unwrap(),
        GuardedAppend::Attempted(Ok(()))
    ));
    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"two\n").unwrap(),
        GuardedAppend::Attempted(Ok(()))
    ));
    assert_eq!(native::read(&path).unwrap(), b"base\none\ntwo\n");

    // Read-only target must be rejected without writing.
    native::set_permissions(&path, Permissions::from_mode(0o444)).unwrap();
    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"denied\n"),
        Err(e) | Ok(GuardedAppend::Attempted(Err(e))) if e.kind() == io::ErrorKind::PermissionDenied
    ));
    assert_eq!(native::read(&path).unwrap(), b"base\none\ntwo\n");
    native::set_permissions(&path, Permissions::from_mode(0o644)).unwrap();

    // Hard-linked target must be rejected without writing.
    let link = dir.join("hardlink");
    native::hard_link(&path, &link).unwrap();
    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"linked\n"),
        Err(e) | Ok(GuardedAppend::Attempted(Err(e))) if e.kind() == io::ErrorKind::Unsupported
    ));
    assert_eq!(native::read(&path).unwrap(), b"base\none\ntwo\n");
    native::remove_file(&link).unwrap();

    // Read-only parent directory must be rejected without writing.
    native::set_permissions(&dir, Permissions::from_mode(0o555)).unwrap();
    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"rodir\n"),
        Err(e) | Ok(GuardedAppend::Attempted(Err(e))) if e.kind() == io::ErrorKind::PermissionDenied
    ));
    native::set_permissions(&dir, Permissions::from_mode(0o755)).unwrap();
    assert_eq!(native::read(&path).unwrap(), b"base\none\ntwo\n");

    // External replacement must detect identity mismatch and return Fallback without
    // writing to either the old unlinked inode or the replacement.
    let moved = dir.join("moved.jsonl");
    native::rename(&path, &moved).unwrap();
    native::write(&path, b"replacement\n").unwrap();
    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"stale\n").unwrap(),
        GuardedAppend::Fallback
    ));
    assert_eq!(native::read(&moved).unwrap(), b"base\none\ntwo\n");
    assert_eq!(native::read(&path).unwrap(), b"replacement\n");

    // A replaced lock takes precedence over the transcript mismatch, even
    // when opening the replacement transcript succeeds. Restoring the old
    // lock name must not revive the fenced lease.
    let lock_path = dir.join("session.lock");
    let old_lock = dir.join("previous.lock");
    native::rename(&lock_path, &old_lock).unwrap();
    native::write(&lock_path, b"new owner").unwrap();
    assert!(matches!(
        file.try_append_guarded(&lease, &path, b"stale\n").unwrap(),
        GuardedAppend::LeaseFailed(_)
    ));
    native::rename(&old_lock, &lock_path).unwrap();
    assert!(lease.check().is_err());
    assert_eq!(native::read(&moved).unwrap(), b"base\none\ntwo\n");
    assert_eq!(native::read(&path).unwrap(), b"replacement\n");
}

#[cfg(unix)]
#[test]
fn journal_comparison_requires_exact_contents_through_eof() {
    let expected = vec![42; 32 * 1024 + 7];
    let (first, rest) = expected.split_at(3);
    assert!(matches_private_prefix(&mut first.chain(rest), &expected).unwrap());
    assert!(!matches_private_prefix(&mut &expected[..3], &expected).unwrap());
    assert!(!matches_private_prefix(&mut expected.as_slice(), first).unwrap());
    assert!(matches_private_prefix(&mut io::empty(), b"").unwrap());

    struct InterruptedOnce(bool);
    impl Read for InterruptedOnce {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            if std::mem::take(&mut self.0) {
                Err(io::ErrorKind::Interrupted.into())
            } else {
                Err(io::ErrorKind::PermissionDenied.into())
            }
        }
    }
    let mut failed = expected.as_slice().chain(InterruptedOnce(true));
    assert_eq!(
        matches_private_prefix(&mut failed, &expected)
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
}

#[cfg(unix)]
#[test]
fn try_append_private_guarded_enforces_invariants_and_lease_fencing() {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let root = native::canonicalize(temp.path()).unwrap();
    let dir = root.join("session");
    native::create_dir(&dir).unwrap();
    let owner = Fs::new(Arc::new(DiskBackend));
    let lease = owner
        .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
        .unwrap();
    let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();

    let title = dir.join("title.json");
    fs.replace_private(&title, br#"{"title":"First"}"#).unwrap();
    assert_eq!(native::read(&title).unwrap(), br#"{"title":"First"}"#);
    assert_eq!(
        native::metadata(&title).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let journal = dir.join("cursors.v1.json");
    let mut expected = b"{\"v\":1}\n".to_vec();
    let mut stamp = fs
        .replace_private_cache(&journal, &expected)
        .unwrap()
        .unwrap();
    for batch in [&b"batch1\n"[..], &b"batch2\n"[..]] {
        stamp = fs
            .try_append_private_guarded(&journal, &stamp, &expected, batch)
            .unwrap()
            .unwrap();
        expected.extend_from_slice(batch);
    }
    assert_eq!(native::read(&journal).unwrap(), expected);

    // A mismatch beyond the first buffer must leave both the file and the
    // stamp usable for a retry with the original contents.
    let batch = vec![7; 32 * 1024];
    stamp = fs
        .try_append_private_guarded(&journal, &stamp, &expected, &batch)
        .unwrap()
        .unwrap();
    expected.extend_from_slice(&batch);
    let mut wrong = expected.clone();
    *wrong.last_mut().unwrap() ^= 1;
    assert!(
        fs.try_append_private_guarded(&journal, &stamp, &wrong, b"bad")
            .unwrap()
            .is_none()
    );
    assert_eq!(native::read(&journal).unwrap(), expected);
    stamp = fs
        .try_append_private_guarded(&journal, &stamp, &expected, b"ok")
        .unwrap()
        .unwrap();
    expected.extend_from_slice(b"ok");

    // Non-private permissions must reject append without mutating the file.
    native::set_permissions(&journal, Permissions::from_mode(0o644)).unwrap();
    assert!(
        fs.try_append_private_guarded(&journal, &stamp, &expected, b"bad\n")
            .unwrap()
            .is_none()
    );
    assert_eq!(native::read(&journal).unwrap(), expected);

    // Lease loss fences both replace_private and try_append_private_guarded.
    native::remove_file(dir.join("session.lock")).unwrap();
    let _winner = owner
        .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
        .unwrap();
    assert!(fs.replace_private(&title, br#"{"title":"Stale"}"#).is_err());
    assert_eq!(native::read(&title).unwrap(), br#"{"title":"First"}"#);
    assert!(
        fs.try_append_private_guarded(&journal, &stamp, &expected, b"stale\n")
            .is_err()
    );
}

#[cfg(target_os = "macos")]
#[test]
fn macos_acl_revocation_blocks_guarded_transcript_and_cursor_writes_and_replacement() {
    use std::os::unix::fs::MetadataExt;
    use std::process::Command;

    // SAFETY: geteuid has no preconditions.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let user = String::from_utf8(
        Command::new("id")
            .arg("-un")
            .output()
            .expect("id -un")
            .stdout,
    )
    .expect("utf-8 username");
    let user = user.trim().to_owned();

    struct AclGuard(PathBuf);
    impl Drop for AclGuard {
        fn drop(&mut self) {
            let _ = Command::new("/bin/chmod")
                .args(["-a#", "0"])
                .arg(&self.0)
                .status();
        }
    }
    let apply_deny = |target: &Path, deny: &str| -> Option<AclGuard> {
        let status = Command::new("/bin/chmod")
            .arg("+a#")
            .arg("0")
            .arg(format!("user:{user} deny {deny}"))
            .arg(target)
            .status()
            .ok()?;
        status.success().then(|| AclGuard(target.to_path_buf()))
    };

    for deny in ["list", "write,append"] {
        let temp = tempfile::tempdir().unwrap();
        let root = native::canonicalize(temp.path()).unwrap();
        let dir = root.join("session");
        native::create_dir(&dir).unwrap();
        let transcript = dir.join("session.jsonl");
        let journal = dir.join("session.cursors.v1.json");
        native::write(&transcript, b"base").unwrap();

        let owner = Fs::new(Arc::new(DiskBackend));
        let lease = owner
            .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
            .unwrap();
        let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .append(true)
            .open_in(&fs, &transcript)
            .unwrap();
        for _ in 0..2 {
            assert!(matches!(
                file.try_append_guarded(&lease, &transcript, b"+").unwrap(),
                GuardedAppend::Attempted(Ok(()))
            ));
        }

        let mut expected = b"base".to_vec();
        let mut stamp = fs
            .replace_private_cache(&journal, &expected)
            .unwrap()
            .unwrap();
        for _ in 0..2 {
            stamp = fs
                .try_append_private_guarded(&journal, &stamp, &expected, b"+")
                .unwrap()
                .unwrap();
            expected.push(b'+');
        }
        let transcript_ino = native::metadata(&transcript).unwrap().ino();
        let journal_ino = native::metadata(&journal).unwrap().ino();

        // 1. Transcript revocation (ancestor list OR file write,append)
        let target = if deny == "list" { &root } else { &transcript };
        let Some(guard) = apply_deny(target, deny) else {
            // Filesystem without ACL support (e.g. non-APFS/HFS volume).
            return;
        };
        let os_check = if deny == "list" {
            native::File::open(&root)
        } else {
            native::OpenOptions::new().append(true).open(&transcript)
        };
        assert_eq!(
            os_check.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );

        let res = file.try_append_guarded(&lease, &transcript, b"REVOKED");
        assert!(
            matches!(
                res,
                Ok(GuardedAppend::LeaseFailed(ref e))
                    | Ok(GuardedAppend::Attempted(Err(ref e)))
                    if e.kind() == io::ErrorKind::PermissionDenied
            ),
            "expected PermissionDenied for transcript ACL deny {deny}, got {res:?}"
        );
        drop(guard);
        assert_eq!(native::read(&transcript).unwrap(), b"base++");
        assert_eq!(native::metadata(&transcript).unwrap().ino(), transcript_ino);

        // 2. Cursor journal revocation (ancestor list OR file write,append),
        //    verifying neither warm append nor replace_private_cache mutates or replaces it.
        let target = if deny == "list" { &root } else { &journal };
        let guard = apply_deny(target, deny).expect("apply cursor ACL");
        let os_check = if deny == "list" {
            native::File::open(&root)
        } else {
            native::OpenOptions::new().append(true).open(&journal)
        };
        assert_eq!(
            os_check.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );

        let append_err = fs
            .try_append_private_guarded(&journal, &stamp, &expected, b"REVOKED")
            .unwrap_err();
        assert_eq!(append_err.kind(), io::ErrorKind::PermissionDenied);
        let replace_err = fs.replace_private_cache(&journal, b"REPLACED").unwrap_err();
        assert_eq!(replace_err.kind(), io::ErrorKind::PermissionDenied);
        // For file-only cursor revocation, unaffected transcript appends must still work.
        if deny != "list" {
            assert!(matches!(
                file.try_append_guarded(&lease, &transcript, b"!").unwrap(),
                GuardedAppend::Attempted(Ok(()))
            ));
        }
        drop(guard);
        assert_eq!(native::read(&journal).unwrap(), b"base++");
        assert_eq!(native::metadata(&journal).unwrap().ino(), journal_ino);
    }
}

#[cfg(unix)]
#[test]
fn read_leased_sidecar_snapshot_enforces_lease_fencing_and_clean_disk_invariants() {
    let temp = tempfile::tempdir().unwrap();
    let dir = native::canonicalize(temp.path()).unwrap();
    let source = dir.join("session.jsonl");
    let preferred = dir.join("session.display-name.json");
    let alternate = dir.join("session.catalog.metadata.json");
    native::write(&source, b"history\n").unwrap();

    let owner = Fs::new(Arc::new(DiskBackend));
    let lease = owner
        .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
        .unwrap();
    let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();

    // Missing sidecars still return the transcript mtime in one walk.
    let (sidecar, modified) = fs
        .read_leased_sidecar_snapshot(&source, &preferred, Some(&alternate))
        .unwrap()
        .unwrap();
    assert!(matches!(sidecar, Sidecar::Missing));
    assert_eq!(
        modified,
        native::metadata(&source).unwrap().modified().unwrap()
    );

    // Alternate then preferred sidecars are read in priority order.
    native::write(&alternate, br#"{"title":"generated"}"#).unwrap();
    assert!(matches!(
        fs.read_leased_sidecar_snapshot(&source, &preferred, Some(&alternate))
            .unwrap(),
        Some((Sidecar::Alternate(ref bytes), _)) if bytes == br#"{"title":"generated"}"#
    ));
    native::write(&preferred, br#"{"title":"manual"}"#).unwrap();
    assert!(matches!(
        fs.read_leased_sidecar_snapshot(&source, &preferred, Some(&alternate))
            .unwrap(),
        Some((Sidecar::Preferred(ref bytes), _)) if bytes == br#"{"title":"manual"}"#
    ));

    // Symlinked or hard-linked sidecars force fallback (Ok(None)).
    native::remove_file(&preferred).unwrap();
    std::os::unix::fs::symlink(&source, &preferred).unwrap();
    assert!(
        fs.read_leased_sidecar_snapshot(&source, &preferred, Some(&alternate))
            .unwrap()
            .is_none()
    );
    native::remove_file(&preferred).unwrap();
    native::hard_link(&alternate, &preferred).unwrap();
    assert!(
        fs.read_leased_sidecar_snapshot(&source, &preferred, Some(&alternate))
            .unwrap()
            .is_none()
    );
    native::remove_file(&preferred).unwrap();

    // Lease loss must return Err (never serve stale metadata).
    native::remove_file(dir.join("session.lock")).unwrap();
    let _winner = owner
        .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
        .unwrap();
    assert!(
        fs.read_leased_sidecar_snapshot(&source, &preferred, Some(&alternate))
            .is_err()
    );
}

#[cfg(unix)]
#[test]
fn try_append_private_guarded_enforces_sync_all_before_returning() {
    let temp = tempfile::tempdir().unwrap();
    let dir = native::canonicalize(temp.path()).unwrap();
    let journal = dir.join("session.cursors.v1.json");
    let faults = Arc::new(Faults::default());
    let sync_all_count = Arc::new(AtomicUsize::new(0));

    struct GuardedSyncObserver {
        disk: DiskBackend,
        faults: Arc<Faults>,
        sync_all_count: Arc<AtomicUsize>,
    }
    struct SyncCountingFile {
        inner: Box<dyn BackendFile>,
        faults: Arc<Faults>,
        sync_all_count: Arc<AtomicUsize>,
    }
    impl Read for SyncCountingFile {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read(buf)
        }
    }
    impl Write for SyncCountingFile {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.inner.write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }
    impl Seek for SyncCountingFile {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.inner.seek(pos)
        }
    }
    impl BackendFile for SyncCountingFile {
        fn metadata(&self) -> io::Result<native::Metadata> {
            self.inner.metadata()
        }
        fn identity(&self) -> io::Result<Option<FileIdentity>> {
            self.inner.identity()
        }
        fn metadata_and_identity(&self) -> io::Result<(native::Metadata, Option<FileIdentity>)> {
            self.inner.metadata_and_identity()
        }
        fn set_len(&self, size: u64) -> io::Result<()> {
            self.inner.set_len(size)
        }
        fn sync_data(&self) -> io::Result<()> {
            self.inner.sync_data()
        }
        fn sync_all(&self) -> io::Result<()> {
            self.sync_all_count.fetch_add(1, Ordering::AcqRel);
            self.faults.check(Point::SyncAll)?;
            self.inner.sync_all()
        }
        fn set_permissions(&self, p: Permissions) -> io::Result<()> {
            self.inner.set_permissions(p)
        }
    }
    impl Backend for GuardedSyncObserver {
        fn supports_sibling_append(&self) -> bool {
            true
        }
        fn sibling_identity(
            &self,
            path: &Path,
            pin: &AppendParent,
        ) -> Option<io::Result<FileIdentity>> {
            self.disk.sibling_identity(path, pin)
        }
        fn open_sibling_append(
            &self,
            path: &Path,
            options: &DiskOpenOptions,
            pin: &AppendParent,
        ) -> Option<io::Result<WritePreflight>> {
            let res = self.disk.open_sibling_append(path, options, pin)?;
            Some(res.map(|pf| match pf {
                WritePreflight::Existing(Ok(file)) => {
                    WritePreflight::Existing(Ok(Box::new(SyncCountingFile {
                        inner: file,
                        faults: self.faults.clone(),
                        sync_all_count: self.sync_all_count.clone(),
                    }) as Box<dyn BackendFile>))
                }
                other => other,
            }))
        }
        fn open(&self, p: &Path, o: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
            self.disk.open(p, o)
        }
        fn metadata(&self, p: &Path, follow: bool) -> io::Result<native::Metadata> {
            self.disk.metadata(p, follow)
        }
        fn identity(&self, p: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
            self.disk.identity(p, follow)
        }
        fn read_dir(&self, p: &Path) -> io::Result<Vec<DiskEntry>> {
            self.disk.read_dir(p)
        }
        fn read_link(&self, p: &Path) -> io::Result<PathBuf> {
            self.disk.read_link(p)
        }
        fn create_dir(&self, p: &Path, private: bool) -> io::Result<()> {
            self.disk.create_dir(p, private)
        }
        fn remove_file(&self, p: &Path) -> io::Result<()> {
            self.disk.remove_file(p)
        }
        fn remove_dir(&self, p: &Path) -> io::Result<()> {
            self.disk.remove_dir(p)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename(from, to)
        }
        fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename_no_replace(from, to)
        }
        fn set_permissions(&self, p: &Path, perm: Permissions) -> io::Result<()> {
            self.disk.set_permissions(p, perm)
        }
        fn sync_directory(&self, p: &Path) -> io::Result<()> {
            self.disk.sync_directory(p)
        }
        fn acquire_lease(&self, r: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
            self.disk.acquire_lease(r)
        }
        fn open_beneath(&self, root: &Path, rel: &Path) -> io::Result<Box<dyn BackendFile>> {
            self.disk.open_beneath(root, rel)
        }
        fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
            self.disk.canonicalize(path)
        }
    }

    let owner = Fs::new(Arc::new(GuardedSyncObserver {
        disk: DiskBackend,
        faults: faults.clone(),
        sync_all_count: sync_all_count.clone(),
    }));
    let lease = owner
        .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
        .unwrap();
    let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();
    let expected = b"{\"v\":1}\n".to_vec();
    let stamp = fs
        .replace_private_cache(&journal, &expected)
        .unwrap()
        .unwrap();

    // Warm guarded append must invoke sync_all before returning.
    let before = sync_all_count.load(Ordering::Acquire);
    let stamp = fs
        .try_append_private_guarded(&journal, &stamp, &expected, b"record1\n")
        .unwrap()
        .unwrap();
    assert_eq!(sync_all_count.load(Ordering::Acquire), before + 1);
    let expected = [expected.as_slice(), b"record1\n"].concat();
    assert_eq!(native::read(&journal).unwrap(), expected);

    // A mismatched expected prefix of identical length must force fallback even
    // when inode, length, and ctime still match the stored stamp.
    let mut wrong_expected = expected.clone();
    wrong_expected[0] ^= 0x01;
    assert!(
        fs.try_append_private_guarded(&journal, &stamp, &wrong_expected, b"bad\n")
            .unwrap()
            .is_none()
    );
    assert_eq!(native::read(&journal).unwrap(), expected);

    // SyncAll failure must roll back the partial record cleanly.
    faults.arm(Point::SyncAll, libc::EIO);
    let err = fs
        .try_append_private_guarded(&journal, &stamp, &expected, b"torn\n")
        .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(libc::EIO));
    assert_eq!(native::read(&journal).unwrap(), expected);
}

#[cfg(unix)]
#[test]
fn try_append_private_guarded_rejects_post_sync_rename_and_unlocked_replace_checks_target() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Barrier;

    // 1. Renaming the journal aside during sync_all must not return a durable stamp.
    let temp = tempfile::tempdir().unwrap();
    let dir = native::canonicalize(temp.path()).unwrap();
    let journal = dir.join("session.cursors.v1.json");
    let moved = dir.join("moved.cursors.v1.json");
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));

    struct SyncPauseBackend {
        disk: DiskBackend,
        entered: Arc<Barrier>,
        resume: Arc<Barrier>,
        armed: Arc<std::sync::atomic::AtomicBool>,
    }
    struct SyncPauseFile {
        inner: Box<dyn BackendFile>,
        entered: Arc<Barrier>,
        resume: Arc<Barrier>,
        armed: Arc<std::sync::atomic::AtomicBool>,
    }
    impl Read for SyncPauseFile {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read(buf)
        }
    }
    impl Write for SyncPauseFile {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.inner.write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }
    impl Seek for SyncPauseFile {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.inner.seek(pos)
        }
    }
    impl BackendFile for SyncPauseFile {
        fn metadata(&self) -> io::Result<native::Metadata> {
            self.inner.metadata()
        }
        fn identity(&self) -> io::Result<Option<FileIdentity>> {
            self.inner.identity()
        }
        fn metadata_and_identity(&self) -> io::Result<(native::Metadata, Option<FileIdentity>)> {
            self.inner.metadata_and_identity()
        }
        fn set_len(&self, size: u64) -> io::Result<()> {
            self.inner.set_len(size)
        }
        fn sync_data(&self) -> io::Result<()> {
            self.inner.sync_data()
        }
        fn sync_all(&self) -> io::Result<()> {
            if self.armed.swap(false, Ordering::AcqRel) {
                self.entered.wait();
                self.resume.wait();
            }
            self.inner.sync_all()
        }
        fn set_permissions(&self, p: Permissions) -> io::Result<()> {
            self.inner.set_permissions(p)
        }
    }
    impl Backend for SyncPauseBackend {
        fn supports_sibling_append(&self) -> bool {
            true
        }
        fn sibling_identity(
            &self,
            path: &Path,
            pin: &AppendParent,
        ) -> Option<io::Result<FileIdentity>> {
            self.disk.sibling_identity(path, pin)
        }
        fn open_sibling_append(
            &self,
            path: &Path,
            options: &DiskOpenOptions,
            pin: &AppendParent,
        ) -> Option<io::Result<WritePreflight>> {
            let res = self.disk.open_sibling_append(path, options, pin)?;
            Some(res.map(|pf| match pf {
                WritePreflight::Existing(Ok(file)) => {
                    WritePreflight::Existing(Ok(Box::new(SyncPauseFile {
                        inner: file,
                        entered: self.entered.clone(),
                        resume: self.resume.clone(),
                        armed: self.armed.clone(),
                    }) as Box<dyn BackendFile>))
                }
                other => other,
            }))
        }
        fn open(&self, p: &Path, o: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
            let f = self.disk.open(p, o)?;
            if o.create_new {
                return Ok(Box::new(SyncPauseFile {
                    inner: f,
                    entered: self.entered.clone(),
                    resume: self.resume.clone(),
                    armed: self.armed.clone(),
                }));
            }
            Ok(f)
        }
        fn metadata(&self, p: &Path, follow: bool) -> io::Result<native::Metadata> {
            self.disk.metadata(p, follow)
        }
        fn identity(&self, p: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
            self.disk.identity(p, follow)
        }
        fn read_dir(&self, p: &Path) -> io::Result<Vec<DiskEntry>> {
            self.disk.read_dir(p)
        }
        fn read_link(&self, p: &Path) -> io::Result<PathBuf> {
            self.disk.read_link(p)
        }
        fn create_dir(&self, p: &Path, private: bool) -> io::Result<()> {
            self.disk.create_dir(p, private)
        }
        fn remove_file(&self, p: &Path) -> io::Result<()> {
            self.disk.remove_file(p)
        }
        fn remove_dir(&self, p: &Path) -> io::Result<()> {
            self.disk.remove_dir(p)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename(from, to)
        }
        fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename_no_replace(from, to)
        }
        fn set_permissions(&self, p: &Path, perm: Permissions) -> io::Result<()> {
            self.disk.set_permissions(p, perm)
        }
        fn sync_directory(&self, p: &Path) -> io::Result<()> {
            self.disk.sync_directory(p)
        }
        fn acquire_lease(&self, r: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
            self.disk.acquire_lease(r)
        }
        fn open_beneath(&self, root: &Path, rel: &Path) -> io::Result<Box<dyn BackendFile>> {
            self.disk.open_beneath(root, rel)
        }
        fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
            self.disk.canonicalize(path)
        }
    }

    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let owner = Fs::new(Arc::new(SyncPauseBackend {
        disk: DiskBackend,
        entered: entered.clone(),
        resume: resume.clone(),
        armed: armed.clone(),
    }));
    let lease = owner
        .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
        .unwrap();
    let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();
    let expected = b"{\"v\":1}\n".to_vec();
    let stamp = fs
        .replace_private_cache(&journal, &expected)
        .unwrap()
        .unwrap();

    armed.store(true, Ordering::Release);
    std::thread::scope(|scope| {
        let append =
            scope.spawn(|| fs.try_append_private_guarded(&journal, &stamp, &expected, b"record\n"));
        entered.wait();
        native::rename(&journal, &moved).unwrap();
        native::write(&journal, b"replacement").unwrap();
        resume.wait();
        assert!(!matches!(append.join().unwrap(), Ok(Some(_))));
    });
    assert_eq!(native::read(&journal).unwrap(), b"replacement");

    // 2. Making the target read-only during unlocked staging must reject
    //    publication rather than renaming over the read-only destination.
    let target = dir.join("target.json");
    fs.replace_private(&target, b"old").unwrap();
    armed.store(true, Ordering::Release);
    std::thread::scope(|scope| {
        let put = scope.spawn(|| fs.replace_private(&target, b"new"));
        entered.wait();
        native::set_permissions(&target, Permissions::from_mode(0o400)).unwrap();
        resume.wait();
        let err = put.join().unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    });
    native::set_permissions(&target, Permissions::from_mode(0o600)).unwrap();
    assert_eq!(native::read(&target).unwrap(), b"old");

    // 3. A writable handle opened while unlocked staging is paused must be
    //    detached when a bufferable staging failure accepts the replacement.
    let detached_target = dir.join("detached.json");
    fs.replace_private(&detached_target, b"old").unwrap();
    struct StageFailBackend {
        disk: DiskBackend,
        entered: Arc<Barrier>,
        resume: Arc<Barrier>,
        pause_armed: Arc<std::sync::atomic::AtomicBool>,
        fail_sync_once: Arc<std::sync::atomic::AtomicBool>,
        fail_dir_sync: Arc<std::sync::atomic::AtomicBool>,
    }
    struct StageFailFile {
        inner: Box<dyn BackendFile>,
        entered: Arc<Barrier>,
        resume: Arc<Barrier>,
        pause_armed: Arc<std::sync::atomic::AtomicBool>,
        fail_sync_once: Arc<std::sync::atomic::AtomicBool>,
    }
    impl Read for StageFailFile {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read(buf)
        }
    }
    impl Write for StageFailFile {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.inner.write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }
    impl Seek for StageFailFile {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.inner.seek(pos)
        }
    }
    impl BackendFile for StageFailFile {
        fn metadata(&self) -> io::Result<native::Metadata> {
            self.inner.metadata()
        }
        fn identity(&self) -> io::Result<Option<FileIdentity>> {
            self.inner.identity()
        }
        fn metadata_and_identity(&self) -> io::Result<(native::Metadata, Option<FileIdentity>)> {
            self.inner.metadata_and_identity()
        }
        fn set_len(&self, size: u64) -> io::Result<()> {
            self.inner.set_len(size)
        }
        fn sync_data(&self) -> io::Result<()> {
            self.inner.sync_data()
        }
        fn sync_all(&self) -> io::Result<()> {
            if self.pause_armed.swap(false, Ordering::AcqRel) {
                self.entered.wait();
                self.resume.wait();
            }
            if self.fail_sync_once.swap(false, Ordering::AcqRel) {
                return Err(io::Error::from_raw_os_error(libc::ENOSPC));
            }
            self.inner.sync_all()
        }
        fn set_permissions(&self, p: Permissions) -> io::Result<()> {
            self.inner.set_permissions(p)
        }
    }
    impl Backend for StageFailBackend {
        fn open(&self, p: &Path, o: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
            let f = self.disk.open(p, o)?;
            if o.create_new {
                return Ok(Box::new(StageFailFile {
                    inner: f,
                    entered: self.entered.clone(),
                    resume: self.resume.clone(),
                    pause_armed: self.pause_armed.clone(),
                    fail_sync_once: self.fail_sync_once.clone(),
                }));
            }
            Ok(f)
        }
        fn metadata(&self, p: &Path, follow: bool) -> io::Result<native::Metadata> {
            self.disk.metadata(p, follow)
        }
        fn identity(&self, p: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
            self.disk.identity(p, follow)
        }
        fn read_dir(&self, p: &Path) -> io::Result<Vec<DiskEntry>> {
            self.disk.read_dir(p)
        }
        fn read_link(&self, p: &Path) -> io::Result<PathBuf> {
            self.disk.read_link(p)
        }
        fn create_dir(&self, p: &Path, private: bool) -> io::Result<()> {
            self.disk.create_dir(p, private)
        }
        fn remove_file(&self, p: &Path) -> io::Result<()> {
            self.disk.remove_file(p)
        }
        fn remove_dir(&self, p: &Path) -> io::Result<()> {
            self.disk.remove_dir(p)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename(from, to)
        }
        fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename_no_replace(from, to)
        }
        fn set_permissions(&self, p: &Path, perm: Permissions) -> io::Result<()> {
            self.disk.set_permissions(p, perm)
        }
        fn sync_directory(&self, p: &Path) -> io::Result<()> {
            if self.fail_dir_sync.load(Ordering::Acquire) {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            self.disk.sync_directory(p)
        }
        fn acquire_lease(&self, r: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
            self.disk.acquire_lease(r)
        }
        fn open_beneath(&self, root: &Path, rel: &Path) -> io::Result<Box<dyn BackendFile>> {
            self.disk.open_beneath(root, rel)
        }
        fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
            self.disk.canonicalize(path)
        }
    }

    let pause_armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let fail_sync_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let fail_dir_sync = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered2 = Arc::new(Barrier::new(2));
    let resume2 = Arc::new(Barrier::new(2));
    let owner2 = Fs::new(Arc::new(StageFailBackend {
        disk: DiskBackend,
        entered: entered2.clone(),
        resume: resume2.clone(),
        pause_armed: pause_armed.clone(),
        fail_sync_once: fail_sync_once.clone(),
        fail_dir_sync: fail_dir_sync.clone(),
    }));
    let lease2 = owner2
        .acquire_lease(dir.join("session2.lock"), &dir, LeaseMode::CreateNew)
        .unwrap();
    let fs2 = owner2.best_effort(16_384, 64).guarded(&lease2).unwrap();
    let detach_path = dir.join("detach2.json");
    native::write(&detach_path, b"old").unwrap();
    std::thread::scope(|scope| {
        let put = scope.spawn(|| fs2.replace_private(&detach_path, b"new"));
        entered2.wait();
        let mut old_handle = OpenOptions::new()
            .read(true)
            .write(true)
            .open_in(&fs2, &detach_path)
            .unwrap();
        resume2.wait();
        put.join().unwrap().unwrap();
        // Old handle was detached when the buffered replacement was accepted.
        old_handle.write_all(b"stale-old").unwrap();
    });
    assert_eq!(fs2.recover().remaining_operations, 0);
    assert_eq!(fs2.read(&detach_path).unwrap(), b"new");

    // 4. A directory-sync failure after rename queues only `Action::Sync` and
    //    must not resurrect a subsequently deleted file.
    let dir_sync_path = dir.join("dirsync.json");
    fail_dir_sync.store(true, Ordering::Release);
    fs2.replace_private(&dir_sync_path, b"published").unwrap();
    fs2.remove_file(&dir_sync_path).unwrap();
    fail_dir_sync.store(false, Ordering::Release);
    assert_eq!(fs2.recover().remaining_operations, 0);
    assert_eq!(
        fs2.metadata(&dir_sync_path).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
}

#[cfg(unix)]
#[test]
fn guarded_fast_paths_recheck_live_authority_and_names_at_write_and_sync_boundaries() {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Hook {
        None,
        PauseAfterPrefixRead,
        PauseAfterSiblingOpen,
        FailPublishedMetaOnce,
        PauseInDirSync,
    }
    struct BoundaryBackend {
        disk: DiskBackend,
        hook: Arc<Mutex<Hook>>,
        entered: Arc<Barrier>,
        resume: Arc<Barrier>,
        fired: Arc<AtomicBool>,
    }
    struct BoundaryFile {
        inner: Box<dyn BackendFile>,
        hook: Arc<Mutex<Hook>>,
        entered: Arc<Barrier>,
        resume: Arc<Barrier>,
        fired: Arc<AtomicBool>,
        is_temp: bool,
    }
    impl Read for BoundaryFile {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.inner.read(buf)?;
            if n == 0
                && *self.hook.lock().unwrap() == Hook::PauseAfterPrefixRead
                && !self.fired.swap(true, Ordering::AcqRel)
            {
                self.entered.wait();
                self.resume.wait();
            }
            Ok(n)
        }
    }
    impl Write for BoundaryFile {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.inner.write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }
    impl Seek for BoundaryFile {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.inner.seek(pos)
        }
    }
    impl BackendFile for BoundaryFile {
        fn metadata(&self) -> io::Result<native::Metadata> {
            self.inner.metadata()
        }
        fn identity(&self) -> io::Result<Option<FileIdentity>> {
            self.inner.identity()
        }
        fn metadata_and_identity(&self) -> io::Result<(native::Metadata, Option<FileIdentity>)> {
            if self.is_temp
                && *self.hook.lock().unwrap() == Hook::FailPublishedMetaOnce
                && !self.fired.swap(true, Ordering::AcqRel)
            {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            let res = self.inner.metadata_and_identity()?;
            if !self.is_temp
                && *self.hook.lock().unwrap() == Hook::PauseAfterSiblingOpen
                && !self.fired.swap(true, Ordering::AcqRel)
            {
                self.entered.wait();
                self.resume.wait();
            }
            Ok(res)
        }
        fn set_len(&self, size: u64) -> io::Result<()> {
            self.inner.set_len(size)
        }
        fn sync_data(&self) -> io::Result<()> {
            self.inner.sync_data()
        }
        fn sync_all(&self) -> io::Result<()> {
            self.inner.sync_all()
        }
        fn set_permissions(&self, p: Permissions) -> io::Result<()> {
            self.inner.set_permissions(p)
        }
    }
    impl Backend for BoundaryBackend {
        fn supports_sibling_append(&self) -> bool {
            true
        }
        fn sibling_identity(
            &self,
            path: &Path,
            pin: &AppendParent,
        ) -> Option<io::Result<FileIdentity>> {
            self.disk.sibling_identity(path, pin)
        }
        fn open_sibling_append(
            &self,
            path: &Path,
            options: &DiskOpenOptions,
            pin: &AppendParent,
        ) -> Option<io::Result<WritePreflight>> {
            let res = self.disk.open_sibling_append(path, options, pin)?;
            Some(res.map(|pf| match pf {
                WritePreflight::Existing(Ok(file)) => {
                    WritePreflight::Existing(Ok(Box::new(BoundaryFile {
                        inner: file,
                        hook: self.hook.clone(),
                        entered: self.entered.clone(),
                        resume: self.resume.clone(),
                        fired: self.fired.clone(),
                        is_temp: false,
                    }) as Box<dyn BackendFile>))
                }
                other => other,
            }))
        }
        fn open(&self, p: &Path, o: &DiskOpenOptions) -> io::Result<Box<dyn BackendFile>> {
            let f = self.disk.open(p, o)?;
            if o.create_new {
                return Ok(Box::new(BoundaryFile {
                    inner: f,
                    hook: self.hook.clone(),
                    entered: self.entered.clone(),
                    resume: self.resume.clone(),
                    fired: self.fired.clone(),
                    is_temp: true,
                }));
            }
            Ok(f)
        }
        fn metadata(&self, p: &Path, follow: bool) -> io::Result<native::Metadata> {
            self.disk.metadata(p, follow)
        }
        fn identity(&self, p: &Path, follow: bool) -> io::Result<Option<FileIdentity>> {
            self.disk.identity(p, follow)
        }
        fn read_dir(&self, p: &Path) -> io::Result<Vec<DiskEntry>> {
            self.disk.read_dir(p)
        }
        fn read_link(&self, p: &Path) -> io::Result<PathBuf> {
            self.disk.read_link(p)
        }
        fn create_dir(&self, p: &Path, private: bool) -> io::Result<()> {
            self.disk.create_dir(p, private)
        }
        fn remove_file(&self, p: &Path) -> io::Result<()> {
            self.disk.remove_file(p)
        }
        fn remove_dir(&self, p: &Path) -> io::Result<()> {
            self.disk.remove_dir(p)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename(from, to)
        }
        fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.disk.rename_no_replace(from, to)
        }
        fn set_permissions(&self, p: &Path, perm: Permissions) -> io::Result<()> {
            self.disk.set_permissions(p, perm)
        }
        fn sync_directory(&self, p: &Path) -> io::Result<()> {
            if *self.hook.lock().unwrap() == Hook::PauseInDirSync
                && !self.fired.swap(true, Ordering::AcqRel)
            {
                self.entered.wait();
                self.resume.wait();
            }
            self.disk.sync_directory(p)
        }
        fn acquire_lease(&self, r: &LeaseRequest) -> io::Result<Box<dyn BackendLease>> {
            self.disk.acquire_lease(r)
        }
        fn open_beneath(&self, root: &Path, rel: &Path) -> io::Result<Box<dyn BackendFile>> {
            self.disk.open_beneath(root, rel)
        }
        fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
            self.disk.canonicalize(path)
        }
    }

    let make_env = || {
        let temp = tempfile::tempdir().unwrap();
        let dir = native::canonicalize(temp.path()).unwrap();
        let hook = Arc::new(Mutex::new(Hook::None));
        let entered = Arc::new(Barrier::new(2));
        let resume = Arc::new(Barrier::new(2));
        let fired = Arc::new(AtomicBool::new(false));
        let owner = Fs::new(Arc::new(BoundaryBackend {
            disk: DiskBackend,
            hook: hook.clone(),
            entered: entered.clone(),
            resume: resume.clone(),
            fired: fired.clone(),
        }));
        let lock_path = dir.join("session.lock");
        let lease = owner
            .acquire_lease(&lock_path, &dir, LeaseMode::CreateNew)
            .unwrap();
        let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();
        (temp, dir, owner, lease, fs, hook, entered, resume, fired)
    };

    // 1. Lease replacement by another process during cursor prefix read must fence before writing.
    {
        let (_temp, dir, _owner, _lease, fs, hook, entered, resume, fired) = make_env();
        let journal = dir.join("s.cursors.v1.json");
        let expected = b"{\"v\":1}\n".to_vec();
        let stamp = fs
            .replace_private_cache(&journal, &expected)
            .unwrap()
            .unwrap();
        *hook.lock().unwrap() = Hook::PauseAfterPrefixRead;
        fired.store(false, Ordering::Release);
        let other_process = Fs::new(Arc::new(DiskBackend));
        std::thread::scope(|scope| {
            let append = scope
                .spawn(|| fs.try_append_private_guarded(&journal, &stamp, &expected, b"stale\n"));
            entered.wait();
            native::remove_file(dir.join("session.lock")).unwrap();
            let _winner = other_process
                .acquire_lease(dir.join("session.lock"), &dir, LeaseMode::CreateNew)
                .unwrap();
            resume.wait();
            assert!(append.join().unwrap().is_err());
        });
        assert_eq!(native::read(&journal).unwrap(), expected);
    }

    // 2. External rename after sibling open in try_append_guarded must not append to moved file.
    {
        let (_temp, dir, _owner, lease, fs, hook, entered, resume, fired) = make_env();
        let transcript = dir.join("s.jsonl");
        let moved = dir.join("moved.jsonl");
        native::write(&transcript, b"old").unwrap();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .append(true)
            .open_in(&fs, &transcript)
            .unwrap();
        *hook.lock().unwrap() = Hook::PauseAfterSiblingOpen;
        fired.store(false, Ordering::Release);
        std::thread::scope(|scope| {
            let append =
                scope.spawn(|| file.try_append_guarded(&lease, &transcript, b"new-record\n"));
            entered.wait();
            native::rename(&transcript, &moved).unwrap();
            native::write(&transcript, b"replacement").unwrap();
            resume.wait();
            assert!(matches!(
                append.join().unwrap().unwrap(),
                GuardedAppend::Fallback
            ));
        });
        assert_eq!(native::read(&moved).unwrap(), b"old");
        assert_eq!(native::read(&transcript).unwrap(), b"replacement");
    }

    // 3. Metadata error on the published descriptor after rename must not requeue stage 2.
    {
        let (_temp, dir, _owner, _lease, fs, hook, _entered, _resume, fired) = make_env();
        let journal = dir.join("s.cursors.v1.json");
        *hook.lock().unwrap() = Hook::FailPublishedMetaOnce;
        fired.store(false, Ordering::Release);
        assert!(
            fs.replace_private_cache(&journal, b"snapshot")
                .unwrap()
                .is_none()
        );
        assert_eq!(native::read(&journal).unwrap(), b"snapshot");
        assert_eq!(fs.recover().remaining_operations, 0);
    }

    // 4. Moving the journal aside during directory sync must not return a durable cache stamp.
    {
        let (_temp, dir, _owner, _lease, fs, hook, entered, resume, fired) = make_env();
        let journal = dir.join("s.cursors.v1.json");
        let moved = dir.join("moved.cursors.v1.json");
        *hook.lock().unwrap() = Hook::PauseInDirSync;
        fired.store(false, Ordering::Release);
        std::thread::scope(|scope| {
            let put = scope.spawn(|| fs.replace_private_cache(&journal, b"snapshot"));
            entered.wait();
            native::rename(&journal, &moved).unwrap();
            native::write(&journal, b"replacement").unwrap();
            resume.wait();
            assert!(!matches!(put.join().unwrap(), Ok(Some(_))));
        });
        assert_eq!(native::read(&journal).unwrap(), b"replacement");
    }
}
