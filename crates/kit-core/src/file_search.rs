use std::{
    ops::Range,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use ignore::{WalkBuilder, WalkState};
use neo_frizbee::{CaseMatching, Config, Matcher};
use serde::{Deserialize, Serialize};

const MAX_RESULTS: usize = 100;
const MAX_CONCURRENT_MATCHES: usize = 2;

// Preserve fff-search’s non-Git safeguards for home and other broad roots.
const NON_GIT_IGNORED_DIRS: &[&str] = &[
    // various dev tools that can be meet in the developer app
    "node_modules",
    "__pycache__",
    "venv",
    ".venv",
    "target/debug",
    "target/release",
    "target/rust-analyzer",
    "target/criterion",
    // Language package caches in non-git roots.
    "go/pkg/mod",
    ".cargo/registry",
    ".rustup/toolchains",
    ".gradle/caches",
    ".m2/repository",
    ".npm/_cacache",
    ".pub-cache",
    #[cfg(not(target_os = "windows"))]
    ".local/state", // this contains tons of logs which generate too much watcher noise
    #[cfg(target_os = "macos")]
    "Library/Application Support",
    #[cfg(target_os = "macos")]
    "Library/Caches",
    #[cfg(target_os = "macos")]
    "Library/Containers", // sandboxed apps data
    #[cfg(target_os = "macos")]
    "Library/Group Containers", // random application data and networking
    #[cfg(target_os = "macos")]
    "Library/pnpm",
    #[cfg(target_os = "macos")]
    "Library/Metadata",
    #[cfg(target_os = "macos")]
    "Library/Developer/CoreSimulator",
    #[cfg(target_os = "macos")]
    "Library/Android",
    #[cfg(target_os = "macos")]
    "Library/Logs",
    #[cfg(target_os = "macos")]
    "Library/Daemon Containers",
    #[cfg(target_os = "macos")]
    "Library/Trial",
    #[cfg(target_os = "macos")]
    "Library/Preferences",
    #[cfg(target_os = "macos")]
    "Library/Messages",
    #[cfg(target_os = "macos")]
    "Library/IdentityServices",
    #[cfg(target_os = "windows")]
    "bin/Debug",
    #[cfg(target_os = "windows")]
    "bin/Release",
    #[cfg(target_os = "windows")]
    "Program Files",
    #[cfg(target_os = "windows")]
    "Program Files (x86)",
    #[cfg(target_os = "windows")]
    "AppData/Local",
    #[cfg(target_os = "windows")]
    "AppData/Roaming",
];

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct FileMatch {
    pub relative_path: String,
    pub match_byte_offsets: Vec<Range<usize>>,
}

pub struct WorkspaceFileSearch {
    files: Vec<String>,
}

pub struct WorkspaceFileSearchState {
    activation: u64,
    search: Arc<WorkspaceFileSearch>,
    permits: Arc<tokio::sync::Semaphore>,
}

impl WorkspaceFileSearch {
    pub fn start(root: PathBuf) -> Result<Self, String> {
        if !crate::resilient_fs::metadata(&root).is_ok_and(|metadata| metadata.is_dir()) {
            return Err(format!(
                "workspace root is not a directory: {}",
                root.display()
            ));
        }
        if root.parent().is_none() {
            return Err(format!(
                "refusing to index filesystem root: {}",
                root.display()
            ));
        }
        if root.to_str().is_none() {
            return Err("workspace root is not valid UTF-8".to_string());
        }

        // The workspace picker reads native paths and never writes Kit state.
        crate::resilient_fs::global()
            .require_disk(&root)
            .map_err(|error| format!("workspace files are not available on disk: {error}"))?;

        let is_git_repo = root
            .ancestors()
            .any(|ancestor| ancestor.join(".git").exists());
        let mut builder = WalkBuilder::new(&root);
        builder
            .hidden(!is_git_repo)
            .git_ignore(true)
            .git_exclude(true)
            .git_global(true)
            .ignore(true)
            .follow_links(false)
            .filter_entry(|entry| entry.file_name() != ".git");

        if !is_git_repo {
            let mut overrides = ignore::overrides::OverrideBuilder::new(&root);
            for dir in NON_GIT_IGNORED_DIRS {
                overrides
                    .add(&format!("!**/{dir}/"))
                    .map_err(|error| format!("invalid non-Git exclusion: {error}"))?;
            }
            builder.overrides(
                overrides
                    .build()
                    .map_err(|error| format!("could not build non-Git exclusions: {error}"))?,
            );
        }

        let files = Mutex::new(Vec::new());
        let scan_error = Mutex::new(None);
        struct BatchBuilder<'a> {
            files: &'a Mutex<Vec<String>>,
            scan_error: &'a Mutex<Option<String>>,
            root: &'a std::path::Path,
        }
        const BATCH_SIZE: usize = 256;
        struct BatchVisitor<'a> {
            files: &'a Mutex<Vec<String>>,
            scan_error: &'a Mutex<Option<String>>,
            root: &'a std::path::Path,
            local: Vec<String>,
        }
        impl BatchVisitor<'_> {
            fn flush(&mut self) -> bool {
                if self.local.is_empty() {
                    return true;
                }
                if let Ok(mut files) = self.files.lock() {
                    files.append(&mut self.local);
                    true
                } else {
                    false
                }
            }
        }
        impl Drop for BatchVisitor<'_> {
            fn drop(&mut self) {
                let _ = self.flush();
            }
        }
        impl<'s> ignore::ParallelVisitorBuilder<'s> for BatchBuilder<'s> {
            fn build(&mut self) -> Box<dyn ignore::ParallelVisitor + 's> {
                Box::new(BatchVisitor {
                    files: self.files,
                    scan_error: self.scan_error,
                    root: self.root,
                    local: Vec::with_capacity(BATCH_SIZE),
                })
            }
        }
        impl ignore::ParallelVisitor for BatchVisitor<'_> {
            fn visit(&mut self, result: Result<ignore::DirEntry, ignore::Error>) -> WalkState {
                let entry = match result {
                    Ok(entry) => entry,
                    Err(error) => {
                        // A poisoned error slot is reported by into_inner below;
                        // never accept the partial index after a rejected write.
                        let error = error.to_string();
                        if let Ok(mut slot) = self.scan_error.lock() {
                            slot.get_or_insert(error);
                        }
                        return WalkState::Quit;
                    }
                };
                if let Some(error) = entry.error() {
                    let error = error.to_string();
                    if let Ok(mut slot) = self.scan_error.lock() {
                        slot.get_or_insert(error);
                    }
                    return WalkState::Quit;
                }
                if !entry.file_type().is_some_and(|kind| kind.is_file()) {
                    return WalkState::Continue;
                }
                let Ok(relative) = entry.path().strip_prefix(self.root) else {
                    return WalkState::Continue;
                };
                #[cfg(unix)]
                let relative_path = relative.to_string_lossy().into_owned();
                #[cfg(not(unix))]
                let relative_path = relative
                    .iter()
                    .map(|part| part.to_string_lossy())
                    .collect::<Vec<_>>()
                    .join("/");
                self.local.push(relative_path);
                if self.local.len() >= BATCH_SIZE && !self.flush() {
                    return WalkState::Quit;
                }
                WalkState::Continue
            }
        }
        let mut visitor_builder = BatchBuilder {
            files: &files,
            scan_error: &scan_error,
            root: &root,
        };
        builder.build_parallel().visit(&mut visitor_builder);
        Self::from_scan(files, scan_error)
    }

    // Called only after all walkers have joined. A worker can request Quit on
    // poison because this boundary rejects either poisoned owner, not its data.
    fn from_scan(
        files: Mutex<Vec<String>>,
        scan_error: Mutex<Option<String>>,
    ) -> Result<Self, String> {
        if let Some(error) = scan_error
            .into_inner()
            .map_err(|error| format!("could not collect workspace scan error: {error}"))?
        {
            return Err(format!("could not scan workspace files: {error}"));
        }
        let mut files = files
            .into_inner()
            .map_err(|error| format!("could not collect workspace files: {error}"))?;
        files.sort_unstable();
        Ok(Self { files })
    }

    pub fn search(&self, query: &str) -> Result<Vec<FileMatch>, String> {
        if query.is_empty() {
            return Ok(self
                .files
                .iter()
                .take(MAX_RESULTS)
                .cloned()
                .map(|relative_path| FileMatch {
                    relative_path,
                    match_byte_offsets: Vec::new(),
                })
                .collect());
        }

        let config = Config {
            // Preserve case-insensitive search rather than the upstream smart-case default.
            casing: CaseMatching::Ignore,
            max_typos: Some((query.len() as u16 / 4).clamp(2, 6)),
            ..Config::default()
        };
        let mut matcher = Matcher::new(query, &config);
        let candidates: Vec<_> = matcher
            .match_list(&self.files)
            .into_iter()
            .take(MAX_RESULTS)
            .filter_map(|matched| self.files.get(matched.index as usize))
            .map(String::as_str)
            .collect();

        Ok(matcher
            .match_list_indices(&candidates)
            .into_iter()
            .filter_map(|matched| {
                let relative_path = candidates.get(matched.index as usize)?.to_string();
                let mut offsets = matched.indices;
                offsets.sort_unstable();
                let mut match_byte_offsets: Vec<Range<usize>> = Vec::new();
                for byte_index in offsets {
                    let byte_index = byte_index as usize;
                    if byte_index >= relative_path.len() {
                        continue;
                    }
                    // neo_frizbee returns byte offsets, including continuation bytes.
                    // Expand each one to the containing character before merging.
                    let mut start = byte_index;
                    while !relative_path.is_char_boundary(start) {
                        start -= 1;
                    }
                    let mut end = byte_index + 1;
                    while !relative_path.is_char_boundary(end) {
                        end += 1;
                    }
                    if let Some(previous) = match_byte_offsets.last_mut()
                        && start <= previous.end
                    {
                        previous.end = previous.end.max(end);
                    } else {
                        match_byte_offsets.push(start..end);
                    }
                }
                Some(FileMatch {
                    relative_path,
                    match_byte_offsets,
                })
            })
            .collect())
    }
}

pub async fn search_workspace(
    state: Arc<Mutex<Option<WorkspaceFileSearchState>>>,
    root: PathBuf,
    query: String,
    activation: u64,
) -> Result<Vec<FileMatch>, String> {
    let cached = match state.try_lock() {
        Ok(guard) => guard.as_ref().and_then(|cached| {
            (activation <= cached.activation)
                .then(|| (Arc::clone(&cached.search), Arc::clone(&cached.permits)))
        }),
        Err(std::sync::TryLockError::WouldBlock) => None,
        Err(std::sync::TryLockError::Poisoned(error)) => {
            return Err(format!("file search state is unavailable: {error}"));
        }
    };

    let (search, permits) = match cached {
        Some(hit) => hit,
        None => tokio::task::spawn_blocking(move || {
            let mut guard = state
                .lock()
                .map_err(|error| format!("file search state is unavailable: {error}"))?;
            // The activation identifies a picker instance independently of its query.
            // This lets a later query initialize the snapshot if it wins the request
            // race, while older or same-activation requests cannot trigger a rescan.
            if let Some(cached) = guard.as_ref()
                && activation <= cached.activation
            {
                return Ok::<_, String>((Arc::clone(&cached.search), Arc::clone(&cached.permits)));
            }
            // Build before committing: an error leaves the old snapshot and
            // activation intact. Reuse the existing permit pool so concurrent
            // matches across activation refreshes stay bounded per connection.
            let search = Arc::new(WorkspaceFileSearch::start(root)?);
            let permits = guard
                .as_ref()
                .map(|cached| Arc::clone(&cached.permits))
                .unwrap_or_else(|| Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_MATCHES)));
            let previous = guard.replace(WorkspaceFileSearchState {
                activation,
                search: Arc::clone(&search),
                permits: Arc::clone(&permits),
            });
            drop(guard);
            drop(previous);
            Ok((search, permits))
        })
        .await
        .map_err(|error| format!("file search worker failed: {error}"))??,
    };

    // Bound concurrent full-index matches per connection before entering the
    // blocking pool so rapid picker edits cannot pile up CPU/memory.
    let permit = permits
        .acquire_owned()
        .await
        .map_err(|_| "file search matcher is unavailable".to_string())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        search.search(&query)
    })
    .await
    .map_err(|error| format!("file search worker failed: {error}"))?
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
mod tests {
    use std::{fs, process::Command};

    use tempfile::TempDir;

    use super::*;

    fn workspace() -> TempDir {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        assert!(
            Command::new("git")
                .arg("init")
                .arg("--quiet")
                .arg(workspace.path())
                .status()
                .expect("run git init")
                .success()
        );
        fs::create_dir(workspace.path().join("src")).expect("create source directory");
        fs::create_dir(workspace.path().join("ignored")).expect("create ignored directory");
        fs::write(workspace.path().join(".gitignore"), "ignored/\n").expect("write ignore file");
        fs::write(workspace.path().join("README.md"), "tracked").expect("write tracked file");
        fs::write(workspace.path().join("src/untracked.rs"), "untracked")
            .expect("write untracked file");
        fs::write(workspace.path().join("src/caf\u{e9}.rs"), "unicode")
            .expect("write Unicode file");
        fs::write(
            workspace.path().join("src/status:modified.rs"),
            "punctuation",
        )
        .expect("write punctuation file");
        fs::write(workspace.path().join("ignored/secret.rs"), "ignored")
            .expect("write ignored file");
        assert!(
            Command::new("git")
                .current_dir(workspace.path())
                .args(["add", "README.md", ".gitignore"])
                .status()
                .expect("run git add")
                .success()
        );
        workspace
    }

    #[test]
    fn normalizes_workspace_search_contract() {
        let workspace = workspace();
        let search = WorkspaceFileSearch::start(
            workspace
                .path()
                .canonicalize()
                .expect("canonical workspace"),
        )
        .expect("start search");

        let all = search.search("").expect("list files");
        assert!(all.iter().any(|item| item.relative_path == "README.md"));
        assert!(
            all.iter()
                .any(|item| item.relative_path == "src/untracked.rs")
        );
        assert!(
            all.iter()
                .any(|item| item.relative_path == "src/caf\u{e9}.rs")
        );
        assert!(!all.iter().any(|item| item.relative_path.contains("secret")));

        let short = search.search("r").expect("short query");
        assert!(!short.is_empty());

        let punctuation = search
            .search("status:modified")
            .expect("literal punctuation query");
        assert_eq!(punctuation[0].relative_path, "src/status:modified.rs");

        let unicode = search.search("caf\u{e9}").expect("Unicode query");
        assert_eq!(unicode[0].relative_path, "src/caf\u{e9}.rs");
        assert_eq!(unicode[0].match_byte_offsets, vec![4..9]);
    }

    #[test]
    fn mixed_case_queries_remain_case_insensitive() {
        let search = WorkspaceFileSearch {
            files: vec!["readme.md".into(), "README.MD".into(), "ReadMe.md".into()],
        };
        for query in ["readme.md", "README.MD", "ReadMe.md"] {
            let results = search.search(query).expect("case-insensitive search");
            let mut paths: Vec<_> = results
                .iter()
                .map(|item| item.relative_path.as_str())
                .collect();
            paths.sort_unstable();
            assert_eq!(
                paths,
                ["README.MD", "ReadMe.md", "readme.md"],
                "query: {query}"
            );
            for result in results {
                assert_eq!(result.match_byte_offsets, vec![0..9], "query: {query}");
            }
        }
    }

    #[test]
    fn unicode_highlights_use_byte_offsets() {
        let search = WorkspaceFileSearch {
            files: vec!["é.rs".into()],
        };
        for (query, expected) in [
            ("é", 0..2),
            ("rs", 3..5),
            ("RS", 3..5),
            ("é.rs", 0..5),
            ("é.RS", 0..5),
        ] {
            let results = search.search(query).expect("Unicode search");
            assert_eq!(results.len(), 1, "query: {query}");
            assert_eq!(results[0].match_byte_offsets.len(), 1, "query: {query}");
            assert_eq!(results[0].match_byte_offsets[0], expected, "query: {query}");
        }
    }

    #[test]
    fn non_git_roots_exclude_machine_state_but_keep_source() {
        let workspace = tempfile::tempdir().expect("temporary non-Git workspace");
        for prefix in ["", "nested/"] {
            for dir in NON_GIT_IGNORED_DIRS {
                let directory = workspace.path().join(format!("{prefix}{dir}"));
                fs::create_dir_all(&directory).expect("create excluded directory");
                fs::write(directory.join("excluded.txt"), "state").expect("write state");
            }
        }
        let sources = [
            "dev/project/src/main.rs",
            "dev/myproj/pkg/mod/thing.go",
            "Documents/notes/todo.md",
            "target/source.rs",
            "node_modules_backup/source.js",
        ];
        for source in sources {
            let path = workspace.path().join(source);
            fs::create_dir_all(path.parent().unwrap()).expect("create source directory");
            fs::write(path, "source").expect("write source");
        }
        let search = WorkspaceFileSearch::start(workspace.path().to_path_buf())
            .expect("start non-Git search");
        let mut expected: Vec<_> = sources.into_iter().map(String::from).collect();
        expected.sort();
        assert_eq!(search.files, expected);
    }

    #[test]
    fn git_roots_do_not_apply_non_git_exclusions() {
        let workspace = workspace();
        // This source must be visible under Git's rules even when the user's
        // global excludes contain node_modules/. Keep the production walker
        // honoring Git ignores; only the non-Git fallback should hide it.
        fs::write(
            workspace.path().join(".gitignore"),
            "ignored/\n!node_modules/\n!node_modules/source.js\n",
        )
        .expect("allow fixture source independently of global Git excludes");
        fs::create_dir(workspace.path().join("node_modules")).expect("create directory");
        fs::write(workspace.path().join("node_modules/source.js"), "source").expect("write source");
        let search =
            WorkspaceFileSearch::start(workspace.path().to_path_buf()).expect("start Git search");
        assert!(search.files.contains(&"node_modules/source.js".to_string()));
    }

    #[tokio::test]
    async fn activation_refreshes_even_when_a_later_query_arrives_first() {
        let workspace = workspace();
        let root = workspace
            .path()
            .canonicalize()
            .expect("canonical workspace");
        let state = Arc::new(Mutex::new(None));

        search_workspace(state.clone(), root.clone(), String::new(), 1)
            .await
            .expect("initial scan");
        fs::write(workspace.path().join("new.rs"), "new").expect("write new file");

        let raced = search_workspace(state.clone(), root.clone(), "new".into(), 2)
            .await
            .expect("racing query");
        assert!(raced.iter().any(|item| item.relative_path == "new.rs"));

        fs::write(workspace.path().join("later.rs"), "later").expect("write later file");
        let delayed_activation = search_workspace(state, root, String::new(), 2)
            .await
            .expect("delayed activation query");
        assert!(
            !delayed_activation
                .iter()
                .any(|item| item.relative_path == "later.rs")
        );
    }

    #[test]
    fn joined_scan_rejects_either_poisoned_worker_owner() {
        let files = Mutex::new(vec!["partial.rs".into()]);
        assert!(
            std::panic::catch_unwind(|| {
                let _files = files.lock().unwrap();
                panic!("file collector interrupted");
            })
            .is_err()
        );
        let error = WorkspaceFileSearch::from_scan(files, Mutex::new(None))
            .err()
            .unwrap();
        assert!(error.contains("could not collect workspace files"));

        let scan_error = Mutex::new(None);
        assert!(
            std::panic::catch_unwind(|| {
                let _error = scan_error.lock().unwrap();
                panic!("error collector interrupted");
            })
            .is_err()
        );
        let error =
            WorkspaceFileSearch::from_scan(Mutex::new(vec!["partial.rs".into()]), scan_error)
                .err()
                .unwrap();
        assert!(error.contains("could not collect workspace scan error"));
    }

    #[tokio::test]
    async fn failed_activation_keeps_the_previous_snapshot() {
        let workspace = workspace();
        let root = workspace.path().canonicalize().unwrap();
        let state = Arc::new(Mutex::new(None));
        let original = search_workspace(Arc::clone(&state), root.clone(), String::new(), 1)
            .await
            .unwrap();
        let error = search_workspace(Arc::clone(&state), root.join("missing"), String::new(), 2)
            .await
            .unwrap_err();
        assert!(error.contains("not a directory"));
        assert_eq!(state.lock().unwrap().as_ref().unwrap().activation, 1);
        assert_eq!(
            search_workspace(Arc::clone(&state), root.clone(), String::new(), 1)
                .await
                .unwrap(),
            original
        );
        fs::write(root.join("later.rs"), "later").unwrap();
        let refreshed = search_workspace(state, root, String::new(), 2)
            .await
            .unwrap();
        assert!(
            refreshed
                .iter()
                .any(|item| item.relative_path == "later.rs")
        );
    }

    #[tokio::test]
    async fn poisoned_picker_cache_is_rejected_without_rebuilding() {
        let workspace = workspace();
        let state = Arc::new(Mutex::new(None));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _state = state.lock().unwrap();
                panic!("interrupted cache owner");
            }))
            .is_err()
        );
        let error = search_workspace(state, workspace.path().to_path_buf(), String::new(), 1)
            .await
            .unwrap_err();
        assert!(error.contains("file search state is unavailable"));
    }

    #[test]
    fn prunes_git_metadata_before_scanning() {
        let workspace = workspace();
        // An invalid ignore rule would fail the scan if metadata were traversed.
        fs::write(workspace.path().join(".git/.ignore"), "[z-a]\n")
            .expect("write invalid metadata ignore rule");
        let search = WorkspaceFileSearch::start(workspace.path().to_path_buf())
            .expect("metadata must not be scanned");
        assert!(search.files.iter().all(|path| !path.starts_with(".git/")));
    }

    #[test]
    fn reports_invalid_ignore_rules() {
        let workspace = workspace();
        fs::write(workspace.path().join(".ignore"), "[z-a]\n").expect("write invalid ignore rule");
        let error = WorkspaceFileSearch::start(workspace.path().to_path_buf())
            .err()
            .expect("invalid ignore rule must fail the scan");
        assert!(error.contains("could not scan workspace files"), "{error}");
    }

    #[test]
    fn rejects_invalid_roots() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let file = workspace.path().join("file");
        fs::write(&file, "not a directory").expect("write file");

        assert!(WorkspaceFileSearch::start(file).is_err());
        assert!(WorkspaceFileSearch::start(workspace.path().join("missing")).is_err());
        assert!(WorkspaceFileSearch::start(PathBuf::from(std::path::MAIN_SEPARATOR_STR)).is_err());
    }

    #[tokio::test]
    async fn cached_matches_wait_for_per_connection_permit() {
        let workspace = workspace();
        let root = workspace.path().canonicalize().unwrap();
        let state = Arc::new(Mutex::new(None));
        search_workspace(Arc::clone(&state), root.clone(), String::new(), 1)
            .await
            .unwrap();

        let permits = Arc::clone(&state.lock().unwrap().as_ref().unwrap().permits);
        let held = permits
            .acquire_many_owned(MAX_CONCURRENT_MATCHES as u32)
            .await
            .unwrap();

        let mut pending = Box::pin(search_workspace(
            Arc::clone(&state),
            root.clone(),
            "README".into(),
            1,
        ));
        assert!(futures_util::poll!(&mut pending).is_pending());

        drop(held);
        let matches = pending.await.unwrap();
        assert!(matches.iter().any(|item| item.relative_path == "README.md"));
    }

    #[tokio::test]
    async fn contended_refresh_does_not_block_async_caller() {
        let workspace = workspace();
        let root = workspace.path().canonicalize().unwrap();
        let state = Arc::new(Mutex::new(None));
        search_workspace(Arc::clone(&state), root.clone(), String::new(), 1)
            .await
            .unwrap();

        let mut pending = Box::pin(search_workspace(
            Arc::clone(&state),
            root.clone(),
            "README".into(),
            1,
        ));
        {
            let _held = state.lock().unwrap();
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(std::future::Future::poll(pending.as_mut(), &mut context).is_pending());
        }

        let matches = pending.await.unwrap();
        assert!(matches.iter().any(|item| item.relative_path == "README.md"));
    }
}
