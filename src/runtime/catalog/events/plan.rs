//! Separate the event spellings we accept from the physical directories we watch.
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::{fs, io};

use notify::RecursiveMode::{self, NonRecursive, Recursive};

use super::Sources;

const MAX_DIRS: usize = 2048;
const MAX_ENTRIES: usize = 10_000;

#[derive(PartialEq, Eq)]
pub(super) struct Plan {
    pub(super) filter: Sources,
    pub(super) paths: BTreeMap<PathBuf, RecursiveMode>,
    pub(super) complete: bool,
}

pub(super) fn plan(sources: &Sources) -> io::Result<Plan> {
    let mut plan = Plan {
        filter: Sources::default(),
        paths: BTreeMap::new(),
        complete: true,
    };
    let mut roots = BTreeSet::new();
    for (paths, tree) in [(&sources.files, false), (&sources.trees, true)] {
        for path in paths {
            let absolute = std::path::absolute(path)?;
            match plan.source(absolute, tree) {
                Ok(Some(root)) => {
                    roots.insert(root);
                }
                Ok(None) => {}
                Err(_) => plan.complete = false,
            }
        }
    }
    for paths in [&mut plan.filter.files, &mut plan.filter.trees] {
        paths.sort_unstable();
        paths.dedup();
    }
    if cfg!(any(target_os = "macos", windows)) {
        plan.native_recursion(&roots);
    } else if !roots.is_empty() {
        plan.complete &= plan.expand(roots).unwrap_or(false);
    }
    Ok(plan)
}

impl Plan {
    fn watch(&mut self, path: PathBuf) -> io::Result<()> {
        if self.paths.len() >= MAX_DIRS && !self.paths.contains_key(&path) {
            return Err(io::Error::other("catalog watch budget exceeded"));
        }
        self.paths.insert(path, NonRecursive);
        Ok(())
    }

    fn alias(&mut self, path: PathBuf, tree: bool) {
        if tree {
            self.filter.trees.push(path);
        } else {
            self.filter.files.push(path);
        }
    }

    // Resolve one link at a time: canonicalizing the final path alone loses
    // both intermediate retargets and dangling destinations. Limit link loops.
    fn source(&mut self, mut next: PathBuf, tree: bool) -> io::Result<Option<PathBuf>> {
        'resolve: for _ in 0..40 {
            let path = next;
            self.alias(path.clone(), tree);
            for part in path.ancestors().collect::<Vec<_>>().into_iter().rev() {
                let Some(parent) = part.parent() else {
                    continue;
                };
                match part.symlink_metadata() {
                    Ok(meta) if meta.is_symlink() => {
                        let base = parent.canonicalize()?;
                        self.filter
                            .files
                            .push(base.join(part.file_name().ok_or(io::ErrorKind::InvalidInput)?));
                        // FSEvents streams a whole subtree even for a filtered
                        // nonrecursive watch. Never monitor the volume for a
                        // system alias such as /var -> /private/var.
                        if !cfg!(target_os = "macos") || base.parent().is_some() {
                            self.watch(base)?;
                        }
                        let suffix = path.strip_prefix(part).map_err(io::Error::other)?;
                        next = parent.join(part.read_link()?);
                        if !suffix.as_os_str().is_empty() {
                            next.push(suffix);
                        }
                        continue 'resolve;
                    }
                    Ok(meta) if meta.is_dir() => continue,
                    Ok(_) if part == path => {
                        self.alias(path.canonicalize()?, tree);
                        self.watch(parent.canonicalize()?)?;
                        return Ok(None);
                    }
                    Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err),
                    // Missing or blocked by a non-directory: watch the first
                    // component whose creation/replacement can make progress.
                    _ => {
                        let base = parent.canonicalize()?;
                        self.alias(
                            base.join(path.strip_prefix(parent).map_err(io::Error::other)?),
                            tree,
                        );
                        self.watch(base)?;
                        return Ok(None);
                    }
                }
            }
            let resolved = path.canonicalize()?;
            self.alias(resolved.clone(), tree);
            if let Some(parent) = resolved.parent() {
                self.watch(parent.to_owned())?;
            }
            if tree {
                self.watch(resolved.clone())?;
                return Ok(Some(resolved));
            }
            return Ok(None);
        }
        Err(io::ErrorKind::InvalidInput.into())
    }

    // FSEvents and ReadDirectoryChangesW cover descendants in the OS.
    fn native_recursion(&mut self, roots: &BTreeSet<PathBuf>) {
        self.paths.retain(|path, mode| {
            if roots.contains(path) {
                *mode = Recursive;
            }
            !path.ancestors().skip(1).any(|p| roots.contains(p))
        });
    }

    // Notify's recursive inotify watches also add descriptors on future
    // creates. Expand explicitly on each replan instead. Stage descendants
    // separately so overflow leaves only cheap root and recovery watches.
    fn expand(&mut self, mut dirs: BTreeSet<PathBuf>) -> io::Result<bool> {
        let mut pending: Vec<_> = dirs.iter().cloned().collect();
        let mut remaining = MAX_ENTRIES;
        let mut count = self.paths.len();
        while let Some(dir) = pending.pop() {
            for entry in fs::read_dir(dir)?.take(remaining) {
                remaining -= 1;
                let entry = entry?;
                if !entry.file_type()?.is_dir() {
                    continue;
                }
                let child = entry.path();
                if dirs.insert(child.clone()) {
                    if !self.paths.contains_key(&child) {
                        count += 1;
                        if count > MAX_DIRS {
                            return Ok(false);
                        }
                    }
                    pending.push(child);
                }
            }
            // Do not probe an additional entry once the lane budget is spent.
            if remaining == 0 {
                return Ok(false);
            }
        }
        self.paths
            .extend(dirs.into_iter().map(|path| (path, NonRecursive)));
        Ok(true)
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_macros)]
mod tests {
    use super::*;

    #[test]
    fn relative_file_watches_absolute_parent() -> io::Result<()> {
        let cwd = std::env::current_dir()?.canonicalize()?;
        let plan = plan(&Sources {
            files: vec!["mcp.json".into()],
            trees: vec![],
        })?;
        assert!(plan.complete);
        assert_eq!(plan.paths.get(&cwd), Some(&NonRecursive));
        assert!(plan.filter.relevant(&cwd.join("mcp.json")));
        assert!(!plan.filter.relevant(&cwd.join("sibling.json")));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn links_preserve_retargets_and_missing_destinations() -> io::Result<()> {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let config = root.join("config");
        let target = root.join("external");
        fs::create_dir(&config)?;
        fs::create_dir(&target)?;
        symlink("config", root.join("alias"))?;
        symlink("../external/missing/mcp.json", config.join("link"))?;
        let sources = Sources {
            files: vec![root.join("alias/link")],
            trees: vec![],
        };
        let missing = plan(&sources)?;
        assert!(missing.complete);
        for parent in [&root, &config, &target] {
            assert_eq!(missing.paths.get(parent), Some(&NonRecursive));
        }
        assert!(missing.filter.relevant(&root.join("alias")));
        assert!(missing.filter.relevant(&config.join("link")));
        assert!(missing.filter.relevant(&target.join("missing")));
        assert!(!missing.filter.relevant(&target.join("other")));
        fs::create_dir(target.join("missing"))?;
        let file = target.join("missing/mcp.json");
        fs::write(&file, "{}")?;
        let present = plan(&sources)?;
        assert!(present.complete);
        assert_eq!(
            present.paths.get(&target.join("missing")),
            Some(&NonRecursive)
        );
        assert!(present.filter.relevant(&file));
        Ok(())
    }

    #[test]
    fn nested_roots_have_no_overlapping_recursion() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let outer = temp.path().canonicalize()?.join("outer");
        let inner = outer.join("inner");
        fs::create_dir_all(inner.join("child"))?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&inner, outer.join("link"))?;
        let plan = plan(&Sources {
            files: vec![],
            trees: vec![inner.clone(), outer.clone(), outer.clone()],
        })?;
        assert!(plan.complete);
        assert_eq!(plan.filter.trees.len(), 2);
        assert!(!plan.paths.contains_key(&outer.join("link")));
        if cfg!(any(target_os = "macos", windows)) {
            assert_eq!(plan.paths.get(&outer), Some(&Recursive));
            assert!(!plan.paths.contains_key(&inner));
        } else {
            assert!(plan.paths.values().all(|mode| *mode == NonRecursive));
            assert!(plan.paths.contains_key(&inner.join("child")));
        }
        Ok(())
    }

    #[test]
    fn oversized_growth_preserves_recovery_watches_only_on_descriptor_backends() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let parent = temp.path().canonicalize()?;
        let tree = parent.join("plugin");
        fs::create_dir(&tree)?;
        let sources = Sources {
            files: vec![],
            trees: vec![tree.clone()],
        };
        assert!(plan(&sources)?.complete);
        for i in 0..MAX_DIRS {
            fs::create_dir(tree.join(i.to_string()))?;
        }
        let mut grown = plan(&sources)?;
        assert_eq!(grown.paths.len(), 2);
        assert_eq!(grown.paths.get(&parent), Some(&NonRecursive));
        if cfg!(any(target_os = "macos", windows)) {
            assert!(grown.complete);
            assert_eq!(grown.paths.get(&tree), Some(&Recursive));
            // Exercise the descriptor budget even on native-recursive hosts.
            assert!(!grown.expand(BTreeSet::from([tree]))?);
        } else {
            assert!(!grown.complete);
            assert_eq!(grown.paths.get(&tree), Some(&NonRecursive));
        }
        Ok(())
    }
}
