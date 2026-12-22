//! DAG bundles: the spec list, the `dag_bundle` rows and the filesystem walk.
//!
//! Sources: `dag_processing/bundles/manager.py:346-453` (`sync_bundles_to_db`),
//! `task-sdk/.../importers/base.py:327-378` (`find_file_dag_definitions`: suffix, `.pyc` pairing,
//! `__pycache__`), `task-sdk/.../module_loading/file_discovery.py` (`.airflowignore` glob/regexp
//! rules) and `shared/module_loading/.../dag_file.py:75-101` (content sniff).
//!
//! ADR-011 keeps v1 on `LocalDagBundle`; a spec with another classpath is refused instead of
//! silently treated as a local folder.

use std::collections::{HashMap, HashSet};
use std::fs::{self, Metadata};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fancy_regex::Regex;
use ignore::Match;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use serde::Deserialize;
use sqlx::PgPool;

const LOCAL_BUNDLE: &str = "airflow.dag_processing.bundles.local.LocalDagBundle";

#[derive(Debug, Clone, Deserialize)]
pub struct BundleSpec {
    pub name: String,
    pub classpath: String,
    #[serde(default)]
    pub kwargs: serde_json::Value,
    /// Resolved on-disk root (`LocalDagBundle.path`).
    pub path: String,
}

#[derive(Debug)]
pub enum BundleError {
    Classpath(String),
    Syntax(String),
    Walk(String),
    Database(sqlx::Error),
}

impl std::fmt::Display for BundleError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BundleError::Classpath(name) => {
                write!(formatter, "bundle {name} is not a LocalDagBundle")
            }
            BundleError::Syntax(value) => write!(
                formatter,
                "[core] dag_ignore_file_syntax must be glob or regexp, got {value:?}"
            ),
            BundleError::Walk(message) => write!(formatter, "{message}"),
            BundleError::Database(err) => write!(formatter, "database error: {err}"),
        }
    }
}

impl std::error::Error for BundleError {}

impl From<sqlx::Error> for BundleError {
    fn from(err: sqlx::Error) -> Self {
        BundleError::Database(err)
    }
}

/// Parse the `dagproc_child.py --bundles` output.
pub fn parse_specs(json: &str) -> Result<Vec<BundleSpec>, serde_json::Error> {
    serde_json::from_str(json)
}

/// ADR-011: only local bundles exist in v1.
pub fn validate(specs: &[BundleSpec]) -> Result<(), BundleError> {
    for spec in specs {
        if !spec.classpath.ends_with(LOCAL_BUNDLE) {
            return Err(BundleError::Classpath(spec.name.clone()));
        }
    }
    Ok(())
}

/// `sync_bundles_to_db(deactivate_missing=True)` (`bundles/manager.py:355-453`): activate the
/// configured bundles, deactivate the rest and drop their import errors.
pub async fn sync(pool: &PgPool, specs: &[BundleSpec]) -> Result<usize, BundleError> {
    validate(specs)?;
    let mut tx = pool.begin().await?;
    for spec in specs {
        sqlx::query(
            r#"
            insert into dag_bundle (name, active, signed_url_template, template_params)
            values ($1, true, null, '{}'::json)
            on conflict (name) do update set
                active = true,
                signed_url_template = null,
                template_params = '{}'::json
            "#,
        )
        .bind(&spec.name)
        .execute(&mut *tx)
        .await?;
    }
    let names: Vec<&str> = specs.iter().map(|spec| spec.name.as_str()).collect();
    let deactivated: Vec<String> = sqlx::query_scalar(
        "update dag_bundle set active = false where not (name = any($1)) returning name",
    )
    .bind(&names)
    .fetch_all(&mut *tx)
    .await?;
    for name in &deactivated {
        sqlx::query("delete from import_error where bundle_name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(deactivated.len())
}

/// `[core] dag_ignore_file_syntax`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IgnoreSyntax {
    #[default]
    Glob,
    Regexp,
}

impl IgnoreSyntax {
    pub fn parse(value: &str) -> Result<Self, BundleError> {
        match value.trim() {
            "" | "glob" => Ok(Self::Glob),
            "regexp" => Ok(Self::Regexp),
            other => Err(BundleError::Syntax(other.to_string())),
        }
    }
}

/// Options for one discovery pass.
#[derive(Debug, Clone, Copy)]
pub struct DiscoveryOptions {
    pub safe_mode: bool,
    pub ignore_syntax: IgnoreSyntax,
}

impl Default for DiscoveryOptions {
    fn default() -> Self {
        Self {
            safe_mode: true,
            ignore_syntax: IgnoreSyntax::Glob,
        }
    }
}

/// Stat metadata used to detect file changes without reading the content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileStamp {
    pub size: u64,
    pub mtime_secs: i64,
    pub mtime_nanos: i64,
    pub ctime_secs: i64,
    pub ctime_nanos: i64,
    pub inode: u64,
}

impl FileStamp {
    pub fn from_metadata(metadata: &Metadata) -> Self {
        Self {
            size: metadata.len(),
            mtime_secs: metadata.mtime(),
            mtime_nanos: metadata.mtime_nsec(),
            ctime_secs: metadata.ctime(),
            ctime_nanos: metadata.ctime_nsec(),
            inode: metadata.ino(),
        }
    }

    /// A file written within the last filesystem timestamp tick can reuse the cached mtime/ctime
    /// even with different content (host bind mounts have coarse mtime granularity); confirm with
    /// a content hash while either stamp is this recent. After that, an edit necessarily changes
    /// one of the stats (atomic replace changes the inode).
    pub fn is_ambiguous(&self, now: SystemTime) -> bool {
        fn recent(secs: i64, nanos: i64, now: SystemTime) -> bool {
            if secs < 0 {
                return true;
            }
            let Some(time) = UNIX_EPOCH.checked_add(Duration::new(
                secs as u64,
                nanos.clamp(0, 999_999_999) as u32,
            )) else {
                return true;
            };
            now.duration_since(time)
                .map(|age| age < Duration::from_secs(2))
                .unwrap_or(true)
        }
        recent(self.mtime_secs, self.mtime_nanos, now)
            || recent(self.ctime_secs, self.ctime_nanos, now)
    }
}

/// One live DAG file and the stat it had when it was listed.
#[derive(Debug, Clone)]
pub struct DiscoveredFile {
    pub path: PathBuf,
    pub relative: String,
    pub stamp: FileStamp,
}

/// Cached discovery for one bundle: directory entries are still walked on every call, while the
/// content sniff only reruns for files whose stat changed.
#[derive(Debug, Default)]
pub struct Discovery {
    candidates: HashMap<PathBuf, CachedCandidate>,
}

#[derive(Debug, Clone, Copy)]
struct CachedCandidate {
    stamp: FileStamp,
    sniff: bool,
}

#[derive(Default)]
struct IgnoreStack {
    globs: Vec<Gitignore>,
    regexps: Vec<Regex>,
}

impl IgnoreStack {
    fn push(&mut self, dir: &Path, syntax: IgnoreSyntax) -> Result<(usize, usize), BundleError> {
        let ignore_path = dir.join(".airflowignore");
        if !ignore_path.is_file() {
            return Ok((0, 0));
        }
        let text = fs::read_to_string(&ignore_path)
            .map_err(|err| BundleError::Walk(format!("{}: {err}", ignore_path.display())))?;
        let mut glob = match syntax {
            IgnoreSyntax::Glob => Some(GitignoreBuilder::new(dir)),
            IgnoreSyntax::Regexp => None,
        };
        let mut regexps = 0;
        for raw in text.split('\n') {
            let line = raw.strip_suffix('\r').unwrap_or(raw);
            let pattern = match line.find('#') {
                Some(index) => line[..index].trim_end(),
                None => line,
            };
            if pattern.is_empty() || pattern.trim() == "/" {
                continue;
            }
            match syntax {
                IgnoreSyntax::Glob => {
                    if let Some(builder) = glob.as_mut() {
                        // Git ignores invalid pattern lines; pathspec likewise skips them.
                        let _ = builder.add_line(Some(ignore_path.clone()), pattern);
                    }
                }
                IgnoreSyntax::Regexp => {
                    if let Ok(regex) = Regex::new(pattern) {
                        self.regexps.push(regex);
                        regexps += 1;
                    }
                }
            }
        }
        let mut globs = 0;
        if let Some(builder) = glob
            && let Ok(matcher) = builder.build()
            && !matcher.is_empty()
        {
            self.globs.push(matcher);
            globs = 1;
        }
        Ok((globs, regexps))
    }

    fn pop(&mut self, globs: usize, regexps: usize) {
        for _ in 0..globs {
            self.globs.pop();
        }
        for _ in 0..regexps {
            self.regexps.pop();
        }
    }

    fn ignored(&self, path: &Path, is_dir: bool, root: &Path, syntax: IgnoreSyntax) -> bool {
        match syntax {
            IgnoreSyntax::Glob => {
                for matcher in self.globs.iter().rev() {
                    match matcher.matched(path, is_dir) {
                        Match::Ignore(_) => return true,
                        Match::Whitelist(_) => return false,
                        Match::None => {}
                    }
                }
                false
            }
            IgnoreSyntax::Regexp => {
                let relative = path.strip_prefix(root).unwrap_or(path);
                let text = relative.to_string_lossy();
                self.regexps
                    .iter()
                    .any(|regex| regex.is_match(&text).unwrap_or(false))
            }
        }
    }
}

impl Discovery {
    pub fn new() -> Self {
        Self::default()
    }

    /// Walk `root` and return the live DAG files with their current stat. Reuses cached sniff
    /// results for candidates whose stat did not change.
    pub fn scan(
        &mut self,
        root: &Path,
        options: DiscoveryOptions,
    ) -> Result<Vec<DiscoveredFile>, BundleError> {
        let mut next = HashMap::new();
        let mut live: Vec<(PathBuf, FileStamp)> = Vec::new();
        match fs::metadata(root) {
            Ok(metadata) if metadata.is_file() => {
                if is_candidate(root)
                    && let Some((stamp, sniff)) = self.consider(root, options, &mut next)?
                    && sniff
                {
                    live.push((root.to_path_buf(), stamp));
                }
            }
            Ok(metadata) if metadata.is_dir() => {
                let mut seen_dirs = HashSet::new();
                if let Ok(canonical) = fs::canonicalize(root) {
                    seen_dirs.insert(canonical);
                }
                let mut rules = IgnoreStack::default();
                self.walk_dir(
                    root,
                    root,
                    options,
                    &mut rules,
                    &mut next,
                    &mut live,
                    &mut seen_dirs,
                )?;
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(BundleError::Walk(format!("{}: {err}", root.display()))),
        }
        self.candidates = next;

        // A .pyc is discovered only when no matching .py survived the same walk.
        let sources: HashSet<(PathBuf, String)> = live
            .iter()
            .filter(|(path, _)| suffix(path).as_deref() == Some("py"))
            .map(|(path, _)| (parent(path), stem(path)))
            .collect();
        live.retain(|(path, _)| {
            if suffix(path).as_deref() != Some("pyc") {
                return true;
            }
            !sources.contains(&(parent(path), stem(path)))
        });
        live.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(live
            .into_iter()
            .map(|(path, stamp)| {
                let relative = path
                    .strip_prefix(root)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .to_string();
                DiscoveredFile {
                    path,
                    relative: if relative.is_empty() {
                        ".".to_string()
                    } else {
                        relative
                    },
                    stamp,
                }
            })
            .collect())
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_dir(
        &mut self,
        root: &Path,
        directory: &Path,
        options: DiscoveryOptions,
        rules: &mut IgnoreStack,
        next: &mut HashMap<PathBuf, CachedCandidate>,
        live: &mut Vec<(PathBuf, FileStamp)>,
        seen_dirs: &mut HashSet<PathBuf>,
    ) -> Result<(), BundleError> {
        let (globs, regexps) = rules.push(directory, options.ignore_syntax)?;
        let entries = fs::read_dir(directory)
            .map_err(|err| BundleError::Walk(format!("{}: {err}", directory.display())))?;
        let mut paths = Vec::new();
        for entry in entries {
            let entry = entry
                .map_err(|err| BundleError::Walk(format!("{}: {err}", directory.display())))?;
            paths.push(entry.path());
        }
        paths.sort();

        let has_kubernetes_data = paths
            .iter()
            .any(|path| path.file_name().is_some_and(|name| name == "..data"));
        for path in paths {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if has_kubernetes_data && name.starts_with("..") && name != "..data" {
                continue;
            }
            if name == "__pycache__" {
                continue;
            }
            let metadata = match fs::metadata(&path) {
                Ok(metadata) => metadata,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(BundleError::Walk(format!("{}: {err}", path.display()))),
            };
            if metadata.is_dir() {
                if rules.ignored(&path, true, root, options.ignore_syntax) {
                    continue;
                }
                let canonical = fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
                if !seen_dirs.insert(canonical.clone()) {
                    return Err(BundleError::Walk(format!(
                        "detected recursive loop when walking DAG directory {}: {} has appeared more than once",
                        root.display(),
                        canonical.display()
                    )));
                }
                self.walk_dir(root, &path, options, rules, next, live, seen_dirs)?;
                continue;
            }
            if !metadata.is_file() || !is_candidate(&path) {
                continue;
            }
            if name == ".airflowignore" || rules.ignored(&path, false, root, options.ignore_syntax)
            {
                continue;
            }
            if let Some((stamp, sniff)) = self.consider(&path, options, next)?
                && sniff
            {
                live.push((path, stamp));
            }
        }
        rules.pop(globs, regexps);
        Ok(())
    }

    fn consider(
        &mut self,
        path: &Path,
        options: DiscoveryOptions,
        next: &mut HashMap<PathBuf, CachedCandidate>,
    ) -> Result<Option<(FileStamp, bool)>, BundleError> {
        let metadata = match fs::metadata(path) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(BundleError::Walk(format!("{}: {err}", path.display()))),
        };
        if !metadata.is_file() {
            return Ok(None);
        }
        let stamp = FileStamp::from_metadata(&metadata);
        let sniff = match self
            .candidates
            .get(path)
            .filter(|entry| entry.stamp == stamp && !stamp.is_ambiguous(SystemTime::now()))
        {
            Some(entry) => Some(entry.sniff),
            None => match sniff(path, options.safe_mode)? {
                Some(value) => Some(value),
                None => return Ok(None),
            },
        };
        let Some(sniff) = sniff else {
            return Ok(None);
        };
        next.insert(path.to_path_buf(), CachedCandidate { stamp, sniff });
        Ok(Some((stamp, sniff)))
    }
}

fn is_candidate(path: &Path) -> bool {
    if path
        .components()
        .any(|component| component.as_os_str() == "__pycache__")
    {
        return false;
    }
    matches!(suffix(path).as_deref(), Some("py" | "pyc"))
}

fn suffix(path: &Path) -> Option<String> {
    path.extension()
        .map(|extension| extension.to_string_lossy().to_ascii_lowercase())
}

fn parent(path: &Path) -> PathBuf {
    path.parent().unwrap_or(Path::new("")).to_path_buf()
}

fn stem(path: &Path) -> String {
    path.file_stem()
        .map(|stem| stem.to_string_lossy().to_string())
        .unwrap_or_default()
}

/// `might_contain_dag_via_default_heuristic` (`dag_file.py:75-101`): lowercased bytes must contain
/// `airflow` and one of `dag`/`asset`; safe mode off always keeps the file.
fn sniff(path: &Path, safe_mode: bool) -> Result<Option<bool>, BundleError> {
    if !safe_mode {
        return Ok(Some(true));
    }
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        // An unreadable file is still a candidate: the Python importer reports it as a
        // `DagImportError` and the manager keeps the file in the bundle, letting the parse child
        // record the import error for that file alone.
        Err(_) => return Ok(Some(true)),
    };
    let lower = bytes.to_ascii_lowercase();
    Ok(Some(
        lower.windows(7).any(|window| window == b"airflow")
            && (lower.windows(3).any(|window| window == b"dag")
                || lower.windows(5).any(|window| window == b"asset")),
    ))
}

/// `find_file_dag_definitions` + `PythonDagImporter.might_contain_dag` for one bundle root, with
/// the default glob ignore syntax.
pub fn discover(root: &Path, safe_mode: bool) -> Result<Vec<PathBuf>, BundleError> {
    discover_with(
        root,
        DiscoveryOptions {
            safe_mode,
            ignore_syntax: IgnoreSyntax::Glob,
        },
    )
}

pub fn discover_with(root: &Path, options: DiscoveryOptions) -> Result<Vec<PathBuf>, BundleError> {
    let mut discovery = Discovery::new();
    Ok(discovery
        .scan(root, options)?
        .into_iter()
        .map(|file| file.path)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    struct TempTree(PathBuf);

    impl TempTree {
        fn new(name: &str) -> Self {
            let root =
                std::env::temp_dir().join(format!("airflow-bundle-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&root).expect("temp dir");
            TempTree(root)
        }
        fn write(&self, relative: &str, contents: &str) -> PathBuf {
            let path = self.0.join(relative);
            fs::create_dir_all(path.parent().expect("parent")).expect("dir");
            fs::write(&path, contents).expect("file");
            path
        }
    }

    impl Drop for TempTree {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn relative(root: &Path, files: Vec<PathBuf>) -> Vec<String> {
        files
            .into_iter()
            .map(|path| {
                path.strip_prefix(root)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .to_string()
            })
            .collect()
    }

    #[test]
    fn keeps_only_files_with_dag_markers() {
        let tree = TempTree::new("markers");
        tree.write("dag_one.py", "from airflow import DAG\n");
        tree.write("asset_job.py", "# airflow assets\n");
        tree.write("helper.py", "print('no markers')\n");
        tree.write("notes.txt", "from airflow import DAG\n");
        let files = discover(&tree.0, true).expect("discover");
        assert_eq!(relative(&tree.0, files), vec!["asset_job.py", "dag_one.py"]);
    }

    #[test]
    fn safe_mode_off_keeps_every_python_file() {
        let tree = TempTree::new("safemode");
        tree.write("helper.py", "print('no markers')\n");
        let files = discover(&tree.0, false).expect("discover");
        assert_eq!(relative(&tree.0, files), vec!["helper.py"]);
    }

    #[test]
    fn a_pyc_is_kept_only_without_its_source() {
        let tree = TempTree::new("pyc");
        tree.write("both.py", "from airflow import DAG\n");
        tree.write("both.pyc", "from airflow import DAG\n");
        tree.write("sourceless.pyc", "from airflow import DAG\n");
        let files = discover(&tree.0, true).expect("discover");
        assert_eq!(relative(&tree.0, files), vec!["both.py", "sourceless.pyc"]);
    }

    #[test]
    fn skips_pycache_and_reads_nested_directories() {
        let tree = TempTree::new("nested");
        tree.write("nested/deep/dag.py", "from airflow import DAG\n");
        tree.write("__pycache__/cached.py", "from airflow import DAG\n");
        let files = discover(&tree.0, true).expect("discover");
        assert_eq!(relative(&tree.0, files), vec!["nested/deep/dag.py"]);
    }

    #[test]
    fn glob_airflowignore_supports_negation_dirs_and_anchoring() {
        let tree = TempTree::new("ignore-glob");
        for name in [
            "keep.py",
            "helper.py",
            "root_only.py",
            "sub/drop.py",
            "sub/keep.py",
            "skip/inside.py",
            "deep/a/b.py",
        ] {
            tree.write(name, "from airflow import DAG\n");
        }
        tree.write(
            ".airflowignore",
            "# comment\nhelper.py\n/root_only.py\nsub/*.py\n!sub/keep.py\nskip/\n",
        );
        let files = discover(&tree.0, true).expect("discover");
        assert_eq!(
            relative(&tree.0, files),
            vec!["deep/a/b.py", "keep.py", "sub/keep.py"]
        );
    }

    #[test]
    fn nested_airflowignore_inherits_and_overrides() {
        let tree = TempTree::new("ignore-nested");
        tree.write("a.py", "from airflow import DAG\n");
        tree.write("sub/a.py", "from airflow import DAG\n");
        tree.write("sub/b.py", "from airflow import DAG\n");
        tree.write("sub/deep/a.py", "from airflow import DAG\n");
        tree.write(".airflowignore", "*.py\n");
        tree.write("sub/.airflowignore", "!a.py\n");
        let files = discover(&tree.0, true).expect("discover");
        assert_eq!(relative(&tree.0, files), vec!["sub/a.py", "sub/deep/a.py"]);
    }

    #[test]
    fn regexp_airflowignore_matches_root_relative_paths() {
        let tree = TempTree::new("ignore-regexp");
        tree.write("good.py", "from airflow import DAG\n");
        tree.write("bad_one.py", "from airflow import DAG\n");
        tree.write("sub/bad_two.py", "from airflow import DAG\n");
        tree.write("sub/ok.py", "from airflow import DAG\n");
        tree.write(".airflowignore", "^bad_.*\\.py$\nsub/.*\\.py\n[invalid\n");
        let files = discover_with(
            &tree.0,
            DiscoveryOptions {
                safe_mode: true,
                ignore_syntax: IgnoreSyntax::Regexp,
            },
        )
        .expect("discover");
        assert_eq!(relative(&tree.0, files), vec!["good.py"]);
    }

    #[test]
    fn cached_scan_sees_added_changed_and_removed_files() {
        let tree = TempTree::new("cached");
        let first = tree.write("one.py", "from airflow import DAG\n");
        let mut discovery = Discovery::new();
        let options = DiscoveryOptions::default();
        let initial = discovery.scan(&tree.0, options).expect("initial");
        assert_eq!(initial.len(), 1);
        let stamp = initial[0].stamp;

        let added = tree.write("two.py", "from airflow import DAG\n");
        let listed = discovery.scan(&tree.0, options).expect("added");
        assert_eq!(
            listed
                .iter()
                .map(|file| file.relative.as_str())
                .collect::<Vec<_>>(),
            vec!["one.py", "two.py"]
        );
        assert_eq!(stamp, listed[0].stamp);
        assert_eq!(listed[1].relative, "two.py");

        fs::write(&first, "from airflow import DAG  # changed size\n").expect("write");
        let changed = discovery.scan(&tree.0, options).expect("changed");
        assert_ne!(listed[0].stamp, changed[0].stamp);

        fs::remove_file(&added).expect("remove");
        let removed = discovery.scan(&tree.0, options).expect("removed");
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].relative, "one.py");

        fs::rename(&first, tree.0.join("renamed.py")).expect("rename");
        let renamed = discovery.scan(&tree.0, options).expect("renamed");
        assert_eq!(
            renamed
                .iter()
                .map(|file| file.relative.as_str())
                .collect::<Vec<_>>(),
            vec!["renamed.py"]
        );
    }

    #[test]
    fn a_stamp_is_ambiguous_only_while_its_timestamps_are_recent() {
        let now = SystemTime::now();
        let secs = now
            .duration_since(UNIX_EPOCH)
            .expect("after epoch")
            .as_secs() as i64;
        let recent = FileStamp {
            size: 1,
            mtime_secs: secs,
            mtime_nanos: 0,
            ctime_secs: secs,
            ctime_nanos: 0,
            inode: 1,
        };
        assert!(recent.is_ambiguous(now));
        let old_secs = secs - 10;
        let old = FileStamp {
            mtime_secs: old_secs,
            ctime_secs: old_secs,
            ..recent
        };
        assert!(!old.is_ambiguous(now));
    }

    #[test]
    fn an_unreadable_file_stays_listed_for_the_parse_child() {
        if current_uid() == 0 {
            return;
        }
        let tree = TempTree::new("unreadable-file");
        let file = tree.write("locked.py", "from airflow import DAG\n");
        tree.write("ok.py", "from airflow import DAG\n");
        fs::set_permissions(&file, fs::Permissions::from_mode(0o000)).expect("chmod");
        let safe = discover(&tree.0, true).expect("unreadable file is kept");
        assert_eq!(relative(&tree.0, safe), vec!["locked.py", "ok.py"]);
        let unsafe_mode = discover(&tree.0, false).expect("safe mode off keeps it too");
        assert_eq!(relative(&tree.0, unsafe_mode), vec!["locked.py", "ok.py"]);
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).expect("restore");
    }

    #[test]
    fn an_unreadable_subdirectory_is_a_scan_error() {
        if current_uid() == 0 {
            return;
        }
        let tree = TempTree::new("unreadable-dir");
        tree.write("ok.py", "from airflow import DAG\n");
        tree.write("locked/hidden.py", "from airflow import DAG\n");
        let locked = tree.0.join("locked");
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).expect("chmod");
        let result = Discovery::new().scan(&tree.0, DiscoveryOptions::default());
        assert!(matches!(result, Err(BundleError::Walk(_))), "{result:?}");
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).expect("restore");
    }

    #[test]
    fn a_symlink_loop_is_a_scan_error() {
        let tree = TempTree::new("symlink-loop");
        tree.write("ok.py", "from airflow import DAG\n");
        std::os::unix::fs::symlink(&tree.0, tree.0.join("loop")).expect("symlink");
        let result = Discovery::new().scan(&tree.0, DiscoveryOptions::default());
        assert!(
            matches!(&result, Err(BundleError::Walk(message)) if message.contains("recursive loop")),
            "{result:?}"
        );
    }

    fn current_uid() -> u32 {
        let output = std::process::Command::new("id")
            .arg("-u")
            .output()
            .expect("id -u");
        String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse()
            .unwrap_or(0)
    }

    #[test]
    fn an_invalid_syntax_is_refused() {
        assert!(matches!(
            IgnoreSyntax::parse("garbage"),
            Err(BundleError::Syntax(_))
        ));
        assert_eq!(
            IgnoreSyntax::parse("regexp").expect("regexp"),
            IgnoreSyntax::Regexp
        );
    }

    #[test]
    fn a_non_local_bundle_is_refused() {
        let specs = parse_specs(
            r#"[{"name":"git","classpath":"airflow.providers.git.bundles.git.GitDagBundle","kwargs":{},"path":"/tmp"}]"#,
        )
        .expect("specs");
        assert!(matches!(
            validate(&specs),
            Err(BundleError::Classpath(name)) if name == "git"
        ));
    }
}
