//! DAG bundles: the spec list, the `dag_bundle` rows and the filesystem walk.
//!
//! Sources: `dag_processing/bundles/manager.py:346-453` (`sync_bundles_to_db`),
//! `task-sdk/.../importers/base.py:327-378` (`find_file_dag_definitions`: suffix, `.pyc` pairing,
//! `__pycache__`) and `shared/module_loading/.../dag_file.py:75-101` (content sniff).
//!
//! ADR-011 keeps v1 on `LocalDagBundle`; a spec with another classpath is refused instead of
//! silently treated as a local folder.

use serde::Deserialize;
use sqlx::PgPool;
use std::path::{Path, PathBuf};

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
    IgnoreFile(PathBuf),
    Walk(String),
    Database(sqlx::Error),
}

impl std::fmt::Display for BundleError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BundleError::Classpath(name) => {
                write!(formatter, "bundle {name} is not a LocalDagBundle")
            }
            BundleError::IgnoreFile(path) => write!(
                formatter,
                "{} exists: .airflowignore is not implemented (ADR-039)",
                path.display()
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

/// `find_file_dag_definitions` + `PythonDagImporter.might_contain_dag` for one bundle root.
///
/// `shortcut:`.airflowignore` is refused (not silently ignored); the deployment has none, and the
/// gitignore-glob/regexp semantics are a port of their own. Upgrade before running with one.
pub fn discover(root: &Path, safe_mode: bool) -> Result<Vec<PathBuf>, BundleError> {
    if root.is_file() {
        return Ok(if is_candidate(root) && sniff(root, safe_mode)? {
            vec![root.to_path_buf()]
        } else {
            Vec::new()
        });
    }
    let mut files = Vec::new();
    walk(root, safe_mode, &mut files)?;
    files.sort();

    // A `.pyc` is discovered only when no matching `.py` survived the same walk.
    let sources: std::collections::HashSet<(PathBuf, String)> = files
        .iter()
        .filter(|path| {
            path.extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("py"))
        })
        .map(|path| {
            let parent = path.parent().unwrap_or(Path::new("")).to_path_buf();
            let stem = path
                .file_stem()
                .map(|stem| stem.to_string_lossy().to_lowercase())
                .unwrap_or_default();
            (parent, stem)
        })
        .collect();
    files.retain(|path| {
        if !path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("pyc"))
        {
            return true;
        }
        let parent = path.parent().unwrap_or(Path::new("")).to_path_buf();
        let stem = path
            .file_stem()
            .map(|stem| stem.to_string_lossy().to_lowercase())
            .unwrap_or_default();
        !sources.contains(&(parent, stem))
    });
    Ok(files)
}

fn walk(directory: &Path, safe_mode: bool, files: &mut Vec<PathBuf>) -> Result<(), BundleError> {
    let entries = std::fs::read_dir(directory)
        .map_err(|err| BundleError::Walk(format!("{}: {err}", directory.display())))?;
    for entry in entries {
        let entry =
            entry.map_err(|err| BundleError::Walk(format!("{}: {err}", directory.display())))?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == ".airflowignore" {
            return Err(BundleError::IgnoreFile(path));
        }
        let file_type = entry
            .file_type()
            .map_err(|err| BundleError::Walk(format!("{}: {err}", path.display())))?;
        if file_type.is_dir() {
            if name == "__pycache__" {
                continue;
            }
            walk(&path, safe_mode, files)?;
            continue;
        }
        if file_type.is_file() && is_candidate(&path) && sniff(&path, safe_mode)? {
            files.push(path);
        }
    }
    Ok(())
}

fn is_candidate(path: &Path) -> bool {
    if path
        .components()
        .any(|component| component.as_os_str() == "__pycache__")
    {
        return false;
    }
    path.extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("py") || ext.eq_ignore_ascii_case("pyc"))
}

/// `might_contain_dag_via_default_heuristic` (`dag_file.py:75-101`): lowercased bytes must contain
/// `airflow` and one of `dag`/`asset`; safe mode off always keeps the file.
fn sniff(path: &Path, safe_mode: bool) -> Result<bool, BundleError> {
    if !safe_mode {
        return Ok(true);
    }
    let bytes = std::fs::read(path)
        .map_err(|err| BundleError::Walk(format!("{}: {err}", path.display())))?;
    let lower = bytes.to_ascii_lowercase();
    Ok(lower.windows(7).any(|window| window == b"airflow")
        && (lower.windows(3).any(|window| window == b"dag")
            || lower.windows(5).any(|window| window == b"asset")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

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
    fn an_airflowignore_is_refused() {
        let tree = TempTree::new("ignore");
        tree.write(".airflowignore", "helper.py\n");
        tree.write("dag.py", "from airflow import DAG\n");
        assert!(matches!(
            discover(&tree.0, true),
            Err(BundleError::IgnoreFile(_))
        ));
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
