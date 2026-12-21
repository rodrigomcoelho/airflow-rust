//! `airflow dag-processor` at the manager level: the `DagProcessorJob` row, the bundle/file loop,
//! the Python parse child and the per-document persistence.
//!
//! Sources: `dag_processing/manager.py:566-619` (loop order), `:645-651,691-704` (priority
//! requests), `:880-1004` (bundle refresh),
//! `:1054-1108` (staleness and orphaned errors), `:1408-1419,1844-1899` (results to the database),
//! `dag_processing/collection.py:602-719` (`update_dag_parsing_results_in_db`), and
//! `jobs/dag_processor_job_runner.py:47-52` (heartbeat).
//!
//! The child is `scripts/dagproc_child.py` (ADR-036): Rust decides which files and when; Python
//! imports the DAG and serialises it. The command prefix comes from `RUST_DAGPROC_CHILD`; the
//! work directory must be the same path on both sides (`RUST_DAGPROC_WORKDIR`,
//! `RUST_DAGPROC_CHILD_WORK`).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::store;

#[derive(Debug, Clone)]
pub struct Config {
    pub child: Vec<String>,
    pub workdir: String,
    pub child_work: String,
    pub child_timeout: f64,
    pub min_file_process_interval: f64,
    pub refresh_interval: f64,
    pub min_serialized_update_interval: Option<f64>,
    pub max_callbacks_per_loop: i64,
    pub dags_are_paused_at_creation: bool,
    pub max_runs: Option<u32>,
}

impl Config {
    pub fn from_env() -> Self {
        let child = std::env::var("RUST_DAGPROC_CHILD")
            .map(|command| command.split_whitespace().map(str::to_string).collect())
            .unwrap_or_else(|_| {
                vec![
                    "python".to_string(),
                    format!("{}/scripts/dagproc_child.py", env!("CARGO_MANIFEST_DIR")),
                ]
            });
        let workdir = std::env::var("RUST_DAGPROC_WORKDIR").unwrap_or_else(|_| {
            std::env::temp_dir()
                .join("airflow-dagproc")
                .to_string_lossy()
                .to_string()
        });
        let child_work =
            std::env::var("RUST_DAGPROC_CHILD_WORK").unwrap_or_else(|_| workdir.clone());
        Config {
            child,
            workdir,
            child_work,
            child_timeout: number("dag_processor", "dag_file_processor_timeout", 50.0),
            min_file_process_interval: number("dag_processor", "min_file_process_interval", 30.0),
            refresh_interval: number("dag_processor", "refresh_interval", 5.0),
            min_serialized_update_interval: Some(number(
                "core",
                "min_serialized_dag_update_interval",
                30.0,
            )),
            max_callbacks_per_loop: number("dag_processor", "max_callbacks_per_loop", 20.0) as i64,
            dags_are_paused_at_creation: airflow_config::get("core", "dags_are_paused_at_creation")
                .map(|value| value.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(true),
            max_runs: None,
        }
    }
}

fn number(section: &str, key: &str, default: f64) -> f64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

/// Make `path` a directory this process owns and only it can write. The work directory lives
/// under a shared temp root by default (`/tmp/airflow-dagproc`), so a directory (or symlink)
/// planted by another local user must be refused: the manifests and result files read back from it
/// are trusted child output (temp-file race).
fn ensure_private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let created = match std::fs::create_dir(path) {
        Ok(()) => true,
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(err) => return Err(err),
    };
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.file_type().is_dir() {
        return Err(std::io::Error::other(format!(
            "{} is not a directory",
            path.display()
        )));
    }
    // Ownership proof without libc: a file created here belongs to this process.
    let probe = path.join(".airflow-dagproc-owner");
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
    {
        Ok(_) => {
            let owner = std::fs::symlink_metadata(&probe)?.uid();
            let _ = std::fs::remove_file(&probe);
            if owner != metadata.uid() {
                return Err(std::io::Error::other(format!(
                    "{} belongs to another user",
                    path.display()
                )));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }
    if created || metadata.mode() & 0o022 != 0 {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[derive(Debug)]
pub enum Error {
    Child(String),
    Json(String),
    Database(sqlx::Error),
    Bundle(airflow_bundle::BundleError),
    Write(airflow_serialized::WriteError),
    DagWrite(airflow_dagrow::WriteError),
    DagRow(airflow_dagrow::ProjectError),
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Child(message) => write!(formatter, "parse child: {message}"),
            Error::Json(message) => write!(formatter, "child output: {message}"),
            Error::Database(err) => write!(formatter, "database error: {err}"),
            Error::Bundle(err) => write!(formatter, "{err}"),
            Error::Write(err) => write!(formatter, "{err}"),
            Error::DagWrite(err) => write!(formatter, "{err}"),
            Error::DagRow(err) => write!(formatter, "projection failed: {err:?}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<sqlx::Error> for Error {
    fn from(err: sqlx::Error) -> Self {
        Error::Database(err)
    }
}

impl From<airflow_bundle::BundleError> for Error {
    fn from(err: airflow_bundle::BundleError) -> Self {
        Error::Bundle(err)
    }
}

impl From<airflow_serialized::WriteError> for Error {
    fn from(err: airflow_serialized::WriteError) -> Self {
        Error::Write(err)
    }
}

impl From<airflow_dagrow::WriteError> for Error {
    fn from(err: airflow_dagrow::WriteError) -> Self {
        Error::DagWrite(err)
    }
}

#[derive(Debug, Deserialize)]
struct ParsedWarning {
    dag_id: String,
    warning_type: String,
    message: String,
}

#[derive(Debug, Deserialize)]
struct ParsedFile {
    fileloc: String,
    relative: String,
    bundle_name: String,
    #[serde(default)]
    source_code: Option<String>,
    #[serde(default)]
    dags: Vec<ParsedDag>,
    #[serde(default)]
    import_errors: HashMap<String, String>,
    #[serde(default)]
    duration: Option<f64>,
    #[serde(default)]
    warnings: Vec<ParsedWarning>,
}

#[derive(Debug, Deserialize, Clone)]
struct ParsedDag {
    dag_id: String,
    data: Value,
}

pub struct DagProcessor {
    pool: &'static PgPool,
    job_id: i32,
    config: Config,
    parsed: HashMap<(String, String), std::time::Instant>,
    heartbeat_task: Option<tokio::task::JoinHandle<()>>,
}

impl DagProcessor {
    pub async fn start(config: Config) -> Result<Self, Error> {
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| Error::Database(sqlx::Error::PoolClosed))?;
        let stale_after = number("scheduler", "scheduler_health_check_threshold", 30.0);
        sqlx::query(
            "update job set state = 'failed', end_date = now() where job_type = 'DagProcessorJob' and state = 'running' and latest_heartbeat < now() - make_interval(secs => $1)",
        )
        .bind(stale_after)
        .execute(pool)
        .await?;
        sqlx::query(
            "select setval('job_id_seq', greatest((select coalesce(max(id), 1) from job), (select last_value from job_id_seq)), true)",
        )
        .execute(pool)
        .await?;
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
        let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
        let job_id: i32 = sqlx::query_scalar(
            r#"
            insert into job (state, job_type, start_date, latest_heartbeat, executor_class, hostname, unixname)
            values ('running', 'DagProcessorJob', now(), now(), null, $1, $2)
            returning id
            "#,
        )
        .bind(hostname)
        .bind(unixname)
        .fetch_one(pool)
        .await?;
        println!("airflow-dagproc: job {job_id} started");
        // `Job` heartbeats on its own thread every 5 s (`jobs/job.py:411`): a long parse batch must
        // not look dead to `airflow jobs check` (30 s threshold).
        let heartbeat = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                ticker.tick().await;
                let _ = sqlx::query("update job set latest_heartbeat = now() where id = $1")
                    .bind(job_id)
                    .execute(pool)
                    .await;
            }
        });
        Ok(DagProcessor {
            pool,
            job_id,
            config,
            parsed: HashMap::new(),
            heartbeat_task: Some(heartbeat),
        })
    }

    pub async fn heartbeat(&self) -> Result<(), Error> {
        sqlx::query("update job set latest_heartbeat = now() where id = $1")
            .bind(self.job_id)
            .execute(self.pool)
            .await?;
        Ok(())
    }

    pub async fn complete(&self) -> Result<(), Error> {
        if let Some(task) = &self.heartbeat_task {
            task.abort();
        }
        sqlx::query("update job set state = 'success', end_date = now() where id = $1")
            .bind(self.job_id)
            .execute(self.pool)
            .await?;
        Ok(())
    }

    /// One pass: bundles, discovery, due files, parse, persistence, next slots, staleness.
    pub async fn run_once(&mut self) -> Result<usize, Error> {
        self.heartbeat().await?;
        ensure_private_dir(Path::new(&self.config.workdir))
            .map_err(|err| Error::Child(format!("{}: {err}", self.config.workdir)))?;

        let specs = self.bundles().await?;
        airflow_bundle::sync(self.pool, &specs).await?;
        let mut actions = 0;

        // Priority reparse requests (`PUT /parseDagFile`) run before the scan, and their files are
        // not parsed again by it because the pass below records them in `parsed`.
        let bundle_names: Vec<String> = specs.iter().map(|spec| spec.name.clone()).collect();
        let mut priority_due: Vec<(String, String, String)> = Vec::new();
        for (bundle_name, relative) in store::claim_priority_files(self.pool, &bundle_names).await?
        {
            if let Some(spec) = specs.iter().find(|spec| spec.name == bundle_name) {
                priority_due.push((bundle_name, spec.path.clone(), relative));
            }
        }
        if !priority_due.is_empty() {
            println!(
                "airflow-dagproc: parsing {} priority file(s)",
                priority_due.len()
            );
            let parsed = self.parse_files(&priority_due).await?;
            for result in &parsed {
                self.persist(result).await?;
                self.parsed.insert(
                    (result.bundle_name.clone(), result.relative.clone()),
                    std::time::Instant::now(),
                );
                actions += 1;
            }
        }

        // A claimed request is parsed once even with `min_file_process_interval = 0`
        // (`_add_files_to_queue(..., "frontprio")` moves the file to the front, it does not add it
        // twice).
        let priority_keys: HashSet<(String, String)> = priority_due
            .iter()
            .map(|(bundle_name, _, relative)| (bundle_name.clone(), relative.clone()))
            .collect();
        // `fetch_callbacks` (`manager.py:708-761`): the requests the scheduler/worker left in the
        // `callback` table run before the file scan, grouped by the file the reference queues.
        let callbacks =
            store::claim_callbacks(self.pool, &bundle_names, self.config.max_callbacks_per_loop)
                .await?;
        if !callbacks.is_empty() {
            let mut groups: HashMap<(String, String), Vec<Value>> = HashMap::new();
            for row in callbacks {
                let Ok(data) = serde_json::from_str::<Value>(&row.req_data) else {
                    println!("airflow-dagproc: dropping an unreadable callback request");
                    continue;
                };
                let filepath = data
                    .get("filepath")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                groups
                    .entry((row.bundle_name, filepath))
                    .or_default()
                    .push(json!({"req_class": row.req_class, "req_data": row.req_data}));
            }
            let mut manifest = Vec::new();
            for ((bundle_name, filepath), requests) in groups {
                if let Some(spec) = specs.iter().find(|spec| spec.name == bundle_name) {
                    manifest.push(json!({
                        "file": format!("{}/{}", spec.path, filepath),
                        "bundle_path": spec.path,
                        "bundle_name": bundle_name,
                        "requests": requests,
                    }));
                }
            }
            if !manifest.is_empty() {
                println!(
                    "airflow-dagproc: executing {} callback group(s)",
                    manifest.len()
                );
                let results = self
                    .manifest_round("callbacks", &manifest, &["--callbacks"])
                    .await?;
                for path in results {
                    let text = std::fs::read_to_string(&path)
                        .map_err(|err| Error::Child(format!("{}: {err}", path.display())))?;
                    let result: Value =
                        serde_json::from_str(&text).map_err(|err| Error::Json(err.to_string()))?;
                    if let Some(error) = result.get("error").and_then(Value::as_str) {
                        println!("airflow-dagproc: callback group failed: {error}");
                    }
                    actions += 1;
                }
            }
        }

        let mut due: Vec<(String, String, String)> = Vec::new();
        let mut live: HashMap<String, Vec<String>> = HashMap::new();
        for spec in &specs {
            let files: Vec<String> = self.child_json(&["--discover", &spec.path]).await?;
            live.insert(spec.name.clone(), files.clone());
            for relative in files {
                let key = (spec.name.clone(), relative.clone());
                let fresh = self.parsed.get(&key).is_none_or(|at| {
                    at.elapsed().as_secs_f64() >= self.config.min_file_process_interval
                });
                if fresh && !priority_keys.contains(&key) {
                    due.push((spec.name.clone(), spec.path.clone(), relative));
                }
            }
        }
        for (bundle_name, files) in &live {
            for dag_id in store::mark_stale(self.pool, bundle_name, files).await? {
                println!("airflow-dagproc: {dag_id} is stale");
                actions += 1;
            }
        }

        if due.is_empty() {
            return Ok(actions);
        }
        println!("airflow-dagproc: parsing {} file(s)", due.len());
        let started = std::time::Instant::now();
        let parsed = self.parse_files(&due).await?;
        for result in &parsed {
            self.persist(result).await?;
            actions += 1;
        }
        println!(
            "airflow-dagproc: {} file(s) parsed in {:.1}s",
            parsed.len(),
            started.elapsed().as_secs_f64()
        );
        actions += self.write_next_runs(&parsed, &live).await?;
        Ok(actions)
    }

    async fn bundles(&self) -> Result<Vec<airflow_bundle::BundleSpec>, Error> {
        let output = self.child(&["--bundles"]).await?;
        let text = String::from_utf8_lossy(&output);
        let line = text.lines().rev().find(|line| !line.trim().is_empty());
        let line = line.ok_or_else(|| Error::Child("no bundle output".into()))?;
        airflow_bundle::parse_specs(line).map_err(|err| Error::Json(err.to_string()))
    }

    async fn parse_files(
        &self,
        due: &[(String, String, String)],
    ) -> Result<Vec<ParsedFile>, Error> {
        let manifest: Vec<Value> = due
            .iter()
            .map(|(bundle_name, bundle_path, relative)| {
                json!({
                    "file": format!("{bundle_path}/{relative}"),
                    "bundle_path": bundle_path,
                    "bundle_name": bundle_name,
                })
            })
            .collect();
        let out = self.manifest_round("parse", &manifest, &[]).await?;
        let mut results = Vec::with_capacity(out.len());
        for path in out {
            let text = std::fs::read_to_string(&path)
                .map_err(|err| Error::Child(format!("{}: {err}", path.display())))?;
            let result: ParsedFile =
                serde_json::from_str(&text).map_err(|err| Error::Json(err.to_string()))?;
            results.push(result);
        }
        Ok(results)
    }

    async fn persist(&mut self, result: &ParsedFile) -> Result<(), Error> {
        let relative = result.relative.clone();
        let has_import_errors = !result.import_errors.is_empty();
        // Duplicate dag_id warnings compare against the rows as they were before this file's
        // write (`collection.py:660-668`).
        let parsed: Vec<(String, String)> = result
            .dags
            .iter()
            .map(|dag| (dag.dag_id.clone(), relative.clone()))
            .collect();
        let duplicates = store::duplicate_warnings(self.pool, &result.bundle_name, &parsed).await?;
        let mut tx = self.pool.begin().await?;
        for dag in &result.dags {
            let row = airflow_dagrow::project(&dag.data).map_err(Error::DagRow)?;
            let facts = airflow_dagrow::Facts {
                bundle_name: result.bundle_name.clone(),
                bundle_version: None,
                fileloc: result.fileloc.clone(),
                relative_fileloc: Some(relative.clone()),
                last_parse_duration: result.duration,
                has_import_errors,
                exceeds_max_non_backfill: false,
                is_paused_at_creation: self.config.dags_are_paused_at_creation,
                is_paused_upon_creation: dag.data["dag"]
                    .get("is_paused_upon_creation")
                    .and_then(Value::as_bool),
                next: None,
            };
            airflow_dagrow::upsert_dag(&mut tx, &dag.dag_id, &row, &facts).await?;
            let tags: Vec<String> = dag.data["dag"]["tags"]
                .as_array()
                .map(|tags| {
                    tags.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            airflow_dagrow::sync_tags(&mut tx, &dag.dag_id, &tags).await?;
            let write = airflow_serialized::DagWrite {
                dag_id: &dag.dag_id,
                bundle_name: &result.bundle_name,
                bundle_version: None,
                data: &dag.data,
                fileloc: &result.fileloc,
                source_code: result.source_code.as_deref().unwrap_or(""),
                min_update_interval: self.config.min_serialized_update_interval,
            };
            match airflow_serialized::write_dag(&mut tx, &write).await {
                Ok(_) => {}
                Err(airflow_serialized::WriteError::VersionLocked) => {
                    println!(
                        "airflow-dagproc: version of {} is locked; retrying next loop",
                        dag.dag_id
                    );
                }
                Err(err) => return Err(Error::Write(err)),
            }
            self.parsed.insert(
                (result.bundle_name.clone(), relative.clone()),
                std::time::Instant::now(),
            );
        }
        tx.commit().await?;
        let errors: Vec<(String, String)> = result
            .import_errors
            .iter()
            .map(|(name, trace)| (name.clone(), trace.clone()))
            .collect();
        store::import_errors(self.pool, &result.bundle_name, &relative, &errors).await?;
        for dag in &result.dags {
            let mut warnings: Vec<(String, String)> = result
                .warnings
                .iter()
                .filter(|warning| warning.dag_id == dag.dag_id)
                .map(|warning| (warning.warning_type.clone(), warning.message.clone()))
                .collect();
            warnings.extend(
                duplicates
                    .iter()
                    .filter(|(dag_id, _)| dag_id == &dag.dag_id)
                    .map(|(_, message)| ("duplicate dag id".to_string(), message.clone())),
            );
            store::replace_warnings(self.pool, &dag.dag_id, &warnings).await?;
        }
        Ok(())
    }

    /// Second round: the timetable turns each dag's reference run into its next slot. Built-in
    /// timetables are computed natively; only custom/plugin timetables go to the Python child.
    async fn write_next_runs(
        &self,
        parsed: &[ParsedFile],
        live: &HashMap<String, Vec<String>>,
    ) -> Result<usize, Error> {
        let references: HashMap<String, Option<Value>> =
            store::next_run_rows(self.pool).await?.into_iter().collect();
        let mut live_dags: Vec<&ParsedDag> = Vec::new();
        for result in parsed {
            if live
                .get(&result.bundle_name)
                .is_some_and(|files| files.iter().any(|file| file == &result.relative))
            {
                live_dags.extend(result.dags.iter());
            }
        }
        if live_dags.is_empty() {
            return Ok(0);
        }
        let now = chrono::Utc::now();
        let mut plugin_manifest = Vec::new();
        let mut actions = 0;
        for dag in &live_dags {
            let reference = references.get(&dag.dag_id).and_then(Option::as_ref);
            match crate::next_run::compute_next_run(&dag.data, reference, now) {
                Ok(next) => {
                    let next = next.unwrap_or_default();
                    store::upsert_next_run(self.pool, &dag.dag_id, &next).await?;
                    actions += 1;
                }
                Err(crate::next_run::NextRunError::Plugin(_)) => {
                    plugin_manifest.push(json!({
                        "dag_id": dag.dag_id,
                        "data": dag.data,
                        "reference_run": reference,
                        "restriction": crate::next_run::restriction_fields(&dag.data)
                            .map_err(|err| Error::Child(format!("next run for {}: {err}", dag.dag_id)))?,
                    }));
                }
                Err(err) => {
                    return Err(Error::Child(format!("next run for {}: {err}", dag.dag_id)));
                }
            }
        }
        if plugin_manifest.is_empty() {
            return Ok(actions);
        }
        println!(
            "airflow-dagproc: computing next runs for {} plugin timetable dag(s)",
            plugin_manifest.len()
        );
        let out = self
            .manifest_round("next", &plugin_manifest, &["--next-runs"])
            .await?;
        for path in out {
            let text = std::fs::read_to_string(&path)
                .map_err(|err| Error::Child(format!("{}: {err}", path.display())))?;
            let payload: Value =
                serde_json::from_str(&text).map_err(|err| Error::Json(err.to_string()))?;
            let dag_id = payload
                .get("dag_id")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::Json("next-run child result has no dag_id".into()))?;
            if let Some(error) = payload.get("error").and_then(Value::as_str) {
                return Err(Error::Child(format!("next run for {dag_id}: {error}")));
            }
            let next = next_run_from_child(payload.get("next"))?;
            store::upsert_next_run(self.pool, dag_id, &next.unwrap_or_default()).await?;
            actions += 1;
        }
        Ok(actions)
    }

    /// Write a manifest into the workdir, run one batch child call, and return its output files.
    async fn manifest_round(
        &self,
        name: &str,
        manifest: &[Value],
        extra: &[&str],
    ) -> Result<Vec<PathBuf>, Error> {
        let manifest_path = Path::new(&self.config.workdir).join(format!("{name}-manifest.json"));
        let out_dir = Path::new(&self.config.workdir).join(name);
        let _ = std::fs::remove_dir_all(&out_dir);
        ensure_private_dir(&out_dir)
            .map_err(|err| Error::Child(format!("{}: {err}", out_dir.display())))?;
        if std::fs::symlink_metadata(&manifest_path).is_ok_and(|meta| meta.file_type().is_symlink())
        {
            return Err(Error::Child(format!(
                "{} is a symlink",
                manifest_path.display()
            )));
        }
        std::fs::write(
            &manifest_path,
            serde_json::to_vec(manifest).map_err(|err| Error::Json(err.to_string()))?,
        )
        .map_err(|err| Error::Child(format!("{}: {err}", manifest_path.display())))?;
        let child_manifest = format!("{}/{name}-manifest.json", self.config.child_work);
        let child_out = format!("{}/{name}", self.config.child_work);
        let mut args: Vec<String> = vec!["--manifest".to_string(), child_manifest];
        args.extend(extra.iter().map(|flag| flag.to_string()));
        args.push("--out-dir".to_string());
        args.push(child_out);
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        self.child(&refs).await?;
        let mut files: Vec<PathBuf> = std::fs::read_dir(&out_dir)
            .map_err(|err| Error::Child(format!("{}: {err}", out_dir.display())))?
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|file_type| file_type.is_file()))
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .collect();
        files.sort();
        Ok(files)
    }

    async fn child_json<T: serde::de::DeserializeOwned>(&self, args: &[&str]) -> Result<T, Error> {
        let output = self.child(args).await?;
        let text = String::from_utf8_lossy(&output);
        let line = text
            .lines()
            .rev()
            .find(|line| !line.trim().is_empty())
            .ok_or_else(|| Error::Child(format!("no output for {args:?}")))?;
        serde_json::from_str(line).map_err(|err| Error::Json(err.to_string()))
    }

    async fn child(&self, args: &[&str]) -> Result<Vec<u8>, Error> {
        run_child(&self.config, args).await
    }

    /// `max_runs_reached`: the harness runs a finite number of loops.
    pub async fn run(&mut self, max_runs: Option<u32>) -> Result<(), Error> {
        let mut runs = 0;
        loop {
            self.run_once().await?;
            runs += 1;
            if max_runs.is_some_and(|max| runs >= max) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_secs_f64(
                self.config.refresh_interval.max(0.1),
            ))
            .await;
        }
        self.complete().await
    }
}

fn next_run_from_child(next: Option<&Value>) -> Result<Option<airflow_dagrow::NextRun>, Error> {
    let Some(next) = next.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let field = |name: &str| next.get(name).and_then(Value::as_str);
    let date = |name: &str| -> Result<Option<chrono::DateTime<chrono::Utc>>, Error> {
        match field(name) {
            None => Ok(None),
            Some(text) => parse_child_date(text)
                .map(Some)
                .ok_or_else(|| Error::Json(format!("invalid {name} timestamp {text:?}"))),
        }
    };
    Ok(Some(airflow_dagrow::NextRun {
        logical_date: date("next_dagrun")?,
        data_interval_start: date("next_dagrun_data_interval_start")?,
        data_interval_end: date("next_dagrun_data_interval_end")?,
        create_after: date("next_dagrun_create_after")?,
        partition_key: field("next_dagrun_partition_key").map(str::to_owned),
        partition_date: date("next_dagrun_partition_date")?,
    }))
}

fn parse_child_date(text: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(text)
        .map(|value| value.with_timezone(&chrono::Utc))
        .ok()
        .or_else(|| text.parse().ok())
}

pub async fn run(max_runs: Option<u32>) -> Result<(), Error> {
    let mut config = Config::from_env();
    config.max_runs = max_runs;
    let mut processor = DagProcessor::start(config).await?;
    processor.run(max_runs).await
}

/// Run one batch child call and kill it at `[dag_processor] dag_file_processor_timeout`, like the
/// reference's file-processor timeout: a DAG file that hangs in import must not stop the loop.
async fn run_child(config: &Config, args: &[&str]) -> Result<Vec<u8>, Error> {
    let (program, rest) = config
        .child
        .split_first()
        .ok_or_else(|| Error::Child("empty RUST_DAGPROC_CHILD".into()))?;
    let child = tokio::process::Command::new(program)
        .args(rest)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| Error::Child(format!("{program}: {err}")))?;
    let timeout = std::time::Duration::from_secs_f64(config.child_timeout.max(1.0));
    let output = tokio::time::timeout(timeout, child.wait_with_output())
        .await
        .map_err(|_| {
            Error::Child(format!(
                "{args:?} killed after {:.0}s",
                config.child_timeout
            ))
        })?
        .map_err(|err| Error::Child(format!("{program}: {err}")))?;
    if !output.status.success() {
        return Err(Error::Child(format!(
            "{args:?} exited {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
                .lines()
                .rev()
                .take(3)
                .collect::<Vec<_>>()
                .join(" | ")
        )));
    }
    Ok(output.stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "airflow-dagproc-test-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("scratch root");
        root
    }

    fn config(child: Vec<String>, child_timeout: f64) -> Config {
        Config {
            child,
            workdir: String::new(),
            child_work: String::new(),
            child_timeout,
            min_file_process_interval: 0.0,
            refresh_interval: 0.0,
            min_serialized_update_interval: None,
            max_callbacks_per_loop: 20,
            dags_are_paused_at_creation: true,
            max_runs: None,
        }
    }

    /// `/tmp/airflow-dagproc` is shared: a planted symlink or a world-writable directory would let
    /// another local user swap the manifests and result files the manager trusts.
    #[test]
    fn the_work_directory_is_private_and_never_a_symlink() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let root = scratch("workdir");
        let work = root.join("work");
        ensure_private_dir(&work).expect("a fresh directory is accepted");
        assert_eq!(
            std::fs::metadata(&work)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        let open = root.join("open");
        std::fs::create_dir_all(&open).expect("dir");
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).expect("mode");
        ensure_private_dir(&open).expect("a writable directory is tightened");
        assert_eq!(
            std::fs::metadata(&open)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        let link = root.join("link");
        symlink(&work, &link).expect("symlink");
        assert!(ensure_private_dir(&link).is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A DAG that hangs in import must be killed at the reference's file-processor timeout, not
    /// block every later bundle pass.
    #[tokio::test]
    async fn a_hung_child_is_killed_at_the_timeout() {
        let config = config(vec!["sh".to_string(), "-c".to_string()], 0.2);
        let started = std::time::Instant::now();
        let result = run_child(&config, &["sleep 30"]).await;
        assert!(
            matches!(&result, Err(Error::Child(message)) if message.contains("killed after")),
            "{result:?}"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
    }
}
